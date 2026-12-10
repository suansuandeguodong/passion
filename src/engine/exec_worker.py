# -*- coding: utf-8 -*-
"""
下单执行 + 持仓管理 worker（串行，每 15 秒一轮）。

核心模型（定稿）：
  - 两批建仓：第一批 30%，第二批 40%（USDT 名义额口径）
  - 止损合并：两批持有期止损价相同（entry∓4ATR / low2），合并为一个 STOP_MARKET 单，
    名义额 = 当前实际持仓 notional（USDT），价 = current_stop（单值演化）
  - 止盈独立：两个限价单，批一 @ seg_high/low，批二 @ entry
  - 周期对账（每 15 秒）：止损名义额永远跟随持仓 notional，止盈部分成交后重挂止损
  - 兜底：持仓 notional 为唯一真理，短缺从第二批开始减
  - 单位统一 USDT：内部一律 USDT 名义额，只在 broker 下单/查单边界换算成币数量

止损价演化：entry∓4ATR → low2（第二个拐头）→ low1∓0.5ATR（收复，无条件覆盖）
"""
import queue
import threading
import time
import uuid
from decimal import Decimal, ROUND_DOWN
from typing import Optional

from src.core.state import State, Trade, SecondLeg
from src.core.risk import RiskManager
from src.core.logger import TradeLog, LifecycleLog, setup_app_logger
from src.core.notifier import Notifier


class ExecWorker(threading.Thread):
    def __init__(self, signal_queue: queue.Queue, broker, risk: RiskManager,
                 strategy, state: State, max_positions: int = 7,
                 cancel_timeout_sec: int = 900,
                 notifier: Notifier = None,
                 action_queue: queue.Queue = None,
                 init_stop_atr: float = 4.0,
                 stop_event: threading.Event = None,
                 data_store=None,
                 stop_cluster_count: int = 5,
                 stop_cluster_stops: int = 4,
                 global_fuse_sec: float = 14400.0):
        super().__init__(daemon=True)
        self.notifier = notifier
        self.signal_queue = signal_queue
        self.action_queue = action_queue
        self.broker = broker
        self.risk = risk
        self.strategy = strategy
        self.state = state
        self.max_positions = max_positions
        self.cancel_timeout_sec = cancel_timeout_sec
        self.init_stop_atr = init_stop_atr
        self.stop_event = stop_event or threading.Event()
        self.data_store = data_store  # 最新 K 线缓存，用于开仓前重校验信号（BUG-4 根治）
        self.stop_cluster_count = stop_cluster_count  # 同 bar 合约数 > 该值 才进入止损簇监控
        self.stop_cluster_stops = stop_cluster_stops  # 同 bar 内累计 >= 该值个止损 触发全局熔断
        self.global_fuse_sec = global_fuse_sec  # 全局熔断时长（秒）

        self.logger = setup_app_logger("exec")
        self._last_snapshot = None  # 状态快照，用于「变化才打印」

    # ── 开仓（第一批 30%）──
    def _open(self, sig) -> bool:
        symbol, direction = sig.symbol, sig.direction
        # 全局熔断闸门：同 bar 内累计 4 止损触发全局熔断，所有币种、所有方向 4 小时内不开新仓
        if self._is_globally_fused():
            LifecycleLog.log(symbol, direction, "", "PRE_OPEN_CHECK", "reject",
                             preconditions="全局熔断期内", note="4 止损簇已触发，全局停开 4 小时")
            return False
        if self.state.has(symbol, direction):
            LifecycleLog.log(symbol, direction, "", "PRE_OPEN_CHECK", "reject",
                             preconditions="state.has()=True（已有同向持仓）", note="跳过，不重复开仓")
            return False
        # 去重：同一根 bar_time 已开过仓（即使已平仓），不再开
        bar_time = getattr(sig, "bar_time", None)
        if self.state.is_bar_opened(symbol, direction, bar_time):
            LifecycleLog.log(symbol, direction, "", "PRE_OPEN_CHECK", "reject",
                             preconditions="is_bar_opened()=True（同 bar_time 已开过，跨平仓去重）",
                             params={"bar_time": bar_time}, note="跳过")
            return False
        # 开仓前最后一次重校验（BUG-4 根治）：队列里的信号是 1~15 秒前的快照，
        # 期间价格可能已摸段高/破段低导致信号失效，但 exec 仍会拿旧快照开仓、
        # 挂 BUY @ entry 成交不了 → tp_no_fill/ghost 空手浪费名额。
        # 用 data_store 最新 K 线重新 evaluate_entry，若已失效（返回 None）则放弃，
        # 不再照单开仓。这就是「符合开仓逻辑才保留」在最后一程的落地。
        if self.data_store is not None:
            try:
                from src.core.startup import evaluate_entry
                bars = self.data_store.get_bars(symbol)
                if bars and len(bars) >= 3:
                    _sig = evaluate_entry(symbol, bars,
                                          getattr(self.strategy, "disp_min", 3.0),
                                          getattr(self.strategy, "pull_max", 6),
                                          max_amplitude_pct=getattr(self.strategy, "max_amplitude_pct", 0.30),
                                          move_r=getattr(self.strategy, "move_r", 0.05))
                    if _sig is None:
                        # 最新 K 线下信号已失效（摸段高/破段低/二次破位等），放弃，不占名额
                        self.state.mark_bar_opened(symbol, direction, bar_time)
                        LifecycleLog.log(symbol, direction, "", "PRE_OPEN_CHECK", "reject",
                                         preconditions="开仓前重校验：最新 K 线 evaluate_entry 已返回 None（信号已失效）",
                                         params={"bar_time": bar_time},
                                         note="排队信号过时，开仓前放弃，避免 tp_no_fill/ghost 空手")
                        return False
            except Exception as e:
                # 重校验失败不阻塞开仓（降级为「不校验」，保持原有行为）
                self.logger.warning("  开仓前重校验异常 %s %s: %s" % (symbol, direction, e))
        pos_side = self.risk.position_side(direction)
        entry = self.broker.round_price(symbol, sig.entry_price)
        # USDT 名义额口径：批次大小 = 钱包余额 × 比例（单位 USDT）
        first_notional = self.risk.compute_notional(self.risk.first_batch)
        if first_notional <= 0:
            LifecycleLog.log(symbol, direction, "", "PRE_OPEN_CHECK", "reject",
                             preconditions="第一批名义额<=0（钱包余额可能为0/异常）",
                             params={"first_notional": first_notional})
            return False
        second_notional = self.risk.compute_notional(self.risk.second_batch)
        notional_total = first_notional + second_notional
        # 下单边界：币安要币数量，用 USDT ÷ 开仓价换算
        first_qty = self.risk.notional_to_qty(symbol, first_notional, entry, "HALF_UP")
        if first_qty <= 0:
            LifecycleLog.log(symbol, direction, "", "PRE_OPEN_CHECK", "reject",
                             preconditions="第一批币数量<=0（换算异常）",
                             params={"first_qty": first_qty, "entry": entry})
            return False

        atr = getattr(sig, "atr", 0.0) or 0.0
        # 段空间 span = seg_high - seg_low（R 基线的归一化单位）。段高<段低理论不存在，
        # 但冷启动/异常数据下 seg_low 可能 > seg_high，取 abs 保底；再与 atr 取 max 防止 span=0。
        span = abs(getattr(sig, "seg_high", entry) - getattr(sig, "seg_low", entry))
        span = span if span > 0 else atr
        span = max(span, atr)
        # 初始止损价（R 基线，相对 entry，单位=span）：
        #   - 普通第一批：entry ∓ init_stop_r*span（R=-0.5）
        #   - 冷启动「已收复 entry」：entry ∓ reduce_stop_r*span（R=-0.3，与 REDUCE 后一致）
        init_stop_r = getattr(self.strategy, "init_stop_r", 0.5)
        reduce_stop_r = getattr(self.strategy, "reduce_stop_r", 0.3)
        recovered = getattr(sig, "recovered", False)
        stop_r = reduce_stop_r if recovered else init_stop_r
        # 止损基数用「原始 entry」（未做 move_r 平移），保持绝对价位不变——
        # 开仓价已平移，但止损价仍相对原始拐头收盘价 ± R×span，不跟开仓价一起平移。
        raw_entry = getattr(sig, "raw_entry", None)
        stop_base = raw_entry if raw_entry is not None else entry
        if direction == "LONG":
            stop_price = self.broker.round_price(symbol, stop_base - stop_r * span, "DOWN")
        else:
            stop_price = self.broker.round_price(symbol, stop_base + stop_r * span, "UP")

        # 方案B：开仓前判断止损价是否已被当前标记价穿过，穿过则信号失效，放弃开仓，避免裸仓。
        mark = self.broker.client.get_mark_price(symbol)
        if mark > 0:
            if direction == "LONG" and mark <= stop_price:
                self.logger.info("  放弃开仓 %s %s：现价 %.6g 已跌破止损位 %.6g" % (symbol, direction, mark, stop_price))
                self.state.mark_bar_opened(symbol, direction, bar_time)
                LifecycleLog.log(symbol, direction, "", "PRE_OPEN_CHECK", "reject",
                                 preconditions="LONG 标记价已跌破初始止损（开仓前失效判断）",
                                 params={"mark": mark, "stop": stop_price, "entry": entry},
                                 note="放弃开仓，避免裸仓")
                return False
            if direction == "SHORT" and mark >= stop_price:
                self.logger.info("  放弃开仓 %s %s：现价 %.6g 已涨破止损位 %.6g" % (symbol, direction, mark, stop_price))
                self.state.mark_bar_opened(symbol, direction, bar_time)
                LifecycleLog.log(symbol, direction, "", "PRE_OPEN_CHECK", "reject",
                                 preconditions="SHORT 标记价已涨破初始止损（开仓前失效判断）",
                                 params={"mark": mark, "stop": stop_price, "entry": entry},
                                 note="放弃开仓，避免裸仓")
                return False

        lev = self.risk.effective_leverage(symbol)
        self.broker.set_leverage(symbol, lev)

        side = self.risk.side_for_entry(direction)
        r = self.broker.place_limit_order(symbol, side, first_qty, entry, pos_side)
        if not r or "orderId" not in r:
            self.logger.info("  开仓下单失败 %s %s" % (symbol, direction))
            # 下单失败（如 -2019 保证金不足）也标记该 bar 已尝试，避免同一信号每轮无限重试
            # 阻塞 _manage_positions 对账循环。
            self.state.mark_bar_opened(symbol, direction, bar_time)
            LifecycleLog.log(symbol, direction, "", "FIRST_ORDER", "place_failed",
                             preconditions="第一批限价单下单失败（返回无 orderId）",
                             params={"entry": entry, "first_qty": first_qty,
                                     "first_notional": first_notional, "leverage": lev},
                             order=r, note="已 mark_bar_opened，避免无限重试")
            return False

        trade = Trade(
            symbol=symbol, direction=direction,
            trade_id=str(uuid.uuid4())[:8],
            entry_price=entry, low1=sig.low1,
            seg_high=sig.seg_high, seg_low=sig.seg_low,
            seg_disp=sig.seg_disp, pull=sig.pull, atr=atr,
            bar_time=bar_time,
            raw_entry=getattr(sig, "raw_entry", None),
            qty_total=notional_total, first_batch_qty=first_notional,
            second_batch_qty=second_notional,
            entry_order_id=r["orderId"], state="PENDING",
        )
        trade.current_stop = stop_price
        self.state.add(trade)
        # 同 bar 合约计数（不分方向）：记录该根 bar 开了几个仓，供「止损簇」触发全局熔断定位
        self._count_bar_open(bar_time)
        # 记录该根 bar_time 已开仓（跨平仓去重）
        self.state.mark_bar_opened(symbol, direction, getattr(sig, "bar_time", None))
        TradeLog.log("OPEN", symbol, trade.trade_id, direction,
                     entry=entry, qty=first_notional, orderId=r["orderId"])
        self.logger.info("  开仓 %s %s 第一批 %.2fU @ %s" % (symbol, direction, first_notional, entry))
        LifecycleLog.log(symbol, direction, trade.trade_id, "FIRST_WAITING", "place_order",
                         preconditions="第一批限价单已提交，等待成交",
                         params={"entry": entry, "first_notional": first_notional,
                                 "first_qty": first_qty, "stop": stop_price,
                                 "low1": sig.low1, "seg_high": sig.seg_high,
                                 "seg_low": sig.seg_low, "atr": atr,
                                 "force_seventy": getattr(sig, "force_seventy", False),
                                 "leverage": lev, "bar_time": bar_time},
                         order={"orderId": r["orderId"], "side": side, "qty": first_qty, "price": entry})
        if self.notifier:
            self.notifier.notify_open(symbol, direction, entry, first_notional, trade.trade_id)
        # 冷启动已破 low1：直接挂第二批
        if getattr(sig, "force_seventy", False):
            self._open_second(trade)
        return True

    # ── 挂第二批（30% 拆成三笔各 10%），跌破 low1 触发，三张限价单同时挂出 ──
    def _open_second(self, trade: Trade):
        # 去重：只要已经挂过（三笔任意挂出/已建 legs）就跳过，避免重复挂单。
        if trade.second_legs:
            return
        symbol = trade.symbol
        pos_side = self.risk.position_side(trade.direction)
        side = self.risk.side_for_entry(trade.direction)
        span = abs(trade.seg_high - trade.seg_low) or trade.atr or 1.0
        # 三笔 R 偏移（做多负、做空正）。锚点统一 raw_entry。
        # r_list/tp_list 存「做多方向的偏移」（负 = 价格下移）；做空整体取反 → 价格上移。
        r_list = getattr(self.strategy, "second_r", [-0.20, -0.25, -0.30])
        tp_list = getattr(self.strategy, "second_tp_r", [0.0, -0.05, -0.10])
        sign = 1.0 if trade.direction == "LONG" else -1.0
        base = trade.raw_entry if trade.raw_entry is not None else trade.entry_price
        # 每笔 10% 名义额（第二批总 30%）
        per_leg_notional = self.risk.compute_notional(self.risk.second_batch / 3.0)
        if per_leg_notional <= 0:
            LifecycleLog.log(symbol, trade.direction, trade.trade_id, "SECOND_ORDER", "reject",
                             preconditions="单笔第二批名义额<=0（钱包余额可能为0）",
                             params={"per_leg_notional": per_leg_notional})
            return

        # 同时挂三张限价单，各挂各的价格，各 10%
        placed_any = False
        legs = []
        for r_off, tp_off in zip(r_list, tp_list):
            price = self.broker.round_price(symbol, base + sign * r_off * span,
                                            "DOWN" if trade.direction == "LONG" else "UP")
            tp_price = self.broker.round_price(symbol, base + sign * tp_off * span,
                                               "DOWN" if trade.direction == "LONG" else "UP")
            qty = self.risk.notional_to_qty(symbol, per_leg_notional, price, "HALF_UP")
            if qty <= 0:
                LifecycleLog.log(symbol, trade.direction, trade.trade_id, "SECOND_ORDER", "reject",
                                 preconditions="第二批子批次币数量<=0（换算异常）",
                                 params={"r_off": r_off, "price": price})
                continue
            order = self.broker.place_limit_order(symbol, side, qty, price, pos_side)
            leg = SecondLeg(r=r_off, tp_r=tp_off, price=price, tp_price=tp_price,
                            notional=per_leg_notional)
            if order and "orderId" in order:
                leg.entry_order_id = order["orderId"]
                placed_any = True
                TradeLog.log("ADD", symbol, trade.trade_id, trade.direction,
                             qty=per_leg_notional, price=price, orderId=order["orderId"])
                LifecycleLog.log(symbol, trade.direction, trade.trade_id, "SECOND_WAITING", "place_order",
                                 preconditions="第二批子批次限价单已提交",
                                 params={"r_off": r_off, "tp_r": tp_off, "price": price,
                                         "tp_price": tp_price, "notional": per_leg_notional},
                                 order={"orderId": order["orderId"], "side": side, "qty": qty, "price": price})
            else:
                LifecycleLog.log(symbol, trade.direction, trade.trade_id, "SECOND_ORDER", "place_failed",
                                 preconditions="第二批子批次限价单下单失败（返回无 orderId）",
                                 params={"r_off": r_off, "price": price, "qty": qty}, order=order)
            legs.append(leg)

        trade.second_legs = legs
        if placed_any:
            trade.second_added = True
            # low2 追踪：破 low1 后即进入等拐头态（决策三：与原逻辑对齐，挂第二批时置位）
            trade.low2_waiting = True
            trade.low2_running = trade.low1
            # 兼容字段：保留 entry2_order_id 指向第一个挂出的子批次单（供旧路径引用）
            for leg in legs:
                if leg.entry_order_id is not None:
                    trade.entry2_order_id = leg.entry_order_id
                    break
            self.logger.info("  加第二批(三笔) %s %s 每笔 %.2fU"
                             % (symbol, trade.direction, per_leg_notional))

    # ── 成交轮询（第一批 + 第二批开仓单）──
    def _poll_fills(self, trade: Trade):
        # 第一批开仓单
        if trade.entry_order_id is not None and trade.filled_qty < trade.first_batch_qty:
            r = self.broker.query_order(trade.symbol, trade.entry_order_id)
            gone = bool(r and "__order_gone__" in r)
            if gone:
                # 订单已从订单簿消失。不能据此判定「完全成交」——可能是
                # 成交后消失，也可能是撤单后消失（实盘踩坑的致命 bug）。
                # 必须用真实成交记录(userTrades)按 orderId 精确反推进该订单成交。
                filled, coins = self._query_true_filled(trade, trade.entry_order_id)
                if coins > 0:
                    trade.first_filled_coins = coins
                if filled > trade.filled_qty:
                    LifecycleLog.log(trade.symbol, trade.direction, trade.trade_id,
                                     "FIRST_FILLED", "poll_gone",
                                     preconditions="第一批订单已从订单簿消失，用 userTrades 按 orderId 反推成交",
                                     order={"orderId": trade.entry_order_id, "gone": True},
                                     params={"filled_before": trade.filled_qty, "filled_now": filled,
                                             "coins": coins, "target": trade.first_batch_qty})
                    trade.filled_qty = min(filled, trade.first_batch_qty)
                    TradeLog.log("FILL", trade.symbol, trade.trade_id, trade.direction,
                                 batch="first", fill_qty=trade.filled_qty,
                                 total_qty=trade.first_batch_qty)
            elif r:
                status = r.get("status", "")
                executed = float(r.get("executedQty", 0) or 0)
                avg_price = float(r.get("avgPrice", 0) or 0) or trade.entry_price
                # 关键（根治止盈/止损量偏少）：订单一旦 FILLED（全成交），币数量已全部买到，
                # 该批「还欠多少 USDT 名义额」就应锚定「目标名义额 first_batch_qty」，
                # 而非 executedQty×avgPrice —— 后者会被滑点污染（avgPrice≠挂单价），
                # 导致 filled_qty 恒 < 目标，进而止盈/止损单数量偏少、头寸裸露。
                # （曾长期造成「对账差异 + 止盈单不足额」两个 bug：BLUR/DOGE 均复现。）
                if status == "FILLED":
                    executed_notional = trade.first_batch_qty
                else:
                    executed_notional = self.risk.qty_to_notional(executed, avg_price)
                if executed_notional > trade.filled_qty:
                    LifecycleLog.log(trade.symbol, trade.direction, trade.trade_id,
                                     "FIRST_FILLED", "poll_filled",
                                     preconditions="第一批订单成交推进（FILLED 时锚定目标名义额，部分成交用 executedQty×avgPrice）",
                                     order={"orderId": trade.entry_order_id, "status": status,
                                            "executedQty": executed, "avgPrice": avg_price},
                                     params={"filled_before": trade.filled_qty,
                                             "executed_notional": executed_notional,
                                             "target": trade.first_batch_qty})
                    TradeLog.log("FILL", trade.symbol, trade.trade_id, trade.direction,
                                 batch="first", fill_qty=executed_notional,
                                 total_qty=trade.first_batch_qty)
                trade.filled_qty = min(executed_notional, trade.first_batch_qty)
                # 记录第一批实际成交币数（止盈单/减仓单数量锚定它，不用「名义额÷止盈价」——
                # 后者因止盈价≠开仓价会虚高/虚低，做空时 reduceOnly 超量触发 STP 过期）。
                if executed > 0:
                    trade.first_filled_coins = executed
                # 第一批不再用 900 秒超时撤单（与第二批统一，见下），改为信号驱动：
                # 第一批挂 @ entry 是「等价格回到 entry 成交」的限价单，只要信号未失效
                # （没摸段高/没破段低），就该继续挂着等成交，而不是 900 秒一到就撤。
                # 撤单由信号状态决定：「摸段高/破段低」由 CLOSE 分支撤未成交开仓单；
                # 「收复 entry」走 REDUCE 等其它命运。此前残留 first_timeout 超时撤单，
                # 会错误撤掉「还在等 entry 成交」的第一批（1000PEPE SHORT 做空单 15 分钟
                # 价格未回 entry 即被撤、空手释放名额，错过了本应持有的做空仓位）。

        # 第二批：三个子批次各自的成交轮询（各自独立追踪 filled_qty / filled_coins）
        for leg in trade.second_legs:
            if leg.entry_order_id is None or leg.filled_qty >= leg.notional:
                continue
            r = self.broker.query_order(trade.symbol, leg.entry_order_id)
            gone = bool(r and "__order_gone__" in r)
            if gone:
                # 订单消失不推断成交，用真实成交反推
                filled, coins = self._query_true_filled(trade, leg.entry_order_id)
                leg.filled_coins = coins if coins > 0 else leg.filled_coins
                if filled > leg.filled_qty:
                    leg.filled_qty = min(filled, leg.notional)
                    TradeLog.log("FILL", trade.symbol, trade.trade_id, trade.direction,
                                 batch="second_leg", fill_qty=leg.filled_qty,
                                 total_qty=leg.notional, price=leg.price)
            elif r:
                status = r.get("status", "")
                executed = float(r.get("executedQty", 0) or 0)
                avg_price = float(r.get("avgPrice", 0) or 0) or leg.price
                # FILLED 时锚定目标名义额，避免滑点污染导致的止盈/止损量偏少
                if status == "FILLED":
                    executed_notional = leg.notional
                else:
                    executed_notional = self.risk.qty_to_notional(executed, avg_price)
                if executed_notional > leg.filled_qty:
                    leg.filled_qty = min(executed_notional, leg.notional)
                    TradeLog.log("FILL", trade.symbol, trade.trade_id, trade.direction,
                                 batch="second_leg", fill_qty=leg.filled_qty,
                                 total_qty=leg.notional, price=leg.price)
                # 记录本子批次实际成交币数（止盈单锚定它，而非「名义额÷止盈价」）
                if executed > 0:
                    leg.filled_coins = executed

        # 聚合兼容字段（旧路径 / 状态打印 / 对账判定仍读 second_filled_qty / second_filled_coins）
        trade.second_filled_qty = sum(l.filled_qty for l in trade.second_legs)
        trade.second_filled_coins = sum(l.filled_coins for l in trade.second_legs)

    def _query_true_filled(self, trade: Trade, order_id):
        """订单消失时，用 userTrades 按 orderId 精确反查该订单真实成交额，返回 (USDT名义额, 币数量)。

        原实现用「成交价≈目标价(1%容差)」匹配，在滑点/分批成交时会把大块成交
        漏掉（实盘：ONU 记 361 vs 实际 29384），且第一批/第二批会互相串味。
        币安 userTrades 每条都带 orderId + price + qty，按 order_id 精确匹配，
        累加 qty×price 得到 USDT 名义额，同时累加 qty 得到币数量——
        币数量正是止盈单应锚定的值（而非「名义额÷止盈价」，后者做空时虚高触发 STP 过期）。
        """
        try:
            start_ms = int(trade.open_time * 1000) - 5 * 60 * 1000
            trades = self.broker.get_user_trades(trade.symbol, limit=200,
                                                 start_time=start_ms)
            if not trades:
                return 0.0, 0.0
            total = 0.0
            coins = 0.0
            for tr in trades:
                if tr.get("orderId") is None:
                    # 旧/简化交易记录无 orderId 时，兜底按成交方向匹配全部
                    entry_side = "BUY" if trade.direction == "LONG" else "SELL"
                    if tr.get("side") != entry_side:
                        continue
                    total += float(tr.get("qty", 0) or 0) * float(tr.get("price", 0) or 0)
                    coins += float(tr.get("qty", 0) or 0)
                    continue
                if int(tr.get("orderId")) != int(order_id):
                    continue
                total += float(tr.get("qty", 0) or 0) * float(tr.get("price", 0) or 0)
                coins += float(tr.get("qty", 0) or 0)
            return total, coins
        except Exception:
            return 0.0, 0.0

    # ── 查止损单 current_stop 对应的新止损价（由 strategy 覆盖）──
    def _get_current_stop(self, trade: Trade) -> float:
        if trade.current_stop is not None:
            return trade.current_stop
        # 兜底：若未设置 current_stop，用初始 entry∓init_stop_r*span（R 基线，替代 4ATR）
        init_stop_r = getattr(self.strategy, "init_stop_r", 0.5)
        span = abs(trade.seg_high - trade.seg_low) or trade.atr or 1.0
        stop_base = trade.raw_entry if trade.raw_entry is not None else trade.entry_price
        if trade.direction == "LONG":
            return self.broker.round_price(trade.symbol, stop_base - init_stop_r * span, "DOWN")
        return self.broker.round_price(trade.symbol, stop_base + init_stop_r * span, "UP")

    # ── 精确平仓盈亏（userTrades realizedPnl）──
    def _compute_realized_pnl(self, trade: Trade):
        """平仓后，用 userTrades 该方向的非零 realizedPnl 求和算精确盈亏。"""
        try:
            start_ms = int(trade.open_time * 1000) - 60 * 1000
            trades = self.broker.get_user_trades(trade.symbol, limit=100, start_time=start_ms)
            total = 0.0
            found = False
            for tr in trades:
                tr_side = tr.get("positionSide", "BOTH")
                if tr_side != trade.direction:
                    continue
                rp = float(tr.get("realizedPnl", 0) or 0)
                if abs(rp) > 1e-9:
                    total += rp
                    found = True
            return total if found else None
        except Exception as e:
            self.logger.error("  拉取 realizedPnl 失败: %s" % e)
            return None

    # ── 周期对账：合并止损 + 独立止盈 ──
    def _reconcile(self, trade: Trade):
        symbol = trade.symbol
        direction = trade.direction
        pos_side = self.risk.position_side(direction)
        exit_side = self.risk.side_for_exit(direction)

        # 1. 查实际持仓（统一 USDT 口径：用 notional 字段；同时记录 positionAmt 币数量供止损去重）
        #    币安 /fapi/v2/account 的 position 对象自带 notional 字段（= 市值），
        #    直接取它，绝不手工用 positionAmt×价格换算。notional 缺失时兜底用
        #    positionAmt × markPrice。
        pos = self.broker.client.get_position(symbol, direction)
        amt = 0.0
        pos_amt = 0.0
        if pos:
            pos_amt = abs(float(pos.get("positionAmt", 0) or 0))
            notional = float(pos.get("notional", 0) or 0)
            # 关键：notional 是「有符号市值」——做多正、做空负。
            # 之前写 `notional > 0` 导致做空持仓（负 notional）被当成「无持仓」，
            # 走 else 用 positionAmt×markPrice 兜底（此处 markPrice 可能缺失=0），
            # 进而 amt=0 → 误判平仓/不挂止损止盈 → 做空完全裸奔（IDOL/VELVET 实锤）。
            if notional != 0:
                amt = abs(notional)
            else:
                amt = pos_amt * float(pos.get("markPrice", 0) or 0)

        # 2. 若持仓归零 → 全部清理
        if amt == 0:
            LifecycleLog.log(symbol, direction, trade.trade_id, "CLOSED", "reconcile_flat",
                             preconditions="对账发现持仓 notional=0（交易所已无持仓），撤销止损/止盈并平账",
                             params={"filled_qty": trade.filled_qty,
                                     "second_filled_qty": trade.second_filled_qty})
            # 【必须先于撤单】止损识别权威判据：持仓归零时，先查止损单是否 TRIGGERED，
            # 再撤单。否则撤单后 stop_order_ids 被清空，无法据此判断「止损 vs 止盈」，
            # 只能退回 realizedPnl（可能延迟/缺失→漏判止损→漏触发「4 止损簇熔断」）。
            if not trade.stop_triggered:
                for sid in list(trade.stop_order_ids):
                    try:
                        ar = self.broker.query_algo_order(symbol, sid)
                        if ar and "__order_gone__" not in ar \
                                and (ar.get("algoStatus") or "") == "TRIGGERED":
                            trade.stop_triggered = True
                            break
                    except Exception:
                        pass
            for sid in trade.stop_order_ids:
                self.broker.cancel_algo_order(symbol, sid)
            trade.stop_order_ids = []
            trade.stop_order_id = None
            if trade.tp_order_id is not None:
                self.broker.cancel_order(symbol, trade.tp_order_id)
            for leg in trade.second_legs:
                if leg.tp_order_id is not None:
                    self.broker.cancel_order(symbol, leg.tp_order_id)
            # 撤开仓限价单（第一批/第二批若还在挂，说明未成交；持仓归零时应一并撤掉，
            # 否则成孤儿单残留）。APT/SAHARA 实锤：做空第一批止盈 @ seg_low 成交 → 持仓归零，
            # 但第二批开仓限价单 @ low1 一直没成交、没被撤，残留到人工撤单。
            for oid in (trade.entry_order_id, trade.entry2_order_id):
                if oid is None:
                    continue
                try:
                    self.broker.cancel_order(symbol, oid)
                except Exception:
                    pass
            for leg in trade.second_legs:
                if leg.entry_order_id is not None:
                    try:
                        self.broker.cancel_order(symbol, leg.entry_order_id)
                    except Exception:
                        pass
            # 平仓：用 userTrades 的 realizedPnl 算精确盈亏
            pnl = self._compute_realized_pnl(trade)
            # 【止损识别权威判据】优先用 stop_triggered（止损单 algoStatus=TRIGGERED 已在撤单前观察到），
            # 其次退回 realizedPnl<0。仅靠 pnl 会因 userTrades 延迟/缺失而漏判止损，
            # 从而漏触发「4 止损簇熔断」——故用 stop_triggered 兜底，确保止损必然被计数。
            is_stop = trade.stop_triggered or (pnl is not None and pnl < 0)
            trade.state = "CLOSED"
            trade.close_time = time.time()
            trade.close_reason = "止损" if is_stop else "止盈"
            if is_stop:
                # 该 trade 因止损平仓：累计同 bar 止损次数，作为「止损簇→全局熔断」的触发源
                self._on_stop_close(trade)
            self.state.remove(symbol, direction)
            TradeLog.log("CLOSE", symbol, trade.trade_id, direction, reason="flat", pnl=pnl)
            LifecycleLog.log(symbol, direction, trade.trade_id, "CLOSED", "done",
                             preconditions="平账完成",
                             params={"pnl": pnl, "close_reason": trade.close_reason})
            if self.notifier:
                self.notifier.notify_close(symbol, direction, trade.close_reason, pnl)
            return

        # 3. 查两批止盈单成交，反推各批剩余（USDT 名义额口径）
        #   止盈单还能查到 -> 剩余 = tp_qty - executedQty×成交均价
        #   止盈单已消失(gone)/已过期(EXPIRED)/已撤(CANCELED) -> 清空 order_id，触发第 7 步重挂，
        #   否则止盈单被 STP 过期后（如 BLUR 做空 reduceOnly 超量），程序会永久忽略、不重挂、裸奔。
        first_remain = 0.0
        second_remain = 0.0
        if trade.tp_order_id is not None:
            r = self.broker.query_order(symbol, trade.tp_order_id)
            if r and "__order_gone__" in r:
                trade.tp_order_id = None  # gone：触发重挂
            elif r:
                st = r.get("status", "")
                if st in ("EXPIRED", "CANCELED", "REJECTED", "EXPIRED_IN_MATCH"):
                    # 止盈单已死（STP 过期/被撤/被拒）→ 清空 id 触发重挂
                    trade.tp_order_id = None
                    LifecycleLog.log(symbol, direction, trade.trade_id, "TP_RECOVER", "expired",
                                     preconditions="第一批止盈单已 %s，清空 tp_order_id 触发重挂" % st,
                                     params={"status": st, "old_tp_order_id": r.get("orderId")})
                else:
                    exec_qty = float(r.get("executedQty", 0) or 0)
                    # 用「币数量」反推第一批剩余，而非「名义额减法」。
                    # 原 tp_qty 是目标名义额，TP 成交名义额 = exec_qty×成交价，两者因
                    # 挂单价(seg_low/seg_high)≠开仓价而有固定差额，导致 remain 残留假值
                    # （SWARMS 实锤：第二批 remain 残留 0.442U ≈ 61.6 币，对账差异刷屏）。
                    # 币数域无此问题：剩余币数 = 该批实际成交币数 - 止盈已平仓币数。
                    # 边界保护：若 first_filled_coins>0（币数已追踪），才做币数减法；
                    # 否则（冷启动兜底挂 TP 时币数可能缺失）退回第 4 步 filled_qty 兜底，避免误归零。
                    if trade.first_filled_coins > 0:
                        e1 = trade.entry_price or trade.low1 or 1.0
                        remain_coins = max(0.0, trade.first_filled_coins - exec_qty)
                        first_remain = remain_coins * e1
        # 第二批：三笔子批次各自反推剩余（各自查各自止盈单），再聚合为 second_remain。
        for leg in trade.second_legs:
            if leg.tp_order_id is None:
                continue
            r = self.broker.query_order(symbol, leg.tp_order_id)
            if r and "__order_gone__" in r:
                leg.tp_order_id = None  # gone：触发第 7 步重挂
            elif r:
                st = r.get("status", "")
                if st in ("EXPIRED", "CANCELED", "REJECTED", "EXPIRED_IN_MATCH"):
                    leg.tp_order_id = None
                    LifecycleLog.log(symbol, direction, trade.trade_id, "TP2_RECOVER", "expired",
                                     preconditions="第二批子批次止盈单已 %s，清空 tp_order_id 触发重挂" % st,
                                     params={"status": st, "old_tp_order_id": r.get("orderId")})
                else:
                    exec_qty = float(r.get("executedQty", 0) or 0)
                    # 币数域：本子批次剩余币数 = 本子批次成交币数 - 已止盈币数
                    if leg.filled_coins > 0:
                        remain_coins = max(0.0, leg.filled_coins - exec_qty)
                        leg_remain = remain_coins * (leg.price or trade.low1 or trade.entry_price or 1.0)
                    else:
                        leg_remain = max(0.0, leg.filled_qty - exec_qty * (leg.price or 1.0))
                    second_remain += leg_remain

        # 4. 止盈单尚未挂时（首次），剩余 = 开仓成交
        if trade.tp_order_id is None:
            first_remain = trade.filled_qty
        # 第二批剩余：若三笔都还没挂止盈，剩余 = 三笔成交之和
        if not any(l.tp_order_id is not None for l in trade.second_legs):
            second_remain = trade.second_filled_qty

        # 5. 对账：用「币数量」而非「USDT 名义额」。
        #    USDT 名义额 amt（=市值 notional）随 markPrice 波动，跟 remain_sum（目标名义额）
        #    本就差「浮盈亏」，两者比较必然每 15 秒刷一次「对账差异」，纯噪音（ARIA 实锤）。
        #    remain_qty 必须在「币数域」直接累加，不能用「名义额 ÷ 统一分母」反解——
        #    三笔子批各自开仓价(leg.price)不同，用统一 low1 反解会系统性错算（UMA/FET/XPL 对账差异实锤）。
        remain_qty = 0.0
        e1 = trade.entry_price or 1.0
        remain_qty += first_remain / e1  # 第一批：名义额 / entry_price 换回币数
        for leg in trade.second_legs:
            # 已成交部分贡献剩余币数：leg.filled_coins 减去止盈已平仓币数
            tp_exec = 0.0
            if leg.tp_order_id is not None:
                _r = self.broker.query_order(symbol, leg.tp_order_id)
                if _r and "__order_gone__" not in _r:
                    tp_exec = float(_r.get("executedQty", 0) or 0)
            if leg.filled_coins > 0:
                remain_qty += max(0.0, leg.filled_coins - tp_exec)
            elif leg.filled_qty > 0:
                remain_qty += max(0.0, (leg.filled_qty - tp_exec * leg.price) / (leg.price or 1.0))
        # 容差：交易所 pos_amt 因 stepSize 对齐、以及程序侧用 entry/leg.price 换算（非实际 avgPrice），
        # 会有恒定的几币~几十币偏差。用相对比例 1% + 一个绝对下限，避免误报正常对齐误差。
        tol = max(1.0, pos_amt * 0.01)
        if pos_amt > 0 and abs(remain_qty - pos_amt) > tol:
            self.logger.warning("  对账差异(币数量) %s: 程序剩余 %.2f 币 vs 持仓 %.2f 币"
                                % (symbol, remain_qty, pos_amt))
            # 以交易所 pos_amt 为真理，按比例回写剩余（币数量域 → 名义额）
            scale = pos_amt / remain_qty if remain_qty > 0 else 0.0
            first_remain *= scale
            second_remain *= scale

        # 回写持久字段（USDT 名义额，无需 stepSize 对齐——stepSize 是币数量的整，
        # USDT 名义额保持浮点精度；下单边界 notional_to_qty 时才对齐）。
        trade.first_remain = float(first_remain)
        trade.second_remain = float(second_remain)

        # 6. 维护合并止损单（名义额 = 持仓 notional，价 = current_stop）。
        #    持仓量超该币 MARKET_LOT_SIZE.maxQty 时，单笔止损单挂不上 → 拆成多笔。
        # 6.0 止损价失效检查（BEAMX 实锤）：止损单触发平仓后，若仍有残仓（pos_amt>0），
        #    但 current_stop 已被现价越过（做空 stop<=mark 或 做多 stop>=mark），说明「止损逻辑
        #    已触发过，残仓是止损没覆盖到的部分」。此时重挂一个已失效的止损单会被币安
        #    -2021 "Order would immediately trigger" 拒绝（BEAMX 2340 币裸奔实锤），
        #    正确做法是立即市价平掉残仓（止损方向已错，不该继续持有），而非重挂止损单。
        mark_now = self.broker.client.get_mark_price(symbol) or trade.entry_price
        stop_expired = False
        if trade.current_stop is not None and pos_amt > 0 and mark_now > 0:
            if direction == "LONG" and mark_now <= trade.current_stop:
                # 做多止损价 = 止损价下方触发（跌破），现价已 <= 止损价 → 止损应已触发
                stop_expired = True
            elif direction == "SHORT" and mark_now >= trade.current_stop:
                # 做空止损价 = 止损价上方触发（涨破），现价已 >= 止损价 → 止损应已触发
                stop_expired = True
        if stop_expired:
            # 残仓止损已失效：先撤掉仍存活的所有旧单（止损/止盈），再市价平掉残仓，
            # 避免旧止损单被 -2021 拒绝重挂失败、或旧止盈单残留成孤儿单。
            for sid in list(trade.stop_order_ids):
                self.broker.cancel_algo_order(symbol, sid)
            trade.stop_order_ids = []
            trade.stop_order_id = None
            if trade.tp_order_id is not None:
                self.broker.cancel_order(symbol, trade.tp_order_id)
                trade.tp_order_id = None
            for leg in trade.second_legs:
                if leg.tp_order_id is not None:
                    self.broker.cancel_order(symbol, leg.tp_order_id)
                    leg.tp_order_id = None
            # 立即市价平掉残仓，避免裸奔
            r = self.broker.place_market_order(symbol, exit_side, pos_amt, pos_side)
            if r and "orderId" in r:
                TradeLog.log("CLOSE", symbol, trade.trade_id, direction,
                             reason="residual_after_stop")
                LifecycleLog.log(symbol, direction, trade.trade_id, "CLOSED", "residual_after_stop",
                                 preconditions="止损价已被现价越过，残仓立即市价平仓（避免裸奔/重挂无效止损 -2021）",
                                 params={"current_stop": trade.current_stop, "mark": mark_now,
                                         "pos_amt": pos_amt, "direction": direction},
                                 note="BEAMX 实锤：止损触发后残仓 2340 币，重挂止损被 -2021 拒绝 → 改市价平残仓")
            return  # 残仓已市价平掉，本周期不再挂止损/止盈，等下周期对账确认

        self._maintain_stop_orders(trade, amt, pos_amt)

        # 7. 维护两个止盈单。
        #    止盈单平的是「实际持仓币数」，必须锚定各批实际成交币数（first_filled_coins /
        #    second_filled_coins），不能用「名义额 ÷ 止盈价」换算——后者因止盈价≠开仓成交价
        #    而虚高（做空，seg_low<开仓价→币数偏多→reduceOnly 超量→STP 过期）或虚低（做多）。
        #    （BLUR 实盘做空：止盈 16796 币 > 持仓 16619 币，第一批止盈单被 EXPIRED。）
        # 第一步：第一批止盈数量 = 第一批实际成交币数，缺失时兜底按名义额/开仓价换算。
        tp_coins = self.broker.round_qty(symbol, trade.first_filled_coins or 0.0)
        if tp_coins <= 0 and first_remain > 0:
            tp_coins = self.broker.round_qty(symbol, self.risk.notional_to_qty(symbol, first_remain, trade.entry_price))
        # 第一批止盈单（开启 move_r 平移：做多 seg_high−move_r*span、做空 seg_low+move_r*span）
        if trade.tp_order_id is None and tp_coins > 0:
            move_r = getattr(self.strategy, "move_r", 0.05)
            span = abs(trade.seg_high - trade.seg_low) or trade.atr or 1.0
            if direction == "LONG":
                tp_target = trade.seg_high - move_r * span
            else:
                tp_target = trade.seg_low + move_r * span
            tp = self.broker.round_price(symbol, tp_target,
                                         "UP" if direction == "LONG" else "DOWN")
            r = self.broker.place_limit_order(symbol, exit_side, tp_coins, tp, pos_side)
            if r and "orderId" in r:
                trade.tp_order_id = r["orderId"]
                trade.tp_qty = first_remain
                LifecycleLog.log(symbol, direction, trade.trade_id, "TP_PLACED", "place_order",
                                 preconditions="第一批止盈单挂出（锚定实际成交币数 first_filled_coins）",
                                 params={"tp_price": tp, "first_remain": first_remain,
                                         "tp_coins": tp_coins,
                                         "first_filled_coins": trade.first_filled_coins},
                                 order={"orderId": r["orderId"], "side": exit_side, "qty": tp_coins, "price": tp})
            else:
                LifecycleLog.log(symbol, direction, trade.trade_id, "TP_PLACED", "place_failed",
                                 preconditions="第一批止盈单下单失败",
                                 params={"tp_price": tp, "first_remain": first_remain, "tp_coins": tp_coins}, order=r)
        # 第二批止盈单：三笔子批次各自挂一个止盈，各自锚定各自的成交币数 + 各自的止盈价。
        # 【H2 高危】绝不能用聚合的 second_filled_coins 给三笔各挂一遍，否则三笔止盈总量
        # = 3×持仓 → reduceOnly 超量 → STP 过期（此项目 BLUR 实盘踩过同源坑）。
        for leg in trade.second_legs:
            if leg.tp_order_id is not None or leg.reduced:
                continue
            # 本子批次止盈数量 = 本子批次实际成交币数；缺失时兜底按 notional/开仓价换算
            leg_tp_coins = self.broker.round_qty(symbol, leg.filled_coins or 0.0)
            if leg_tp_coins <= 0 and leg.filled_qty > 0:
                leg_tp_coins = self.broker.round_qty(
                    symbol, self.risk.notional_to_qty(symbol, leg.filled_qty, leg.price))
            if leg_tp_coins <= 0:
                continue
            tp_price = leg.tp_price
            r = self.broker.place_limit_order(symbol, exit_side, leg_tp_coins, tp_price, pos_side)
            if r and "orderId" in r:
                leg.tp_order_id = r["orderId"]
                TradeLog.log("SET_TP", symbol, trade.trade_id, direction,
                             tp=tp_price, qty=leg_tp_coins, reason="second_leg",
                             orderId=r["orderId"])
                LifecycleLog.log(symbol, direction, trade.trade_id, "TP2_PLACED", "place_order",
                                 preconditions="第二批子批次止盈单挂出（各自锚定各自成交币数+止盈价）",
                                 params={"r_off": leg.r, "tp_r": leg.tp_r, "tp_price": tp_price,
                                         "leg_tp_coins": leg_tp_coins,
                                         "leg_filled_coins": leg.filled_coins},
                                 order={"orderId": r["orderId"], "side": exit_side,
                                        "qty": leg_tp_coins, "price": tp_price})
            else:
                LifecycleLog.log(symbol, direction, trade.trade_id, "TP2_PLACED", "place_failed",
                                 preconditions="第二批子批次止盈单下单失败",
                                 params={"tp_price": tp_price, "leg_tp_coins": leg_tp_coins}, order=r)

    # ── 维护合并止损单（USDT 名义额口径，超出单笔 MARKET_LOT_SIZE 上限则拆分）──
    def _maintain_stop_orders(self, trade: Trade, amt_usdt: float, pos_amt: float = 0.0):
        symbol = trade.symbol
        direction = trade.direction
        pos_side = self.risk.position_side(direction)
        exit_side = self.risk.side_for_exit(direction)

        stop_price = self._get_current_stop(trade)
        stop_price = self.broker.round_price(symbol, stop_price,
                                             "DOWN" if direction == "LONG" else "UP")
        # 单笔止损单数量上限（STOP_MARKET 触发后走市价，受 MARKET_LOT_SIZE 约束，币数量域）。
        # None 或 <=0 表示无限制（老旧 exchangeInfo 缺失时兜底不拆分）。
        max_qty = self.broker.get_max_market_qty(symbol)

        # 当前标记价，用于 USDT ↔ 币数量 换算（仅作兜底，正常路径不依赖它）
        mark = self.broker.client.get_mark_price(symbol) or stop_price or trade.entry_price
        # 【根治残仓】止损单下单数量必须锚定交易所权威持仓币数 pos_amt，
        # 而不是「USDT 名义额 ÷ mark 价」换算（notional_to_qty 向下取整到 stepSize，
        # 与真实成交币数差 1 币 → 止损触发平仓留 1 币残仓，2026-12-01 ADA/YB/1000PEPE 实锤）。
        # pos_amt 是本次 _reconcile 从 position.positionAmt 取到的精确持仓币数，
        # 止损挂它就等于「挂满整个持仓」，触发时一次性平干净、不留残仓。
        if pos_amt > 0:
            total_qty = pos_amt
        else:
            total_qty = self.risk.notional_to_qty(symbol, amt_usdt, mark)

        # 目标拆分（币数量域，每笔 ≤ max_qty 且对齐 stepSize）
        target_splits = self._split_stop_qty(symbol, total_qty, max_qty)

        # 已挂止损单是否仍全部存活（用 query_algo_order 逐笔验证，而非盲目信任本地）
        alive_ids = []
        for sid in trade.stop_order_ids:
            ar = self.broker.query_algo_order(symbol, sid)
            if not ar or "__order_gone__" in ar:
                # 订单已消失（可能已止损触发平仓后消失），无法再据 algoStatus 判断，
                # 交由 _reconcile 用 stop_triggered 或 pnl 兜底判定。
                continue
            algo_status = ar.get("algoStatus") or "WORKING"
            if algo_status == "TRIGGERED":
                # 【止损识别权威落点】观察到止损单已触发 → 记持久标志，供 _reconcile 判断止损，
                # 不依赖 realizedPnl（后者可能延迟/缺失导致漏判，进而漏触发「4 止损簇熔断」）。
                trade.stop_triggered = True
            if algo_status not in ("CANCELED", "EXPIRED", "TRIGGERED"):
                alive_ids.append(sid)

        # 去重依据：优先用币安精确的持仓币数量 pos_amt（不随 markPrice 波动）；
        # 兜底用换算的总币数量 total_qty。用「币数量」而非「USDT 名义额」——
        # USDT 会随 markPrice 微动，导致每 15 秒误判「数量变了」而撤旧挂新。
        ref_qty = pos_amt if pos_amt > 0 else total_qty

        # 判断是否需要重挂：止损价变了，或已挂的止损币数量 != 目标
        price_unchanged = (trade.stop_placed_price is not None
                           and abs(trade.stop_placed_price - stop_price) < 1e-9)
        qty_unchanged = (len(alive_ids) == len(target_splits)
                         and abs(trade.stop_placed_qty - ref_qty) < 1e-6)
        if price_unchanged and qty_unchanged and trade.stop_order_ids:
            LifecycleLog.log(symbol, direction, trade.trade_id, "STOP_MAINTAIN", "unchanged",
                             preconditions="止损价未变 + 持仓币数量未变，去重不重挂",
                             params={"stop_price": stop_price, "ref_qty": ref_qty,
                                     "alive_ids": alive_ids, "target_splits": target_splits})
            return  # 无需重挂

        # 撤掉所有仍存活的旧止损单
        for sid in alive_ids:
            self.broker.cancel_algo_order(symbol, sid)
        trade.stop_order_ids = []
        trade.stop_order_id = None

        # 重挂：拆分为多笔（每笔币数量对齐 stepSize，不超 max_qty）
        new_ids = []
        ok_all = True
        for qty in target_splits:
            r = self.broker.place_stop_market(symbol, exit_side, qty, stop_price, pos_side)
            if r and "orderId" in r:
                new_ids.append(r["orderId"])
            else:
                ok_all = False
        trade.stop_order_ids = new_ids
        trade.stop_order_id = new_ids[0] if new_ids else None
        trade.current_stop = stop_price
        trade.stop_placed_price = stop_price
        trade.stop_placed_qty = ref_qty  # 记录止损币数量（用于去重，币数量域）
        if new_ids:
            TradeLog.log("SET_STOP", symbol, trade.trade_id, direction,
                         stop=stop_price, qty=amt_usdt)
            LifecycleLog.log(symbol, direction, trade.trade_id, "STOP_PLACED", "place_order",
                             preconditions="挂/重挂合并止损单（价格变化或持仓币数量变化）",
                             params={"stop_price": stop_price, "amt_usdt": amt_usdt,
                                     "total_qty": total_qty, "ref_qty": ref_qty,
                                     "splits": target_splits, "max_qty": max_qty,
                                     "canceled_old": alive_ids},
                             order={"orderIds": new_ids})
        if not ok_all or not new_ids:
            self.logger.warning("  ⚠️ 止损挂不全 %s %s 目标持仓=%.2fU 实际挂单=%s 笔"
                                % (symbol, direction, amt_usdt, len(new_ids)))
            LifecycleLog.log(symbol, direction, trade.trade_id, "STOP_PLACED", "place_incomplete",
                             preconditions="止损拆分后部分挂单失败",
                             params={"target_splits": target_splits, "placed": new_ids,
                                     "ok_all": ok_all, "amt_usdt": amt_usdt})

    def _split_stop_qty(self, symbol, total_qty: float, max_qty) -> list:
        """把总币数量 total_qty 拆成 ≤ max_qty 的若干笔，拆分后总和精确等于 total_qty（零误差）。

        None/inf 的 max_qty 或 total_qty<=max_qty 时不拆分。

        【根治残仓】零误差拆分：以 stepSize 为原子单位做整数分配，最后一笔承接全部剩余，
        保证 sum(parts) == total_qty，止损触发时一次性平完、不留残仓（旧版逐笔 round_qty
        向下取整会累积丢币、总和小数 → 平仓残渣）。
        """
        step = self.broker.get_symbol_info(symbol).get("step_size")
        total_qty = self.broker.round_qty(symbol, total_qty)
        if not max_qty or max_qty <= 0 or total_qty <= max_qty:
            return [total_qty]
        if step is None or step <= 0:
            return [total_qty]
        # 全部转成 stepSize 的整数倍数（Decimal 精确，避免 float 累积误差）
        step_d = Decimal(str(step))
        total_units = int((Decimal(str(total_qty)) / step_d).to_integral_value(rounding=ROUND_DOWN))
        if total_units <= 0:
            return [total_qty]
        # 单笔最大 step 数 = floor(max_qty / step)
        max_units = int((Decimal(str(max_qty)) / step_d).to_integral_value(rounding=ROUND_DOWN))
        if max_units <= 0:
            max_units = total_units  # 兜底：max_qty 小于一个 step 时，单笔至少能放全部
        parts = []
        remaining = total_units
        while remaining > 0:
            units = min(max_units, remaining)
            if units <= 0:
                break
            parts.append(float(units) * float(step_d))
            remaining -= units
        # 确保总和精确等于 total_qty（整数分配后必等，这里是兜底断言）
        if not parts:
            return [total_qty]
        return parts

    def _cancel_all_orders(self, trade: Trade):
        """撤销该 trade 的所有挂单（止损 algo 单 + 止盈限价单 + 开仓单），避免孤儿单。

        用于 ghost 仓位清理（零成交且无持仓）。失败静默（下一轮重试/对账兜底）。
        """
        symbol = trade.symbol
        for sid in list(trade.stop_order_ids):
            try:
                self.broker.cancel_algo_order(symbol, sid)
            except Exception:
                pass
        trade.stop_order_ids = []
        trade.stop_order_id = None
        # 第一批止盈单 + 第一批开仓单
        for oid in (trade.tp_order_id, trade.entry_order_id):
            if oid is not None:
                try:
                    self.broker.cancel_order(symbol, oid)
                except Exception:
                    pass
        # 三笔子批次的开仓单 + 各自止盈单
        for leg in trade.second_legs:
            for oid in (leg.entry_order_id, leg.tp_order_id):
                if oid is not None:
                    try:
                        self.broker.cancel_order(symbol, oid)
                    except Exception:
                        pass

    # ── 执行策略动作（ADD/REDUCE/SET_STOP/CLOSE）──
    # —— 止损簇熔断（同 bar 不分方向 ≥N 个止损 → 全局全平 + 4 小时全停）——
    def _is_globally_fused(self) -> bool:
        """全局熔断是否仍生效（到期自动解除）。"""
        until = self.state.global_fuse_until
        if until is None:
            return False
        if time.time() >= until:
            self.state.global_fuse_until = None
            return False
        return True

    def _count_bar_open(self, bar_time):
        """开仓成功后计数：该根 bar 已开仓的合约数（不分方向）。"""
        if bar_time is None:
            return
        self.state.bar_trade_count[bar_time] = self.state.bar_trade_count.get(bar_time, 0) + 1
        # 每次开仓顺带清理过期的 bar 计数，防止长时间运行内存无限增长
        self.state.prune_bar_counts(bar_time)

    def _on_stop_close(self, trade: Trade):
        """一个 trade 因止损平仓后调用：累计该 bar 的止损次数，达到阈值触发全局熔断。

        触发条件（两个都满足）：
          1. 该 trade 所属 bar 的开仓合约数 > stop_cluster_count（默认 5）；
          2. 该 bar 内累计 >= stop_cluster_stops（默认 4）个 trade 因止损平仓。
        触发动作：全局所有 active 仓位市价全平 + 撤所有挂单，并设 global_fuse_until = now + N 秒。
        """
        bar_time = getattr(trade, "bar_time", None)
        if bar_time is None:
            return
        if self.state.bar_trade_count.get(bar_time, 0) <= self.stop_cluster_count:
            return
        cnt = self.state.bar_stop_count.get(bar_time, 0) + 1
        self.state.bar_stop_count[bar_time] = cnt
        self.logger.info("  [止损簇] bar=%d 已累计 %d 个止损（阈值 %d，合约数 %d）"
                         % (bar_time, cnt, self.stop_cluster_stops,
                            self.state.bar_trade_count.get(bar_time, 0)))
        if cnt < self.stop_cluster_stops:
            return
        self._fuse_global(bar_time)

    def _fuse_global(self, bar_time):
        """全局熔断处置：所有币种、所有方向的 active 仓位市价全平 + 撤所有挂单，
        并设 global_fuse_until = now + global_fuse_sec 秒。"""
        fuse_until = time.time() + self.global_fuse_sec
        self.state.global_fuse_until = fuse_until
        self.logger.info("  [全局熔断] bar=%d 触发 %d 止损簇，全局全平 + 停开 %.0f 小时（到 %s）"
                         % (bar_time, self.stop_cluster_stops,
                            self.global_fuse_sec / 3600.0,
                            time.strftime("%H:%M:%S", time.localtime(fuse_until))))
        for (sym, d), t in list(self.state.trades.items()):
            ppos = self.risk.position_side(d)
            exit_side = self.risk.side_for_exit(d)
            # 判断「已成交」用交易所真实持仓 positionAmt，而非本地 filled_qty
            # （filled_qty 靠 _poll_fills 异步更新，熔断触发当下可能仍为 0，但订单已成交）。
            try:
                pos = self.broker.client.get_position(sym, d) if self.broker.client else None
                pos_amt = float(pos.get("positionAmt", 0.0)) if pos else 0.0
            except Exception:
                pos_amt = 0.0
            if abs(pos_amt) > 0:
                total = abs(pos_amt)
                r = self.broker.place_market_order(sym, exit_side, total, ppos)
                if r:
                    for sid in list(t.stop_order_ids):
                        try:
                            self.broker.cancel_algo_order(sym, sid)
                        except Exception:
                            pass
                    t.stop_order_ids = []
                    t.stop_order_id = None
                    if t.tp_order_id is not None:
                        self.broker.cancel_order(sym, t.tp_order_id)
                    for leg in t.second_legs:
                        if leg.tp_order_id is not None:
                            self.broker.cancel_order(sym, leg.tp_order_id)
                t.state = "CLOSED"
                t.close_time = time.time()
                t.close_reason = "fuse_global"
                self.state.remove(sym, d)
                TradeLog.log("CLOSE", sym, t.trade_id, d, reason="fuse_global")
            else:
                self._cancel_all_orders(t)
                t.state = "CLOSED"
                t.close_time = time.time()
                t.close_reason = "fuse_global_cancel"
                self.state.remove(sym, d)
                TradeLog.log("CLOSE", sym, t.trade_id, d, reason="fuse_global_cancel")

    def _execute_action(self, trade: Trade, act):
        symbol, direction = trade.symbol, trade.direction
        pos_side = self.risk.position_side(direction)
        exit_side = self.risk.side_for_exit(direction)

        if act.type == "ADD":
            self._open_second(trade)
        elif act.type == "CANCEL_SECOND":
            # 第二批三笔挂单未成交但信号已收复 entry → 同时撤掉三笔未成交的开仓单。
            # 【H4】三笔必须一起撤，不能只撤其中一笔；撤完复位 second_added / low2 追踪。
            for leg in trade.second_legs:
                if leg.entry_order_id is not None and leg.filled_qty <= 0:
                    self.broker.cancel_order(symbol, leg.entry_order_id)
                    TradeLog.log("CANCEL", symbol, trade.trade_id, direction,
                                 reason="second_recovered_unfilled")
                    leg.entry_order_id = None
                    leg.reduced = True
            trade.entry2_order_id = None
            trade.second_added = False
            trade.low2_waiting = False
            trade.low2_running = None
            LifecycleLog.log(symbol, direction, trade.trade_id, "SECOND_ORDER", "cancel_recovered",
                             preconditions="第二批三笔挂单未成交且已收复 entry，同时撤单",
                             params={"second_filled_qty": trade.second_filled_qty})
        elif act.type == "REDUCE":
            # 收复（价格回到 raw_entry）：三笔第二批的止盈（止盈价 ≤ entry）已各自成交离场，
            # 未成交的三笔开仓单必须在此一并撤掉。这里负责两件事：
            #   1) 撤掉「尚未成交」的第二批子批次开仓单（已成交的靠各自止盈单离场）；
            #   2) 把第一批底仓止损上移。
            # 【APE 实锤】若漏撤未成交子批单：部分子批成交（second_filled_qty>0）走 REDUCE 而非
            #   CANCEL_SECOND，未成交的 C 笔开仓单 @ raw_entry−0.3×span 会与收复后止损价
            #   （reduce_stop_r=0.3 → raw_entry−0.3×span）完全重合，造成「市价止损与子批开仓单
            #   同价」的孤儿单悬空。故 REDUCE 也必须撤未成交子批单，与 CANCEL_SECOND 语义对齐。
            # 注意：on_bar_position 产生 REDUCE action 时已经用 second_reduced 去重
            # （只在 not second_reduced 时触发一次），所以这里收到的 REDUCE 必然是第一次，
            # 不能再被 `if not second_reduced` 短路——否则止损上移永远不执行。
            second_reduced_before = trade.second_reduced
            trade.second_reduced = True
            # 撤掉未成交的第二批子批次开仓单（已成交的靠止盈单离场，不撤）
            for leg in trade.second_legs:
                if leg.entry_order_id is not None and leg.filled_qty <= 0:
                    self.broker.cancel_order(symbol, leg.entry_order_id)
                    TradeLog.log("CANCEL", symbol, trade.trade_id, direction,
                                 reason="second_recovered_unfilled")
                    leg.entry_order_id = None
                    leg.reduced = True
            if trade.entry2_order_id is not None:
                trade.entry2_order_id = None
            # 收复减仓后止损：R 基线 entry ∓ reduce_stop_r*span（R=-0.3），不再是 low1∓0.5ATR。
            # 止损基数用「原始 entry」，保持绝对价位不随 move_r 平移。
            # 【H3】虽三笔独立，但「已收复」仍是全局一次性事件；second_reduced 作为
            # 全局标志保留，防止 REDUCE 止损上移被重复触发（重复也会被「只优不劣」挡住，无害）。
            reduce_stop_r = getattr(self.strategy, "reduce_stop_r", 0.3)
            span = abs(trade.seg_high - trade.seg_low) or trade.atr or 1.0
            stop_base = trade.raw_entry if trade.raw_entry is not None else trade.entry_price
            if direction == "LONG":
                new_stop = stop_base - reduce_stop_r * span
            else:
                new_stop = stop_base + reduce_stop_r * span
            # 止损「只优不劣」：做多只上移、做空只下移，绝不因后续动作回退。
            old = trade.current_stop
            new_stop = self.broker.round_price(symbol, new_stop, "DOWN" if direction == "LONG" else "UP")
            if old is not None and direction == "LONG" and new_stop < old:
                new_stop = old
            if old is not None and direction == "SHORT" and new_stop > old:
                new_stop = old
            trade.current_stop = new_stop
            TradeLog.log("SET_STOP", symbol, trade.trade_id, direction,
                         stop=trade.current_stop, reason="recover")
            LifecycleLog.log(symbol, direction, trade.trade_id, "REDUCED", "enter",
                             preconditions="已收复原始 entry，撤未成交子批单 + 第一批底仓止损上移",
                             params={"low1": trade.low1, "atr": trade.atr,
                                     "new_stop": trade.current_stop,
                                     "old_stop": trade.stop_placed_price,
                                     "second_reduced_before": second_reduced_before},
                             note="REDUCE 同时撤未成交子批单 + 上移第一批止损，避免未成交单与止损价重合（APE 实锤）")
        elif act.type == "SET_STOP":
            # 第二个拐头 → 止损上移 low2
            old_stop = trade.current_stop
            candidate = self.broker.round_price(
                symbol, act.stop_price, "DOWN" if direction == "LONG" else "UP")
            # 止损「只优不劣」：做多只上移、做空只下移，绝不被 low2 回退覆盖。
            if direction == "LONG" and old_stop is not None and candidate < old_stop:
                candidate = old_stop
            if direction == "SHORT" and old_stop is not None and candidate > old_stop:
                candidate = old_stop
            trade.current_stop = candidate
            TradeLog.log("SET_STOP", symbol, trade.trade_id, direction,
                         stop=trade.current_stop, reason="low2")
            LifecycleLog.log(symbol, direction, trade.trade_id, "LOW2_SET", "enter",
                             preconditions="出现第二个拐头，结算出 low2，止损上移到 low2",
                             params={"low2": trade.current_stop, "old_stop": old_stop,
                                     "low1": trade.low1},
                             note="止损从初始/previous 上移到 low2（运行最低点）")
        elif act.type == "CLOSE":
            # 用 positionAmt（币数量）作为平仓数量，避免 filled_qty 过时。
            # 这是「下单边界」，市价单要币数量。
            pos = self.broker.client.get_position(symbol, direction)
            total = abs(float(pos.get("positionAmt", 0))) if pos else 0.0
            # 先撤未成交的开仓限价单（第一批/第二批若还在等成交，摸段高意味着「吃段高/收复」
            # 的入场时机已错过，不该继续挂着占名额/占资金）。
            # （实盘：第一批挂 @ entry 冲上段高未回踩时，CLOSE 会走到 total=0 的兜底，
            #   旧代码 place 一个 0 量市价单但从不撤 entry 限价单 → 孤儿单残留。）
            entry_oids = [trade.entry_order_id, trade.entry2_order_id]
            entry_oids += [leg.entry_order_id for leg in trade.second_legs]
            for oid in entry_oids:
                if oid is None:
                    continue
                rr = self.broker.query_order(symbol, oid)
                if rr and "__order_gone__" not in rr:
                    st = rr.get("status", "")
                    if st in ("NEW", "PARTIALLY_FILLED"):
                        self.broker.cancel_order(symbol, oid)
            if total <= 0:
                # 本来就没有持仓（第一批/第二批都未成交就摸段高）→ 不 place 0 量市价单，
                # 直接撤掉所有挂单 + 标记 CLOSED + remove，避免孤儿单残留。
                self._cancel_all_orders(trade)
                trade.state = "CLOSED"
                trade.close_time = time.time()
                trade.close_reason = "tp_no_fill"
                self.state.remove(symbol, direction)
                TradeLog.log("CLOSE", symbol, trade.trade_id, direction, reason="tp_no_fill")
                LifecycleLog.log(symbol, direction, trade.trade_id, "CLOSED", "enter",
                                 preconditions="摸段高/段低但无持仓（未成交即止盈），撤所有挂单并清理",
                                 params={"close_reason": "tp_no_fill",
                                         "filled_qty": trade.filled_qty,
                                         "second_filled_qty": trade.second_filled_qty})
                return
            r = self.broker.place_market_order(symbol, exit_side, total, pos_side)
            if r:
                # 平仓后必须撤掉该 trade 的止损单 + 止盈单，否则成孤儿单
                for sid in trade.stop_order_ids:
                    self.broker.cancel_algo_order(symbol, sid)
                trade.stop_order_ids = []
                trade.stop_order_id = None
                if trade.tp_order_id is not None:
                    self.broker.cancel_order(symbol, trade.tp_order_id)
                for leg in trade.second_legs:
                    if leg.tp_order_id is not None:
                        self.broker.cancel_order(symbol, leg.tp_order_id)
                trade.state = "CLOSED"
                trade.close_time = time.time()
                trade.close_reason = "tp"
                self.state.remove(symbol, direction)
                TradeLog.log("CLOSE", symbol, trade.trade_id, direction, reason="tp")
                LifecycleLog.log(symbol, direction, trade.trade_id, "CLOSED", "enter",
                                 preconditions="摸段高/段低，全平（市价单）",
                                 params={"close_qty": total, "close_reason": "tp",
                                         "filled_qty": trade.filled_qty,
                                         "second_filled_qty": trade.second_filled_qty},
                                 order=r)

    # ── 持仓管理（每 15 秒）──
    def _manage_positions(self):
        for trade in list(self.state.trades.values()):
            if trade.state == "CLOSED":
                continue
            # 1. 成交轮询（更新本地 filled_qty 等追踪字段）
            self._poll_fills(trade)
            # 1.5 查交易所真实持仓
            try:
                pos = self.broker.client.get_position(trade.symbol, trade.direction)
            except Exception:
                pos = None
            notional = float(pos.get("notional", 0) or 0) if pos else 0.0
            # 2. 周期对账（挂/更新止损止盈）。
            #    闸门用「交易所真实持仓 notional != 0」，而不是本地 filled_qty——
            #    filled_qty 靠 _poll_fills 追平，冷启动/分批成交时实测会漏（81倍/8倍/2倍），
            #    一旦漏了 filled_qty=0 就永远不挂止损 → 持仓裸奔。
            #    notional 是币安 position 直接给的权威持仓额，止损数量本就锚定它。
            #    关键：notional 有符号（做多正、做空负），必须用 != 0 而非 > 0，
            #    否则做空持仓（负 notional）被误判「无持仓」→ 不挂止损/止盈（IDOL/VELVET 实锤）。
            if notional != 0:
                self._reconcile(trade)
                continue
            # 2.5 已成过交（filled_qty>0 或 second_filled_qty>0）但交易所持仓归零 → 这是「已平仓」，
            #    不是 ghost。必须走 _reconcile，让它第一步「amt==0 → 撤止损/止盈 + remove」把
            #    这个已平仓的 trade 清出 state.trades。
            #    （TRX 实锤：成交后止损/止盈触发市价平仓 → notional=0，但 filled_qty>0，
            #     旧逻辑两个分支都不进 → trade 残留占满 max_positions，新信号 BTW/ICNT/SEI 全被拦。）
            filled_any = (float(trade.filled_qty or 0) > 0
                          or float(trade.second_filled_qty or 0) > 0)
            if filled_any:
                self._reconcile(trade)
                continue
            # 3. 无持仓 + 零成交 → ghost 仓位清理（根治「超时撤单占满 max_positions」）。
            #    场景：第一批/第二批限价单超时撤单、从未成交，交易所无持仓，但 trade 仍占
            #    state.trades 一个名额，导致后续真实信号被 max_positions 挡住。
            #    判定「零成交」用本地 filled_qty/second_filled_qty 都为 0（部分成交会>0，不误伤）。
            zero_fill = (float(trade.filled_qty or 0) <= 0
                         and float(trade.second_filled_qty or 0) <= 0)
            # 关键（修复「新仓刚挂上十几秒就被误杀」的 bug）：
            # 不能只看「无持仓+零成交」——这同样适用于「限价单刚挂上、还没成交」的正常新仓
            # （TRX/GRVT/LAB 开仓后 15~19 秒就被本段误判为 ghost 清理，实盘实锤）。
            # 只有「开仓单已经撤单/超时消失了（已经明确不会再成交）」才是真 ghost。
            # 若开仓单仍在交易所活跃（NEW/PARTIALLY_FILLED），说明还在等成交，跳过清理。
            if zero_fill:
                pending_entry = False
                unknown_order = False
                # 收集所有开仓单 id（第一批 + 三笔子批次），逐一判断是否仍活跃
                entry_oids = [trade.entry_order_id, trade.entry2_order_id]
                entry_oids += [leg.entry_order_id for leg in trade.second_legs]
                for oid in entry_oids:
                    if oid is None:
                        continue
                    r = self.broker.query_order(trade.symbol, oid)
                    if not r:
                        # query_order 返回空{}（网络重试失败/限流），订单状态未知。
                        # 不能默认「订单已消失」去清理，否则刚成交、帐户未同步的新仓会被误杀。
                        unknown_order = True
                        continue
                    if "__order_gone__" in r:
                        continue
                    st = r.get("status", "")
                    if st in ("NEW", "PARTIALLY_FILLED"):
                        pending_entry = True
                        break
                if pending_entry or unknown_order:
                    # 开仓单仍活跃，或状态未知，都不是 ghost
                    continue
                # 兑底（根治终态一致性延迟）：
                # 订单已消失且无持仓，但可能是「刚成交、account positions 还没同步」。
                # 清理前再查 userTrades：若近期有成交痕迹，说明已成交而非没成交，不清理，等下一轮帐户同步。
                try:
                    start_ms = int(trade.open_time * 1000) - 60 * 1000
                    recent = self.broker.get_user_trades(trade.symbol, limit=50, start_time=start_ms)
                    if recent:
                        continue
                except Exception:
                    pass
                # 刚挂单短时间内（3 分钟）不清理，留给最终一致性缓冲。
                if time.time() - trade.open_time < 180:
                    continue
            if zero_fill:
                # 确保挂出的孤儿单也已撤（止损/止盈/开仓单）
                self._cancel_all_orders(trade)
                trade.state = "CLOSED"
                trade.close_time = time.time()
                trade.close_reason = "timeout_no_fill"
                self.state.remove(trade.symbol, trade.direction)
                self.logger.info("  清理 ghost 仓位 %s %s（零成交且无持仓，开仓单已撤/超时，释放名额）"
                                 % (trade.symbol, trade.direction))
                LifecycleLog.log(trade.symbol, trade.direction, trade.trade_id,
                                 "CLOSED", "ghost_cleanup",
                                 preconditions="交易所无持仓且本地零成交，且开仓单已撤单/超时消失",
                                 params={"filled_qty": trade.filled_qty,
                                         "second_filled_qty": trade.second_filled_qty,
                                         "close_reason": trade.close_reason},
                                 note="清理 ghost 仓位，释放 max_positions 名额")

    def run(self):
        while not self.stop_event.is_set():
            # 1. 处理开仓信号
            try:
                while True:
                    sig = self.signal_queue.get_nowait()
                    if self.state.count() < self.max_positions:
                        self._open(sig)
            except queue.Empty:
                pass
            # 2. 处理持仓管理动作
            if self.action_queue is not None:
                try:
                    while True:
                        symbol, direction, act = self.action_queue.get_nowait()
                        trade = self.state.get(symbol, direction)
                        if trade and trade.state != "CLOSED":
                            self._execute_action(trade, act)
                except queue.Empty:
                    pass
            # 3. 持仓管理（成交轮询 + 对账）
            try:
                self._manage_positions()
            except Exception as e:
                self.logger.error("  持仓管理异常: %s" % e)

            # 4. 状态有变化才打印（避免 15 秒固定刷屏；只在持仓变化/新动作时输出）
            self._print_status_if_changed()

            time.sleep(15)  # 对齐旧程序 monitor_loop

    def _print_status_if_changed(self):
        """状态快照对比：只有持仓结构/数量/止损价发生变化时才打印，平时静默。"""
        try:
            n = self.state.count()
            snapshot = sorted(
                ((sym, d, round((t.filled_qty or 0) + (t.second_filled_qty or 0), 10),
                  None if t.current_stop is None else round(t.current_stop, 10),
                  t.state)
                 for (sym, d), t in self.state.trades.items())
            )
            sig_q = self.signal_queue.qsize() if self.signal_queue else 0
            act_q = self.action_queue.qsize() if self.action_queue else 0
            # 首次打印一次
            if self._last_snapshot is None:
                self._last_snapshot = (n, snapshot, sig_q, act_q)
                self._emit_status(n, snapshot, sig_q, act_q)
                return
            if (n, snapshot, sig_q, act_q) != self._last_snapshot:
                self._last_snapshot = (n, snapshot, sig_q, act_q)
                self._emit_status(n, snapshot, sig_q, act_q)
        except Exception:
            pass

    def _emit_status(self, n, snapshot, sig_q, act_q):
        line = f"  [状态] 持仓 {n}/{self.max_positions}"
        if sig_q or act_q:
            line += f" | 待处理 信号{sig_q} 动作{act_q}"
        if n == 0:
            line += " | 等待开仓信号"
        else:
            parts = []
            for sym, d, fill, stop, _st in snapshot:
                if _st == "CLOSED":
                    continue
                stop_s = f" 止损@{stop:.6g}" if stop is not None else " (未挂止损)"
                parts.append(f"{sym} {d} {fill:.2f}U{stop_s}")
            if parts:
                line += " | " + " · ".join(parts)
        print(line, flush=True)

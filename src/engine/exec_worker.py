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

from src.core.state import State, Trade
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
                 fuse_threshold: int = 13,
                 fuse_duration_sec: float = 3600.0):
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
        self.fuse_threshold = fuse_threshold
        self.fuse_duration_sec = fuse_duration_sec

        self.logger = setup_app_logger("exec")
        self._last_snapshot = None  # 状态快照，用于「变化才打印」

    # ── 开仓（第一批 30%）──
    def _open(self, sig) -> bool:
        symbol, direction = sig.symbol, sig.direction
        # 方向熔断闸门：该方向仍在熔断期（同 bar 同方向 ≥13 触发）则不开新仓
        if self._is_direction_fused(direction):
            LifecycleLog.log(symbol, direction, "", "PRE_OPEN_CHECK", "reject",
                             preconditions="方向熔断期内", note="同方向已熔断，不开新仓")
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
                                          getattr(self.strategy, "pull_max", 6))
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
        if direction == "LONG":
            stop_price = self.broker.round_price(symbol, entry - stop_r * span, "DOWN")
        else:
            stop_price = self.broker.round_price(symbol, entry + stop_r * span, "UP")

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
            qty_total=notional_total, first_batch_qty=first_notional,
            second_batch_qty=second_notional,
            entry_order_id=r["orderId"], state="PENDING",
        )
        trade.current_stop = stop_price
        self.state.add(trade)
        # 同 bar 同方向计数：达到阈值 13 触发方向熔断 + 统一处置
        self._count_and_fuse(bar_time, direction)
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

    # ── 挂第二批（40%），跌破 low1 触发 ──
    def _open_second(self, trade: Trade):
        # 去重条件必须是「第二批单是否真的挂出去了(entry2_order_id)」，
        # 而不是 second_added —— 后者是「策略意图」标志，on_bar_position 触发 ADD 动作时会
        # 提前把它置 true（strategy/two_batch.py line 157/180），若这里再拿它做短路，
        # 会直接 return，导致第二批单永远不挂（FOGO 实盘：只开 30% 第一批，第二批从未挂出）。
        # （与之前 REDUCE 止损不上移同源的「双重置位短路」bug。）
        if trade.entry2_order_id is not None:
            return
        symbol = trade.symbol
        pos_side = self.risk.position_side(trade.direction)
        # 第二批挂单价：R 基线（相对 entry，单位=段空间 span），不再是固定 low1。
        add_r = getattr(self.strategy, "add_r", 0.25)
        span = abs(trade.seg_high - trade.seg_low) or trade.atr or 1.0
        if trade.direction == "LONG":
            price = self.broker.round_price(symbol, trade.entry_price - add_r * span, "DOWN")
        else:
            price = self.broker.round_price(symbol, trade.entry_price + add_r * span, "UP")
        # second_batch_qty 现在是 USDT 名义额；下单边界换算成币数量
        qty = self.risk.notional_to_qty(symbol, trade.second_batch_qty, price, "HALF_UP")
        if qty <= 0:
            LifecycleLog.log(symbol, trade.direction, trade.trade_id, "SECOND_ORDER", "reject",
                             preconditions="第二批币数量<=0（换算异常）",
                             params={"low1": price, "second_batch_qty": trade.second_batch_qty})
            return
        side = self.risk.side_for_entry(trade.direction)
        r = self.broker.place_limit_order(symbol, side, qty, price, pos_side)
        if r and "orderId" in r:
            trade.entry2_order_id = r["orderId"]
            trade.second_added = True
            trade.low2_waiting = True
            trade.low2_running = trade.low1
            TradeLog.log("ADD", symbol, trade.trade_id, trade.direction,
                         qty=trade.second_batch_qty, price=price, orderId=r["orderId"])
            self.logger.info("  加第二批 %s %s %.2fU @ %s"
                             % (symbol, trade.direction, trade.second_batch_qty, price))
            LifecycleLog.log(symbol, trade.direction, trade.trade_id, "SECOND_WAITING", "place_order",
                             preconditions="第二批限价单已提交 @ low1，等待价格回落成交",
                             params={"low1": price, "second_notional": trade.second_batch_qty,
                                     "second_qty": qty, "current_stop": trade.current_stop},
                             order={"orderId": r["orderId"], "side": side, "qty": qty, "price": price})
        else:
            LifecycleLog.log(symbol, trade.direction, trade.trade_id, "SECOND_ORDER", "place_failed",
                             preconditions="第二批限价单下单失败（返回无 orderId）",
                             params={"low1": price, "second_qty": qty}, order=r)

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

        # 第二批开仓单
        if trade.entry2_order_id is not None and trade.second_filled_qty < trade.second_batch_qty:
            r = self.broker.query_order(trade.symbol, trade.entry2_order_id)
            gone = bool(r and "__order_gone__" in r)
            if gone:
                # 同上：订单消失不推断成交，用真实成交反推
                filled, coins = self._query_true_filled(trade, trade.entry2_order_id)
                if coins > 0:
                    trade.second_filled_coins = coins
                if filled > trade.second_filled_qty:
                    LifecycleLog.log(trade.symbol, trade.direction, trade.trade_id,
                                     "SECOND_FILLED", "poll_gone",
                                     preconditions="第二批订单已从订单簿消失，用 userTrades 按 orderId 反推成交",
                                     order={"orderId": trade.entry2_order_id, "gone": True},
                                     params={"filled_before": trade.second_filled_qty,
                                             "filled_now": filled, "coins": coins,
                                             "target": trade.second_batch_qty})
                    trade.second_filled_qty = min(filled, trade.second_batch_qty)
                    TradeLog.log("FILL", trade.symbol, trade.trade_id, trade.direction,
                                 batch="second", fill_qty=trade.second_filled_qty,
                                 total_qty=trade.second_batch_qty)
            elif r:
                status = r.get("status", "")
                executed = float(r.get("executedQty", 0) or 0)
                avg_price = float(r.get("avgPrice", 0) or 0) or trade.low1
                # 同上：FILLED 时锚定目标名义额，避免滑点污染导致的止盈/止损量偏少。
                if status == "FILLED":
                    executed_notional = trade.second_batch_qty
                else:
                    executed_notional = self.risk.qty_to_notional(executed, avg_price)
                if executed_notional > trade.second_filled_qty:
                    LifecycleLog.log(trade.symbol, trade.direction, trade.trade_id,
                                     "SECOND_FILLED", "poll_filled",
                                     preconditions="第二批订单成交推进（FILLED 时锚定目标名义额）",
                                     order={"orderId": trade.entry2_order_id, "status": status,
                                            "executedQty": executed, "avgPrice": avg_price},
                                     params={"filled_before": trade.second_filled_qty,
                                             "executed_notional": executed_notional,
                                             "target": trade.second_batch_qty})
                    TradeLog.log("FILL", trade.symbol, trade.trade_id, trade.direction,
                                 batch="second", fill_qty=executed_notional,
                                 total_qty=trade.second_batch_qty)
                trade.second_filled_qty = min(executed_notional, trade.second_batch_qty)
                # 记录第二批实际成交币数（止盈单锚定它）。
                if executed > 0:
                    trade.second_filled_coins = executed
                # 第二批不再用 900 秒超时撤单：
                # 第二批是「破 low1 后等价格回落到 low1」的加仓单，可能挂数小时/数天才成交。
                # 900 秒超时撤单会错误地撤掉「还在等回落」的第二批，且撤单后 second_added/
                # entry2_order_id 不复位 → 第二批永久丢失（错过 40% 加仓，testnet 实锤）。
                # 改为信号驱动：由「成交」或「收复 entry」等信号状态决定去留（后续逐步接入）。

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
        if trade.direction == "LONG":
            return self.broker.round_price(trade.symbol, trade.entry_price - init_stop_r * span, "DOWN")
        return self.broker.round_price(trade.symbol, trade.entry_price + init_stop_r * span, "UP")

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
            for sid in trade.stop_order_ids:
                self.broker.cancel_algo_order(symbol, sid)
            trade.stop_order_ids = []
            trade.stop_order_id = None
            if trade.tp_order_id is not None:
                self.broker.cancel_order(symbol, trade.tp_order_id)
            if trade.tp2_order_id is not None:
                self.broker.cancel_order(symbol, trade.tp2_order_id)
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
            # 平仓：用 userTrades 的 realizedPnl 算精确盈亏
            pnl = self._compute_realized_pnl(trade)
            trade.state = "CLOSED"
            trade.close_time = time.time()
            trade.close_reason = "止损" if (pnl is not None and pnl < 0) else "止盈"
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
        if trade.tp2_order_id is not None:
            r = self.broker.query_order(symbol, trade.tp2_order_id)
            if r and "__order_gone__" in r:
                trade.tp2_order_id = None  # gone：触发重挂
            elif r:
                st = r.get("status", "")
                if st in ("EXPIRED", "CANCELED", "REJECTED", "EXPIRED_IN_MATCH"):
                    trade.tp2_order_id = None
                    LifecycleLog.log(symbol, direction, trade.trade_id, "TP2_RECOVER", "expired",
                                     preconditions="第二批止盈单已 %s，清空 tp2_order_id 触发重挂" % st,
                                     params={"status": st, "old_tp2_order_id": r.get("orderId")})
                else:
                    exec_qty = float(r.get("executedQty", 0) or 0)
                    # 同第一批：用「币数量」反推第二批剩余，避免名义额减法的价差残留。
                    # 边界保护：second_filled_coins>0 才做币数减法，否则退回第 4 步兜底。
                    if trade.second_filled_coins > 0:
                        e2 = trade.low1 or trade.entry_price or 1.0
                        remain_coins = max(0.0, trade.second_filled_coins - exec_qty)
                        second_remain = remain_coins * e2

        # 4. 止盈单尚未挂时（首次），剩余 = 开仓成交
        if trade.tp_order_id is None:
            first_remain = trade.filled_qty
        if trade.tp2_order_id is None:
            second_remain = trade.second_filled_qty

        # 5. 对账：用「币数量」而非「USDT 名义额」。
        #    USDT 名义额 amt（=市值 notional）随 markPrice 波动，跟 remain_sum（目标名义额）
        #    本就差「浮盈亏」，两者比较必然每 15 秒刷一次「对账差异」，纯噪音（ARIA 实锤：
        #    remain 恒 7265.30，amt 从 7260 一路跌到 7176，浮亏导致假差异）。
        #    改成币数量域：程序侧剩余币数 = first_remain/entry + second_remain/low1（不随行情变），
        #    交易所权威币数 = pos_amt。二者只会在「成交漏记/多记」时偏离，价格波动不再误报。
        remain_qty = 0.0
        if direction == "LONG":
            e1 = trade.entry_price or 1.0
            e2 = trade.low1 or trade.entry_price or 1.0
            remain_qty = first_remain / e1 + second_remain / e2
        else:
            e1 = trade.entry_price or 1.0
            e2 = trade.low1 or trade.entry_price or 1.0
            remain_qty = first_remain / e1 + second_remain / e2
        # 容差：交易所 pos_amt 因 stepSize 对齐、以及程序侧用 entry/low1 换算（非实际 avgPrice），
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
            if trade.tp2_order_id is not None:
                self.broker.cancel_order(symbol, trade.tp2_order_id)
                trade.tp2_order_id = None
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
        # 第一步：从实际成交币数取两批止盈数量，并用持仓 pos_amt 做总上限兜底。
        tp_coins = self.broker.round_qty(symbol, trade.first_filled_coins or 0.0)
        tp2_coins = self.broker.round_qty(symbol, trade.second_filled_coins or 0.0)
        # 若实际币数缺失（冷启动/历史仓），兜底用 notional_to_qty，但分母必须是「该批开仓成交价」
        # 而非「止盈价」——止盈价（seg_high/seg_low）做多高于开仓价、做空低于开仓价，
        # 用它换算会得到虚高/虚低的币数（正是本次 BLUR 做空 reduceOnly 超量被 STP 过期的根源）。
        # 第一批开仓价 = entry_price，第二批开仓价 = low1。最后仍有 pos_amt 总上限兜底。
        if tp_coins <= 0 and first_remain > 0:
            tp_coins = self.broker.round_qty(symbol, self.risk.notional_to_qty(symbol, first_remain, trade.entry_price))
        if tp2_coins <= 0 and second_remain > 0:
            tp2_coins = self.broker.round_qty(symbol, self.risk.notional_to_qty(symbol, second_remain, trade.low1 or trade.entry_price))
        # 总上限：止盈币数不能超过实际持仓（reduceOnly 硬约束，超过会触发 STP 过期）
        if pos_amt > 0 and (tp_coins + tp2_coins) > pos_amt:
            # 优先保第一批，砍第二批多余部分
            excess = (tp_coins + tp2_coins) - pos_amt
            tp2_coins = max(0.0, round(tp2_coins - excess, 8))
        # 第一批止盈单
        if trade.tp_order_id is None and tp_coins > 0:
            tp = self.broker.round_price(symbol, trade.seg_high if direction == "LONG" else trade.seg_low,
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
        # 第二批止盈单（@ entry）
        if trade.tp2_order_id is None and tp2_coins > 0:
            tp2 = self.broker.round_price(symbol, trade.entry_price,
                                          "UP" if direction == "LONG" else "DOWN")
            r = self.broker.place_limit_order(symbol, exit_side, tp2_coins, tp2, pos_side)
            if r and "orderId" in r:
                trade.tp2_order_id = r["orderId"]
                trade.tp2_qty = second_remain
                LifecycleLog.log(symbol, direction, trade.trade_id, "TP2_PLACED", "place_order",
                                 preconditions="第二批止盈单挂出 @ entry（锚定实际成交币数 second_filled_coins）",
                                 params={"tp2_price": trade.entry_price, "second_remain": second_remain,
                                         "tp2_coins": tp2_coins,
                                         "second_filled_coins": trade.second_filled_coins},
                                 order={"orderId": r["orderId"], "side": exit_side, "qty": tp2_coins, "price": trade.entry_price})
            else:
                LifecycleLog.log(symbol, direction, trade.trade_id, "TP2_PLACED", "place_failed",
                                 preconditions="第二批止盈单下单失败",
                                 params={"tp2_price": trade.entry_price, "second_remain": second_remain, "tp2_coins": tp2_coins}, order=r)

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
            if ar and "__order_gone__" not in ar \
                    and (ar.get("algoStatus") or "WORKING") not in ("CANCELED", "EXPIRED", "TRIGGERED"):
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
        for oid in (trade.tp_order_id, trade.tp2_order_id,
                    trade.entry_order_id, trade.entry2_order_id):
            if oid is not None:
                try:
                    self.broker.cancel_order(symbol, oid)
                except Exception:
                    pass

    # ── 执行策略动作（ADD/REDUCE/SET_STOP/CLOSE）──
    # —— 同 bar 同方向 ≥13 熔断（范围 A：严格同 bar_time）——
    def _is_direction_fused(self, direction: str) -> bool:
        """该方向是否仍在熔断期（到期自动解除）。"""
        until = self.state.direction_fuse_until.get(direction)
        if until is None:
            return False
        if time.time() >= until:
            self.state.direction_fuse_until.pop(direction, None)
            return False
        return True

    def _count_and_fuse(self, bar_time, direction: str):
        """开仓成功后计数；达到阈值 13 触发方向熔断 + 统一处置。"""
        if bar_time is None:
            return
        key = (bar_time, direction)
        cnt = self.state.bar_dir_count.get(key, 0) + 1
        self.state.bar_dir_count[key] = cnt
        if cnt >= self.fuse_threshold:
            self._fuse_direction(direction, bar_time)

    def _fuse_direction(self, direction: str, bar_time):
        """熔断处置：同 bar_time + 同方向的已成交市价平仓、未成交撤单。
        熔断起点 = 这根 bar 收盘时间（bar_time + 300000ms），持续 1 小时。
        """
        bar_close_ms = bar_time + 300000  # 5m bar 收盘
        fuse_start = bar_close_ms / 1000.0
        self.state.direction_fuse_until[direction] = fuse_start + self.fuse_duration_sec
        self.logger.info("  [熔断] %s 方向同 bar ≥13 信号，熔断到 %s，统一平仓/撤单"
                         % (direction, time.strftime("%H:%M:%S", time.localtime(fuse_start + 3600))))
        ppos = self.risk.position_side(direction)
        exit_side = self.risk.side_for_exit(direction)
        for (sym, d), t in list(self.state.trades.items()):
            if d != direction:
                continue
            if getattr(t, "bar_time", None) != bar_time:
                continue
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
                    if t.tp2_order_id is not None:
                        self.broker.cancel_order(sym, t.tp2_order_id)
                t.state = "CLOSED"
                t.close_time = time.time()
                t.close_reason = "fuse_bar"
                self.state.remove(sym, d)
                TradeLog.log("CLOSE", sym, t.trade_id, d, reason="fuse_bar")
            else:
                self._cancel_all_orders(t)
                t.state = "CLOSED"
                t.close_time = time.time()
                t.close_reason = "fuse_bar_cancel"
                self.state.remove(sym, d)
                TradeLog.log("CLOSE", sym, t.trade_id, d, reason="fuse_bar_cancel")

    def _execute_action(self, trade: Trade, act):
        symbol, direction = trade.symbol, trade.direction
        pos_side = self.risk.position_side(direction)
        exit_side = self.risk.side_for_exit(direction)

        if act.type == "ADD":
            self._open_second(trade)
        elif act.type == "CANCEL_SECOND":
            # 第二批挂单未成交但信号已收复 entry → 撤掉第二批挂单，释放「吃收复」的无效等待。
            # 撤单后 second_added 置 False、entry2_order_id 清空，若之后价格又跌破 low1
            # 仍可重新触发 ADD（on_bar_position line 118 的 if not second_added）。
            if trade.entry2_order_id is not None:
                self.broker.cancel_order(symbol, trade.entry2_order_id)
                TradeLog.log("CANCEL", symbol, trade.trade_id, direction,
                             reason="second_recovered_unfilled")
            trade.entry2_order_id = None
            trade.second_added = False
            trade.low2_waiting = False
            trade.low2_running = None
            LifecycleLog.log(symbol, direction, trade.trade_id, "SECOND_ORDER", "cancel_recovered",
                             preconditions="第二批挂单未成交且已收复 entry，撤单（吃收复机会已错过）",
                             params={"second_filled_qty": trade.second_filled_qty})
        elif act.type == "REDUCE":
            # 收复：第二批已由止盈单 @ entry 自动成交，这里更新止损价到 low1∓0.5ATR。
            # 注意：on_bar_position 产生 REDUCE action 时已经用 second_reduced 去重
            # （只在 not second_reduced 时触发一次），所以这里收到的 REDUCE 必然是第一次，
            # 不能再被 `if not second_reduced` 短路——否则止损上移永远不执行。
            # （原代码在此处加 `if not trade.second_reduced` 是致命 bug：on_bar 已置位 → 短路），
            #   导致收复后第一批底仓止损停留 entry−4ATR，DOGE 实锤复现。）
            second_reduced_before = trade.second_reduced
            trade.second_reduced = True
            # 收复减仓后止损：R 基线 entry ∓ reduce_stop_r*span（R=-0.3），不再是 low1∓0.5ATR。
            reduce_stop_r = getattr(self.strategy, "reduce_stop_r", 0.3)
            span = abs(trade.seg_high - trade.seg_low) or trade.atr or 1.0
            if direction == "LONG":
                new_stop = trade.entry_price - reduce_stop_r * span
            else:
                new_stop = trade.entry_price + reduce_stop_r * span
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
                             preconditions="已收复 entry（第二批止盈单 @ entry 自动成交），第一批底仓止损上移到 low1∓0.5ATR",
                             params={"low1": trade.low1, "atr": trade.atr,
                                     "new_stop": trade.current_stop,
                                     "old_stop": trade.stop_placed_price,
                                     "second_reduced_before": second_reduced_before},
                             note="second_reduced 置位，仅第一批 30% 继续持有；止损已上移 low1∓0.5ATR")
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
            for oid in (trade.entry_order_id, trade.entry2_order_id):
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
                if trade.tp2_order_id is not None:
                    self.broker.cancel_order(symbol, trade.tp2_order_id)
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
                for oid in (trade.entry_order_id, trade.entry2_order_id):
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

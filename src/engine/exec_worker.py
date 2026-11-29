# -*- coding: utf-8 -*-
"""
下单执行 + 持仓管理 worker（串行，每 15 秒一轮）。

核心模型（定稿）：
  - 两批建仓：第一批 30%，第二批 40%
  - 止损合并：两批持有期止损价相同（entry∓4ATR / low2），合并为一个 STOP_MARKET 单，
    数量 = 当前实际持仓 positionAmt，价 = current_stop（单值演化）
  - 止盈独立：两个限价单，批一 @ seg_high/low，批二 @ entry
  - 周期对账（每 15 秒）：止损数量永远跟随 positionAmt，止盈部分成交后重挂止损
  - 兜底：positionAmt 为唯一真理，短缺从第二批开始减

止损价演化：entry∓4ATR → low2（第二个拐头）→ low1∓0.5ATR（收复，无条件覆盖）
"""
import queue
import threading
import time
import uuid
from decimal import Decimal
from typing import Optional

from src.core.state import State, Trade
from src.core.risk import RiskManager
from src.core.logger import TradeLog, setup_app_logger
from src.core.notifier import Notifier


class ExecWorker(threading.Thread):
    def __init__(self, signal_queue: queue.Queue, broker, risk: RiskManager,
                 strategy, state: State, max_positions: int = 7,
                 cancel_timeout_sec: int = 900,
                 notifier: Notifier = None,
                 action_queue: queue.Queue = None,
                 init_stop_atr: float = 4.0,
                 stop_event: threading.Event = None):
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
        self.logger = setup_app_logger("exec")
        self._last_snapshot = None  # 状态快照，用于「变化才打印」

    # ── 开仓（第一批 30%）──
    def _open(self, sig) -> bool:
        symbol, direction = sig.symbol, sig.direction
        if self.state.has(symbol, direction):
            return False
        # 去重：同一根 bar_time 已开过仓（即使已平仓），不再开
        bar_time = getattr(sig, "bar_time", None)
        if self.state.is_bar_opened(symbol, direction, bar_time):
            return False
        pos_side = self.risk.position_side(direction)
        entry = self.broker.round_price(symbol, sig.entry_price)
        first_qty = self.risk.compute_qty(symbol, entry, self.risk.first_batch)
        if first_qty <= 0:
            return False
        second_qty = self.risk.compute_qty(symbol, entry, self.risk.second_batch)
        qty_total = first_qty + second_qty

        atr = getattr(sig, "atr", 0.0) or 0.0
        # 初始止损价 = entry ∓ 4ATR（提前算好，用于开仓前失效判断）
        if direction == "LONG":
            stop_price = self.broker.round_price(symbol, entry - self.init_stop_atr * atr, "DOWN")
        else:
            stop_price = self.broker.round_price(symbol, entry + self.init_stop_atr * atr, "UP")

        # 方案B：开仓前判断止损价是否已被当前标记价穿过，穿过则信号失效，放弃开仓，避免裸仓。
        mark = self.broker.client.get_mark_price(symbol)
        if mark > 0:
            if direction == "LONG" and mark <= stop_price:
                self.logger.info("  放弃开仓 %s %s：现价 %.6g 已跌破止损位 %.6g" % (symbol, direction, mark, stop_price))
                return False
            if direction == "SHORT" and mark >= stop_price:
                self.logger.info("  放弃开仓 %s %s：现价 %.6g 已涨破止损位 %.6g" % (symbol, direction, mark, stop_price))
                return False

        lev = self.risk.effective_leverage(symbol)
        self.broker.set_leverage(symbol, lev)

        side = self.risk.side_for_entry(direction)
        r = self.broker.place_limit_order(symbol, side, first_qty, entry, pos_side)
        if not r or "orderId" not in r:
            self.logger.info("  开仓下单失败 %s %s" % (symbol, direction))
            return False

        trade = Trade(
            symbol=symbol, direction=direction,
            trade_id=str(uuid.uuid4())[:8],
            entry_price=entry, low1=sig.low1,
            seg_high=sig.seg_high, seg_low=sig.seg_low,
            seg_disp=sig.seg_disp, pull=sig.pull, atr=atr,
            qty_total=qty_total, first_batch_qty=first_qty,
            second_batch_qty=second_qty,
            entry_order_id=r["orderId"], state="PENDING",
        )
        trade.current_stop = stop_price
        self.state.add(trade)
        # 记录该根 bar_time 已开仓（跨平仓去重）
        self.state.mark_bar_opened(symbol, direction, getattr(sig, "bar_time", None))
        TradeLog.log("OPEN", symbol, trade.trade_id, direction,
                     entry=entry, qty=first_qty, orderId=r["orderId"])
        self.logger.info("  开仓 %s %s 第一批 %s @ %s" % (symbol, direction, first_qty, entry))
        if self.notifier:
            self.notifier.notify_open(symbol, direction, entry, first_qty, trade.trade_id)
        # 冷启动已破 low1：直接挂第二批
        if getattr(sig, "force_seventy", False):
            self._open_second(trade)
        return True

    # ── 挂第二批（40%），跌破 low1 触发 ──
    def _open_second(self, trade: Trade):
        if trade.second_added:
            return
        symbol = trade.symbol
        pos_side = self.risk.position_side(trade.direction)
        price = self.broker.round_price(symbol, trade.low1)
        qty = self.broker.round_qty(symbol, trade.second_batch_qty)
        if qty <= 0:
            return
        side = self.risk.side_for_entry(trade.direction)
        r = self.broker.place_limit_order(symbol, side, qty, price, pos_side)
        if r and "orderId" in r:
            trade.entry2_order_id = r["orderId"]
            trade.second_added = True
            trade.low2_waiting = True
            trade.low2_running = trade.low1
            TradeLog.log("ADD", symbol, trade.trade_id, trade.direction,
                         qty=qty, price=price, orderId=r["orderId"])
            self.logger.info("  加第二批 %s %s %s @ %s" % (symbol, trade.direction, qty, price))

    # ── 成交轮询（第一批 + 第二批开仓单）──
    def _poll_fills(self, trade: Trade):
        # 第一批开仓单
        if trade.entry_order_id is not None and trade.filled_qty < trade.first_batch_qty:
            r = self.broker.query_order(trade.symbol, trade.entry_order_id)
            gone = bool(r and "__order_gone__" in r)
            if gone:
                # 开仓单已消失（完全成交后被币安删除）→ 视为该批全成交
                trade.filled_qty = trade.first_batch_qty
                TradeLog.log("FILL", trade.symbol, trade.trade_id, trade.direction,
                             batch="first", fill_qty=trade.first_batch_qty, total_qty=trade.first_batch_qty)
            elif r:
                status = r.get("status", "")
                executed = float(r.get("executedQty", 0) or 0)
                if executed > 0 and trade.filled_qty == 0:
                    TradeLog.log("FILL", trade.symbol, trade.trade_id, trade.direction,
                                 batch="first", fill_qty=executed, total_qty=trade.first_batch_qty)
                trade.filled_qty = min(executed, trade.first_batch_qty)
                if status in ("NEW", "PARTIALLY_FILLED"):
                    if time.time() - trade.open_time > self.cancel_timeout_sec:
                        self.broker.cancel_order(trade.symbol, trade.entry_order_id)
                        TradeLog.log("CANCEL", trade.symbol, trade.trade_id,
                                     trade.direction, reason="first_timeout")
        # 第二批开仓单
        if trade.entry2_order_id is not None and trade.second_filled_qty < trade.second_batch_qty:
            r = self.broker.query_order(trade.symbol, trade.entry2_order_id)
            gone = bool(r and "__order_gone__" in r)
            if gone:
                # 开仓单已消失 → 视为该批全成交
                trade.second_filled_qty = trade.second_batch_qty
                TradeLog.log("FILL", trade.symbol, trade.trade_id, trade.direction,
                             batch="second", fill_qty=trade.second_batch_qty, total_qty=trade.second_batch_qty)
            elif r:
                status = r.get("status", "")
                executed = float(r.get("executedQty", 0) or 0)
                if executed > 0 and trade.second_filled_qty == 0:
                    TradeLog.log("FILL", trade.symbol, trade.trade_id, trade.direction,
                                 batch="second", fill_qty=executed, total_qty=trade.second_batch_qty)
                trade.second_filled_qty = min(executed, trade.second_batch_qty)
                if status in ("NEW", "PARTIALLY_FILLED"):
                    if time.time() - trade.open_time > self.cancel_timeout_sec:
                        self.broker.cancel_order(trade.symbol, trade.entry2_order_id)
                        TradeLog.log("CANCEL", trade.symbol, trade.trade_id,
                                     trade.direction, reason="second_timeout")

    # ── 查止损单 current_stop 对应的新止损价（由 strategy 覆盖）──
    def _get_current_stop(self, trade: Trade) -> float:
        if trade.current_stop is not None:
            return trade.current_stop
        # 兜底：若未设置，用初始 entry∓4ATR
        atr = trade.atr if trade.atr and trade.atr > 0 else 1.0
        if trade.direction == "LONG":
            return self.broker.round_price(trade.symbol, trade.entry_price - self.init_stop_atr * atr, "DOWN")
        return self.broker.round_price(trade.symbol, trade.entry_price + self.init_stop_atr * atr, "UP")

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

        # 1. 查实际持仓（做空 positionAmt 为负，取绝对值统一到数量口径）
        pos = self.broker.client.get_position(symbol)
        amt = abs(float(pos.get("positionAmt", 0))) if pos else 0.0

        # 2. 若持仓归零 → 全部清理
        if amt == 0:
            if trade.stop_order_id is not None:
                self.broker.cancel_algo_order(symbol, trade.stop_order_id)
            if trade.tp_order_id is not None:
                self.broker.cancel_order(symbol, trade.tp_order_id)
            if trade.tp2_order_id is not None:
                self.broker.cancel_order(symbol, trade.tp2_order_id)
            # 平仓：用 userTrades 的 realizedPnl 算精确盈亏
            pnl = self._compute_realized_pnl(trade)
            trade.state = "CLOSED"
            trade.close_time = time.time()
            trade.close_reason = "止损" if (pnl is not None and pnl < 0) else "止盈"
            self.state.remove(symbol, direction)
            TradeLog.log("CLOSE", symbol, trade.trade_id, direction, reason="flat", pnl=pnl)
            if self.notifier:
                self.notifier.notify_close(symbol, direction, trade.close_reason, pnl)
            return

        # 3. 查两批止盈单成交，反推各批剩余
        #   止盈单还能查到 -> 剩余 = tp_qty - executedQty
        #   止盈单已消失(gone) -> 该批视为已全平
        first_remain = 0.0
        second_remain = 0.0
        if trade.tp_order_id is not None:
            r = self.broker.query_order(symbol, trade.tp_order_id)
            if r and "__order_gone__" not in r:
                exec_qty = float(r.get("executedQty", 0) or 0)
                first_remain = max(0.0, trade.tp_qty - exec_qty)
        if trade.tp2_order_id is not None:
            r = self.broker.query_order(symbol, trade.tp2_order_id)
            if r and "__order_gone__" not in r:
                exec_qty = float(r.get("executedQty", 0) or 0)
                second_remain = max(0.0, trade.tp2_qty - exec_qty)

        # 4. 止盈单尚未挂时（首次），剩余 = 开仓成交
        if trade.tp_order_id is None:
            first_remain = trade.filled_qty
        if trade.tp2_order_id is None:
            second_remain = trade.second_filled_qty
        remain_sum = first_remain + second_remain

        # 5. 兜底：以 positionAmt 为真理（短缺优先从第二批减）
        if abs(remain_sum - amt) > 1e-9:
            self.logger.warning("  对账差异 %s: 计算剩余 %.6f vs positionAmt %.6f"
                                % (symbol, remain_sum, amt))
            if amt <= 0:
                first_remain = 0.0
                second_remain = 0.0
            else:
                shortage = remain_sum - amt
                if shortage > 0:
                    # 优先砍第二批
                    cut2 = min(second_remain, shortage)
                    second_remain -= cut2
                    shortage -= cut2
                    # 不够再砍第一批
                    if shortage > 0:
                        first_remain = max(0.0, first_remain - shortage)
                # amt > remain_sum（额外持仓，理论上不该发生）：保留计算值，告警已打，下轮再对账

        # 回写持久字段，并用 Decimal 精确相加，避免浮点 2.40+3.21=5.60999.. 导致 -1111
        trade.first_remain = self.broker.round_qty(symbol, first_remain)
        trade.second_remain = self.broker.round_qty(symbol, second_remain)
        current_total = float(Decimal(str(trade.first_remain)) + Decimal(str(trade.second_remain)))

        # 6. 重建合并止损单：数量 = current_total
        stop_price = self._get_current_stop(trade)
        stop_price = self.broker.round_price(symbol, stop_price,
                                             "DOWN" if direction == "LONG" else "UP")
        # 去重：若已挂止损单的 价/数量 都未变，则不撤旧挂新，避免每 15 秒重复挂单
        same = (trade.stop_order_id is not None
                and abs((trade.stop_placed_price or 0) - stop_price) < 1e-9
                and abs(trade.stop_placed_qty - current_total) < 1e-9)
        if not same and trade.stop_order_id is not None:
            # 撤旧挂新（数量或价变了）
            self.broker.cancel_algo_order(symbol, trade.stop_order_id)
            trade.stop_order_id = None
        if current_total > 0 and not same:
            r = self.broker.place_stop_market(symbol, exit_side, current_total, stop_price, pos_side)
            if r and "orderId" in r:
                trade.stop_order_id = r["orderId"]
                trade.current_stop = stop_price
                trade.stop_placed_price = stop_price
                trade.stop_placed_qty = current_total
                TradeLog.log("SET_STOP", symbol, trade.trade_id, direction,
                             stop=stop_price, qty=current_total)

        # 7. 维护两个止盈单（数量跟随各批剩余）
        # 第一批止盈单
        if trade.tp_order_id is None and first_remain > 0:
            tp = self.broker.round_price(symbol, trade.seg_high if direction == "LONG" else trade.seg_low,
                                         "UP" if direction == "LONG" else "DOWN")
            r = self.broker.place_limit_order(symbol, exit_side, first_remain, tp, pos_side)
            if r and "orderId" in r:
                trade.tp_order_id = r["orderId"]
                trade.tp_qty = first_remain
        # 第二批止盈单（@ entry）
        if trade.tp2_order_id is None and second_remain > 0:
            tp2 = self.broker.round_price(symbol, trade.entry_price,
                                          "UP" if direction == "LONG" else "DOWN")
            r = self.broker.place_limit_order(symbol, exit_side, second_remain, tp2, pos_side)
            if r and "orderId" in r:
                trade.tp2_order_id = r["orderId"]
                trade.tp2_qty = second_remain

    # ── 执行策略动作（ADD/REDUCE/SET_STOP/CLOSE）──
    def _execute_action(self, trade: Trade, act):
        symbol, direction = trade.symbol, trade.direction
        pos_side = self.risk.position_side(direction)
        exit_side = self.risk.side_for_exit(direction)

        if act.type == "ADD":
            self._open_second(trade)
        elif act.type == "REDUCE":
            # 收复：第二批已由止盈单 @ entry 自动成交，这里更新止损价到 low1∓0.5ATR
            if not trade.second_reduced:
                trade.second_reduced = True
                if direction == "LONG":
                    new_stop = trade.low1 - 0.5 * trade.atr
                else:
                    new_stop = trade.low1 + 0.5 * trade.atr
                trade.current_stop = self.broker.round_price(
                    symbol, new_stop, "DOWN" if direction == "LONG" else "UP")
                TradeLog.log("SET_STOP", symbol, trade.trade_id, direction,
                             stop=trade.current_stop, reason="recover")
        elif act.type == "SET_STOP":
            # 第二个拐头 → 止损上移 low2
            trade.current_stop = self.broker.round_price(
                symbol, act.stop_price, "DOWN" if direction == "LONG" else "UP")
            TradeLog.log("SET_STOP", symbol, trade.trade_id, direction,
                         stop=trade.current_stop, reason="low2")
        elif act.type == "CLOSE":
            # 用 positionAmt（唯一真理）作为平仓数量，避免 filled_qty 过时
            pos = self.broker.client.get_position(symbol)
            total = abs(float(pos.get("positionAmt", 0))) if pos else 0.0
            if total <= 0:
                total = trade.first_remain + trade.second_remain
            r = self.broker.place_market_order(symbol, exit_side, total, pos_side)
            if r:
                # 平仓后必须撤掉该 trade 的止损单 + 止盈单，否则成孤儿单
                if trade.stop_order_id is not None:
                    self.broker.cancel_algo_order(symbol, trade.stop_order_id)
                if trade.tp_order_id is not None:
                    self.broker.cancel_order(symbol, trade.tp_order_id)
                if trade.tp2_order_id is not None:
                    self.broker.cancel_order(symbol, trade.tp2_order_id)
                trade.state = "CLOSED"
                trade.close_time = time.time()
                trade.close_reason = "tp"
                self.state.remove(symbol, direction)
                TradeLog.log("CLOSE", symbol, trade.trade_id, direction, reason="tp")

    # ── 持仓管理（每 15 秒）──
    def _manage_positions(self):
        for trade in list(self.state.trades.values()):
            if trade.state == "CLOSED":
                continue
            # 1. 成交轮询
            self._poll_fills(trade)
            # 2. 周期对账（挂/更新止损止盈）
            if trade.filled_qty > 0 or trade.second_filled_qty > 0:
                self._reconcile(trade)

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
                parts.append(f"{sym} {d} {fill:.6g}{stop_s}")
            if parts:
                line += " | " + " · ".join(parts)
        print(line, flush=True)

# -*- coding: utf-8 -*-
"""
两批建仓策略（研究定稿版），做多 + 做空对称镜像。

做多规则（严格对齐 research/最终策略.md + 定稿止损口径）：
  1. 第一批 30%：第一次拐头 ft 收盘价进，记录 low1 = e..ft 最低
     成交后挂：止损 entry−4ATR，止盈限价 @ seg_high
  2. 跌破 low1 → 第二批 40%，挂限价 @ low1
     成交后挂：止损 entry−4ATR，止盈限价 @ entry（收复减仓）
  3. 出现第二个拐头（EMA 由跌转涨）→ 止损上移到 low2（运行最低点）
  4. 收复 entry（close>entry）→ 第二批止盈 @ entry 成交，第一批止损上移 low1−0.5ATR
  5. 摸段高 H → 全平

做空完全对称（high/low 互换，± 换向）。

on_bar_position 只负责「判断」，产出语义清晰的 Action：
  - Action(ADD)       → exec 挂第二批
  - Action(SET_STOP)  → exec 两批止损上移到 low2
  - Action(REDUCE)    → exec 减第二批 + 第一批止损上移 low1−0.5ATR
  - Action(CLOSE)     → exec 全平

口径（与研究一致）：
  entry=第一次拐头收盘价；拐头=EMA方向反转；low2=跌破low1后第二次拐头结算的运行最低点。
"""
from typing import Optional, List

from src.strategy.base import Strategy, Signal, Action
from src.strategy.indicators import find_fast_legs, EMA_PERIOD, ATR_PERIOD


class TwoBatchStrategy(Strategy):
    def __init__(self, disp_min: float = 3.0, pull_max: int = 6,
                 first_batch: float = 0.30, second_batch: float = 0.40,
                 stop1_buffer_atr: float = 0.5, init_stop_atr: float = 4.0):
        self.disp_min = disp_min
        self.pull_max = pull_max
        self.first_batch = first_batch
        self.second_batch = second_batch
        self.stop1_buffer_atr = stop1_buffer_atr
        self.init_stop_atr = init_stop_atr

    # ── 拐头检测 ──
    @staticmethod
    def _find_turn_up(ema: list, start: int, end: int) -> Optional[int]:
        end = min(end, len(ema) - 1)
        if start < 1 or start >= end + 1:
            return None
        prev = 'down'
        for i in range(start, end + 1):
            if ema[i - 1] is None:
                continue
            if ema[i] is None:
                prev = 'down'; continue
            ndd = 'up' if ema[i] > ema[i - 1] else ('down' if ema[i] < ema[i - 1] else prev)
            if prev == 'down' and ndd == 'up':
                return i
            prev = ndd
        return None

    @staticmethod
    def _find_turn_down(ema: list, start: int, end: int) -> Optional[int]:
        end = min(end, len(ema) - 1)
        if start < 1 or start >= end + 1:
            return None
        prev = 'up'
        for i in range(start, end + 1):
            if ema[i - 1] is None:
                continue
            if ema[i] is None:
                prev = 'up'; continue
            ndd = 'down' if ema[i] < ema[i - 1] else ('up' if ema[i] > ema[i - 1] else prev)
            if prev == 'up' and ndd == 'down':
                return i
            prev = ndd
        return None

    # ── EMA 拐头判定（与研究 final_stats.py 一致） ──
    @staticmethod
    def _ema_turn_up_at(ema: list, i: int) -> bool:
        return (i >= 2 and ema[i] is not None and ema[i-1] is not None
                and ema[i-2] is not None and ema[i-1] <= ema[i-2] and ema[i] > ema[i-1])

    @staticmethod
    def _ema_turn_down_at(ema: list, i: int) -> bool:
        return (i >= 2 and ema[i] is not None and ema[i-1] is not None
                and ema[i-2] is not None and ema[i-1] >= ema[i-2] and ema[i] < ema[i-1])

    # ── 信号识别（开仓）──
    def on_bar(self, symbol: str, bars: list, ema: list, atr: list) -> Optional[Signal]:
        n = len(bars)
        if n < EMA_PERIOD + 2:
            return None
        legs = find_fast_legs(bars)
        for direction, si, ei in reversed(legs):
            a = atr[ei] or atr[si] or 1
            e_start = ema[si] if ema[si] is not None else 0
            e_end = ema[ei] if ema[ei] is not None else 0
            disp = abs(e_end - e_start) / a
            if disp < self.disp_min:
                continue

            if direction == "LONG":
                ft = self._find_turn_up(ema, ei + 1, n)
                if ft is None or ft - ei > self.pull_max:
                    continue
                entry = bars[ft]["c"]
                low1 = min(bars[k]["l"] for k in range(ei, ft + 1))
                H = max(bars[k]["h"] for k in range(si, ei + 1))
                L = min(bars[k]["l"] for k in range(si, ei + 1))
                return Signal(symbol=symbol, direction="LONG", entry_price=entry,
                              low1=low1, seg_high=H, seg_low=L, seg_disp=disp,
                              pull=ft - ei, bar_time=bars[ft]["t"], atr=a)
            else:  # SHORT
                ft = self._find_turn_down(ema, ei + 1, n)
                if ft is None or ft - ei > self.pull_max:
                    continue
                entry = bars[ft]["c"]
                high1 = max(bars[k]["h"] for k in range(ei, ft + 1))
                H = max(bars[k]["h"] for k in range(si, ei + 1))
                L = min(bars[k]["l"] for k in range(si, ei + 1))
                return Signal(symbol=symbol, direction="SHORT", entry_price=entry,
                              low1=high1, seg_high=H, seg_low=L, seg_disp=disp,
                              pull=ft - ei, bar_time=bars[ft]["t"], atr=a)
        return None

    # ── 成交回调 ──
    def on_fill(self, trade, fill_qty: float, avg_price: float):
        pass

    # ── 持仓管理（K线收盘驱动，产语义 Action） ──
    def on_bar_position(self, trade, bars: list, ema: list, atr: list) -> List[Action]:
        actions: List[Action] = []
        last = bars[-1]
        close = last["c"]
        low = last["l"]
        high = last["h"]

        if trade.direction == "LONG":
            # 1. 摸段高 → 全平（止盈）
            if high >= trade.seg_high:
                actions.append(Action(type="CLOSE", qty_ratio=1.0, price=trade.seg_high))
                return actions

            # 2. 未加第二批：跌破 low1 → 加第二批
            if not trade.second_added and low < trade.low1:
                actions.append(Action(type="ADD", qty_ratio=self.second_batch,
                                      price=trade.low1))
                # 置等拐头态（在 exec _open_second 时也会置，这里提前置保证一致）
                trade.second_added = True
                trade.low2_waiting = True
                trade.low2_running = trade.low1
                return actions

            # 3. 等拐头态：跟踪运行最低点，出现第二个拐头 → 结算 low2
            if trade.low2_waiting and trade.low2 is None:
                if trade.low2_running is None:
                    trade.low2_running = trade.low1
                if low < trade.low2_running:
                    trade.low2_running = low
                n = len(ema)
                if n >= 3 and self._ema_turn_up_at(ema, n - 1):
                    trade.low2 = trade.low2_running
                    trade.low2_waiting = False
                    actions.append(Action(type="SET_STOP", stop_price=trade.low2))
                    return actions

            # 4. 已加第二批未减：收复 entry → 减第二批（止损上移由 exec 处理）
            if trade.second_added and not trade.second_reduced and high >= trade.entry_price:
                actions.append(Action(type="REDUCE", qty_ratio=self.second_batch,
                                      price=trade.entry_price))
                trade.second_reduced = True
                return actions

        else:  # SHORT
            # 1. 摸段低 → 全平（止盈）
            if low <= trade.seg_low:
                actions.append(Action(type="CLOSE", qty_ratio=1.0, price=trade.seg_low))
                return actions
            # 2. 未加第二批：涨破 high1(=low1) → 加第二批
            if not trade.second_added and high > trade.low1:
                actions.append(Action(type="ADD", qty_ratio=self.second_batch,
                                      price=trade.low1))
                trade.second_added = True
                trade.low2_waiting = True
                trade.low2_running = trade.low1
                return actions
            # 3. 等拐头态：出现第二个拐头（由涨转跌）→ 结算 high2
            if trade.low2_waiting and trade.low2 is None:
                if trade.low2_running is None:
                    trade.low2_running = trade.low1
                if high > trade.low2_running:
                    trade.low2_running = high
                n = len(ema)
                if n >= 3 and self._ema_turn_down_at(ema, n - 1):
                    trade.low2 = trade.low2_running
                    trade.low2_waiting = False
                    actions.append(Action(type="SET_STOP", stop_price=trade.low2))
                    return actions
            # 4. 已加第二批未减：收复 entry（close<entry）→ 减第二批
            if trade.second_added and not trade.second_reduced and low <= trade.entry_price:
                actions.append(Action(type="REDUCE", qty_ratio=self.second_batch,
                                      price=trade.entry_price))
                trade.second_reduced = True
                return actions

        return actions

    def on_tick_position(self, trade, position: dict) -> List[Action]:
        """tick 级兜底：由 STOP_MARKET / 限价止盈单兜底，返回空。"""
        return []

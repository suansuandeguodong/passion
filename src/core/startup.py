# -*- coding: utf-8 -*-
"""
冷启动状态判定：程序启动后，判断每个币最近的有效段处于哪个阶段，
按定稿口径生成「补进场」信号。

阶段穷举（做多，做空镜像）：
  ① 段未结束（段还在上涨）         → 等下一个有效段
  ② 段结束、回调中、拐头未出        → 等
  ③ 恰好拐头（拐头就是最后一根）    → 建第一批 30%（挂 entry）
  ④ 拐头后、未破 low1               → 建第一批 30%（挂 entry）
  ⑤ 已破 low1                       → 直接进 70%（30%挂entry + 40%挂low1）
  ⑥ 段已终结（摸H/破L）             → 等下一个有效段
"""
from typing import List, Optional

from src.strategy.indicators import find_fast_legs, calc_ema, calc_atr, EMA_PERIOD, ATR_PERIOD
from src.strategy.base import Signal
from src.strategy.two_batch import TwoBatchStrategy


def _find_turn_up(ema: list, start: int, end: int) -> Optional[int]:
    if start < 1 or start >= len(ema):
        return None
    end = min(end, len(ema) - 1)
    prev = 'down'
    for i in range(start, end + 1):
        if ema[i - 1] is None or ema[i] is None:
            prev = 'down'; continue
        ndd = 'up' if ema[i] > ema[i - 1] else ('down' if ema[i] < ema[i - 1] else prev)
        if prev == 'down' and ndd == 'up':
            return i
        prev = ndd
    return None


def _find_turn_down(ema: list, start: int, end: int) -> Optional[int]:
    if start < 1 or start >= len(ema):
        return None
    end = min(end, len(ema) - 1)
    prev = 'up'
    for i in range(start, end + 1):
        if ema[i - 1] is None or ema[i] is None:
            prev = 'up'; continue
        ndd = 'down' if ema[i] < ema[i - 1] else ('up' if ema[i] > ema[i - 1] else prev)
        if prev == 'up' and ndd == 'down':
            return i
        prev = ndd
    return None


def judge_startup(symbol: str, bars: list, disp_min: float, pull_max: int = 6) -> List[Signal]:
    """
    判断 symbol 最近有效段处于哪个阶段，返回需要补进场的 Signal 列表。
    返回空列表 = 等下一个段。
    """
    if len(bars) < EMA_PERIOD + 2:
        return []
    closes = [b["c"] for b in bars]
    ema = calc_ema(closes, EMA_PERIOD)
    atr = calc_atr(bars, ATR_PERIOD)
    n = len(bars)

    legs = find_fast_legs(bars, min_disp=disp_min)
    if not legs:
        return []

    direction, si, ei = legs[-1]
    a = atr[ei] or atr[si] or 1
    e_start = ema[si] if ema[si] is not None else 0
    e_end = ema[ei] if ema[ei] is not None else 0
    disp = abs(e_end - e_start) / a  # 已由 find_fast_legs(min_disp) 前置过滤

    # ① 段未结束（段结束就是最后一根）
    if ei >= n - 1:
        return []

    if direction == "LONG":
        ft = _find_turn_up(ema, ei + 1, n - 1)
        H = max(bars[k]["h"] for k in range(si, ei + 1))
        L = min(bars[k]["l"] for k in range(si, ei + 1))
        if ft is None:
            # ② 回调中，拐头未出
            return []
        if ft - ei > pull_max:
            # 回调根数超限，不符合定稿（与 on_bar 一致），跳过
            return []
        entry = bars[ft]["c"]
        low1 = min(bars[k]["l"] for k in range(ei, ft + 1))
        cur_low = min(bars[k]["l"] for k in range(ft, n))
        cur_high = max(bars[k]["h"] for k in range(ft, n))
        # ⑥ 已摸 H 或破 L（段终结）
        if cur_high >= H or cur_low <= L:
            return []
        # ⑤ 已破 low1 → 直接进 70%
        if cur_low < low1:
            return [Signal(symbol=symbol, direction="LONG", entry_price=entry,
                           low1=low1, seg_high=H, seg_low=L, seg_disp=disp,
                           pull=ft - ei, bar_time=bars[ft]["t"], atr=a,
                           force_seventy=True)]
        # ③/④ 拐头后未破 low1 → 建第一批
        return [Signal(symbol=symbol, direction="LONG", entry_price=entry,
                       low1=low1, seg_high=H, seg_low=L, seg_disp=disp,
                       pull=ft - ei, bar_time=bars[ft]["t"], atr=a,
                       force_seventy=False)]
    else:  # SHORT
        ft = _find_turn_down(ema, ei + 1, n - 1)
        H = max(bars[k]["h"] for k in range(si, ei + 1))
        L = min(bars[k]["l"] for k in range(si, ei + 1))
        if ft is None:
            return []
        if ft - ei > pull_max:
            return []
        entry = bars[ft]["c"]
        high1 = max(bars[k]["h"] for k in range(ei, ft + 1))
        cur_high = max(bars[k]["h"] for k in range(ft, n))
        cur_low = min(bars[k]["l"] for k in range(ft, n))
        if cur_low <= L or cur_high >= H:
            return []
        if cur_high > high1:
            return [Signal(symbol=symbol, direction="SHORT", entry_price=entry,
                           low1=high1, seg_high=H, seg_low=L, seg_disp=disp,
                           pull=ft - ei, bar_time=bars[ft]["t"], atr=a,
                           force_seventy=True)]
        return [Signal(symbol=symbol, direction="SHORT", entry_price=entry,
                       low1=high1, seg_high=H, seg_low=L, seg_disp=disp,
                       pull=ft - ei, bar_time=bars[ft]["t"], atr=a,
                       force_seventy=False)]

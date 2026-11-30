# -*- coding: utf-8 -*-
"""
信号状态机（冷启动 + 正常信号识别共用）。

核心思想：拿到「最近一个有效段(dip>=3)」，判断它现在走到哪个阶段，
决定「该不该开仓、开多少」。冷启动和 on_bar 用的是同一套判定，避免各自为政。
...
"""
from typing import List, Optional

from src.strategy.indicators import find_fast_legs, calc_ema, calc_atr, EMA_PERIOD, ATR_PERIOD
from src.strategy.base import Signal


def _ema_turn_up_at(ema, i):
    return (i >= 2 and ema[i] is not None and ema[i-1] is not None
            and ema[i-2] is not None
            and ema[i-1] <= ema[i-2] and ema[i] > ema[i-1])


def _ema_turn_down_at(ema, i):
    return (i >= 2 and ema[i] is not None and ema[i-1] is not None
            and ema[i-2] is not None
            and ema[i-1] >= ema[i-2] and ema[i] < ema[i-1])


def _find_turn(ema, start, end, up):
    end = min(end, len(ema) - 1)
    for i in range(start, end + 1):
        if up and _ema_turn_up_at(ema, i):
            return i
        if not up and _ema_turn_down_at(ema, i):
            return i
    return None


def evaluate_entry(symbol, bars, disp_min, pull_max=6):
    if len(bars) < EMA_PERIOD + 2:
        return None
    ema = calc_ema([b["c"] for b in bars], EMA_PERIOD)
    atr = calc_atr(bars, ATR_PERIOD)
    n = len(bars)
    legs = find_fast_legs(bars, min_disp=disp_min)
    if not legs:
        return None
    direction, si, ei = legs[-1]
    if ei >= n - 1:
        return None
    H = max(bars[k]["h"] for k in range(si, ei + 1))
    L = min(bars[k]["l"] for k in range(si, ei + 1))
    a = atr[ei] or atr[si] or 1
    if direction == "LONG":
        return _evaluate_long(symbol, bars, ema, si, ei, H, L, a, pull_max, n)
    return _evaluate_short(symbol, bars, ema, si, ei, H, L, a, pull_max, n)


def _evaluate_long(symbol, bars, ema, si, ei, H, L, a, pull_max, n):
    ft = _find_turn(ema, ei + 1, n - 1, True)
    if ft is None:
        return None
    if ft - ei > pull_max:
        return None
    entry = bars[ft]["c"]
    low1 = min(bars[k]["l"] for k in range(ei, ft + 1))
    e_start = ema[si] if ema[si] is not None else 0
    e_end = ema[ei] if ema[ei] is not None else 0
    disp = abs(e_end - e_start) / a
    cur_low = min(bars[k]["l"] for k in range(ft, n))
    cur_high = max(bars[k]["h"] for k in range(ft, n))
    if cur_high >= H or cur_low <= L:
        return None
    if cur_low >= low1:
        return Signal(symbol=symbol, direction="LONG", entry_price=entry,
                      low1=low1, seg_high=H, seg_low=L, seg_disp=disp,
                      pull=ft - ei, bar_time=bars[ft]["t"], atr=a,
                      force_seventy=False)
    ft2 = _find_turn(ema, ft + 1, n - 1, True)
    if ft2 is None:
        return Signal(symbol=symbol, direction="LONG", entry_price=entry,
                      low1=low1, seg_high=H, seg_low=L, seg_disp=disp,
                      pull=ft - ei, bar_time=bars[ft]["t"], atr=a,
                      force_seventy=True)
    low2_cand = min(bars[k]["l"] for k in range(ft + 1, ft2 + 1))
    if low2_cand < low1:
        if cur_low < low2_cand:
            return None
        return Signal(symbol=symbol, direction="LONG", entry_price=entry,
                      low1=low1, seg_high=H, seg_low=L, seg_disp=disp,
                      pull=ft - ei, bar_time=bars[ft]["t"], atr=a,
                      force_seventy=True)
    return Signal(symbol=symbol, direction="LONG", entry_price=entry,
                  low1=low1, seg_high=H, seg_low=L, seg_disp=disp,
                  pull=ft - ei, bar_time=bars[ft]["t"], atr=a,
                  force_seventy=True)


def _evaluate_short(symbol, bars, ema, si, ei, H, L, a, pull_max, n):
    ft = _find_turn(ema, ei + 1, n - 1, False)
    if ft is None:
        return None
    if ft - ei > pull_max:
        return None
    entry = bars[ft]["c"]
    high1 = max(bars[k]["h"] for k in range(ei, ft + 1))
    e_start = ema[si] if ema[si] is not None else 0
    e_end = ema[ei] if ema[ei] is not None else 0
    disp = abs(e_end - e_start) / a
    cur_high = max(bars[k]["h"] for k in range(ft, n))
    cur_low = min(bars[k]["l"] for k in range(ft, n))
    if cur_low <= L or cur_high >= H:
        return None
    if cur_high <= high1:
        return Signal(symbol=symbol, direction="SHORT", entry_price=entry,
                      low1=high1, seg_high=H, seg_low=L, seg_disp=disp,
                      pull=ft - ei, bar_time=bars[ft]["t"], atr=a,
                      force_seventy=False)
    ft2 = _find_turn(ema, ft + 1, n - 1, False)
    if ft2 is None:
        return Signal(symbol=symbol, direction="SHORT", entry_price=entry,
                      low1=high1, seg_high=H, seg_low=L, seg_disp=disp,
                      pull=ft - ei, bar_time=bars[ft]["t"], atr=a,
                      force_seventy=True)
    high2_cand = max(bars[k]["h"] for k in range(ft + 1, ft2 + 1))
    if high2_cand > high1:
        if cur_high > high2_cand:
            return None
        return Signal(symbol=symbol, direction="SHORT", entry_price=entry,
                      low1=high1, seg_high=H, seg_low=L, seg_disp=disp,
                      pull=ft - ei, bar_time=bars[ft]["t"], atr=a,
                      force_seventy=True)
    return Signal(symbol=symbol, direction="SHORT", entry_price=entry,
                  low1=high1, seg_high=H, seg_low=L, seg_disp=disp,
                  pull=ft - ei, bar_time=bars[ft]["t"], atr=a,
                  force_seventy=True)


def judge_startup(symbol, bars, disp_min, pull_max=6):
    sig = evaluate_entry(symbol, bars, disp_min, pull_max)
    return [sig] if sig is not None else []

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


def _find_first_break_turn(ema, bars, ft, end, up, level):
    """找到「第一次破位后的拐头」。

    从第一次拐头 ft 之后逐个找后续拐头，返回第一个满足条件的拐头索引：
      - 做多(up=True , level=low1 )：该拐头区间(ft+1..t)内价格已跌破 low1
      - 做空(up=False, level=high1)：该拐头区间(ft+1..t)内价格已涨破 high1

    low2/high2 的定义：不是「ft 之后第一个拐头」，而是「第一次跌破 low1 / 涨破 high1
    的那个拐头」。因为第二次、第三次拐头可能都没破 low1，直到某次（如第7次）才破，
    那这一次才是定 low2 的拐头。

    返回 None 表示「一直到最后一次拐头都没破位」，此时不产生 low2。
    """
    i = ft
    while True:
        t = _find_turn(ema, i + 1, end, up)
        if t is None:
            return None
        if up:
            # 做多：该拐头区间(ft+1..t)最低是否已跌破 level(=low1)
            lo = min(bars[k]["l"] for k in range(ft + 1, t + 1))
            if lo < level:
                return t
        else:
            # 做空：该拐头区间(ft+1..t)最高是否已涨破 level(=high1)
            hi = max(bars[k]["h"] for k in range(ft + 1, t + 1))
            if hi > level:
                return t
        i = t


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
    # 已破 low1：find the turn that first broke low1，确定 low2。
    # low2 = min(low[ft+1 .. t_break])，其中 t_break 是「第一次跌破 low1 的拐头」。
    # 注意不能简单取「ft 之后第一个拐头」当 ft2 —— 第二次、第三次拐头可能都没破 low1，
    # 要一直找到第一次破位的那次拐头（BLUR 实盘：第 2~6 次拐头都没破，第 7 次才破）。
    t_break = _find_first_break_turn(ema, bars, ft, n - 1, True, low1)
    if t_break is None:
        # 一直到最后一次拐头都没破 low1（虽然 cur_low < low1 说明已破，但没在拐头处破，
        # 即破位发生在最后一根 K 线且尚无后续拐头确认）→ 保守开 70%，止损由 low1 演化。
        return Signal(symbol=symbol, direction="LONG", entry_price=entry,
                      low1=low1, seg_high=H, seg_low=L, seg_disp=disp,
                      pull=ft - ei, bar_time=bars[ft]["t"], atr=a,
                      force_seventy=True)
    low2 = min(bars[k]["l"] for k in range(ft + 1, t_break + 1))
    # 二次破位失效：破了 low1 之后，若当前价又跌破 low2（第二次破位），
    # 说明「破 low1 后继续下跌」，信号失效，不再开仓（避免接到下跌中继的刀）。
    if cur_low < low2:
        return None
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
    # 已破 high1：找第一次涨破 high1 的拐头，确定 high2。
    t_break = _find_first_break_turn(ema, bars, ft, n - 1, False, high1)
    if t_break is None:
        return Signal(symbol=symbol, direction="SHORT", entry_price=entry,
                      low1=high1, seg_high=H, seg_low=L, seg_disp=disp,
                      pull=ft - ei, bar_time=bars[ft]["t"], atr=a,
                      force_seventy=True)
    high2 = max(bars[k]["h"] for k in range(ft + 1, t_break + 1))
    # 二次破位失效（做空镜像）：破了 high1 后又涨破 high2 → 失效。
    if cur_high > high2:
        return None
    return Signal(symbol=symbol, direction="SHORT", entry_price=entry,
                  low1=high1, seg_high=H, seg_low=L, seg_disp=disp,
                  pull=ft - ei, bar_time=bars[ft]["t"], atr=a,
                  force_seventy=True)


def judge_startup(symbol, bars, disp_min, pull_max=6):
    sig = evaluate_entry(symbol, bars, disp_min, pull_max)
    return [sig] if sig is not None else []

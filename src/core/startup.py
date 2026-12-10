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


def evaluate_entry(symbol, bars, disp_min, pull_max=6, max_amplitude_pct=0.30,
                    move_r=0.05):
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
    # 段振幅过滤：段空间比例 (H-L)/L 超过 30% 则过滤，不做该信号（做多/做空统一口径）
    if L > 0 and (H - L) / L > max_amplitude_pct:
        return None
    a = atr[ei] or atr[si] or 1
    if direction == "LONG":
        return _evaluate_long(symbol, bars, ema, si, ei, H, L, a, pull_max, n, move_r)
    return _evaluate_short(symbol, bars, ema, si, ei, H, L, a, pull_max, n, move_r)


def _evaluate_long(symbol, bars, ema, si, ei, H, L, a, pull_max, n, move_r=0.05):
    ft = _find_turn(ema, ei + 1, n - 1, True)
    if ft is None:
        return None
    if ft - ei > pull_max:
        return None
    entry = bars[ft]["c"]
    # 开仓价平移（做多=下移）：moved_entry = entry − move_r×span，span=H−L。
    # 只影响对外输出给 Signal 的 entry_price（及其衍生：第二批止盈=此价），
    # 内部所有「收复/破位/止损」判断仍用原始 entry，不混淆信号状态机语义。
    moved_entry = entry - move_r * (H - L)
    low1 = min(bars[k]["l"] for k in range(ei, ft + 1))
    e_start = ema[si] if ema[si] is not None else 0
    e_end = ema[ei] if ema[ei] is not None else 0
    disp = abs(e_end - e_start) / a
    cur_low = min(bars[k]["l"] for k in range(ft, n))
    cur_high = max(bars[k]["h"] for k in range(ft, n))
    if cur_high >= H or cur_low <= L:
        return None
    if cur_low >= low1:
        return Signal(symbol=symbol, direction="LONG", entry_price=moved_entry,
                      raw_entry=entry,
                      low1=low1, seg_high=H, seg_low=L, seg_disp=disp,
                      pull=ft - ei, bar_time=bars[ft]["t"], atr=a,
                      force_seventy=False)
    # 已破 low1：先判断「破 low1 之后是否已经收复过 entry」。
    # 收复 = 从「第一次跌破 low1」那根 K 线起到当前，存在某根 high >= entry。
    # 若已收复，说明这个信号已经走过「破低→加第二批→收复→减仓」的完整生命周期，
    # 现在只剩 30% 底仓 + 止损 low1∓0.5ATR 的形态，冷启动应按已减仓处理，
    # 而不是 force_seventy 开 70%（否则重仓+宽止损进场，资金风险）。
    _break_idx = None
    for _k in range(ft, n):
        if bars[_k]["l"] < low1:
            _break_idx = _k
            break
    if _break_idx is not None:
        # 收复观察窗口从「破 low1 那根之后」开始（_break_idx+1），排除「同一根 K 线内
        # 先破 low1 又拉回 entry」的瞬时假象，让「收复」是真正的「破位后下一根才回到 entry」。
        # 找到「第一次收复 entry」的那根 K 线 index，记下它，供后续检查「收复后是否又被止损」。
        _recover_idx = None
        for _k in range(_break_idx + 1, n):
            if bars[_k]["h"] >= entry:
                _recover_idx = _k
                break
        if _recover_idx is not None:
            # 关键修复（TRUMPUSDT 实锤）：recovered 信号表示「已破 low1 又收复 entry → 已减仓，
            # 只剩 30% 底仓 + 止损 entry−0.3×span（R 基线，替代旧 low1−0.5ATR）」。但冷启动时
            # 若这个底仓在「收复之后」又跌破了它自己的止损线（entry−0.3×span），说明该底仓
            # 早就该在持仓中被打止损离场了。冷启动若还按 recovered 重新接回，等于接一根已经
            # 断掉的线，是错的。这里从「收复那根之后」扫到当前，若存在 low < entry−0.3×span，
            # 放弃信号（返回 None）。注意此 R 值须与 strategy.reduce_stop_r(=0.3) 保持一致。
            recovered_stop = entry - 0.3 * (H - L)
            for _k in range(_recover_idx + 1, n):
                if bars[_k]["l"] < recovered_stop:
                    return None  # 收复后的底仓已跌破产止损线，放弃信号
            return Signal(symbol=symbol, direction="LONG", entry_price=moved_entry,
                          raw_entry=entry,
                          low1=low1, seg_high=H, seg_low=L, seg_disp=disp,
                          pull=ft - ei, bar_time=bars[ft]["t"], atr=a,
                          force_seventy=False, recovered=True)
    # 未收复：find the turn that first broke low1，确定 low2。
    # low2 = min(low[ft+1 .. t_break])，其中 t_break 是「第一次跌破 low1 的拐头」。
    # 注意不能简单取「ft 之后第一个拐头」当 ft2 —— 第二次、第三次拐头可能都没破 low1，
    # 要一直找到第一次破位的那次拐头（BLUR 实盘：第 2~6 次拐头都没破，第 7 次才破）。
    t_break = _find_first_break_turn(ema, bars, ft, n - 1, True, low1)
    if t_break is None:
        # 一直到最后一次拐头都没破 low1（虽然 cur_low < low1 说明已破，但没在拐头处破，
        # 即破位发生在最后一根 K 线且尚无后续拐头确认）→ 保守开 70%，止损由 low1 演化。
        return Signal(symbol=symbol, direction="LONG", entry_price=moved_entry,
                      raw_entry=entry,
                      low1=low1, seg_high=H, seg_low=L, seg_disp=disp,
                      pull=ft - ei, bar_time=bars[ft]["t"], atr=a,
                      force_seventy=True)
    low2 = min(bars[k]["l"] for k in range(ft + 1, t_break + 1))
    # 二次破位失效：破了 low1 之后，若当前价又跌破 low2（第二次破位），
    # 说明「破 low1 后继续下跌」，信号失效，不再开仓（避免接到下跌中继的刀）。
    if cur_low < low2:
        return None
    return Signal(symbol=symbol, direction="LONG", entry_price=moved_entry,
                  raw_entry=entry,
                  low1=low1, seg_high=H, seg_low=L, seg_disp=disp,
                  pull=ft - ei, bar_time=bars[ft]["t"], atr=a,
                  force_seventy=True)


def _evaluate_short(symbol, bars, ema, si, ei, H, L, a, pull_max, n, move_r=0.05):
    ft = _find_turn(ema, ei + 1, n - 1, False)
    if ft is None:
        return None
    if ft - ei > pull_max:
        return None
    entry = bars[ft]["c"]
    # 开仓价平移（做空=上移）：moved_entry = entry + move_r×span，span=H−L。
    # 只影响对外输出给 Signal 的 entry_price（及其衍生：第二批止盈=此价），
    # 内部所有「收复/破位/止损」判断仍用原始 entry。
    moved_entry = entry + move_r * (H - L)
    high1 = max(bars[k]["h"] for k in range(ei, ft + 1))
    e_start = ema[si] if ema[si] is not None else 0
    e_end = ema[ei] if ema[ei] is not None else 0
    disp = abs(e_end - e_start) / a
    cur_high = max(bars[k]["h"] for k in range(ft, n))
    cur_low = min(bars[k]["l"] for k in range(ft, n))
    if cur_low <= L or cur_high >= H:
        return None
    if cur_high <= high1:
        return Signal(symbol=symbol, direction="SHORT", entry_price=moved_entry,
                      raw_entry=entry,
                      low1=high1, seg_high=H, seg_low=L, seg_disp=disp,
                      pull=ft - ei, bar_time=bars[ft]["t"], atr=a,
                      force_seventy=False)
    # 已破 high1：先判断「破 high1 之后是否已经收复过 entry」。
    # 做空镜像：收复 = 从「第一次涨破 high1」那根 K 线起到当前，存在某根 low <= entry。
    # 已收复 → 按已减仓处理，只开 30% 底仓，止损 low1(=high1)+0.5ATR。
    _break_idx = None
    for _k in range(ft, n):
        if bars[_k]["h"] > high1:
            _break_idx = _k
            break
    if _break_idx is not None:
        # 同做多：收复观察窗口从「涨破 high1 那根之后」开始，排除同根 K 线内的瞬时假象。
        _recover_idx = None
        for _k in range(_break_idx + 1, n):
            if bars[_k]["l"] <= entry:
                _recover_idx = _k
                break
        if _recover_idx is not None:
            # 做空镜像（TRUMPUSDT 同源修复）：收复后的底仓止损 = entry+0.3×span（R 基线，替代
            # 旧 high1+0.5ATR）。若收复之后又涨破该止损线（high > entry+0.3×span），说明底仓
            # 已在该线被打止损，冷启动不应按 recovered 重新接回，放弃信号。
            # 注意此 R 值须与 strategy.reduce_stop_r(=0.3) 保持一致。
            recovered_stop = entry + 0.3 * (H - L)
            for _k in range(_recover_idx + 1, n):
                if bars[_k]["h"] > recovered_stop:
                    return None  # 收复后的底仓已涨破止损线，放弃信号
            return Signal(symbol=symbol, direction="SHORT", entry_price=moved_entry,
                          raw_entry=entry,
                          low1=high1, seg_high=H, seg_low=L, seg_disp=disp,
                          pull=ft - ei, bar_time=bars[ft]["t"], atr=a,
                          force_seventy=False, recovered=True)
    # 未收复：找第一次涨破 high1 的拐头，确定 high2。
    t_break = _find_first_break_turn(ema, bars, ft, n - 1, False, high1)
    if t_break is None:
        return Signal(symbol=symbol, direction="SHORT", entry_price=moved_entry,
                      raw_entry=entry,
                      low1=high1, seg_high=H, seg_low=L, seg_disp=disp,
                      pull=ft - ei, bar_time=bars[ft]["t"], atr=a,
                      force_seventy=True)
    high2 = max(bars[k]["h"] for k in range(ft + 1, t_break + 1))
    # 二次破位失效（做空镜像）：破了 high1 后又涨破 high2 → 失效。
    if cur_high > high2:
        return None
    return Signal(symbol=symbol, direction="SHORT", entry_price=moved_entry,
                  raw_entry=entry,
                  low1=high1, seg_high=H, seg_low=L, seg_disp=disp,
                  pull=ft - ei, bar_time=bars[ft]["t"], atr=a,
                  force_seventy=True)


def judge_startup(symbol, bars, disp_min, pull_max=6, max_amplitude_pct=0.30, move_r=0.05):
    sig = evaluate_entry(symbol, bars, disp_min, pull_max,
                         max_amplitude_pct=max_amplitude_pct, move_r=move_r)
    return [sig] if sig is not None else []

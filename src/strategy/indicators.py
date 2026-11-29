# -*- coding: utf-8 -*-
"""
技术指标计算（EMA / ATR / 段识别）。

从研究阶段 verify_fast_leg.py 移植，已通过端到端验证（EMA/ATR 手算精确一致）。
这是策略的地基，任何信号都依赖它，因此保持与研究口径完全一致，禁止改动。
"""
from typing import List, Optional

EMA_PERIOD = 20
ATR_PERIOD = 14

# 快速段阈值（与研究一致）
FAST_MIN_DISPLACEMENT = 0.6
FAST_MIN_SPEED = 0.12
FAST_MIN_RATIO = 0.7
FAST_MAX_REVERSE = 1


def calc_ema(closes: List[float], period: int) -> List[Optional[float]]:
    """EMA 序列，前 period-1 位为 None。"""
    n = len(closes)
    out: List[Optional[float]] = [None] * n
    if n < period:
        return out
    alpha = 2.0 / (period + 1)
    ema = sum(closes[:period]) / period
    out[period - 1] = ema
    for i in range(period, n):
        ema = closes[i] * alpha + ema * (1 - alpha)
        out[i] = ema
    return out


def calc_atr(bars, period: int) -> List[Optional[float]]:
    """ATR（Wilder），前 period 位为 None。bars: [{h,l,c},...]。"""
    n = len(bars)
    out: List[Optional[float]] = [None] * n
    if n <= period:
        return out
    trs = []
    for i in range(1, n):
        h, l, pc = bars[i]["h"], bars[i]["l"], bars[i - 1]["c"]
        trs.append(max(h - l, abs(h - pc), abs(l - pc)))
    if len(trs) < period:
        return out
    atr = sum(trs[:period]) / period
    out[period] = atr
    for i in range(period, len(trs)):
        atr = (atr * (period - 1) + trs[i]) / period
        out[i + 1] = atr
    return out


def find_fast_legs(bars, _interval=None, min_disp: float = 0.0) -> list:
    """
    找快速上涨/下跌段。返回 [(方向"LONG"/"SHORT", 起始idx, 结束idx), ...]。
    与 verify_fast_leg.py 完全一致。

    min_disp: 段位移下限（disp = abs(ema段末-ema段首)/ATR）。默认 0 = 不过滤，
    保持研究原口径；策略层调用时传 disp_min 前置过滤，只产出有效段。
    """
    closes = [b["c"] for b in bars]
    ema = calc_ema(closes, EMA_PERIOD)
    atr = calc_atr(bars, ATR_PERIOD)
    n = len(bars)

    # EMA 拐点
    i = EMA_PERIOD
    direction = None
    turns = []  # (idx, 'high'/'low')
    for i in range(EMA_PERIOD + 1, n):
        if ema[i] is None or ema[i - 1] is None:
            continue
        if ema[i] > ema[i - 1]:
            new_dir = 'up'
        elif ema[i] < ema[i - 1]:
            new_dir = 'down'
        else:
            new_dir = direction
        if direction is not None and new_dir is not None and new_dir != direction:
            if new_dir == 'up':
                turns.append((i - 1, 'low'))
            else:
                turns.append((i - 1, 'high'))
        direction = new_dir

    results = []
    for k in range(len(turns) - 1):
        idx_a, kind_a = turns[k]
        idx_b, kind_b = turns[k + 1]

        if kind_a == 'high' and kind_b == 'low':  # 下跌段
            seg_start, seg_end = idx_a, idx_b
            if seg_end - seg_start < 2:
                continue
            seg_len = seg_end - seg_start
            e_start, e_end = ema[seg_start], ema[seg_end]
            if e_start is None or e_end is None:
                continue
            ref_atr = atr[seg_end] or atr[seg_start]
            if ref_atr is None or ref_atr <= 0:
                continue
            D = (e_end - e_start) / ref_atr
            V = abs(D) / seg_len
            down_cnt, rev_cnt = 0, 0
            for j in range(seg_start + 1, seg_end + 1):
                if ema[j] < ema[j - 1]:
                    down_cnt += 1
                elif ema[j] > ema[j - 1]:
                    rev_cnt += 1
            ratio = down_cnt / seg_len
            if (D <= -FAST_MIN_DISPLACEMENT and V >= FAST_MIN_SPEED
                    and ratio >= FAST_MIN_RATIO and rev_cnt <= FAST_MAX_REVERSE):
                if min_disp > 0 and abs(D) < min_disp:
                    continue
                results.append(("SHORT", seg_start, seg_end))

        elif kind_a == 'low' and kind_b == 'high':  # 上涨段
            seg_start, seg_end = idx_a, idx_b
            if seg_end - seg_start < 2:
                continue
            seg_len = seg_end - seg_start
            e_start, e_end = ema[seg_start], ema[seg_end]
            if e_start is None or e_end is None:
                continue
            ref_atr = atr[seg_end] or atr[seg_start]
            if ref_atr is None or ref_atr <= 0:
                continue
            D = (e_end - e_start) / ref_atr
            V = abs(D) / seg_len
            up_cnt, rev_cnt = 0, 0
            for j in range(seg_start + 1, seg_end + 1):
                if ema[j] > ema[j - 1]:
                    up_cnt += 1
                elif ema[j] < ema[j - 1]:
                    rev_cnt += 1
            ratio = up_cnt / seg_len
            if (D >= FAST_MIN_DISPLACEMENT and V >= FAST_MIN_SPEED
                    and ratio >= FAST_MIN_RATIO and rev_cnt <= FAST_MAX_REVERSE):
                if min_disp > 0 and abs(D) < min_disp:
                    continue
                results.append(("LONG", seg_start, seg_end))

    return results

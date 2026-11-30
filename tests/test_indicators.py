# -*- coding: utf-8 -*-
"""
指标层测试：calc_ema / calc_atr。

EMA/ATR 是信号的地基，必须精确对齐研究口径，否则上游全错。
这里用手算的确定值断言，不依赖真实行情。
"""
from src.strategy.indicators import calc_ema, calc_atr, EMA_PERIOD, ATR_PERIOD


def test_calc_ema_returns_none_before_warmup():
    """前 period-1 位应为 None，第 period 位才有第一个 EMA。"""
    closes = [100.0] * 30
    ema = calc_ema(closes, EMA_PERIOD)
    assert len(ema) == len(closes)
    # 前 period-1 位 None
    assert all(e is None for e in ema[:EMA_PERIOD - 1])
    # 第 period 位 = 前 period 个收盘价的简单平均
    assert ema[EMA_PERIOD - 1] == 100.0


def test_calc_ema_flat_sequence():
    """完全平坦的序列，EMA 恒等于该值。"""
    closes = [50.0] * 50
    ema = calc_ema(closes, EMA_PERIOD)
    for e in ema[EMA_PERIOD - 1:]:
        assert abs(e - 50.0) < 1e-9


def test_calc_ema_monotonic_up_is_below_close():
    """上涨序列中，EMA 应始终低于当前 close（EMA 是滞后的）。"""
    closes = [100 + i * 2 for i in range(40)]
    ema = calc_ema(closes, EMA_PERIOD)
    for i in range(EMA_PERIOD - 1, len(closes)):
        assert ema[i] < closes[i]


def test_calc_ema_handles_short_sequence():
    """序列长度不足 period 时，全 None。"""
    ema = calc_ema([100.0, 101.0], EMA_PERIOD)
    assert all(e is None for e in ema)


def test_calc_atr_wilder_basic():
    """ATR 用 Wilder 平滑：前 period 位 None，之后递减衰减。"""
    bars = [{"h": 100.0, "l": 90.0, "c": 95.0}] * 40
    atr = calc_atr(bars, ATR_PERIOD)
    assert atr[ATR_PERIOD] is not None
    # 恒定 TR=10（h-l=10，且前后 close 不变，abs(h-pc)=5，abs(l-pc)=5，max=10）
    assert abs(atr[ATR_PERIOD] - 10.0) < 1e-6


def test_calc_atr_short_returns_none():
    bars = [{"h": 100.0, "l": 90.0, "c": 95.0}] * 3
    atr = calc_atr(bars, ATR_PERIOD)
    assert all(a is None for a in atr)

# -*- coding: utf-8 -*-
"""
构造受控 K 线序列的 helper，供信号状态机测试使用。

目标是能确定性地产出「快速上涨段 → 第一次拐头 → 各种边界/分支」的
K 线，精确触发 evaluate_entry 的每条分支，而不用依赖真实行情。

K 线格式与 market.get_klines 一致：
  {"t": openTime_ms, "o": open, "h": high, "l": low, "c": close, "v": volume}
"""
from typing import List, Dict, Optional


def bar(t_ms: int, o: float, h: float, l: float, c: float, v: float = 1.0) -> dict:
    """单根 K 线。"""
    return {"t": t_ms, "o": o, "h": h, "l": l, "c": c, "v": v}


def make_bars(closes: List[float], interval_ms: int = 300000,
              t_start: int = 1700000000000,
              hl_spread: float = 0.0) -> List[dict]:
    """
    从收盘价序列构造 K 线序列（旧→新）。

    每根 K 线：o=前一根 close（首根用自身 close），c=当前 close，
    h=max(o,c)+hl_spread，l=min(o,c)-hl_spread。

    hl_spread: 影线缓冲，默认 0（影线紧贴实体），测试时可放大来触发
    「摸高/破低」这类 K 线 high/low 判定。
    """
    bars = []
    for i, c in enumerate(closes):
        o = closes[i - 1] if i > 0 else c
        h = max(o, c) + hl_spread
        l = min(o, c) - hl_spread
        bars.append(bar(t_start + i * interval_ms, o, h, l, c))
    return bars


def ramp_then_pull(levels: List[float], n_up: int, n_down: int,
                   step_up: float = 10.0, step_down: float = 2.0,
                   **kw) -> List[dict]:
    """
    构造「上涨 n_up 根 + 下跌 n_down 根」的典型走势。

    levels: 起始价格锚。实际生成 = 连续上涨（每根 +step_up）→ 连续回调（每根 -step_down）。
    """
    closes = list(levels)
    base = levels[-1]
    for _ in range(n_up):
        base += step_up
        closes.append(base)
    for _ in range(n_down):
        base -= step_down
        closes.append(base)
    return make_bars(closes, **kw)


def monotonic_up(n: int, start: float = 100.0, step: float = 5.0,
                 interval_ms: int = 300000, **kw) -> List[dict]:
    """连续上涨 n 根（用于构造快速上涨段）。"""
    closes = [start + i * step for i in range(n + 1)]
    return make_bars(closes, interval_ms=interval_ms, **kw)

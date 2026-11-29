# -*- coding: utf-8 -*-
"""
K 线缓存 + 预热/增量管理（从旧程序 trader.py 精准提炼，口径一致）。

解决「数据层前置工作」的三个核心问题（避坑清单 #1/#2/#4）：

1. 预热（warmup）
   启动时全量拉 WARMUP_LIMIT 根历史 K 线，重建 EMA/ATR 状态。
   不预热的话 EMA 前 period-1 位是 None，算不出有效信号。

2. 增量拉取（incremental）
   后续每轮只拉「缓存水位 last_t 之后」的新 K 线（startTime = last_t + 1，
   limit 取小值），而非每轮全量重拉，省流量省限频。

3. 只缓存已收盘 K 线（closed-only）
   进行中的那根 K 线（closeTime > now）其 close 是实时快照，非最终收盘价，
   若缓存会污染 EMA/拐头状态。所以只收「已收盘」的根，进行中的根本轮丢弃，
   等它下轮收盘后再以准确值进入。

线程安全：所有缓存读写加锁（币池刷新会并发访问）。
"""
import threading
import time
from typing import Dict, List, Optional


def interval_to_ms(interval: str) -> int:
    """把 '5m' / '1h' / '1d' 之类的周期字符串转成毫秒。"""
    unit = interval[-1].lower()
    num = int(interval[:-1])
    mult = {"m": 60_000, "h": 3_600_000, "d": 86_400_000,
            "w": 604_800_000, "s": 1_000}
    return num * mult.get(unit, 60_000)


class DataStore:
    """每币一份滑动窗口缓存，旧→新，只保留 window_size 根。"""

    def __init__(self, window_size: int = 300):
        self.window_size = window_size
        self._cache: Dict[str, List[dict]] = {}
        self._lock = threading.Lock()

    # ── 缓存水位（增量拉取的起点） ──
    def last_bar_time(self, symbol: str) -> Optional[int]:
        """该币缓存里最后一根 K 线的 openTime（ms）。无缓存返回 None。"""
        with self._lock:
            bars = self._cache.get(symbol)
            if not bars:
                return None
            return bars[-1]["t"]

    def has_symbol(self, symbol: str) -> bool:
        with self._lock:
            return symbol in self._cache

    # ── 写入（去重 + 只收已收盘 + 滑窗） ──
    def add_bars(self, symbol: str, bars: List[dict],
                 bar_interval_ms: int) -> int:
        """
        把增量 K 线按 openTime 去重后追加进缓存。bars 须旧→新。

        只收「已收盘」的根：openTime + bar_interval_ms <= now 才收，
        进行中的根本轮丢弃（等它下轮收盘后再以准确值进入）。

        返回实际新增的根数。
        """
        if not bars:
            return 0
        now_ms = int(time.time() * 1000)
        with self._lock:
            existing = self._cache.setdefault(symbol, [])
            last_t = existing[-1]["t"] if existing else 0
            added = 0
            for b in bars:
                # 只收已收盘的根（进行中的本轮丢弃）
                if b["t"] + bar_interval_ms > now_ms:
                    continue
                # 去重：只收比缓存最新更晚的根
                if b["t"] > last_t:
                    existing.append(b)
                    last_t = b["t"]
                    added += 1
            # 滑出最旧的，控制内存
            if len(existing) > self.window_size:
                del existing[:len(existing) - self.window_size]
            return added

    # ── 预热（全量填充，含历史根一次性写入） ──
    def warmup(self, symbol: str, bars: List[dict]) -> None:
        """
        预热：把历史全量 K 线一次性写入缓存（旧→新）。
        历史根已全部收盘，无需 closeTime 过滤；但统一走 add_bars 的剪裁。
        """
        with self._lock:
            self._cache[symbol] = bars[-self.window_size:] if bars else []

    def get_bars(self, symbol: str) -> List[dict]:
        with self._lock:
            return list(self._cache.get(symbol, []))

    def clear_symbol(self, symbol: str) -> None:
        with self._lock:
            self._cache.pop(symbol, None)

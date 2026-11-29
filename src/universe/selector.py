# -*- coding: utf-8 -*-
"""
币池筛选：按 24h 成交额（USDT）选出监控币池。

架构要点：币池是「快照」，带缓存 + 时间戳，避免每次全量拉取。
"""
import time
from typing import List

from src.exchange import market


class UniverseSelector:
    def __init__(self, min_volume_usdt: float = 20_000_000,
                 max_symbols: int = 120,
                 rescan_interval: int = 14400):
        self.min_volume = min_volume_usdt
        self.max_symbols = max_symbols
        self.rescan_interval = rescan_interval
        self._symbols: List[str] = []
        self._last_scan_ts = 0.0

    def _rescan(self) -> List[str]:
        volumes = market.get_24hr_tickers()
        # 真实可交易合约（TRADING 的 USDT 永续）白名单，用于过滤 ticker 里的
        # 幽灵合约（如主网有但测试网没有的股票代币 SOXL/NVDA/QQQ 等）
        tradable = set(market.get_all_usdt_perpetuals())
        # 按成交额降序
        ranked = sorted(volumes.items(), key=lambda x: x[1], reverse=True)
        selected = []
        for symbol, vol in ranked:
            if symbol not in tradable:
                continue  # 不存在的合约，跳过
            if vol >= self.min_volume:
                selected.append(symbol)
            if len(selected) >= self.max_symbols:
                break
        return selected

    def get_symbols(self, force: bool = False) -> List[str]:
        """返回当前币池。若缓存过期或 force，则重新扫描。"""
        if force or not self._symbols or time.time() - self._last_scan_ts >= self.rescan_interval:
            try:
                self._symbols = self._rescan()
                self._last_scan_ts = time.time()
                print(f"  [UNIVERSE] 币池刷新：{len(self._symbols)} 个币")
            except Exception as e:
                print(f"  [UNIVERSE] 币池刷新失败 {e}，用旧币池")
        return self._symbols

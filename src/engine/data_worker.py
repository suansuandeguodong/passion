# -*- coding: utf-8 -*-
"""
数据拉取 worker：预热 + 精确增量拉取，推入 kline_queue。

对齐旧程序 trader.py 的经验，但增量拉取改为「严格对齐 K 线整数倍」：
  1. 预热（warmup）：首次遇到某币时，全量拉 warmup_limit 根历史 K 线，
     一次性写入 DataStore，重建 EMA/ATR 状态。
  2. 精确增量（incremental）：之后每轮用 startTime/endTime 精确圈定
     「刚收盘的那一根」K 线（当前时间向下取整到 bar 整数倍，再往前一个周期），
     只拉这一根，省流量省限频。
  3. 只缓存已收盘（closed-only）：DataStore.add_bars 只收已收盘的根。
  4. 周期节奏：每 bar 周期拉一次（5m 周期 = 每 5 分钟拉一次）。

断网漏根兜底：若检测到「缓存水位」与「刚收盘这根」之间有缺口（说明中间漏了根），
补一次 startTime=水位+1 的增量拉取把缺口补上，保证窗口连续正确。
"""
import queue
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import Callable, List

from src.exchange import market
from src.core.data_store import DataStore, interval_to_ms


class DataWorker(threading.Thread):
    def __init__(self, symbols_provider: Callable[[], List[str]],
                 interval: str, warmup_limit: int,
                 data_store: DataStore,
                 kline_queue: queue.Queue,
                 max_workers: int = 20, batch_size: int = 25,
                 batch_interval: float = 1.5,
                 stop_event: threading.Event = None):
        super().__init__(daemon=True)
        self.symbols_provider = symbols_provider
        self.interval = interval
        self.bar_interval_ms = interval_to_ms(interval)
        self.warmup_limit = warmup_limit
        self.data_store = data_store
        self.kline_queue = kline_queue
        self.max_workers = max_workers
        self.batch_size = batch_size
        self.batch_interval = batch_interval
        self.stop_event = stop_event or threading.Event()

    def _closed_bar_open_time(self, now_ms: int) -> int:
        """当前时刻「刚收盘那一根」K 线的 openTime（毫秒）。

        now 向下取整到 bar 整数倍，再往前一个周期——因为「当前正在走」
        的那根还没收盘，它前面那根才是刚收盘的完整根。
        """
        return (now_ms // self.bar_interval_ms) * self.bar_interval_ms - self.bar_interval_ms

    # ── 拉取单币：区分预热 / 精确增量 ──
    def _fetch_one(self, symbol: str):
        try:
            now_ms = int(time.time() * 1000)
            last_t = self.data_store.last_bar_time(symbol)
            if last_t is None:
                # 首次遇到：全量预热
                bars = market.get_klines(symbol, self.interval,
                                         limit=self.warmup_limit)
                self.data_store.warmup(symbol, bars)
            else:
                # 精确增量：圈定「刚收盘那一根」
                closed_open = self._closed_bar_open_time(now_ms)
                if closed_open <= last_t:
                    # 刚收盘那根还没到（或已收过），本轮无需拉
                    pass
                else:
                    # 检测断网漏根：水位应= closed_open - 1个周期；若有缺口先补
                    expect_prev = closed_open - self.bar_interval_ms
                    if last_t < expect_prev:
                        bars = market.get_klines(symbol, self.interval,
                                                 limit=10,
                                                 start_time=last_t + 1)
                        self.data_store.add_bars(symbol, bars, self.bar_interval_ms)
                    # 精确拉刚收盘这一根
                    bars = market.get_klines(symbol, self.interval,
                                             limit=1,
                                             start_time=closed_open,
                                             end_time=closed_open + self.bar_interval_ms - 1)
                    self.data_store.add_bars(symbol, bars, self.bar_interval_ms)
            # 把完整窗口快照发给信号端
            full = self.data_store.get_bars(symbol)
            if full:
                self.kline_queue.put((symbol, full))
        except Exception as e:
            print(f"  [DATA] {symbol} 拉取失败: {e}")

    def run(self):
        while not self.stop_event.is_set():
            symbols = self.symbols_provider()
            if not symbols:
                time.sleep(5)
                continue
            # 分批并发拉取
            for i in range(0, len(symbols), self.batch_size):
                if self.stop_event.is_set():
                    return
                batch = symbols[i:i + self.batch_size]
                with ThreadPoolExecutor(max_workers=self.max_workers) as ex:
                    futures = [ex.submit(self._fetch_one, s) for s in batch]
                    for _ in as_completed(futures):
                        pass
                time.sleep(self.batch_interval)
            # 一轮拉完，等下一个 bar 周期
            print(f'  [数据] 本轮拉取 {len(symbols)} 币完成，等待下一根 {self.interval} K线', flush=True)
            time.sleep(self._cycle_seconds())

    def _cycle_seconds(self) -> float:
        """每轮拉取间隔 = 一个 bar 周期（5m 周期 = 每 5 分钟拉一次）。"""
        return self.bar_interval_ms / 1000.0

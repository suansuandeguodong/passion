# -*- coding: utf-8 -*-
"""
信号识别 worker：流式消费 kline_queue，judge 线程池并发。

架构（生产者-消费者流式）：
  - DataWorker（生产者）：随拉到随 put 进 kline_queue
  - SignalWorker（judge 池）：并发从 kline_queue 取币，做两件事：
      1. on_bar：找新开仓信号 → signal_queue
      2. on_bar_position：对已有持仓做收盘驱动管理 → action_queue
  - ExecWorker（下单）：串行消费 signal_queue（开仓）+ action_queue（调仓）

并发安全：
  - strategy.on_bar 是无状态纯函数，judge 并发安全。
  - on_bar_position 只「读」State 里的 Trade 状态（不写），产出 Action，
    写操作统一由 ExecWorker 串行完成，因此无数据竞争。
"""
import queue
import threading
from concurrent.futures import ThreadPoolExecutor

from src.strategy.indicators import calc_ema, calc_atr, EMA_PERIOD, ATR_PERIOD


class SignalWorker(threading.Thread):
    def __init__(self, kline_queue: queue.Queue, signal_queue: queue.Queue,
                 action_queue: queue.Queue, strategy, state=None,
                 judge_workers: int = 8,
                 stop_event: threading.Event = None):
        super().__init__(daemon=True)
        self.kline_queue = kline_queue
        self.signal_queue = signal_queue
        self.action_queue = action_queue
        self.strategy = strategy
        self.state = state
        self.judge_workers = judge_workers
        self.stop_event = stop_event or threading.Event()

    def _judge_one(self, symbol: str, bars: list):
        """判断单个币：开仓信号 + 持仓管理动作。CPU 密集，可并发。"""
        try:
            closes = [b["c"] for b in bars]
            ema = calc_ema(closes, EMA_PERIOD)
            atr = calc_atr(bars, ATR_PERIOD)

            # 1. 找新开仓信号
            sig = self.strategy.on_bar(symbol, bars, ema, atr)
            if sig is not None:
                print(f'  [信号] {symbol} {sig.direction} 拐头@{sig.entry_price:.6g} '
                      f'低点{sig.low1:.6g} disp={sig.seg_disp:.2f} pull={sig.pull}', flush=True)
                self.signal_queue.put(sig)

            # 2. 持仓管理（收盘驱动）：对该 symbol 的所有活跃持仓跑 on_bar_position
            if self.state is not None:
                for trade in self.state.trades.values():
                    if trade.state == "CLOSED" or trade.symbol != symbol:
                        continue
                    actions = self.strategy.on_bar_position(trade, bars, ema, atr)
                    for act in actions:
                        # 把 (trade, act) 一起投递给 exec_worker 执行
                        self.action_queue.put((trade.symbol, trade.direction, act))
        except Exception as e:
            print("  [SIGNAL] %s 识别异常: %s" % (symbol, e))

    def _judge_loop(self):
        """单个 judge 线程：持续从 kline_queue 取币判断，直到 stop。"""
        while not self.stop_event.is_set():
            try:
                item = self.kline_queue.get(timeout=1)
            except queue.Empty:
                continue
            symbol, bars = item
            self._judge_one(symbol, bars)

    def run(self):
        with ThreadPoolExecutor(max_workers=self.judge_workers) as pool:
            futures = [pool.submit(self._judge_loop) for _ in range(self.judge_workers)]
            while not self.stop_event.is_set():
                self.stop_event.wait(timeout=1)
            for f in futures:
                try:
                    f.result(timeout=5)
                except Exception:
                    pass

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

from src.core.logger import LifecycleLog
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
        # 打印去重：记录已打印过「识别日志」的 (symbol, direction, bar_time)。
        # 目的：满仓等待期间，同一拐头（bar_time 不变）的信号每根 K 线都被重新识别，
        # 若每次都 print + 写 lifecycle，会无限刷屏、无限堆积日志。这里只去重「打印/日志」，
        # 不去重「入队」——入队必须保持原样，才能让 exec 在仓位空出来后捕捉到还活着的信号；
        # exec 每 15 秒 get_nowait 清空队列，多入队几次无害。
        self._seen_signals = set()
        self._seen_lock = threading.Lock()

    def _judge_one(self, symbol: str, bars: list):
        """判断单个币：开仓信号 + 持仓管理动作。CPU 密集，可并发。"""
        try:
            closes = [b["c"] for b in bars]
            ema = calc_ema(closes, EMA_PERIOD)
            atr = calc_atr(bars, ATR_PERIOD)

            # 1. 找新开仓信号
            sig = self.strategy.on_bar(symbol, bars, ema, atr)
            if sig is not None:
                # 去重（根治「开仓后信号反复识别刷屏」）：若该 (symbol, direction, bar_time)
                # 已经开过仓（is_bar_opened），说明这是同一个拐头信号被重复识别，
                # 跳过 put/日志；但不影响下面的持仓管理（on_bar_position 仍要跑）。
                already = (self.state is not None and self.state.is_bar_opened(
                    symbol, sig.direction, getattr(sig, "bar_time", None)))
                if not already:
                    self.signal_queue.put(sig)
                    # 打印/日志去重：同一拐头 (symbol, direction, bar_time) 只打印一次，
                    # 避免满仓等待期间同一信号每根 K 线刷屏。入队仍每次执行（见 __init__ 注释）。
                    seen_key = (symbol, sig.direction, getattr(sig, "bar_time", None))
                    first_seen = False
                    with self._seen_lock:
                        if seen_key not in self._seen_signals:
                            self._seen_signals.add(seen_key)
                            first_seen = True
                    if first_seen:
                        print(f'  [信号] {symbol} {sig.direction} 拐头@{sig.entry_price:.6g} '
                              f'低点{sig.low1:.6g} disp={sig.seg_disp:.2f} pull={sig.pull}', flush=True)
                        LifecycleLog.log(symbol, sig.direction, "", "SIGNAL", "identified",
                                         preconditions="evaluate_entry 识别出开仓信号（段位移>=3 且回调<=6）",
                                         params={"entry": sig.entry_price, "low1": sig.low1,
                                                 "seg_high": sig.seg_high, "seg_low": sig.seg_low,
                                                 "seg_disp": sig.seg_disp, "pull": sig.pull,
                                                 "atr": sig.atr, "bar_time": sig.bar_time,
                                                 "force_seventy": sig.force_seventy,
                                                 "recovered": getattr(sig, "recovered", False)})

            # 2. 持仓管理（收盘驱动）：对该 symbol 的所有活跃持仓跑 on_bar_position
            if self.state is not None:
                for trade in self.state.trades.values():
                    if trade.state == "CLOSED" or trade.symbol != symbol:
                        continue
                    actions = self.strategy.on_bar_position(trade, bars, ema, atr)
                    for act in actions:
                        # 记录持仓管理动作的触发上下文（收盘价/最高最低/entry/low1 等）
                        last = bars[-1]
                        LifecycleLog.log(symbol, trade.direction, trade.trade_id,
                                         "ACTION_" + act.type, "raised",
                                         preconditions="on_bar_position 触发该动作",
                                         params={"close": last.get("c"), "high": last.get("h"),
                                                 "low": last.get("l"),
                                                 "entry": trade.entry_price, "low1": trade.low1,
                                                 "seg_high": trade.seg_high, "seg_low": trade.seg_low,
                                                 "current_stop": trade.current_stop,
                                                 "second_added": trade.second_added,
                                                 "second_reduced": trade.second_reduced,
                                                 "low2": trade.low2, "low2_waiting": trade.low2_waiting,
                                                 "act_price": act.price, "act_stop": act.stop_price})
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

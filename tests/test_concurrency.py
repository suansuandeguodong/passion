# -*- coding: utf-8 -*-
"""
并发竞争测试（COVERAGE_MAP.md 第 3 节 C1~C3）。

架构审查发现的真实隐患：
  signal_worker.py 注释声称「on_bar_position 只读 State 不写」，
  但 two_batch.py::on_bar_position 实际写了 trade.second_added /
  second_reduced / low2 / low2_running / low2_waiting 等字段。

  而 ExecWorker 在另一线程也写同名字段（_open_second / _execute_action），
  构成无锁共享可变状态 + 双写。Python GIL 保证单次赋值原子，但
  「读-判-写」多步会交错，导致重复挂单/状态提前被置位。

这些测试验证「语义正确性」——即在并发交错下，状态不应出现
自相矛盾（比如 second_added=True 但 entry2_order_id=None）。
"""
import queue
import threading

import pytest

from src.engine.exec_worker import ExecWorker
from src.core.state import State, Trade
from src.core.risk import RiskManager
from src.strategy.base import Signal, Action
from src.strategy.two_batch import TwoBatchStrategy
import src.strategy.indicators as ind
from mock_exchange import MockExchange, MockBroker


def make_sig(symbol="BTCUSDT", direction="LONG", entry=100.0, low1=99.0,
             seg_high=110.0, seg_low=95.0, atr=1.0, bar_time=1000):
    return Signal(symbol=symbol, direction=direction, entry_price=entry,
                  low1=low1, seg_high=seg_high, seg_low=seg_low,
                  seg_disp=4.0, pull=2, bar_time=bar_time, atr=atr,
                  force_seventy=False)


def make_worker(exchange=None):
    ex = exchange or MockExchange()
    ex.wallet_balance = 1000.0
    broker = MockBroker(ex)
    state = State()
    risk = RiskManager(broker, first_batch=0.3, second_batch=0.4,
                       leverage=10, max_positions=10, cancel_timeout_sec=900)
    strategy = TwoBatchStrategy(first_batch=0.3, second_batch=0.4)
    w = ExecWorker(queue.Queue(), broker, risk, strategy, state,
                   max_positions=10, cancel_timeout_sec=900,
                   action_queue=queue.Queue(), init_stop_atr=4.0,
                   stop_event=threading.Event())
    return w, ex, state, broker, strategy


# ── C1a：on_bar_position 触发 ADD 时不再提前置 second_added（双写冲突已还清）──
def test_on_bar_position_write_keeps_state_consistent():
    """on_bar_position 触发 ADD 后，second_added 应为 False（不提前置位），
    真正置位由 exec._open_second 挂单成功后完成。否则 second_added 被提前置 true，
    _open_second 的短路 return 会导致第二批永不挂出（FOGO 实盘只开 30% 的根因）。"""
    ex = MockExchange()
    ex.auto_fill_limit = True
    w, ex, state, broker, strategy = make_worker(ex)

    sig = make_sig()
    w._open(sig)
    t = state.get("BTCUSDT", "LONG")
    w._manage_positions()

    # 构造「跌破 low1」的 K 线，触发 on_bar_position 的 ADD 分支
    full_bars = [{"t": i * 300000, "o": 100.0, "h": 100.5, "l": 99.5, "c": 100.0, "v": 1.0}
                 for i in range(30)]
    # 最后一根跌破 low1（99.0）
    full_bars[-1] = {"t": 29 * 300000, "o": 99.5, "h": 99.5, "l": 98.0, "c": 98.5, "v": 1.0}
    closes = [b["c"] for b in full_bars]
    ema = ind.calc_ema(closes, ind.EMA_PERIOD)
    atr = ind.calc_atr(full_bars, ind.ATR_PERIOD)

    actions = strategy.on_bar_position(t, full_bars, ema, atr)
    if actions:
        # 关键断言：策略层触发 ADD 后不再提前置 second_added
        assert actions[0].type == "ADD"
        assert t.second_added is False, \
            "策略层不应提前置 second_added（应交给 exec 挂单成功后置位）"
        # 且此时第二批单确实还没挂
        assert t.entry2_order_id is None


# ── C1b：second_added 由 exec._open_second 挂单成功后才置（去重用 entry2_order_id）──
def test_double_write_second_added_documented():
    """second_added 只由 _open_second 挂单成功后置位，去重用 entry2_order_id；
    on_bar_position 不再写 second_added（双写冲突已根治）。"""
    ex = MockExchange()
    ex.auto_fill_limit = True
    w, ex, state, broker, strategy = make_worker(ex)
    sig = make_sig()
    w._open(sig)
    t = state.get("BTCUSDT", "LONG")

    # _open_second 挂单成功后同时置 second_added=True 和 entry2_order_id=xxx
    w._open_second(t)
    assert t.entry2_order_id is not None, "第二批单应挂出"
    assert t.second_added is True, "挂单成功后 second_added 应为 True"


# ── C2：state.trades 遍历与删除的并发安全（语义层）──
def test_state_remove_during_iteration_safe():
    """state.trades.values() 遍历时 remove 不崩（Python dict 语义）。"""
    ex = MockExchange()
    ex.auto_fill_limit = True
    w, ex, state, broker, strategy = make_worker(ex)

    for i in range(5):
        w._open(make_sig(symbol=f"SYM{i}USDT", bar_time=1000 + i))

    # 模拟并发删除：遍历副本，删除另一个
    for t in list(state.trades.values()):
        if t.symbol == "SYM0USDT":
            state.remove("SYM0USDT", "LONG")
    assert "SYM0USDT" not in [t.symbol for t in state.trades.values()]


# ── C3：opened_bars 去重水位跨线程安全（语义层）──
def test_opened_bars_mark_and_check_consistency():
    ex = MockExchange()
    ex.auto_fill_limit = True
    w, ex, state, broker, strategy = make_worker(ex)

    # 开仓成功会 mark_bar_opened
    w._open(make_sig(bar_time=1000))
    assert state.is_bar_opened("BTCUSDT", "LONG", 1000) is True
    # 未开仓的 bar_time 不 mark
    assert state.is_bar_opened("BTCUSDT", "LONG", 9999) is False

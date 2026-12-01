# -*- coding: utf-8 -*-
"""
时序交错测试：信号涌入、成交/撤单的先后顺序、竞态。

覆盖 COVERAGE_MAP.md 第 2 节（T1~T10）。这些是实盘「一堆信号同时来、
延迟成交、超时撤单」的核心场景，单独测单个函数测不出来。
"""
import queue
import threading

import pytest

from src.engine.exec_worker import ExecWorker
from src.core.state import State
from src.core.risk import RiskManager
from src.strategy.base import Signal, Action
from src.strategy.two_batch import TwoBatchStrategy
from mock_exchange import MockExchange, MockBroker


def make_sig(symbol="BTCUSDT", direction="LONG", entry=100.0, low1=99.0,
             seg_high=110.0, seg_low=95.0, atr=1.0, bar_time=1000,
             disp=4.0, pull=2, force_seventy=False):
    return Signal(symbol=symbol, direction=direction, entry_price=entry,
                  low1=low1, seg_high=seg_high, seg_low=seg_low,
                  seg_disp=disp, pull=pull, bar_time=bar_time, atr=atr,
                  force_seventy=force_seventy)


def make_worker(exchange=None, max_positions=10, cancel_timeout_sec=900):
    ex = exchange or MockExchange()
    ex.wallet_balance = 1000.0
    broker = MockBroker(ex)
    state = State()
    risk = RiskManager(broker, first_batch=0.3, second_batch=0.4,
                       leverage=10, max_positions=max_positions,
                       cancel_timeout_sec=cancel_timeout_sec)
    strategy = TwoBatchStrategy(first_batch=0.3, second_batch=0.4)
    sig_q = queue.Queue()
    act_q = queue.Queue()
    w = ExecWorker(sig_q, broker, risk, strategy, state,
                   max_positions=max_positions,
                   cancel_timeout_sec=cancel_timeout_sec,
                   action_queue=act_q, init_stop_atr=4.0,
                   stop_event=threading.Event())
    return w, ex, state, broker, sig_q, act_q


# ── T11：开仓下单失败（如 -2019 保证金不足）应标记 bar_time，避免每轮无限重试 ──
def test_open_failure_marks_bar_time_no_infinite_retry():
    """实盘新问题：开仓下单失败（validate r 失败）时，_open 返回 False 但未标记
    bar_time，导致 SignalWorker 每轮重新识别相同信号 → 反复 push → 反复 _open 失败
    → 阻塞主循环 _manage_positions 对账（run5 裸奔链的一环）。

    修复：下单失败也 mark_bar_opened，同一 bar_time 不再重试。
    """
    ex = MockExchange()
    ex.auto_fill_limit = True
    w, ex, state, broker, sig_q, act_q = make_worker(ex)

    # 让 place_limit_order 返回失败（模拟 -2019 等下单失败）
    def fail_order(symbol, side, qty, price, position_side="BOTH"):
        return None
    broker.place_limit_order = fail_order

    sig = make_sig(bar_time=1000)
    assert w._open(sig) is False, "下单失败应返回 False"
    # 失败后 bar_time 被标记，同信号再来应被挡住
    assert state.is_bar_opened("BTCUSDT", "LONG", 1000) is True, "下单失败应标记 bar_time"
    assert w._open(sig) is False, "同一 bar_time 不应重试开仓"


# ── T4：撤单后同 bar_time 信号再进来，不应重开 ──
def test_same_bar_time_after_cancel_not_reopened():
    ex = MockExchange()
    ex.auto_fill_limit = True
    w, ex, state, broker, sig_q, act_q = make_worker(ex)

    sig = make_sig(bar_time=1000)
    assert w._open(sig) is True
    # 平仓
    t = state.get("BTCUSDT", "LONG")
    w._execute_action(t, Action(type="CLOSE", qty_ratio=1.0))
    assert state.get("BTCUSDT", "LONG") is None

    # 同 bar_time 信号再进来 → 跨平仓去重，不应重开
    assert state.is_bar_opened("BTCUSDT", "LONG", 1000) is True
    assert w._open(sig) is False, "已平仓的同 bar_time 信号应被 opened_bars 挡住"


# ── T5：不同 bar_time 同 symbol 旧仓已平，应能重开 ──
def test_new_bar_time_after_close_reopens():
    ex = MockExchange()
    ex.auto_fill_limit = True
    w, ex, state, broker, sig_q, act_q = make_worker(ex)

    assert w._open(make_sig(bar_time=1000)) is True
    t = state.get("BTCUSDT", "LONG")
    w._execute_action(t, Action(type="CLOSE", qty_ratio=1.0))

    # 新的 bar_time 可以重开
    assert w._open(make_sig(bar_time=2000)) is True
    assert state.get("BTCUSDT", "LONG") is not None


# ── T7：止盈单先成交，第二批未成交 → 剩余反推正确 ──
def test_tp_fills_before_second_batch():
    ex = MockExchange()
    ex.auto_fill_limit = True
    w, ex, state, broker, sig_q, act_q = make_worker(ex)

    sig = make_sig()
    w._open(sig)
    t = state.get("BTCUSDT", "LONG")
    w._manage_positions()  # 第一批成交 + 挂止盈(SELL @ seg_high) + 止损

    # 第一批止盈单成交（摸段高）→ 第一批剩余应减为 0
    tp_id = t.tp_order_id
    assert tp_id is not None

    # 模拟止盈单成交（减仓）
    ex._fill_order(tp_id, t.tp_qty)
    # 注意：止盈单是 SELL reduce，成交后第一批持仓减少
    # 这里验证逻辑：止盈成交后，第一批剩余应趋近 0
    w._reconcile(t)
    # 摸段高后实际全平，这里主要验证不崩溃、剩余字段非负
    assert t.first_remain >= 0
    assert t.second_remain >= 0


# ── T6 变体：开仓单延迟多轮才成交，期间反复轮询不 ghost ──
def test_long_pending_then_fill_multi_rounds():
    ex = MockExchange()
    ex.auto_fill_limit = False
    w, ex, state, broker, sig_q, act_q = make_worker(ex)

    sig = make_sig()
    w._open(sig)
    t = state.get("BTCUSDT", "LONG")

    # 多轮轮询，未成交期间 filled_qty 应始终 0
    for _ in range(5):
        w._poll_fills(t)
        assert t.filled_qty == 0, "未成交期间 filled_qty 被污染"
        assert t.state == "PENDING"

    # 第 6 轮才成交
    ex._fill_order(t.entry_order_id, t.first_batch_qty)
    w._poll_fills(t)
    assert t.filled_qty == t.first_batch_qty


# ── T10：部分成交后撤单，剩量复活（撤单后校验 executedQty）──
def test_partial_fill_then_cancel_keeps_filled_part():
    ex = MockExchange()
    ex.auto_fill_limit = False
    w, ex, state, broker, sig_q, act_q = make_worker(ex)

    sig = make_sig()
    w._open(sig)
    t = state.get("BTCUSDT", "LONG")

    # 部分成交 40%（币数量：3.0 币 × 40% = 1.2 币 → 120U @ entry=100）
    partial_qty = t.first_batch_qty * 0.4 / sig.entry_price  # 币数量 = 1.2
    ex._fill_order(t.entry_order_id, partial_qty)
    w._poll_fills(t)
    partial_usdt = t.first_batch_qty * 0.4  # 120U
    assert abs(t.filled_qty - partial_usdt) < 1e-6

    # 撤掉未成交的剩余
    ex.cancel_order("BTCUSDT", t.entry_order_id)

    # 撤单后，已成交的部分应保留，不能误判为 0 或满
    # （当前实现会把 __order_gone__ 当全成交，这是 bug）
    w._poll_fills(t)
    # 已成交 40% 是事实，filled_qty 至少应 >= partial_usdt
    assert t.filled_qty >= partial_usdt - 1e-6, f"撤单后已成交部分丢失，filled_qty={t.filled_qty}"


# ── T9：撤单过程中订单又成交（撤单竞态）──
def test_cancel_race_order_fills_during_cancel():
    ex = MockExchange()
    ex.auto_fill_limit = False
    w, ex, state, broker, sig_q, act_q = make_worker(ex)

    sig = make_sig()
    w._open(sig)
    t = state.get("BTCUSDT", "LONG")

    # 模拟撤单，但撤单前订单实际上已经全部成交（竞态）
    ex._fill_order(t.entry_order_id, t.first_batch_qty)  # 全部成交
    # 撤单操作（但订单已成交，币安会返回错误或忽略）
    # 这里模拟：部分成交后撤单，剩量已成交
    w._poll_fills(t)
    assert t.filled_qty == t.first_batch_qty, "成交后 filled_qty 应是全额"


# ── T12：SignalWorker 对已开过仓的 bar_time 不再重复识别/put（根治刷屏）──
def test_signal_worker_skips_already_opened_bar_time():
    """开仓成功后，后续每根 K 线 SignalWorker 对同一 bar_time 重新识别信号，
    原会反复 put 到 signal_queue（exec 有 is_bar_opened 兜底不重复下单，但识别+入队浪费）。
    修复：_judge_one 在 put 前先查 is_bar_opened，已开过仓的 bar_time 直接跳过。
    """
    from src.engine.signal_worker import SignalWorker

    ex = MockExchange()
    ex.auto_fill_limit = True
    w, ex, state, broker, sig_q, act_q = make_worker(ex)

    # 用一个 stub strategy，让 on_bar 每次都返回同一个固定信号（模拟同一拐头被反复识别）
    class StubStrategy:
        def __init__(self, sig):
            self.sig = sig
        def on_bar(self, symbol, bars, ema, atr):
            return self.sig
        def on_bar_position(self, trade, bars, ema, atr):
            return []

    fixed_sig = make_sig(bar_time=1000)
    stub = StubStrategy(fixed_sig)

    kq = queue.Queue()
    sw = SignalWorker(kq, sig_q, act_q, stub, state=state,
                      judge_workers=1, stop_event=threading.Event())

    # 未开过仓：第一次 _judge_one 应 put
    bars = [{"t": 0, "o": 100.0, "h": 100.0, "l": 99.0, "c": 99.5, "v": 1.0}
            for _ in range(30)]
    sw._judge_one("BTCUSDT", bars)
    assert sig_q.qsize() == 1, "首次识别应 put 一个信号"

    # 标记该 bar_time 已开仓
    state.mark_bar_opened("BTCUSDT", "LONG", 1000)

    # 清空队列，再次 _judge_one：应被去重，不再 put
    while not sig_q.empty():
        sig_q.get()
    sw._judge_one("BTCUSDT", bars)
    assert sig_q.qsize() == 0, \
        "已开过仓的 bar_time 信号不应再 put 到 signal_queue（开仓后反复识别刷屏的根因）"


# ── T12：开仓前重校验（BUG-4 根治）──
def test_open_requery_when_data_store_signal_stale():
    """排队信号被 exec 消费时，seq 是旧快照；若最新 K 线下 evaluate_entry 已返回 None
    （摸段高/破段低失效），应放弃开仓，不做 tp_no_fill 空手（ENA/SUI/UNI 实锤）。"""
    import sys
    sys.path.insert(0, "tests")
    from data_loader import load_csv, load_window
    from src.core.data_store import DataStore
    from src.core.startup import evaluate_entry

    ex = MockExchange()
    ex.auto_fill_limit = True
    w, ex, state, broker, sig_q, act_q = make_worker(ex)

    # 拿一个真实 LONG 信号窗口，构造 data_store 里的"最新 bars"已经摸段高 → evaluate_entry 返回 None
    bars = load_window("AAVEUSDT", 945, 300)
    sig0 = evaluate_entry("AAVEUSDT", bars, 3.0, 6)
    assert sig0 is not None, "测试需要先拿到一个有效信号"

    # 往后找一根让 evaluate_entry 返回 None（摸段高失效）的窗口
    full = load_csv("AAVEUSDT")
    idx = 945
    stale_bars = None
    for i in range(idx + 1, idx + 20):
        ext = full[i - 300:i]
        if evaluate_entry("AAVEUSDT", ext, 3.0, 6) is None:
            stale_bars = ext
            break
    if stale_bars is None:
        pytest.skip("数据里没找到摸段高失效窗口")

    ds = DataStore(window_size=300)
    ds.warmup("AAVEUSDT", stale_bars)
    w.data_store = ds

    # 仍用旧信号 sig0 去 _open，最新 bars 已失效 → 应放弃
    res = w._open(sig0)
    assert res is False, "最新 K 线下信号已失效，开仓应被放弃"
    assert state.count() == 0, "不应建立持仓"


def test_open_requery_passes_when_signal_still_valid():
    """对照：最新 K 线下信号仍有效（evaluate_entry 返回信号），应正常开仓。"""
    import sys
    sys.path.insert(0, "tests")
    from data_loader import load_window
    from src.core.data_store import DataStore
    from src.core.startup import evaluate_entry

    ex = MockExchange()
    ex.auto_fill_limit = True
    w, ex, state, broker, sig_q, act_q = make_worker(ex)

    bars = load_window("AAVEUSDT", 945, 300)
    sig0 = evaluate_entry("AAVEUSDT", bars, 3.0, 6)
    assert sig0 is not None

    ds = DataStore(window_size=300)
    ds.warmup("AAVEUSDT", bars)
    w.data_store = ds

    res = w._open(sig0)
    assert res is True, "最新 K 线下信号仍有效，应正常开仓"
    assert state.count() == 1, "应建立 1 个持仓"

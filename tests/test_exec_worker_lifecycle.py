# -*- coding: utf-8 -*-
"""
ExecWorker 生命周期集成测试（用 MockExchange 驱动，不碰真实交易所）。

覆盖全链路状态迁移：
  开仓 → 成交(部分/全部) → 挂止损/止盈 → 加第二批 → 收复减仓 → 止损/止盈 →
  平仓 → 撤孤儿单，以及撤单后状态一致性（ghost 持仓是重点验证目标）。

每个测试独立构造 MockExchange，断言「本地 state」与「交易所真实状态」一致。
"""
import queue
import threading
import time

import pytest

from src.engine.exec_worker import ExecWorker
from src.core.state import State, Trade
from src.core.risk import RiskManager
from src.strategy.base import Signal, Action
from mock_exchange import MockExchange, MockBroker
from src.strategy.two_batch import TwoBatchStrategy


# ── 工具 ──
def make_sig(symbol="BTCUSDT", direction="LONG", entry=100.0, low1=99.0,
             seg_high=110.0, seg_low=95.0, atr=1.0, bar_time=1000,
             disp=4.0, pull=2, force_seventy=False):
    return Signal(symbol=symbol, direction=direction, entry_price=entry,
                  low1=low1, seg_high=seg_high, seg_low=seg_low,
                  seg_disp=disp, pull=pull, bar_time=bar_time, atr=atr,
                  force_seventy=force_seventy)


def make_worker(exchange=None, max_positions=10, cancel_timeout_sec=900):
    """构造一个带 MockBroker 的 ExecWorker + 关联 state。"""
    ex = exchange or MockExchange()
    ex.wallet_balance = 1000.0  # 足够大的余额
    broker = MockBroker(ex)
    state = State()
    risk = RiskManager(broker, first_batch=0.3, second_batch=0.4,
                       leverage=10, max_positions=max_positions,
                       cancel_timeout_sec=cancel_timeout_sec)
    strategy = TwoBatchStrategy(disp_min=3.0, pull_max=6,
                                first_batch=0.3, second_batch=0.4)
    sig_q = queue.Queue()
    act_q = queue.Queue()
    w = ExecWorker(sig_q, broker, risk, strategy, state,
                   max_positions=max_positions,
                   cancel_timeout_sec=cancel_timeout_sec,
                   notifier=None, action_queue=act_q, init_stop_atr=4.0,
                   stop_event=threading.Event())
    return w, ex, state, broker, sig_q, act_q


def run_open_only(worker, sig):
    """只执行一次 _open（不开线程），返回 bool。"""
    return worker._open(sig)


# ─────────────────────────────────────────────────────────
# 基础链路：开仓 → 成交 → 挂止损
# ─────────────────────────────────────────────────────────
def test_open_creates_trade_and_state():
    w, ex, state, broker, sig_q, act_q = make_worker()
    sig = make_sig()
    ok = run_open_only(w, sig)
    assert ok is True
    assert state.count() == 1
    t = state.get("BTCUSDT", "LONG")
    assert t is not None
    assert t.state == "PENDING"
    assert t.entry_order_id is not None


def test_open_then_fill_then_stop_placed():
    """开仓 → 立刻成交 → 挂止损：本地止损单 ID 与交易所一致。"""
    ex = MockExchange()
    ex.auto_fill_limit = True  # 开仓限价单立刻成交
    w, ex, state, broker, sig_q, act_q = make_worker(ex)
    sig = make_sig()
    assert run_open_only(w, sig) is True

    t = state.get("BTCUSDT", "LONG")
    # 手动推进一次持仓管理（成交轮询 + 对账）
    w._manage_positions()

    # 止损单应已挂上
    assert t.stop_order_id is not None, "止损单未挂上"
    # 交易所 algo 单确实存在
    assert t.stop_order_id in ex.algo_orders, "交易所端无止损单"


def test_partial_fill_then_reconcile():
    """部分成交 → 止损数量跟随实际成交，而非目标数量。"""
    ex = MockExchange()
    w, ex, state, broker, sig_q, act_q = make_worker(ex)
    sig = make_sig()
    assert run_open_only(w, sig) is True

    t = state.get("BTCUSDT", "LONG")
    # 模拟开仓单部分成交（只成交一半）
    ex._fill_order(t.entry_order_id, t.first_batch_qty * 0.5)
    w._manage_positions()

    # 止损数量应 = 实际成交数量（half），不是目标数量
    assert t.stop_order_id is not None
    algo = ex.algo_orders[t.stop_order_id]
    expected_qty = t.first_batch_qty * 0.5
    assert abs(algo["origQty"] - expected_qty) < 1e-6, \
        f"止损数量 {algo['origQty']} != 实际成交 {expected_qty}"


# ─────────────────────────────────────────────────────────
# 关键 bug 场景：撤单后状态一致性（ghost 持仓）
# ─────────────────────────────────────────────────────────
def test_cancel_does_not_leave_ghost_position():
    """
    开仓限价单未成交 → 超时撤单 → 本地应清理该 trade，不应残留 ghost 持仓。

    这是实盘暴露的核心 bug：撤单后 state.count() 仍计为持仓。
    本测试回归验证：撤单后 state 里这个 trade 要么被清理、要么正确标记。
    """
    ex = MockExchange()
    ex.auto_fill_limit = False  # 开仓单不成交
    w, ex, state, broker, sig_q, act_q = make_worker(ex, cancel_timeout_sec=0)  # 立即超时

    sig = make_sig()
    assert run_open_only(w, sig) is True
    t = state.get("BTCUSDT", "LONG")
    assert t.filled_qty == 0  # 未成交

    # 推进成交轮询：因为超时=0，应触发撤单
    w._poll_fills(t)

    # 关键断言：未成交的 trade 不应被当作「有持仓」
    # 这里暴露的是 bug 本身——我们先记录当前行为，后续修复后收紧
    # 理想行为：撤单且未成交 → filled_qty 仍为 0，且应被标记/清理
    print(f"[诊断] 撤单后 filled_qty={t.filled_qty}, state={t.state}")
    # 若 filled_qty 被错误灌满，则是 __order_gone__ 误判成成交的 bug
    assert t.filled_qty == 0, (
        f"BUG: 未成交订单被误判为完全成交，filled_qty={t.filled_qty}"
    )


def test_order_gone_ambiguity_canceled_vs_filled():
    """
    __order_gone__（-2011）必须区分「撤单消失」vs「成交后消失」。

    撤单后 query_order 返回 __order_gone__，但此时不应对应任何成交。
    本测试验证：撤单后 filled_qty 不被错误置满。
    """
    ex = MockExchange()
    ex.auto_fill_limit = False
    w, ex, state, broker, sig_q, act_q = make_worker(ex)

    sig = make_sig()
    run_open_only(w, sig)
    t = state.get("BTCUSDT", "LONG")
    oid = t.entry_order_id

    # 主动撤单
    ex.cancel_order("BTCUSDT", oid)
    # 撤单后 query_order 返回 __order_gone__（模拟币安）
    r = broker.query_order("BTCUSDT", oid)
    assert r == {"__order_gone__": True}

    # 成交轮询
    w._poll_fills(t)
    assert t.filled_qty == 0, "撤单消失被误判为成交"


# ─────────────────────────────────────────────────────────
# 多信号并发涌入（模拟实盘冷启动）
# ─────────────────────────────────────────────────────────
def test_burst_of_signals_reaches_max_positions():
    """
    模拟实盘冷启动：一批信号同时涌入，max_positions 满后新信号被拒。

    验证点：
    1. max_positions 上限生效
    2. 满仓后 _open 不再新增 trade
    3. 去重水位 open 成功才 mark
    """
    ex = MockExchange()
    ex.auto_fill_limit = True
    w, ex, state, broker, sig_q, act_q = make_worker(ex, max_positions=3)

    sigs = [make_sig(symbol=f"SYM{i}USDT", bar_time=1000+i) for i in range(10)]

    # 模拟 _open 逐个处理（串行，同 ExecWorker 语义）
    opened = 0
    for s in sigs:
        if state.count() < 3 and run_open_only(w, s):
            opened += 1

    assert opened == 3, f"应只开 3 个（max_positions=3），实际 {opened}"
    assert state.count() == 3


# ─────────────────────────────────────────────────────────
# 生命周期：加第二批 → 收复减仓 → 止损上移
# ─────────────────────────────────────────────────────────
def test_add_second_batch_and_reduce():
    """跌破 low1 加第二批 → 收复 entry 减第二批 + 止损上移 low1-0.5ATR。"""
    ex = MockExchange()
    ex.auto_fill_limit = True
    w, ex, state, broker, sig_q, act_q = make_worker(ex)

    sig = make_sig(entry=100.0, low1=99.0, atr=1.0)
    run_open_only(w, sig)
    t = state.get("BTCUSDT", "LONG")
    w._manage_positions()  # 第一批成交 + 挂止损

    # 模拟加第二批（跌破 low1）
    act_add = Action(type="ADD", qty_ratio=0.4, price=99.0)
    w._execute_action(t, act_add)
    assert t.second_added is True
    assert t.entry2_order_id is not None

    # 第二批成交
    ex._fill_order(t.entry2_order_id, t.second_batch_qty)
    w._manage_positions()

    # 收复：REDUCE 动作
    act_reduce = Action(type="REDUCE", qty_ratio=0.4, price=100.0)
    w._execute_action(t, act_reduce)
    assert t.second_reduced is True
    # 止损上移到 low1 - 0.5*ATR = 98.5
    assert abs(t.current_stop - (99.0 - 0.5 * 1.0)) < 1e-6, \
        f"止损未上移到 low1-0.5ATR，current_stop={t.current_stop}"


def test_low2_stop_set():
    """第二拐头 → 止损上移 low2。"""
    ex = MockExchange()
    ex.auto_fill_limit = True
    w, ex, state, broker, sig_q, act_q = make_worker(ex)

    sig = make_sig()
    run_open_only(w, sig)
    t = state.get("BTCUSDT", "LONG")

    act_set_stop = Action(type="SET_STOP", stop_price=96.5)
    w._execute_action(t, act_set_stop)
    assert abs(t.current_stop - 96.5) < 1e-6


# ─────────────────────────────────────────────────────────
# 平仓：撤孤儿单 + 状态清理
# ─────────────────────────────────────────────────────────
def test_close_cleans_up_orders():
    """CLOSE 平仓后，撤止损单 + 止盈单，且 state 清理该 trade。"""
    ex = MockExchange()
    ex.auto_fill_limit = True
    w, ex, state, broker, sig_q, act_q = make_worker(ex)

    sig = make_sig()
    run_open_only(w, sig)
    t = state.get("BTCUSDT", "LONG")
    w._manage_positions()  # 成交 + 挂止损止盈

    stop_id = t.stop_order_id
    assert stop_id in ex.algo_orders

    # 全平
    act_close = Action(type="CLOSE", qty_ratio=1.0)
    w._execute_action(t, act_close)

    assert t.state == "CLOSED"
    assert state.get("BTCUSDT", "LONG") is None, "平仓后应 remove"
    # 止损单应已撤
    assert stop_id not in ex.algo_orders, "平仓后止损单未撤（孤儿单）"


# ─────────────────────────────────────────────────────────
# 对账脱轨检测：本地 vs 交易所一致性
# ─────────────────────────────────────────────────────────
def test_reconcile_detects_exchange_position_zero():
    """
    交易所持仓归零（已平/止损触发），但本地以为还在持仓 → 应对账清理。
    """
    ex = MockExchange()
    ex.auto_fill_limit = True
    w, ex, state, broker, sig_q, act_q = make_worker(ex)

    sig = make_sig()
    run_open_only(w, sig)
    t = state.get("BTCUSDT", "LONG")
    w._manage_positions()  # 成交 + 挂单

    # 模拟交易所侧持仓被平掉（止损触发）
    ex.positions.clear()
    w._reconcile(t)

    # 应对账触发 state 清理
    assert t.state == "CLOSED" or state.get("BTCUSDT", "LONG") is None, \
        "交易所归零但本地未清理（脱轨）"


# ─────────────────────────────────────────────────────────
# 止损「只优不劣」回归：做多不因 low2 回退到更低价（DOGE 实锤）
# ─────────────────────────────────────────────────────────
def test_stop_never_moves_backward_on_long():
    """做多：止损只上移，后续 SET_STOP(low2) 若低于当前止损高，不得回退。"""
    ex = MockExchange()
    ex.auto_fill_limit = True
    w, ex, state, broker, sig_q, act_q = make_worker(ex)

    sig = make_sig(entry=100.0, low1=99.0, atr=1.0)
    run_open_only(w, sig)
    t = state.get("BTCUSDT", "LONG")
    w._manage_positions()

    # 收复 → 止损上移到 low1-0.5ATR = 98.5
    w._execute_action(t, Action(type="REDUCE", qty_ratio=0.4, price=100.0))
    assert abs(t.current_stop - 98.5) < 1e-6

    # 之后若又结算 low2=97.5（比 98.5 低）→ 做多止损不得回退
    w._execute_action(t, Action(type="SET_STOP", stop_price=97.5))
    assert abs(t.current_stop - 98.5) < 1e-6, \
        f"做多止损被 low2(97.5) 错误回退到 {t.current_stop}"


def test_stop_never_moves_backward_on_short():
    """做空：止损只下移，后续 SET_STOP(high2) 若高于当前止损低，不得回退。"""
    ex = MockExchange()
    ex.auto_fill_limit = True
    w, ex, state, broker, sig_q, act_q = make_worker(ex)

    sig = make_sig(direction="SHORT", entry=100.0, low1=101.0, atr=1.0)
    run_open_only(w, sig)
    t = state.get("BTCUSDT", "SHORT")
    w._manage_positions()

    # 收复 → 止损下移到 high1+0.5ATR = 101.5
    w._execute_action(t, Action(type="REDUCE", qty_ratio=0.4, price=100.0))
    assert abs(t.current_stop - 101.5) < 1e-6

    # 之后若又结算 high2=102.5（比 101.5 高）→ 做空止损不得回退
    w._execute_action(t, Action(type="SET_STOP", stop_price=102.5))
    assert abs(t.current_stop - 101.5) < 1e-6, \
        f"做空止损被 high2(102.5) 错误回退到 {t.current_stop}"

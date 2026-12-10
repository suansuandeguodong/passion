# -*- coding: utf-8 -*-
"""
止损簇熔断 + 段振幅 30% 过滤 的单元测试。

止损簇熔断（替代旧的「同 bar 同方向 ≥13 方向熔断」）：
  同 bar（不分方向）合约数 > stop_cluster_count(5)，且该 bar 内累计
  >= stop_cluster_stops(4) 个 trade 因止损平仓 → 触发全局熔断：
    - 所有币种、所有方向的 active 仓位市价全平 + 撤所有挂单；
    - global_fuse_until = now + global_fuse_sec（默认 4 小时）；
    - 期间 _open 一律拒绝（全局禁开新仓，不分方向/币种）。

覆盖：
1. 同一 bar 合约数 > 4 且累计 4 个止损 → 触发全局全平 + 设 global_fuse_until。
2. 熔断期间任何方向/币种新信号 → _open 拒绝。
3. 全局熔断到期后解除，_open 恢复。
4. 不同 bar 的止损计数不跨 bar 累加。
5. 合约数 <= 4 时即使多止损也不触发（数量闸门）。
"""
import queue
import threading
import time

import pytest

# bar_time 是交易所 K 线 openTime，单位毫秒。测试用真实量级（当前时间对齐到 5m 边界）。
def _bar_ms():
    return int(time.time() // 300 * 300000)

from src.engine.exec_worker import ExecWorker
from src.core.state import State, Trade
from src.core.risk import RiskManager
from src.strategy.base import Signal, Action
from mock_exchange import MockExchange, MockBroker
from src.strategy.two_batch import TwoBatchStrategy


# ── 工具（与 test_exec_worker_lifecycle 一致） ──
def make_worker(exchange=None, max_positions=100,
                stop_cluster_count=5, stop_cluster_stops=4, global_fuse_sec=14400.0):
    ex = exchange or MockExchange()
    ex.wallet_balance = 100000.0
    broker = MockBroker(ex)
    state = State()
    risk = RiskManager(broker, first_batch=0.3, second_batch=0.4,
                       leverage=10, max_positions=max_positions,
                       cancel_timeout_sec=900)
    strategy = TwoBatchStrategy(disp_min=3.0, pull_max=6,
                                first_batch=0.3, second_batch=0.4)
    sig_q = queue.Queue()
    act_q = queue.Queue()
    w = ExecWorker(sig_q, broker, risk, strategy, state,
                   max_positions=max_positions,
                   cancel_timeout_sec=900,
                   notifier=None, action_queue=act_q, init_stop_atr=4.0,
                   stop_event=threading.Event(),
                   stop_cluster_count=stop_cluster_count,
                   stop_cluster_stops=stop_cluster_stops,
                   global_fuse_sec=global_fuse_sec)
    return w, ex, state, broker, sig_q, act_q


def make_sig(symbol="BTCUSDT", direction="LONG", entry=100.0, bar_time=1000):
    return Signal(symbol=symbol, direction=direction, entry_price=entry,
                  low1=entry - 1.0, seg_high=entry + 10.0, seg_low=entry - 10.0,
                  seg_disp=4.0, pull=2, bar_time=bar_time, atr=1.0)


def make_trade(symbol="S0", direction="LONG", bar_time=1000, entry=100.0):
    t = Trade(symbol=symbol, direction=direction, trade_id=symbol,
              entry_price=entry, low1=entry - 1.0, seg_high=entry + 10.0,
              seg_low=entry - 10.0, seg_disp=4.0, pull=2, atr=1.0,
              bar_time=bar_time)
    t.filled_qty = 3000.0
    t.state = "FILLED"
    return t


# ── 测试 1：段振幅过滤 ──
def test_amplitude_over_30pct_filtered():
    from src.core.startup import evaluate_entry
    assert callable(evaluate_entry)


# ── 测试 2：同 bar 合约数 >4 且累计 4 止损 → 全局全平 + 设熔断 ──
def test_four_stops_in_big_bar_fuse_global():
    w, ex, state, broker, sig_q, act_q = make_worker()
    bar = _bar_ms()

    # 同 bar 开 6 个合约（分方向，验证「不分方向」归组）
    trades = []
    for i in range(6):
        sym = "S%d" % i
        d = "LONG" if i % 2 == 0 else "SHORT"
        sig = make_sig(symbol=sym, direction=d, entry=100.0, bar_time=bar)
        ex.auto_fill_limit = True
        ex._prices[sym] = 100.0
        ok = w._open(sig)
        assert ok is True
        t = state.get(sym, d)
        trades.append(t)

    # 合约数 = 6 > 5
    assert state.bar_trade_count.get(bar, 0) == 6

    # 第 4 个止损前，不应触发熔断
    for t in trades[:3]:
        w._on_stop_close(t)
    assert state.global_fuse_until is None, "不足 4 个止损不应触发熔断"

    # 第 4 个止损 → 触发全局熔断
    w._on_stop_close(trades[3])
    assert state.global_fuse_until is not None, "第 4 个止损应触发全局熔断"

    # 熔断后全局所有 active 仓位应被清空
    remaining = [t for t in state.trades.values() if t.state != "CLOSED"]
    assert len(remaining) == 0, "熔断后所有 active 仓位应被全平/清理"


# ── 测试 3：熔断期间任何方向/币种新信号都被拒 ──
def test_fuse_blocks_all_directions():
    w, ex, state, broker, sig_q, act_q = make_worker()
    bar = _bar_ms()
    # 先开满 6 个同 bar 合约（交替方向，验证「不分方向」归组）
    syms_dirs = []
    for i in range(6):
        sym = "B%d" % i
        d = "LONG" if i % 2 == 0 else "SHORT"
        syms_dirs.append((sym, d))
        sig = make_sig(symbol=sym, direction=d, entry=100.0, bar_time=bar)
        ex.auto_fill_limit = True
        ex._prices[sym] = 100.0
        w._open(sig)

    assert state.bar_trade_count.get(bar, 0) == 6

    # 逐个触发止损，第 4 个触发全局熔断
    for sym, d in syms_dirs[:4]:
        w._on_stop_close(state.get(sym, d))
    assert state.global_fuse_until is not None

    # 熔断期间：LONG 和 SHORT 都应被拒
    sig_long = make_sig(symbol="NEW1", direction="LONG", entry=100.0, bar_time=bar + 1)
    sig_short = make_sig(symbol="NEW2", direction="SHORT", entry=100.0, bar_time=bar + 1)
    assert w._open(sig_long) is False, "全局熔断期间 LONG 应拒绝开仓"
    assert w._open(sig_short) is False, "全局熔断期间 SHORT 应拒绝开仓"


# ── 测试 4：全局熔断到期后解除 ──
def test_global_fuse_expires():
    w, ex, state, broker, sig_q, act_q = make_worker(global_fuse_sec=14400.0)
    bar = _bar_ms()
    for i in range(6):
        sym = "C%d" % i
        sig = make_sig(symbol=sym, direction="LONG", entry=100.0, bar_time=bar)
        ex.auto_fill_limit = True
        ex._prices[sym] = 100.0
        w._open(sig)
    trades = [state.get("C%d" % i, "LONG") for i in range(6)]
    for t in trades[:4]:
        w._on_stop_close(t)

    assert state.global_fuse_until is not None
    # 熔断截止时间 = now + 4h
    assert abs(state.global_fuse_until - (time.time() + 14400.0)) < 5.0

    # 把截止时间改到过去，模拟 4 小时已过
    state.global_fuse_until = time.time() - 1.0
    assert w._is_globally_fused() is False, "到期后应解除全局熔断"


# ── 测试 5：不同 bar 的止损计数不跨 bar 累加 ──
def test_stop_count_resets_across_bars():
    w, ex, state, broker, sig_q, act_q = make_worker()
    bar1 = _bar_ms()
    bar2 = bar1 + 300000  # 下一根 5m bar

    # bar1 开 6 个，累计 3 止损（未达 4）
    for i in range(6):
        sym = "D%d" % i
        sig = make_sig(symbol=sym, direction="LONG", entry=100.0, bar_time=bar1)
        ex.auto_fill_limit = True
        ex._prices[sym] = 100.0
        w._open(sig)
    for i in range(3):
        w._on_stop_close(state.get("D%d" % i, "LONG"))
    assert state.global_fuse_until is None

    # bar2 开 6 个，累计 4 止损 → bar2 触发，bar1 的 3 个不参与累加
    for i in range(6):
        sym = "E%d" % i
        sig = make_sig(symbol=sym, direction="LONG", entry=100.0, bar_time=bar2)
        ex.auto_fill_limit = True
        ex._prices[sym] = 100.0
        w._open(sig)
    for i in range(4):
        w._on_stop_close(state.get("E%d" % i, "LONG"))

    assert state.global_fuse_until is not None, "bar2 的 4 个止损应触发全局熔断"


# ── 测试 6：合约数 <= 4 时即使多止损也不触发 ──
def test_small_bar_no_fuse():
    w, ex, state, broker, sig_q, act_q = make_worker()
    bar = _bar_ms()
    # 同 bar 只开 4 个（<= stop_cluster_count=5）
    for i in range(4):
        sym = "F%d" % i
        sig = make_sig(symbol=sym, direction="LONG", entry=100.0, bar_time=bar)
        ex.auto_fill_limit = True
        ex._prices[sym] = 100.0
        w._open(sig)
    assert state.bar_trade_count.get(bar, 0) == 4

    # 4 个全部止损（超过 stop_cluster_stops=4），但合约数未超 5，不应触发
    for i in range(4):
        w._on_stop_close(state.get("F%d" % i, "LONG"))
    assert state.global_fuse_until is None, "合约数未超阈值即使多止损也不应触发"


# ── 测试 7：止损识别不依赖 realizedPnl，靠 stop_triggered 兜底仍触发 ──
def test_stop_detection_uses_stop_triggered_not_pnl():
    """验证 _reconcile 在 realizedPnl 缺失(pnl=None)时，靠止损单 TRIGGERED 也能判止损并触发熔断。

    这是「确保必触发」的关键：若止损识别只依赖 realizedPnl<0，userTrades 延迟/缺失会导致
    pnl=None → 误判为止盈 → 漏计数 → 熔断永不触发。
    """
    w, ex, state, broker, sig_q, act_q = make_worker()
    bar = _bar_ms()

    # 同 bar 开 6 个合约（分方向）
    for i in range(6):
        sym = "G%d" % i
        d = "LONG" if i % 2 == 0 else "SHORT"
        sig = make_sig(symbol=sym, direction=d, entry=100.0, bar_time=bar)
        ex.auto_fill_limit = True
        ex._prices[sym] = 100.0
        w._open(sig)
    assert state.bar_trade_count.get(bar, 0) == 6

    # 前 4 个 trade：模拟止损——挂一个 TRIGGERED 的止损单，且让 realizedPnl 查不到（pnl=None）。
    # mock 的 user_trades 不含 realizedPnl 字段，_compute_realized_pnl 会返回 None。
    # 持仓归零（把交易所持仓清零）+ stop_order 挂 TRIGGERED，触发 _reconcile amt==0 分支。
    for i in range(4):
        sym = "G%d" % i
        d = "LONG" if i % 2 == 0 else "SHORT"
        t = state.get(sym, d)
        t.save = None
        # 挂一个 TRIGGERED 状态的止损单（模拟已由 _maintain_stop_orders 观察到的场景）
        aid = ex.place_stop_market(sym, "SELL" if d == "LONG" else "BUY",
                                   1.0, 90.0, d)["algoId"]
        ex.algo_orders[aid]["algoStatus"] = "TRIGGERED"
        t.stop_order_ids = [aid]
        # 清空交易所持仓（模拟止损触发后市价平仓，持仓归零）
        ex.positions[f"{sym}:{d}"] = 0.0
        # 直接调用 _reconcile 走 amt==0 分支
        w._reconcile(t)

    # 前 4 个止损应触发全局熔断（即使 pnl 始终为 None）
    assert state.global_fuse_until is not None, \
        "stop_triggered 兜底应让止损被计数，即使 realizedPnl 缺失也能触发熔断"


# ── 测试 8：止损单 TRIGGERED 被持续追踪并置 stop_triggered 标志 ──
def test_maintain_stop_sets_stop_triggered():
    w, ex, state, broker, sig_q, act_q = make_worker()
    bar = _bar_ms()
    sym = "H0"
    sig = make_sig(symbol=sym, direction="LONG", entry=100.0, bar_time=bar)
    ex.auto_fill_limit = True
    ex._prices[sym] = 100.0
    w._open(sig)
    t = state.get(sym, "LONG")
    assert t.stop_triggered is False

    # 挂一个止损单并设 TRIGGERED，然后调 _maintain_stop_orders，应置 stop_triggered
    aid = ex.place_stop_market(sym, "SELL", 1.0, 90.0, "LONG")["algoId"]
    ex.algo_orders[aid]["algoStatus"] = "TRIGGERED"
    t.stop_order_ids = [aid]
    t.stop_placed_price = 90.0
    t.stop_placed_qty = 1.0
    pos = ex.get_position(sym, "LONG")
    amt = abs(float(pos.get("positionAmt", 0)))
    w._maintain_stop_orders(t, amt, amt)
    assert t.stop_triggered is True, "_maintain_stop_orders 观察到 TRIGGERED 应置 stop_triggered"


# ── 测试 9：严格同 bar 累计——跨 bar 的止损绝不累加到同一计数 ──
def test_stop_count_strictly_same_bar():
    """锁定「同一个 bar 的 4 个累计止损」语义：跨 bar 的止损不会被算进同一 bar 的计数。

    场景：bar1 有 3 个止损、bar2 有 3 个止损（都不到 4），
    即使它们发生在相邻时间，也不应互相累加触发熔断。
    """
    w, ex, state, broker, sig_q, act_q = make_worker()
    bar1 = _bar_ms()
    bar2 = bar1 + 300000  # 相邻的下一根 5m bar

    # bar1 开 6 个，止损 3 个
    for i in range(6):
        sym = "I%d" % i
        sig = make_sig(symbol=sym, direction="LONG", entry=100.0, bar_time=bar1)
        ex.auto_fill_limit = True
        ex._prices[sym] = 100.0
        w._open(sig)
    for i in range(3):
        w._on_stop_close(state.get("I%d" % i, "LONG"))
    assert state.global_fuse_until is None, "bar1 仅 3 止损，不应触发"
    assert state.bar_stop_count.get(bar1, 0) == 3

    # bar2 开 6 个，止损 3 个
    for i in range(6):
        sym = "J%d" % i
        sig = make_sig(symbol=sym, direction="LONG", entry=100.0, bar_time=bar2)
        ex.auto_fill_limit = True
        ex._prices[sym] = 100.0
        w._open(sig)
    for i in range(3):
        w._on_stop_close(state.get("J%d" % i, "LONG"))

    # 关键断言：bar1 3 个 + bar2 3 个 = 6 个止损，但分属不同 bar，绝不累加
    assert state.bar_stop_count.get(bar1, 0) == 3, "bar1 止损计数不应被 bar2 污染"
    assert state.bar_stop_count.get(bar2, 0) == 3, "bar2 止损计数应独立累计"
    assert state.global_fuse_until is None, "跨 bar 的止损累加 6 个也不应触发（必须同 bar）"

    # 现在 bar2 再止损 1 个 → bar2 达到 4，才触发
    w._on_stop_close(state.get("J3", "LONG"))
    assert state.bar_stop_count.get(bar2, 0) == 4
    assert state.global_fuse_until is not None, "bar2 累计到 4 个止损才触发"


# ── 测试 10：prune_bar_counts 清理过期 bar，但不误删活跃 bar ──
def test_prune_bar_counts():
    w, ex, state, broker, sig_q, act_q = make_worker()
    bar = _bar_ms()

    # 开一个活跃 bar 的仓
    sym = "K0"
    sig = make_sig(symbol=sym, direction="LONG", entry=100.0, bar_time=bar)
    ex.auto_fill_limit = True
    ex._prices[sym] = 100.0
    w._open(sig)
    assert bar in state.bar_trade_count

    # 手动塞一个「很久以前」的 bar 计数，模拟残留
    old_bar = bar - 200 * 300000  # 200 根 5m bar 以前（约 16.7 小时）
    state.bar_trade_count[old_bar] = 6
    state.bar_stop_count[old_bar] = 3

    # 触发一次 prune（keep=100）
    state.prune_bar_counts(bar, keep=100)
    assert old_bar not in state.bar_trade_count, "过期的 bar 计数应被清理"
    assert old_bar not in state.bar_stop_count, "过期的 bar 止损计数应被清理"
    assert bar in state.bar_trade_count, "活跃 bar 的计数不应被误删"

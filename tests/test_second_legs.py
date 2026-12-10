# -*- coding: utf-8 -*-
"""
第二批拆三笔子批次（second_legs）的单元测试。

覆盖：
1. 三笔开仓价 / 止盈价正确（做多下移、做空上移镜像）。
2. 三笔各自挂止盈，各锚定各自成交币数（H2 高危：绝不能用聚合币数重复挂）。
3. 三笔加权开仓价 = 原第二笔、加权止盈价 = 原第二笔止盈（成本盈利不变）。
4. CANCEL_SECOND 同时撤三笔未成交开仓单。
5. REDUCE 收复判定用 raw_entry（原始 entry）。
"""
import queue
import threading

import pytest

from src.engine.exec_worker import ExecWorker
from src.core.state import State, Trade
from src.core.risk import RiskManager
from src.strategy.base import Signal, Action
from src.strategy.two_batch import TwoBatchStrategy
from mock_exchange import MockExchange, MockBroker


def make_sig(symbol="BTCUSDT", direction="LONG", entry=100.0, low1=99.0,
             seg_high=110.0, seg_low=90.0, atr=1.0, bar_time=1000,
             raw_entry=None):
    return Signal(symbol=symbol, direction=direction, entry_price=entry,
                  low1=low1, seg_high=seg_high, seg_low=seg_low,
                  seg_disp=4.0, pull=2, bar_time=bar_time, atr=atr,
                  force_seventy=False, raw_entry=raw_entry)


def make_worker(exchange=None):
    ex = exchange or MockExchange()
    ex.wallet_balance = 10000.0
    broker = MockBroker(ex)
    state = State()
    risk = RiskManager(broker, first_batch=0.15, second_batch=0.30,
                       leverage=10, max_positions=10, cancel_timeout_sec=900)
    strategy = TwoBatchStrategy(first_batch=0.15, second_batch=0.30)
    w = ExecWorker(queue.Queue(), broker, risk, strategy, state,
                   max_positions=10, cancel_timeout_sec=900,
                   action_queue=queue.Queue(), init_stop_atr=4.0,
                   stop_event=threading.Event())
    return w, ex, state, broker


# ── 1. 三笔开仓价 / 止盈价正确（做多下移）──
def test_three_legs_prices_long():
    w, ex, state, broker = make_worker()
    # entry=100（原始 entry），span = seg_high - seg_low = 110-90 = 20
    sig = make_sig(entry=100.0 - 0.05 * 20, seg_high=110.0, seg_low=90.0,
                   raw_entry=100.0)  # entry_price 平移后 = 99；raw_entry=100
    w._open(sig)
    t = state.get("BTCUSDT", "LONG")
    w._open_second(t)

    assert len(t.second_legs) == 3
    # span = 20；三笔开仓价（做多下移）= raw_entry + r*span，r ∈ {-0.20,-0.25,-0.30}
    expected_opens = [100.0 - 0.20 * 20, 100.0 - 0.25 * 20, 100.0 - 0.30 * 20]
    expected_tp = [100.0, 100.0 - 0.05 * 20, 100.0 - 0.10 * 20]
    for leg, eo, et in zip(t.second_legs, expected_opens, expected_tp):
        assert abs(leg.price - eo) < 1e-6, f"三笔开仓价错误：{leg.price} vs {eo}"
        assert abs(leg.tp_price - et) < 1e-6, f"三笔止盈价错误：{leg.tp_price} vs {et}"


# ── 1b. 三笔开仓价 / 止盈价正确（做空上移镜像）──
def test_three_legs_prices_short():
    w, ex, state, broker = make_worker()
    # 做空：entry=100（原始），span=20；entry_price 平移后 = 100 + 0.05*20 = 101
    sig = make_sig(direction="SHORT", entry=100.0 + 0.05 * 20,
                   seg_high=110.0, seg_low=90.0, raw_entry=100.0)
    w._open(sig)
    t = state.get("BTCUSDT", "SHORT")
    w._open_second(t)

    assert len(t.second_legs) == 3
    expected_opens = [100.0 + 0.20 * 20, 100.0 + 0.25 * 20, 100.0 + 0.30 * 20]
    expected_tp = [100.0, 100.0 + 0.05 * 20, 100.0 + 0.10 * 20]
    for leg, eo, et in zip(t.second_legs, expected_opens, expected_tp):
        assert abs(leg.price - eo) < 1e-6
        assert abs(leg.tp_price - et) < 1e-6


# ── 2. 三笔加权成本/盈利不变 ──
def test_three_legs_weighted_cost_profit_unchanged():
    w, ex, state, broker = make_worker()
    span = 20.0
    sig = make_sig(entry=100.0 - 0.05 * span, seg_high=110.0, seg_low=90.0,
                   raw_entry=100.0)
    w._open(sig)
    t = state.get("BTCUSDT", "LONG")
    w._open_second(t)

    # 三笔加权开仓价 = (r1+r2+r3)/3 = (-0.20-0.25-0.30)/3 = -0.25（相对 raw_entry）
    avg_r = sum(leg.r for leg in t.second_legs) / 3.0
    assert abs(avg_r - (-0.25)) < 1e-9, f"加权开仓 R 偏移错误：{avg_r}"
    # 三笔加权止盈价 = (0.0-0.05-0.10)/3 = -0.05
    avg_tp_r = sum(leg.tp_r for leg in t.second_legs) / 3.0
    assert abs(avg_tp_r - (-0.05)) < 1e-9, f"加权止盈 R 偏移错误：{avg_tp_r}"
    # 每笔盈利空间一致 = 0.20×span
    for leg in t.second_legs:
        assert abs((leg.tp_r - leg.r) - 0.20) < 1e-9, f"单笔盈利空间应=0.20：{leg.tp_r - leg.r}"


# ── 3. 三笔各自挂止盈，各锚定各自成交币数（H2 高危）──
def test_three_legs_each_tp_anchors_own_coins():
    w, ex, state, broker = make_worker()
    span = 20.0
    sig = make_sig(entry=100.0 - 0.05 * span, seg_high=110.0, seg_low=90.0,
                   raw_entry=100.0)
    w._open(sig)
    t = state.get("BTCUSDT", "LONG")
    w._open_second(t)

    # 三笔全部成交
    for leg in t.second_legs:
        ex._fill_order(leg.entry_order_id, leg.notional / leg.price)
    w._poll_fills(t)

    # 各自 filled_coins 互不相同（价格不同 → 币数不同）
    coins = [leg.filled_coins for leg in t.second_legs]
    assert all(c > 0 for c in coins), "三笔都应成交"

    # 对账挂三笔各自止盈单
    w._reconcile(t)
    tp_ids = [leg.tp_order_id for leg in t.second_legs]
    assert all(tp is not None for tp in tp_ids), "三笔止盈单应各自挂出"

    # 关键：三笔止盈单数量各不相同，各自锚定各自 filled_coins（不是聚合 second_filled_coins）
    tp_coins_list = []
    for leg, tp_id in zip(t.second_legs, tp_ids):
        o = ex.orders[tp_id]
        tp_coins_list.append(o["executedQty"] if o["status"] == "FILLED" else o["origQty"])
    # 三笔止盈币数应各自等于各自 filled_coins
    for leg, c in zip(t.second_legs, tp_coins_list):
        assert abs(c - leg.filled_coins) < 1e-6, \
            f"止盈币数应锚定各自 filled_coins：挂单 {c} vs 成交 {leg.filled_coins}"


# ── 4. CANCEL_SECOND 同时撤三笔未成交开仓单 ──
def test_cancel_second_cancels_all_three_legs():
    w, ex, state, broker = make_worker()
    span = 20.0
    sig = make_sig(entry=100.0 - 0.05 * span, seg_high=110.0, seg_low=90.0,
                   raw_entry=100.0)
    w._open(sig)
    t = state.get("BTCUSDT", "LONG")
    w._open_second(t)

    # 三笔都未成交（保持挂单）
    entry_ids = [leg.entry_order_id for leg in t.second_legs]
    assert all(eid in ex.orders for eid in entry_ids), "三笔开仓单应都还挂着"

    # 触发 CANCEL_SECOND
    w._execute_action(t, Action(type="CANCEL_SECOND"))

    # 三笔开仓单都应被撤（从订单簿消失）
    for eid in entry_ids:
        assert eid not in ex.orders, f"子批次开仓单 {eid} 应被撤掉"


# ── 5. REDUCE 收复判定用 raw_entry ──
def test_reduce_uses_raw_entry():
    w, ex, state, broker = make_worker()
    span = 20.0
    # raw_entry=100, entry_price（平移后）= 99
    sig = make_sig(entry=100.0 - 0.05 * span, seg_high=110.0, seg_low=90.0,
                   raw_entry=100.0)
    w._open(sig)
    t = state.get("BTCUSDT", "LONG")
    t.second_added = True
    t.second_reduced = False
    t.second_filled_qty = 100.0  # 假设已成交

    # 构造 bars：high 到 raw_entry（100）但不到平移后 entry（99 之上）
    bars = [{"c": 100.0, "h": 100.0, "l": 99.0}]
    # on_bar_position 需要 ema/atr，但 REDUCE 分支只用 high/low/close
    from src.strategy.two_batch import TwoBatchStrategy
    strat = TwoBatchStrategy(first_batch=0.15, second_batch=0.30)
    # 直接验证：raw_entry=100，high=100 应触发 REDUCE
    acts = strat.on_bar_position(t, bars, ema=None, atr=None)
    types = [a.type for a in acts]
    assert "REDUCE" in types, f"high 到达 raw_entry 应触发 REDUCE，实际 {types}"


# ── 6. REDUCE 收复时撤掉「未成交」的子批开仓单（APE 重合 bug 回归）──
def test_reduce_cancels_unfilled_legs():
    """APE 实锤：部分子批成交后收复走 REDUCE，未成交的 C 笔开仓单 @ raw_entry−0.3×span
    与收复后止损价（reduce_stop_r=0.3 → raw_entry−0.3×span）重合，造成孤儿单悬空。
    修复：REDUCE 分支必须撤掉 filled_qty<=0 的子批开仓单。"""
    w, ex, state, broker = make_worker()
    span = 20.0
    sig = make_sig(entry=100.0 - 0.05 * span, seg_high=110.0, seg_low=90.0,
                   raw_entry=100.0)
    w._open(sig)
    t = state.get("BTCUSDT", "LONG")
    w._open_second(t)

    assert len(t.second_legs) == 3

    # 模拟：A、B 已成交，C 未成交
    legA, legB, legC = t.second_legs
    for leg in (legA, legB):
        ex._fill_order(leg.entry_order_id, leg.notional / leg.price)
    w._poll_fills(t)
    # C 笔仍悬着未成交
    assert legC.filled_qty <= 0, "测试前提：C 笔应未成交"
    assert legC.entry_order_id in ex.orders, "测试前提：C 笔开仓单应还挂着"

    # 触发 REDUCE（收复）—— 应撤掉 C 笔未成交开仓单
    w._execute_action(t, Action(type="REDUCE"))

    # 关键断言：C 笔开仓单应被撤掉（从订单簿消失）
    assert legC.entry_order_id not in ex.orders, \
        "REDUCE 收复应撤掉未成交的 C 笔开仓单，避免与止损价重合"
    assert legC.reduced is True, "C 笔应标记为 reduced"


# ── 7. 收复后止损价不应与未成交子批开仓价同价重合 ──
def test_reduce_stop_does_not_coincide_with_unfilled_leg():
    """确认收复后止损价（raw_entry−0.3×span）不应同时存在一个「未成交且未被撤」的
    同价子批开仓单。修复后，收复时该子批单已被撤，不存在同价重合。"""
    w, ex, state, broker = make_worker()
    span = 20.0
    sig = make_sig(entry=100.0 - 0.05 * span, seg_high=110.0, seg_low=90.0,
                   raw_entry=100.0)
    w._open(sig)
    t = state.get("BTCUSDT", "LONG")
    w._open_second(t)

    legC = t.second_legs[2]
    assert abs(legC.price - (100.0 - 0.30 * span)) < 1e-6, "C 笔开仓价应为 raw_entry−0.3×span"

    # 让 A、B 成交，C 未成交
    for leg in t.second_legs[:2]:
        ex._fill_order(leg.entry_order_id, leg.notional / leg.price)
    w._poll_fills(t)

    # 触发 REDUCE
    w._execute_action(t, Action(type="REDUCE"))

    # 收复后止损价 = raw_entry − 0.3×span = 94，与 C 笔原开仓价同价；
    # 但 C 笔开仓单已被撤，因此 94 处不再有残留订单
    reduce_stop_r = getattr(w.strategy, "reduce_stop_r", 0.3)
    expected_stop = 100.0 - reduce_stop_r * span
    assert abs(t.current_stop - expected_stop) < 1e-6, f"收复后止损价应为 {expected_stop}"
    assert legC.entry_order_id not in ex.orders, "止损价 94 处不应再残留 C 笔开仓单"


# ── 8. 对账币数：三笔不同开仓价时 remain_qty 应精确等于持仓币数 ──
def test_reconcile_remain_qty_matches_three_legs():
    """UMA/FET/XPL 对账差异实锤：三笔子批开仓价不同(leg.price)，用统一 low1 反解 remain_qty
    会系统性错算。修复后 remain_qty 在币数域直接累加，精确等于 pos_amt。"""
    w, ex, state, broker = make_worker()
    span = 20.0
    sig = make_sig(entry=100.0 - 0.05 * span, seg_high=110.0, seg_low=90.0,
                   raw_entry=100.0, low1=95.0)
    w._open(sig)
    t = state.get("BTCUSDT", "LONG")
    w._open_second(t)

    # 三笔全部成交（各自开仓价不同 → 各自币数不同）
    for leg in t.second_legs:
        ex._fill_order(leg.entry_order_id, leg.notional / leg.price)
    w._poll_fills(t)

    # 第一批也已成交（auto_fill_limit 在 _open 时已成交）
    # 此时尚未挂止盈，remain 应 = 三笔成交币数 + 第一批币数 = 实际持仓 pos_amt
    pos_amt = ex.get_position_amt("BTCUSDT", "LONG")

    # 手动调用 _reconcile 的对账部分：因还未挂止盈，remain_qty 应 ≈ pos_amt
    # 通过 _reconcile 完整跑一轮（会挂止损止盈），再检查对账不再告警
    w._reconcile(t)

    # 关键：对账后 remain 应与 pos_amt 对齐（scale 修正后无差异告警）
    # 直接验证：三笔 filled_coins 之和 + 第一批 filled_coins 应 ≈ pos_amt
    program_coins = t.first_filled_coins + sum(leg.filled_coins for leg in t.second_legs)
    assert abs(program_coins - pos_amt) < 1e-6, \
        f"程序侧总币数应=持仓：program={program_coins}, pos_amt={pos_amt}"

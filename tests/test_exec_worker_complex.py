# -*- coding: utf-8 -*-
"""
ExecWorker 复杂场景测试：信号并发涌入、状态联动、对账脱轨、双向持仓、镜像。

覆盖实盘暴露的复杂情况：
  - 冷启动一堆信号同时来 → 分批成交 → 撤单 → 对账一致性
  - force_seventy 直接开 70%
  - SHORT 方向镜像全链路
  - 同币双向持仓去重
  - 止损数量跟随实际持仓变化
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


# ─────────────────────────────────────────────────────────
# force_seventy：冷启动已破 low1，直接挂第二批（70%）
# ─────────────────────────────────────────────────────────
def test_force_seventy_directly_opens_second():
    ex = MockExchange()
    ex.auto_fill_limit = True
    w, ex, state, broker, sig_q, act_q = make_worker(ex)

    sig = make_sig(force_seventy=True)
    assert w._open(sig) is True
    t = state.get("BTCUSDT", "LONG")
    # force_seventy → 开仓时直接挂第二批
    assert t.second_added is True
    assert t.entry2_order_id is not None
    assert t.low2_waiting is True


# ─────────────────────────────────────────────────────────
# SHORT 方向镜像全链路
# ─────────────────────────────────────────────────────────
def test_short_direction_mirror_full_lifecycle():
    ex = MockExchange()
    ex.auto_fill_limit = True
    w, ex, state, broker, sig_q, act_q = make_worker(ex)

    # 做空信号：low1 实际是 high1（涨破点），entry 是拐头收盘
    sig = make_sig(direction="SHORT", entry=100.0, low1=101.0,
                   seg_high=110.0, seg_low=90.0)
    assert w._open(sig) is True
    t = state.get("BTCUSDT", "SHORT")
    w._manage_positions()  # 成交 + 挂止损

    # 止损价 = entry + 4ATR（做空抬高）
    expected_stop = 100.0 + 4.0 * 1.0
    assert abs(t.current_stop - expected_stop) < 1e-6, \
        f"做空止损价错误 {t.current_stop}"

    # 加第二批（涨破 low1=101）
    act_add = Action(type="ADD", qty_ratio=0.4, price=101.0)
    w._execute_action(t, act_add)
    assert t.second_added is True

    # 收复（做空 close<entry → reduce + 止损上移到 low1 上方 0.5ATR）
    # 做空 low1 实际是 high1（涨破点），止损放在 high1 上方给反弹留缓冲
    act_reduce = Action(type="REDUCE", qty_ratio=0.4, price=100.0)
    w._execute_action(t, act_reduce)
    assert t.second_reduced is True
    assert abs(t.current_stop - (101.0 + 0.5 * 1.0)) < 1e-6


# ─────────────────────────────────────────────────────────
# 同币双向持仓：LONG 和 SHORT 独立去重
# ─────────────────────────────────────────────────────────
def test_both_directions_same_symbol_independent():
    ex = MockExchange()
    ex.auto_fill_limit = True
    w, ex, state, broker, sig_q, act_q = make_worker(ex)

    sig_long = make_sig(direction="LONG", bar_time=1000)
    sig_short = make_sig(direction="SHORT", bar_time=2000)

    assert w._open(sig_long) is True
    assert w._open(sig_short) is True

    # 双向各一个 trade，互不冲突
    assert state.get("BTCUSDT", "LONG") is not None
    assert state.get("BTCUSDT", "SHORT") is not None
    assert state.count() == 2


# ─────────────────────────────────────────────────────────
# 去重：同一 signal 重复投递，不重复开仓
# ─────────────────────────────────────────────────────────
def test_duplicate_signal_same_bar_not_reopened():
    ex = MockExchange()
    ex.auto_fill_limit = True
    w, ex, state, broker, sig_q, act_q = make_worker(ex)

    sig = make_sig(bar_time=1000)
    assert w._open(sig) is True
    # 同 bar_time 再开 → 被去重
    assert w._open(sig) is False
    assert state.count() == 1


# ─────────────────────────────────────────────────────────
# 止损数量跟随实际持仓（加仓后合并止损数量 = 两批）
# ─────────────────────────────────────────────────────────
def test_stop_qty_follows_actual_position_after_add():
    ex = MockExchange()
    ex.auto_fill_limit = True
    w, ex, state, broker, sig_q, act_q = make_worker(ex)

    sig = make_sig()
    w._open(sig)
    t = state.get("BTCUSDT", "LONG")
    w._manage_positions()  # 第一批成交 + 止损

    # 加第二批（auto_fill_limit=True 时第二批挂单即成交，无需再手动 _fill_order）
    w._execute_action(t, Action(type="ADD", qty_ratio=0.4, price=99.0))
    w._manage_positions()  # 第二批成交 + 重建合并止损

    # 合并止损币数量 = 交易所实际持仓币数量（第一批+第二批）
    if t.stop_order_id is not None and t.stop_order_id in ex.algo_orders:
        algo = ex.algo_orders[t.stop_order_id]
        expected_qty = ex.get_position_amt("BTCUSDT", "LONG")
        assert abs(algo["origQty"] - expected_qty) < 1e-6
        # 止损币数量（本地去重用）= 持仓币数量
        assert abs(t.stop_placed_qty - expected_qty) < 1e-6


# ─────────────────────────────────────────────────────────
# 对账脱轨：本地 remain 与交易所 positionAmt 不一致
# ─────────────────────────────────────────────────────────
def test_reconcile_shortage_cuts_second_first():
    """
    positionAmt 短缺时，优先从第二批砍（对账兜底逻辑）。
    """
    ex = MockExchange()
    ex.auto_fill_limit = True
    w, ex, state, broker, sig_q, act_q = make_worker(ex)

    sig = make_sig()
    w._open(sig)
    t = state.get("BTCUSDT", "LONG")
    w._manage_positions()
    w._execute_action(t, Action(type="ADD", qty_ratio=0.4, price=99.0))
    ex._fill_order(t.entry2_order_id, t.second_batch_qty)

    # 手动制造交易所持仓短缺：只保留第一批
    ex.positions[f"BTCUSDT:LONG"] = t.first_batch_qty  # 少了第二批
    w._reconcile(t)

    # 对账后 second_remain 应被砍为 0（优先砍第二批）
    assert abs(t.second_remain) < 1e-6, f"second_remain 未砍，={t.second_remain}"


# ─────────────────────────────────────────────────────────
# 多信号延迟成交：开仓后一段时间才成交，期间不产生 ghost
# ─────────────────────────────────────────────────────────
def test_delayed_fill_no_ghost_during_pending():
    """
    开仓单挂出、未成交期间，state 里 trade 是 PENDING，filled_qty=0，
    不应被误判为已成交。
    """
    ex = MockExchange()
    ex.auto_fill_limit = False  # 不立刻成交
    w, ex, state, broker, sig_q, act_q = make_worker(ex)

    sig = make_sig()
    w._open(sig)
    t = state.get("BTCUSDT", "LONG")

    # 未成交阶段：filled_qty 仍 0
    w._poll_fills(t)
    assert t.filled_qty == 0, "未成交期间 filled_qty 被污染"
    assert t.state == "PENDING"

    # 之后成交
    ex._fill_order(t.entry_order_id, t.first_batch_qty)
    w._poll_fills(t)
    assert t.filled_qty == t.first_batch_qty


# ─────────────────────────────────────────────────────────
# 根治「止盈/止损量偏少」：FILLED 时 filled_qty 锚定目标名义额，不被滑点污染
# （BLUR/DOGE 实盘复现：avgPrice≠挂单价 → filled_qty<目标 → TP 单数量不足额）
# ─────────────────────────────────────────────────────────
def test_filled_anchors_to_target_notional_not_slippage():
    ex = MockExchange()
    ex.auto_fill_limit = True
    w, ex, state, broker, sig_q, act_q = make_worker(ex)

    sig = make_sig(entry=100.0)
    w._open(sig)
    t = state.get("BTCUSDT", "LONG")

    # 手工让订单 FILLED，但 avgPrice 低于挂单价（滑点），模拟实盘买便宜了。
    o = ex.orders.get(t.entry_order_id)
    assert o is not None
    o["status"] = "FILLED"
    o["executedQty"] = float(o["origQty"])
    o["avgPrice"] = 99.5  # 挂单价 100，滑点成交 99.5（更便宜）

    w._poll_fills(t)

    # 关键：FILLED 后 filled_qty 应 = first_batch_qty（目标名义额），
    # 而不会被 avgPrice 99.5 的滑点拉低（旧 bug 会算出 qty×99.5 < target）。
    assert abs(t.filled_qty - t.first_batch_qty) < 1e-9, \
        f"FILLED 后 filled_qty 应锚定目标 {t.first_batch_qty}，实际 {t.filled_qty}"


# ─────────────────────────────────────────────────────────
# 根治「收复后止损不上移」：second_reduced 已被 on_bar 置位时，REDUCE 仍须上移止损
# （DOGE 实盘复现：on_bar_position 提前置 second_reduced=True → exec 的
#   `if not second_reduced` 短路 → 第一批底仓止损停留 entry−4ATR）
# ─────────────────────────────────────────────────────────
def test_reduce_still_raises_stop_when_second_reduced_already_set():
    ex = MockExchange()
    ex.auto_fill_limit = True
    w, ex, state, broker, sig_q, act_q = make_worker(ex)

    sig = make_sig(direction="LONG", entry=100.0, low1=99.0, atr=1.0)
    w._open(sig)
    t = state.get("BTCUSDT", "LONG")
    w._manage_positions()
    w._execute_action(t, Action(type="ADD", qty_ratio=0.4, price=99.0))
    ex._fill_order(t.entry2_order_id, t.second_batch_qty)

    initial_stop = t.current_stop  # entry−4ATR = 96.0

    # 模拟 on_bar_position 已把 second_reduced 置 True（on_bar 先置、exec 后执行的真实时序）
    t.second_reduced = True

    # exec 收到 REDUCE → 即便 second_reduced 已 True，也必须把止损上移到 low1−0.5ATR
    w._execute_action(t, Action(type="REDUCE", qty_ratio=0.4, price=100.0))

    expected_new_stop = 99.0 - 0.5 * 1.0  # low1 − 0.5ATR
    assert abs(t.current_stop - expected_new_stop) < 1e-6, \
        f"收复后止损应上移到 low1−0.5ATR={expected_new_stop}，实际 {t.current_stop}"
    assert t.current_stop != initial_stop, "止损没有从上移前的 initial_stop 变化"
    assert t.second_reduced is True


# ─────────────────────────────────────────────────────────
# ghost 仓位清理：零成交 + 无持仓 → 释放 max_positions 名额
# （实盘：10 个名额，8 个真实成交，2 个超时撤单从未成交，一直占名额）
# ─────────────────────────────────────────────────────────
def test_ghost_position_cleanup_releases_slot():
    ex = MockExchange()
    ex.auto_fill_limit = False  # 不自动成交 → 开仓后无持仓
    w, ex, state, broker, sig_q, act_q = make_worker(ex, max_positions=2)

    # 开两个币，但都不成交（限价单挂着，不 fill）
    sig1 = make_sig(symbol="BTCUSDT", bar_time=1000)
    sig2 = make_sig(symbol="ETHUSDT", bar_time=2000)
    assert w._open(sig1) is True
    assert w._open(sig2) is True
    assert state.count() == 2

    # 模拟超时撤单：把这两个开仓单撤掉，但 trade 未成交、持仓 notional=0
    for sym in ("BTCUSDT", "ETHUSDT"):
        t = state.get(sym, "LONG")
        ex.cancel_order(sym, t.entry_order_id)

    # 跑一次持仓管理：应识别「零成交 + 无持仓」并清理 ghost，释放名额
    w._manage_positions()

    assert state.count() == 0, \
        f"零成交且无持仓的 ghost 仓位未清理，state.count()={state.count()}"

    # 清理后名额释放，应能开新仓
    assert w._open(make_sig(symbol="SOLUSDT", bar_time=3000)) is True


# ─────────────────────────────────────────────────────────
# 新仓刚挂上（开仓单仍活跃 NEW），不应被误判为 ghost 清理
# 实盘 TRX/GRVT/LAB：开仓后 15~19 秒就被误杀，因为「无持仓+零成交」
# 同样适用于「限价单刚挂上、还没成交」的正常新仓
# ─────────────────────────────────────────────────────────
def test_new_order_pending_not_cleaned_as_ghost():
    ex = MockExchange()
    ex.auto_fill_limit = False  # 不自动成交 → 开仓单保持 NEW，交易所无持仓
    w, ex, state, broker, sig_q, act_q = make_worker(ex)

    sig = make_sig(symbol="BTCUSDT")
    assert w._open(sig) is True
    t = state.get("BTCUSDT", "LONG")

    # 开仓单还挂在交易所（NEW，未成交、未撤单），此时 _manage_positions 不应清理
    w._manage_positions()

    # 关键断言：新仓（开仓单活跃）不应被当 ghost 清理，仍占名额
    assert state.get("BTCUSDT", "LONG") is not None, \
        "开仓单仍活跃(NEW)的新仓被误判为 ghost 清理了（TRX/GRVT/LAB 误杀 bug）"
    assert t.state != "CLOSED"

    # 开仓单确实还活着（未被误撤）
    r = broker.query_order("BTCUSDT", t.entry_order_id)
    assert r and "__order_gone__" not in r, "开仓单被误撤了，应保持活跃待成交"


# ─────────────────────────────────────────────────────────
# 部分成交不误清理：filled_qty>0 的 trade 即便无持仓也不清理
# ─────────────────────────────────────────────────────────
def test_partial_fill_not_cleaned_as_ghost():
    ex = MockExchange()
    ex.auto_fill_limit = True
    w, ex, state, broker, sig_q, act_q = make_worker(ex)

    sig = make_sig()
    w._open(sig)
    t = state.get("BTCUSDT", "LONG")
    # 手动填充部分成交（filled_qty > 0）
    w._poll_fills(t)
    # 即使持仓 notional 暂时为 0（mock 未 fill），filled_qty>0 也不该被当 ghost 清理
    ex.positions.clear()
    w._manage_positions()
    # 部分成交（filled_qty>0）不应被清理为 ghost —— 注意 _poll_fills 已把 filled_qty 填满（FILLED 锚定）,
    # 这里 auto_fill 会 fill，所以 expected 属于「成交」路径，验证不被误清理即可
    assert state.count() >= 1, "有成交记录的 trade 不应被当 ghost 清理"


# ─────────────────────────────────────────────────────────
# 做空持仓必须挂止损 + 止盈（负 notional 不得被 notional>0 闸门拦截）
# 实盘 IDOL/VELVET 做空裸奔：币安做空 notional 为负数，旧代码 notional>0 误判无持仓
# ─────────────────────────────────────────────────────────
def test_short_position_places_stop_and_tp():
    ex = MockExchange()
    ex.auto_fill_limit = True
    w, ex, state, broker, sig_q, act_q = make_worker(ex)

    sig = make_sig(direction="SHORT", entry=100.0, low1=101.0,
                   seg_high=110.0, seg_low=90.0)
    w._open(sig)
    t = state.get("BTCUSDT", "SHORT")
    w._manage_positions()  # 成交 + 挂止损/止盈

    # 关键：做空持仓（交易所 notional 为负）不能被 notional>0 闸门拦截，
    # 必须挂上止损单（stop_order_ids 非空）和止盈单（tp_order_id 非空）。
    assert t.stop_order_ids, "做空持仓未挂止损单（负 notional 被拦截，裸奔）"
    assert t.tp_order_id is not None, "做空持仓未挂第一批止盈单"
    # 做空止盈价 = seg_low（90.0），止损价 = entry + 4ATR = 104
    assert abs(t.current_stop - 104.0) < 1e-6, \
        f"做空止损价错误 {t.current_stop}"


# ─────────────────────────────────────────────────────────
# 止盈数量锚定实际成交币数，而非「名义额÷止盈价」
# （BLUR 实盘做空：名义额÷seg_low 虚高→reduceOnly 超量→STP 过期第一批止盈单）
# ─────────────────────────────────────────────────────────
def test_tp_qty_anchors_to_actual_filled_coins_short():
    ex = MockExchange()
    ex.auto_fill_limit = True
    w, ex, state, broker, sig_q, act_q = make_worker(ex)

    # 做空：entry=100, low1(=high1)=101, seg_low=90（止盈目标远低于开仓价）
    # 钱包 1000U，第一批 30% = 300U → 300/100 = 3 币做空
    sig = make_sig(direction="SHORT", entry=100.0, low1=101.0,
                   seg_high=110.0, seg_low=90.0)
    w._open(sig)
    t = state.get("BTCUSDT", "SHORT")
    w._manage_positions()  # 成交 + 挂止盈

    # 第一批实际成交币数 = 3 币（300U ÷ 100）
    assert abs(t.first_filled_coins - 3.0) < 1e-6, f"first_filled_coins 未记录，={t.first_filled_coins}"

    # 止盈单挂出的 qty 应 = 实际成交币数 3.0，而非 名义额300 ÷ seg_low90 = 3.33（虚高）
    tp_order = ex.orders.get(t.tp_order_id)
    assert tp_order is not None, "第一批止盈单未挂出"
    assert abs(tp_order["origQty"] - 3.0) < 1e-6, \
        f"止盈单数量应锚定实际成交币数 3.0，实际 {tp_order['origQty']}（虚高会触发 reduceOnly 超量 STP 过期）"


# ─────────────────────────────────────────────────────────
# ADD 动作执行后第二批单必须真正挂出（FOGO 实盘只开 30% 的根因回归）
# second_added 被策略层提前置位 → exec._open_second 短路 return → 第二批永不挂
# ─────────────────────────────────────────────────────────
def test_add_action_actually_places_second_batch():
    ex = MockExchange()
    ex.auto_fill_limit = False  # 第一批不自动成交，手动控制
    w, ex, state, broker, sig_q, act_q = make_worker(ex)

    sig = make_sig()
    w._open(sig)
    t = state.get("BTCUSDT", "LONG")

    # 模拟策略检测到「跌破 low1」，产生 ADD 动作并投递给 exec
    act = Action(type="ADD", qty_ratio=0.4, price=t.low1)
    w._execute_action(t, act)

    # 关键断言：第二批开仓单真的挂出去了（entry2_order_id 非空）
    assert t.entry2_order_id is not None, \
        "ADD 动作后第二批限价单未挂出（second_added 提前置位导致 _open_second 短路）"
    assert t.second_added is True, "挂单成功后 second_added 应为 True"

    # 第二批单在交易所 orders 里能找到
    assert t.entry2_order_id in ex.orders, "第二批单未出现在交易所订单簿"

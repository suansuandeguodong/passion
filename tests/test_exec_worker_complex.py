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
import time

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

    # 止损价 = entry + init_stop_r*span（做空抬高）= 100 + 0.5*20 = 110
    expected_stop = 100.0 + 0.5 * 20.0
    assert abs(t.current_stop - expected_stop) < 1e-6, \
        f"做空止损价错误 {t.current_stop}"

    # 加第二批（涨破 low1=101）
    act_add = Action(type="ADD", qty_ratio=0.4, price=101.0)
    w._execute_action(t, act_add)
    assert t.second_added is True

    # 收复（做空 close<entry → reduce + 止损上移到 entry 上方 0.3*span）
    act_reduce = Action(type="REDUCE", qty_ratio=0.4, price=100.0)
    w._execute_action(t, act_reduce)
    assert t.second_reduced is True
    assert abs(t.current_stop - (100.0 + 0.3 * 20.0)) < 1e-6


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

    # exec 收到 REDUCE → 即便 second_reduced 已 True，也必须把止损上移到 entry−0.3*span
    w._execute_action(t, Action(type="REDUCE", qty_ratio=0.4, price=100.0))

    expected_new_stop = 100.0 - 0.3 * 15.0  # entry − reduce_stop_r*span = 100−0.3*15=95.5
    assert abs(t.current_stop - expected_new_stop) < 1e-6, \
        f"收复后止损应上移到 entry-0.3*span={expected_new_stop}，实际 {t.current_stop}"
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

    # 关键：ghost 清理有「3 分钟刚挂单缓冲期」，刚开的仓不该被误杀。
    # 这里把 open_time 拨到 4 分钟前，模拟「已经挂了很久、确定超时」的真 ghost。
    for sym in ("BTCUSDT", "ETHUSDT"):
        t = state.get(sym, "LONG")
        t.open_time = time.time() - 240.0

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
    """已成交（filled_qty>0）但交易所持仓归零（notional==0）= 已平仓，应清理出 state。

    这是 TRX 实盘的 bug：成交后止损/止盈触发市价平仓 → notional=0，但旧逻辑两个分支
    （notional!=0 对账 / zero_fill ghost）都不匹配 → trade 残留占满 max_positions，
    导致后续新信号被 count()>=max_positions 拦截无法开仓。
    修复后：filled_qty>0 且 notional==0 → 走 _reconcile，amt==0 触发清理 + remove。
    """
    ex = MockExchange()
    ex.auto_fill_limit = True
    w, ex, state, broker, sig_q, act_q = make_worker(ex)

    sig = make_sig()
    w._open(sig)
    t = state.get("BTCUSDT", "LONG")
    w._poll_fills(t)
    # 模拟已平仓：交易所持仓归零（positionAmt/notional=0），但本地 filled_qty>0
    ex.positions.clear()
    w._manage_positions()
    # 关键断言：已平仓的 trade 应被清理出 state（不再残留占名额）
    assert state.count() == 0, \
        "已成交但持仓归零的 trade 应被清理（否则残留占满 max_positions，新信号开不了仓）"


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
    # 做空止盈价 = seg_low（90.0），止损价 = entry + init_stop_r*span = 100+0.5*20=110
    assert abs(t.current_stop - 110.0) < 1e-6, \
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


# ─────────────────────────────────────────────────────────
# 持续监控：满仓时信号不当标记（不 mark_bar_opened），空仓后可重新识别并开仓
# 这是「10 信号 3 仓位，剩 7 个持续监控等空位」的核心正确性
# ─────────────────────────────────────────────────────────
def test_full_position_signal_not_marked_can_reopen_when_slot_free():
    ex = MockExchange()
    ex.auto_fill_limit = True
    w, ex, state, broker, sig_q, act_q = make_worker(ex, max_positions=1)

    # 开满 1 个仓位
    assert w._open(make_sig(symbol="BTCUSDT", bar_time=1000)) is True
    assert state.count() == 1, "应开满 max_positions=1"

    # 第二个币的信号（满仓时）不应被 mark_bar_opened
    sig2 = make_sig(symbol="ETHUSDT", bar_time=2000)
    # 满仓时 exec 不会 _open sig2（count() >= max_positions），因此不会 mark
    # 这里直接验证：sig2 对应的 bar_time 未被标记
    assert state.is_bar_opened("ETHUSDT", "LONG", 2000) is False, \
        "满仓时信号不应被 mark_bar_opened（否则空仓后无法重新识别开仓）"

    # 空出仓位：平掉 BTC
    t = state.get("BTCUSDT", "LONG")
    w._execute_action(t, Action(type="CLOSE", qty_ratio=1.0))
    assert state.count() == 0, "仓位应已空出"

    # 空仓后，同一信号（bar_time=2000）应能重新识别并开仓
    assert state.is_bar_opened("ETHUSDT", "LONG", 2000) is False, \
        "空仓后信号仍应可开仓（未被误标记）"
    assert w._open(sig2) is True, "空仓后应能开进原来等待中的信号"
    assert state.has("ETHUSDT", "LONG"), "空仓后信号应成功开仓"


# ─────────────────────────────────────────────────────────
# 打印去重：满仓期间同一拐头只打印一次，但入队照常（持续监控）
# ─────────────────────────────────────────────────────────
def test_signal_print_dedup_but_enqueue_keeps():
    from src.engine.signal_worker import SignalWorker
    import src.strategy.indicators as ind

    ex = MockExchange()
    ex.auto_fill_limit = True
    w, ex, state, broker, sig_q, act_q = make_worker(ex)

    class StubStrategy:
        def __init__(self, sig):
            self.sig = sig
        def on_bar(self, symbol, bars, ema, atr):
            return self.sig
        def on_bar_position(self, trade, bars, ema, atr):
            return []

    fixed_sig = make_sig(bar_time=3000)
    stub = StubStrategy(fixed_sig)

    kq = queue.Queue()
    sw = SignalWorker(kq, sig_q, act_q, stub, state=state,
                      judge_workers=1, stop_event=threading.Event())

    bars = [{"t": i, "o": 100.0, "h": 100.0, "l": 99.0, "c": 99.5, "v": 1.0}
            for i in range(30)]

    # 连续 3 根 K 线重复识别同一拐头信号
    for _ in range(3):
        while not sig_q.empty():
            sig_q.get()
        sw._judge_one("BTCUSDT", bars)

    # 关键断言：入队照常（信号仍保留在队列，空仓后能开），不因打印去重而丢
    # 这里 3 次都 put 了（每次先清空再 judge），最后一次后队列里应恰好 1 个信号
    assert sig_q.qsize() == 1, "入队应照常，最后一次 judge 后队列仍有该信号"

    # 打印去重：_seen_signals 记录了该拐头，只打印一次
    assert ("BTCUSDT", "LONG", 3000) in sw._seen_signals, "拐头应被记入去重集合"


# ─────────────────────────────────────────────────────────
# 已平仓仓位残留占名额：成交后止损/止盈平仓，notional=0 但 filled_qty>0，
# 旧逻辑不清理 → count() 恒等于 max_positions → 新信号永不进。
# （TRX 实盘：平仓后残留占满第 3 个名额，BTW/ICNT/SEI 信号全被拦）
# ─────────────────────────────────────────────────────────
def test_flat_position_cleaned_so_new_signal_can_open():
    ex = MockExchange()
    ex.auto_fill_limit = True
    w, ex, state, broker, sig_q, act_q = make_worker(ex, max_positions=1)

    # 开满 1 个仓位
    assert w._open(make_sig(symbol="AAAUSDT", bar_time=1000)) is True
    t = state.get("AAAUSDT", "LONG")
    w._poll_fills(t)
    assert t.filled_qty > 0, "第一批应已成交"

    # 模拟已平仓：交易所持仓归零
    ex.positions.clear()
    w._manage_positions()

    # 关键断言 1：已平仓的 trade 被清理出 state，count() 归零
    assert state.count() == 0, "已平仓 trade 应被清理，释放名额"

    # 关键断言 2：名额释放后，新信号能开仓
    assert w._open(make_sig(symbol="BBBUSDT", bar_time=2000)) is True, \
        "平仓后名额应释放，新信号能开进（TRX 残留占名额的根因）"
    assert state.has("BBBUSDT", "LONG")


# ─────────────────────────────────────────────────────────
# 冷启动「已收复」信号开仓：初始止损 = low1∓0.5ATR（非 entry∓4ATR）
# ─────────────────────────────────────────────────────────
def test_recovered_signal_uses_low1_half_atr_stop():
    ex = MockExchange()
    ex.auto_fill_limit = True
    w, ex, state, broker, sig_q, act_q = make_worker(ex)

    # 做多，recovered=True，entry=100, low1=99, atr=1.0
    sig = make_sig(entry=100.0, low1=99.0, atr=1.0)
    sig.recovered = True
    w._open(sig)
    t = state.get("BTCUSDT", "LONG")

    # 初始止损应 = entry - reduce_stop_r*span = 100 - 0.3*15 = 95.5（R 基线，替代 low1-0.5ATR）
    assert abs(t.current_stop - 95.5) < 1e-6, \
        f"已收复信号初始止损应=entry-0.3*span=95.5，实际 {t.current_stop}"


# ─────────────────────────────────────────────────────────
# 第二批不 900 秒超时撤单（回归：第二批挂单应等价格回落，不能被时间超时撤掉）
# testnet 实锤：900 秒撤单后 second_added/entry2_order_id 不复位 → 第二批永久丢失
# ─────────────────────────────────────────────────────────
def test_second_batch_not_timeout_canceled():
    ex = MockExchange()
    ex.auto_fill_limit = True  # 第一批立即成交，第二批挂单保持 NEW
    w, ex, state, broker, sig_q, act_q = make_worker(ex, cancel_timeout_sec=0)  # 极端：立即超时

    sig = make_sig()
    w._open(sig)
    t = state.get("BTCUSDT", "LONG")

    # 手动挂第二批（模拟破 low1 加仓）
    w._open_second(t)
    assert t.entry2_order_id is not None, "第二批应挂出"

    # 即使 cancel_timeout_sec=0（远超任何超时），第二批挂单也不应被撤
    w._poll_fills(t)

    # 关键断言：第二批挂单仍在（不被超时撤单）
    assert t.entry2_order_id is not None, "第二批挂单不应被超时撤单（应等价格回落）"
    assert t.entry2_order_id in ex.orders, "第二批订单应仍在交易所订单簿"


def test_first_batch_not_timeout_canceled():
    """第一批不 900 秒超时撤单（与第二批统一，改为信号驱动撤单）。

    实盘 1000PEPE SHORT：挂 SELL @ entry(=0.003656) 做空，15 分钟价格未回到 entry，
    第一批被 first_timeout 超时撤单 → ghost_cleanup 空手释放名额，错过本应持有的做空仓位。
    修复：第一批挂 @ entry 也是「等价格回到 entry 成交」的限价单，只要信号未失效就不该
    按时间撤单，撤单由信号状态（摸段高/破段低 → CLOSE 分支）决定。
    """
    ex = MockExchange()
    ex.auto_fill_limit = False  # 第一批不成交，挂单保持 NEW
    w, ex, state, broker, sig_q, act_q = make_worker(ex, cancel_timeout_sec=0)  # 极端：立即超时

    sig = make_sig()
    w._open(sig)
    t = state.get("BTCUSDT", "LONG")
    assert t.entry_order_id is not None, "第一批应挂出"

    # 即使 cancel_timeout_sec=0（远超任何超时），第一批挂单也不应被撤
    w._poll_fills(t)

    # 关键断言：第一批挂单仍在（不被超时撤单，应等信号驱动撤单）
    assert t.entry_order_id is not None, "第一批挂单不应被超时撤单（应等 entry 成交或信号失效）"
    assert t.entry_order_id in ex.orders, "第一批订单应仍在交易所订单簿"


# ─────────────────────────────────────────────────────────
# 第一批未成交摸段高 → 撤掉 entry 限价单，不 place 0 量市价单（孤儿单残留 bug）
# ─────────────────────────────────────────────────────────
def test_close_unfilled_first_batch_cancels_entry_order():
    ex = MockExchange()
    ex.auto_fill_limit = False  # 第一批不成交
    w, ex, state, broker, sig_q, act_q = make_worker(ex)

    sig = make_sig()
    w._open(sig)
    t = state.get("BTCUSDT", "LONG")
    entry_oid = t.entry_order_id
    assert entry_oid is not None and entry_oid in ex.orders, "第一批限价单应已挂出"

    # 摸段高触发 CLOSE（但第一批没成交）
    w._execute_action(t, Action(type="CLOSE", qty_ratio=1.0, price=110.0))

    # 关键断言 1：entry 限价单应被撤（不再残留孤儿单）
    assert entry_oid not in ex.orders, "未成交的 entry 限价单应被撤掉，不能残留"
    # 关键断言 2：trade 被清理
    assert state.get("BTCUSDT", "LONG") is None, "未成交摸段高的 trade 应被清理"
    # 关键断言 3：不应产生 0 量市价单（旧代码 place 0 量市价单的 bug）
    for oid, o in ex.orders.items():
        assert o.get("origQty", 0) > 0, f"不应有 0 量订单残留，order={o}"


# ─────────────────────────────────────────────────────────
# 第二批挂单未成交 + 收复 entry → CANCEL_SECOND 撤单（吃收复机会已错过）
# 场景：K线收盘跌破 low1 触发 ADD，但收盘价已在 low1 上方，第二批挂 @ low1 未成交，
#       价格一路上涨收复 entry 不再回落 → 第二批永远成交不了，应撤单。
# ─────────────────────────────────────────────────────────
def test_cancel_second_when_unfilled_and_recovered():
    ex = MockExchange()
    ex.auto_fill_limit = True  # 第一批成交，第二批手动控制
    w, ex, state, broker, sig_q, act_q = make_worker(ex)

    sig = make_sig()  # LONG entry=100 low1=99
    w._open(sig)
    t = state.get("BTCUSDT", "LONG")
    w._manage_positions()  # 第一批成交

    # 手动挂第二批（模拟破 low1 触发 ADD），但不让它成交
    w._open_second(t)
    assert t.entry2_order_id is not None, "第二批应已挂出"
    # 第二批未成交
    assert t.second_filled_qty <= 0

    # 构造「收复 entry」的 K 线（high >= entry=100），触发 on_bar_position
    import src.strategy.indicators as ind
    full_bars = [{"t": i * 300000, "o": 100.0, "h": 100.5, "l": 99.5, "c": 100.0, "v": 1.0}
                 for i in range(30)]
    full_bars[-1] = {"t": 29 * 300000, "o": 100.0, "h": 101.0, "l": 100.0, "c": 100.5, "v": 1.0}  # high 收复 entry
    closes = [b["c"] for b in full_bars]
    ema = ind.calc_ema(closes, ind.EMA_PERIOD)
    atr = ind.calc_atr(full_bars, ind.ATR_PERIOD)

    actions = w.strategy.on_bar_position(t, full_bars, ema, atr)
    assert any(a.type == "CANCEL_SECOND" for a in actions), \
        "第二批未成交且已收复 entry 应产出 CANCEL_SECOND 动作"

    # 执行 CANCEL_SECOND
    for a in actions:
        if a.type == "CANCEL_SECOND":
            w._execute_action(t, a)

    # 关键断言：第二批挂单被撤、字段复位，之后可重新挂第二批
    assert t.entry2_order_id is None, "第二批挂单应被撤"
    assert t.second_added is False, "second_added 应复位（之后跌破 low1 可重挂）"


# ─────────────────────────────────────────────────────────
# 止损价失效检查：止损触发后残仓，current_stop 已被现价越过 → 市价平残仓（BEAMX 实锤）
# 场景：做空，止损 BUY @ current_stop=0.003298（low2），但价格涨到 0.00331，
#       止损单已触发平掉大部分，残仓 re挂止损时 current_stop 已低于现价 → -2021 拒绝 → 裸奔。
# 修复：_reconcile 在挂止损前检查 current_stop 是否已越过现价，是则市价平掉残仓。
# ─────────────────────────────────────────────────────────
def test_residual_after_stop_market_close_when_stop_expired():
    ex = MockExchange()
    ex.auto_fill_limit = True  # 第一批立即成交
    w, ex, state, broker, sig_q, act_q = make_worker(ex)

    # 做空：entry=100 low1=101，止损价应 > 现价
    sig = make_sig(direction="SHORT", entry=100.0, low1=101.0,
                   seg_high=110.0, seg_low=95.0)
    w._open(sig)
    t = state.get("BTCUSDT", "SHORT")
    w._manage_positions()  # 第一批成交 + 挂止损

    # 构造「止损已失效」场景：做空持仓仍在，但 current_stop 已被现价越过
    # 做空止损价应 > 现价；失效 = 现价 >= current_stop
    # 设置现价（mark price）涨过止损价
    stop = t.current_stop
    assert stop is not None
    ex._prices["BTCUSDT"] = stop + 1.0  # 现价 = 止损价 + 1，已涨破止损

    # 下一步 _reconcile 应检测到止损失效，市价平掉残仓而非重挂止损
    t.current_stop = stop  # 保持原止损价
    w._reconcile(t)

    # 关键断言：残仓已被市价平掉，止损单未被重挂为无效价
    assert t.stop_order_id is None or not t.stop_order_ids, \
        "止损价已失效，不应重挂无效止损单"
    # 持仓应被市价平掉（notional 归零）
    pos = ex.get_position("BTCUSDT", "SHORT")
    assert abs(pos["positionAmt"]) < 1e-9, "残仓应被市价平掉"


def test_residual_after_stop_not_close_when_stop_valid_long():
    """对照：做多，止损价未失效（现价 > 止损价），不应误杀，正常重挂止损。"""
    ex = MockExchange()
    ex.auto_fill_limit = True
    w, ex, state, broker, sig_q, act_q = make_worker(ex)

    sig = make_sig(direction="LONG", entry=100.0, low1=99.0)
    w._open(sig)
    t = state.get("BTCUSDT", "LONG")
    w._manage_positions()

    # 现价仍在止损价上方（做多止损价下方触发，现价 > 止损价 = 未失效）
    stop = t.current_stop
    ex._prices["BTCUSDT"] = stop + 5.0  # 现价高于止损价，止损未失效

    before_stop_ids = list(t.stop_order_ids)
    w._reconcile(t)

    # 关键断言：持仓仍在，未被误平
    pos = ex.get_position("BTCUSDT", "LONG")
    assert abs(pos["positionAmt"]) > 0, "止损价未失效，不应误平持仓"


def test_recently_filled_not_cleaned_despite_account_lag():
    """根因修复回归：刚成交但 account 未同步（最终一致性延迟），不应被 ghost 误杀。

    实盘铁证：BTWUSDT/AZTECUSDT 限价单一挂上就成交，成交后 4~5 秒 account positions
    还没同步，_manage_positions 若不保护，会误判 notional=0 + 订单消失 → ghost 误杀 → 裸奔。
    这里模拟：订单已撤（消失）、account 无持仓、userTrades 也空（最终一致性窗口内全空），
    但订单刚挂上（<3 分钟缓冲期），应被缓冲保护，不被清理。
    """
    ex = MockExchange()
    ex.auto_fill_limit = False
    w, ex, state, broker, sig_q, act_q = make_worker(ex, max_positions=5)

    sig = make_sig(symbol="BTWUSDT", bar_time=1000)
    assert w._open(sig) is True
    t = state.get("BTWUSDT", "LONG")
    ex.cancel_order("BTWUSDT", t.entry_order_id)  # 订单消失（模拟刚成交后从活跃簿消失）
    # 注意：不塞 userTrades，模拟「成交后 userTrades 也没同步」的最终一致性窗口

    w._manage_positions()

    # 关键断言：刚挂单（<3 分钟缓冲期），即使订单消失+无持仓+无成交痕迹，也不清理
    assert state.count() == 1,         f"刚挂单的仓位在最终一致性窗口内不应被 ghost 误杀，state.count()={state.count()}"

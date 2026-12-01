# -*- coding: utf-8 -*-
"""
Broker 精度对齐单元测试（BUG-2 根治：开仓数量取整方向 DOWN → HALF_UP）。

高价币 stepSize 粗（如 BNB stepSize=0.01 币 = 5.54U），开 20U 用 DOWN 会系统性少开 20%，
改 HALF_UP 把单边 -20% 变成对称 ±7%，仓位更贴近策略预期（接受少量超开）。
"""
from decimal import Decimal

import pytest

from src.exchange.broker import Broker


class _FakeClient:
    """最小 client，Broker 只需要 base/proxies（本测试不触发 exchangeInfo 网络拉取）。"""
    base = "https://example.com"
    proxies = {}


@pytest.fixture
def broker():
    b = Broker(_FakeClient())
    # 手动注入 symbol_info，避免 exchangeInfo 网络请求
    b._symbol_info = {
        "BNBUSDT": {
            "tick_size": Decimal("0.01"),
            "step_size": Decimal("0.01"),   # 高价币：1 档 = 5.54U
            "min_notional": 5.0,
        },
        "1000PEPEUSDT": {
            "tick_size": Decimal("0.0000001"),
            "step_size": Decimal("1"),       # 低价币：1 档 = 0.0038U，几乎无失真
            "min_notional": 5.0,
        },
    }
    b._symbol_info_ts = float("inf")  # 阻止 _load_symbol_info 覆盖
    return b


def test_round_qty_down_keeps_floor(broker):
    """DOWN（默认）向下取整，保证不超 stepSize（止盈/止损宁少勿多语义不变）。"""
    # BNB stepSize=0.01，0.037274 币 → DOWN 0.03 币
    assert broker.round_qty("BNBUSDT", 0.037274) == 0.03
    assert broker.round_qty("BNBUSDT", 0.037274, "DOWN") == 0.03


def test_round_qty_half_up_rounds_symmetrically(broker):
    """HALF_UP 四舍五入，把单边少开变成对称误差（BUG-2 根治核心）。"""
    # BNB 0.037274 币 → HALF_UP 0.04 币（+7.3%），而非 DOWN 0.03 币（-19.5%）
    assert broker.round_qty("BNBUSDT", 0.037274, "HALF_UP") == 0.04
    # 低价币几乎无影响
    assert broker.round_qty("1000PEPEUSDT", 5268.4, "HALF_UP") == 5268.0


def test_notional_to_qty_half_up_reduces_high_price_gap(broker):
    """开 20U BNB @ 554：DOWN 开到 16.6U（-19.5%），HALF_UP 开到 22.16U（+7.3%）。"""
    from src.core.risk import RiskManager
    risk = RiskManager(broker, first_batch=0.3, second_batch=0.4)

    price = 554.0
    notional = 20.65
    qty_down = risk.notional_to_qty("BNBUSDT", notional, price, "DOWN")
    qty_half = risk.notional_to_qty("BNBUSDT", notional, price, "HALF_UP")

    assert qty_down == 0.03, f"DOWN 应到 0.03 币，实际 {qty_down}"
    assert qty_half == 0.04, f"HALF_UP 应到 0.04 币，实际 {qty_half}"
    # HALF_UP 的实际名义额更接近目标（22.16 vs 16.62，距离 20.65 分别是 1.51 vs 4.03）
    assert abs(qty_half * price - notional) < abs(qty_down * price - notional), \
        "HALF_UP 应比 DOWN 更贴近目标名义额"

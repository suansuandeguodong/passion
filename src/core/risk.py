# -*- coding: utf-8 -*-
"""
仓位计算 + 风控规则。

仓位口径（定稿）：
  - 开仓基数 = 不含浮盈的总资金（钱包余额 totalWalletBalance），实时拉取
  - 每笔第一批 30% / 第二批 40%，基数都是「实时钱包余额」
  - 已持仓的保证金不扣除，即每次开仓都用同一个总资金数，不因已有持仓减少
  - 数量 = (钱包余额 × 比例) / 价格，向下对齐 stepSize
  - 杠杆取 min(全局配置, 该币最大杠杆)，全局默认 10
"""
from typing import Optional, Tuple


class RiskManager:
    def __init__(self, broker, first_batch: float = 0.30,
                 second_batch: float = 0.40,
                 leverage: int = 10, max_positions: int = 7,
                 cancel_timeout_sec: int = 900):
        self.broker = broker
        self.first_batch = first_batch
        self.second_batch = second_batch
        self.leverage = leverage
        self.max_positions = max_positions
        self.cancel_timeout_sec = cancel_timeout_sec

    def wallet_balance(self) -> float:
        """不含浮盈的总资金 = totalWalletBalance，实时从账户拉取。"""
        a = self.broker.client.get_account()
        try:
            return float(a.get("totalWalletBalance", 0) or 0)
        except Exception:
            return 0.0

    def compute_notional(self, ratio: float) -> float:
        """一笔的名义金额（USDT）= 钱包余额 × 比例。这是仓位大小的唯一口径。"""
        return self.wallet_balance() * ratio

    def compute_qty(self, symbol: str, price: float, ratio: float = None) -> float:
        """
        开仓单要求的币数量 = (钱包余额 × 比例) / 价格，向下对齐 stepSize。

        注意：这是「下单边界」的换算（币安下单要币数量）。内部业务口径一律用
        USDT 名义额（compute_notional），不要用手里的数量反过来推挤。
        """
        if ratio is None:
            ratio = self.first_batch
        notional = self.compute_notional(ratio)
        qty = notional / price if price > 0 else 0.0
        return self.broker.round_qty(symbol, qty)

    def qty_to_notional(self, qty: float, price: float) -> float:
        """币数量 → USDT 名义额（用给定价格）。"""
        return float(qty) * float(price)

    def notional_to_qty(self, symbol: str, notional: float, price: float, rounding: str = "DOWN") -> float:
        """USDT 名义额 → 币数量（对齐 stepSize）。下单边界用它。

        rounding: 取整方向，默认 DOWN。开仓应传 HALF_UP（BUG-2 根治：高价币 stepSize 粗，
        DOWN 系统性少开 20%，HALF_UP 变对称误差，接受少量超开）；止盈/止损兜底保持 DOWN。
        """
        if price <= 0:
            return 0.0
        return self.broker.round_qty(symbol, notional / price, rounding)

    def effective_leverage(self, symbol: str) -> int:
        """取 全局配置杠杆 与 该币最大杠杆 的较小值。"""
        max_lev = self.broker.get_max_leverage(symbol)
        return min(self.leverage, max_lev)

    def side_for_entry(self, direction: str) -> str:
        return "BUY" if direction == "LONG" else "SELL"

    def side_for_exit(self, direction: str) -> str:
        return "SELL" if direction == "LONG" else "BUY"

    def position_side(self, direction: str) -> str:
        return "LONG" if direction == "LONG" else "SHORT"

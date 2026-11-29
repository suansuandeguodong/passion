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
        """一笔的名义金额 = 钱包余额 × 比例。"""
        return self.wallet_balance() * ratio

    def compute_qty(self, symbol: str, price: float, ratio: float = None) -> float:
        """
        数量 = (钱包余额 × 比例) / 价格，向下对齐 stepSize。
        ratio 默认第一批比例 0.30。
        """
        if ratio is None:
            ratio = self.first_batch
        notional = self.compute_notional(ratio)
        qty = notional / price if price > 0 else 0.0
        return self.broker.round_qty(symbol, qty)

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

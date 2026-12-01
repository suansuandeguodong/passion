# -*- coding: utf-8 -*-
"""
币安 USDT 永续合约 下单执行层（Broker）。

职责：
  - 价格/数量精度对齐（exchangeInfo filters）
  - 开仓限价单、止盈止损（Algo 条件单）
  - 撤单、查询

关键（双向持仓 + 多资产保证金模式，旧程序已验证）：
  - 下单必传 positionSide=LONG/SHORT
  - 平仓不传 reduceOnly（报 -1106）
  - 条件单必须走 /fapi/v1/algoOrder（普通 order 会报 -4120）
  - 条件单触发价字段是 triggerPrice
"""
import time
from decimal import Decimal, ROUND_DOWN, ROUND_UP, ROUND_HALF_UP
from typing import Optional, Dict, Any

from src.exchange.client import BinanceFutures


class Broker:
    def __init__(self, client: BinanceFutures):
        self.client = client
        self._symbol_info: Dict[str, Dict[str, Any]] = {}
        self._symbol_info_ts = 0.0
        self._max_leverage: Dict[str, int] = {}
        self._max_leverage_ts = 0.0

    # ── 精度信息 ──
    def _load_symbol_info(self, force: bool = False):
        if self._symbol_info and not force and time.time() - self._symbol_info_ts < 3600:
            return
        url = f"{self.client.base}/fapi/v1/exchangeInfo"
        data = None
        for _ in range(3):
            try:
                resp = self.client.session.get(url, proxies=self.client.proxies, timeout=15)
                if resp.status_code == 200:
                    data = resp.json()
                    break
            except Exception:
                pass
            time.sleep(1)
        if not data:
            return
        for s in data.get("symbols", []):
            if s.get("contractType") == "PERPETUAL" and s.get("quoteAsset") == "USDT":
                info = {"tick_size": None, "step_size": None, "min_notional": 5.0}
                for f in s.get("filters", []):
                    ft = f.get("filterType")
                    if ft == "PRICE_FILTER":
                        tick = f.get("tickSize", "0")
                        if tick and tick != "0":
                            info["tick_size"] = Decimal(tick)
                    elif ft == "LOT_SIZE":
                        ss = f.get("stepSize", "0")
                        if ss and ss != "0":
                            info["step_size"] = Decimal(ss)
                    elif ft == "MARKET_LOT_SIZE":
                        # 市价单（含 STOP_MARKET 触发后的市价成交）单笔数量上限。
                        # 比 LOT_SIZE.maxQty 严得多，是止损单能否一次挂满的关键约束。
                        mx = f.get("maxQty", "0")
                        try:
                            info["max_market_qty"] = float(mx)
                        except (TypeError, ValueError):
                            info["max_market_qty"] = None
                    elif ft == "MIN_NOTIONAL":
                        info["min_notional"] = float(f.get("notional", 5.0))
                self._symbol_info[s["symbol"]] = info
        self._symbol_info_ts = time.time()

    def get_symbol_info(self, symbol: str) -> Dict[str, Any]:
        self._load_symbol_info()
        return self._symbol_info.get(symbol, {})

    def round_price(self, symbol: str, price: float, direction: str = "") -> float:
        """价格对齐 tickSize。direction: ""/UP/DOWN。"""
        tick = self.get_symbol_info(symbol).get("tick_size")
        if tick is None or tick <= 0:
            return price
        d = Decimal(str(price))
        q = (d / tick).to_integral_value(
            rounding=ROUND_HALF_UP if direction == "" else
            (ROUND_UP if direction == "UP" else ROUND_DOWN))
        return float(q * tick)

    def round_qty(self, symbol: str, qty: float, rounding: str = "DOWN") -> float:
        """数量对齐 stepSize。

        rounding: 取整方向
          - "DOWN"（默认）：向下取整，保证不超 stepSize，用于止盈/止损（宁少勿多，避免 reduceOnly 超量）
          - "HALF_UP"：四舍五入，用于开仓（BUG-2 根治：高价币 stepSize 粗，DOWN 会系统性少开 20%，
            改 HALF_UP 把单边 -20% 变成对称 ±7%，仓位更贴近策略预期，接受少量超开）
        """
        step = self.get_symbol_info(symbol).get("step_size")
        if step is None or step <= 0:
            return qty
        d = Decimal(str(qty))
        r = {"DOWN": ROUND_DOWN, "HALF_UP": ROUND_HALF_UP, "UP": ROUND_UP}.get(rounding, ROUND_DOWN)
        q = (d / step).to_integral_value(rounding=r)
        return float(q * step)

    def get_max_market_qty(self, symbol: str) -> Optional[float]:
        """该币单笔市价/止损单数量上限（MARKET_LOT_SIZE.maxQty）。None = 无此限制。"""
        return self.get_symbol_info(symbol).get("max_market_qty")

    def get_min_notional(self, symbol: str) -> float:
        return self.get_symbol_info(symbol).get("min_notional", 5.0)

    # ── 杠杆 ──
    def _load_max_leverage(self, force: bool = False):
        if self._max_leverage and not force and time.time() - self._max_leverage_ts < 3600:
            return
        data = self.client._signed("GET", "/fapi/v1/leverageBracket")
        if isinstance(data, list):
            for item in data:
                sym = item.get("symbol", "")
                brackets = item.get("brackets", [])
                if not sym or not brackets:
                    continue
                max_lev = max((int(b.get("initialLeverage", 0)) for b in brackets), default=0)
                if max_lev > 0:
                    self._max_leverage[sym] = max_lev
            self._max_leverage_ts = time.time()

    def get_max_leverage(self, symbol: str) -> int:
        self._load_max_leverage()
        return self._max_leverage.get(symbol, 25)

    def set_leverage(self, symbol: str, leverage: int) -> dict:
        return self.client._signed("POST", "/fapi/v1/leverage",
                                   {"symbol": symbol, "leverage": leverage})

    # ── 下单 ──
    def place_limit_order(self, symbol: str, side: str, qty: float, price: float,
                          position_side: str = "BOTH") -> Optional[dict]:
        """开仓限价单。side: BUY/SELL。"""
        params = {
            "symbol": symbol, "side": side, "type": "LIMIT",
            "quantity": self.client.fmt(qty), "price": self.client.fmt(price),
            "timeInForce": "GTC",
        }
        if position_side != "BOTH":
            params["positionSide"] = position_side
        r = self.client._signed("POST", "/fapi/v1/order", params)
        if not r:
            return None
        if "orderId" in r:
            return r
        print(f"  [BROKER] 下单被拒 {symbol}: {r}")
        return None

    def place_market_order(self, symbol: str, side: str, qty: float,
                           position_side: str = "BOTH") -> Optional[dict]:
        """市价单（平仓）。双向持仓不传 reduceOnly。"""
        params = {
            "symbol": symbol, "side": side, "type": "MARKET",
            "quantity": self.client.fmt(qty),
        }
        if position_side != "BOTH":
            params["positionSide"] = position_side
        r = self.client._signed("POST", "/fapi/v1/order", params)
        if not r:
            return None
        if "orderId" in r:
            return r
        print(f"  [BROKER] 平仓被拒 {symbol}: {r}")
        return None

    def _place_algo(self, algo_type: str, symbol: str, side: str, qty: float,
                    trigger_price: float, position_side: str = "BOTH") -> Optional[dict]:
        """Algo 条件单（止损/止盈共用）。triggerPrice 字段。"""
        params = {
            "algoType": "CONDITIONAL",
            "type": algo_type,           # STOP_MARKET / TAKE_PROFIT_MARKET
            "symbol": symbol, "side": side,
            "quantity": self.client.fmt(qty),
            "triggerPrice": self.client.fmt(trigger_price),
        }
        if position_side != "BOTH":
            params["positionSide"] = position_side
        r = self.client._signed("POST", "/fapi/v1/algoOrder", params)
        if not r:
            return None
        if "algoId" in r:
            r["orderId"] = r["algoId"]
            return r
        print(f"  [BROKER] 条件单被拒 {symbol}: {r}")
        return None

    def place_stop_market(self, symbol, side, qty, stop_price, position_side="BOTH"):
        return self._place_algo("STOP_MARKET", symbol, side, qty, stop_price, position_side)

    def place_take_profit_market(self, symbol, side, qty, tp_price, position_side="BOTH"):
        return self._place_algo("TAKE_PROFIT_MARKET", symbol, side, qty, tp_price, position_side)

    # ── 撤单 ──
    def cancel_order(self, symbol: str, order_id: int) -> dict:
        return self.client._signed("DELETE", "/fapi/v1/order",
                                   {"symbol": symbol, "orderId": order_id})

    def cancel_algo_order(self, symbol: str, algo_id: int) -> dict:
        return self.client._signed("DELETE", "/fapi/v1/algoOrder", {"algoId": algo_id})

    def cancel_all_open_orders(self, symbol: str) -> dict:
        return self.client._signed("DELETE", "/fapi/v1/allOpenOrders", {"symbol": symbol})

    # ── 查询 ──
    def query_order(self, symbol: str, order_id: int) -> dict:
        return self.client._signed("GET", "/fapi/v1/order",
                                   {"symbol": symbol, "orderId": order_id})

    def query_algo_order(self, symbol: str, algo_id: int) -> dict:
        return self.client._signed("GET", "/fapi/v1/algoOrder", {"algoId": algo_id})

    def get_user_trades(self, symbol: str, limit: int = 100,
                        start_time: int = None) -> list:
        return self.client.get_user_trades(symbol, limit=limit, start_time=start_time)

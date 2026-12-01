# -*- coding: utf-8 -*-
"""
模拟交易所 + 模拟 Broker（有状态，可驱动 ExecWorker 完整生命周期）。

目标：让 ExecWorker（生产代码，不改）在完全可控的环境里跑完
「开仓 → 成交 → 加仓 → 止损/止盈 → 平仓」全链路，并模拟真实币安 API 的
时序语义（限价单不立刻成交、超时撤单、订单消失 __order_gone__ 的三歧义等）。

这是「交易系统模拟测试台」的核心：MockExchange 维护真实状态，
MockBroker 暴露与 production Broker 相同的接口（含 .client 子对象），
ExecWorker 通过它下单/查询/撤单，测试再比对「本地 state」与「交易所真实状态」
是否一致。
"""
from typing import Dict, List, Optional, Any
from decimal import Decimal


class MockExchange:
    """有状态的假交易所，语义对齐币安 USDT 永续 + 双向持仓 + 多资产模式。"""

    def __init__(self):
        self.positions: Dict[str, Dict] = {}       # symbol -> {"LONG": amt, "SHORT": amt}
        self.orders: Dict[int, Dict] = {}          # orderId -> order dict
        self.algo_orders: Dict[int, Dict] = {}     # algoId -> algo order dict
        self.user_trades: list = []                # 成交记录（userTrades）
        self._prices: Dict[str, float] = {}        # symbol -> 最近成交价（算 markPrice 用）
        self._next_order_id = 1000
        self._next_algo_id = 5000
        # 可配置的行为开关（测试用）
        self.auto_fill_limit = False               # True=限价单立刻成交
        self.fill_delay: Dict[int, int] = {}       # orderId -> 还需几轮才成交
        self.wallet_balance = 100.0                # 模拟钱包余额

    # ── 内部工具 ──
    def _new_order_id(self) -> int:
        self._next_order_id += 1
        return self._next_order_id

    def _new_algo_id(self) -> int:
        self._next_algo_id += 1
        return self._next_algo_id

    def _pos_key(self, symbol: str, position_side: str) -> str:
        return f"{symbol}:{position_side}"

    def get_position_amt(self, symbol: str, position_side: str) -> float:
        return self.positions.get(self._pos_key(symbol, position_side), 0.0)

    # ── 下单 ──
    def place_limit_order(self, symbol, side, qty, price, position_side) -> Dict:
        oid = self._new_order_id()
        order = {
            "orderId": oid, "symbol": symbol, "side": side,
            "type": "LIMIT", "origQty": qty, "price": price,
            "positionSide": position_side, "status": "NEW",
            "executedQty": 0.0, "avgPrice": 0.0, "reduceOnly": False,
        }
        self.orders[oid] = order
        # 若开启立刻成交：只对「增加持仓」的单立刻成交；
        # 减仓单（止盈 SELL/回购 BUY）需等价格触发，不 auto_fill。
        if self.auto_fill_limit and not self._is_reduce(symbol, side, position_side):
            self._fill_order(oid, qty)
        return order

    def _is_reduce(self, symbol, side, position_side) -> bool:
        """判断一笔 side 是否会减少 position_side 方向的持仓（减仓/平仓单）。"""
        amt = self.get_position_amt(symbol, position_side)
        # 做多(LONG)持仓为正，SELL 会减；做空(SHORT)持仓为负，BUY 会减（绝对值减小）
        if position_side == "LONG":
            return amt > 0 and side == "SELL"
        elif position_side == "SHORT":
            return amt < 0 and side == "BUY"
        return False

    def place_market_order(self, symbol, side, qty, position_side) -> Optional[Dict]:
        oid = self._new_order_id()
        order = {
            "orderId": oid, "symbol": symbol, "side": side,
            "type": "MARKET", "origQty": qty, "price": None,
            "positionSide": position_side, "status": "FILLED",
            "executedQty": qty, "reduceOnly": False,
        }
        self.orders[oid] = order
        # 市价单立刻改变持仓
        self._apply_fill(symbol, side, qty, position_side)
        return order

    def place_stop_market(self, symbol, side, qty, stop_price, position_side) -> Dict:
        aid = self._new_algo_id()
        order = {
            "algoId": aid, "orderId": aid, "symbol": symbol, "side": side,
            "type": "STOP_MARKET", "origQty": qty, "triggerPrice": stop_price,
            "positionSide": position_side, "algoStatus": "WORKING",
        }
        self.algo_orders[aid] = order
        return order

    def place_take_profit_market(self, symbol, side, qty, tp_price, position_side) -> Dict:
        aid = self._new_algo_id()
        order = {
            "algoId": aid, "orderId": aid, "symbol": symbol, "side": side,
            "type": "TAKE_PROFIT_MARKET", "origQty": qty, "triggerPrice": tp_price,
            "positionSide": position_side, "algoStatus": "WORKING",
        }
        self.algo_orders[aid] = order
        return order

    def _apply_fill(self, symbol, side, qty, position_side):
        """把成交应用到持仓（做空记负）。"""
        key = self._pos_key(symbol, position_side)
        cur = self.positions.get(key, 0.0)
        sign = 1 if side == "BUY" else -1
        self.positions[key] = cur + sign * qty

    def _fill_order(self, order_id: int, qty: float):
        """模拟某限价单成交 qty（币数量）。"""
        if order_id not in self.orders:
            return
        o = self.orders[order_id]
        o["executedQty"] = qty
        o["avgPrice"] = o.get("price", 0.0)  # 成交均价 = 挂单价（简化）
        o["status"] = "FILLED" if qty >= o["origQty"] else "PARTIALLY_FILLED"
        self._apply_fill(o["symbol"], o["side"], qty, o["positionSide"])
        self._prices[o["symbol"]] = o.get("price", 0.0)
        # 记录成交记录（userTrades），供 _query_true_filled 反查（含 orderId，供按单精确匹配）
        self.user_trades.append({
            "symbol": o["symbol"], "side": o["side"],
            "positionSide": o["positionSide"], "qty": qty,
            "price": o.get("price", 0.0), "time": 0,
            "orderId": o.get("orderId", order_id),
        })

    # ── 撤单 ──
    def cancel_order(self, symbol, order_id) -> Dict:
        if order_id in self.orders:
            o = self.orders[order_id]
            # 币安语义：撤单后该单从 openOrders 消失（dict 删除）
            # 若已部分成交，那部分成交已进持仓，未成交的剩余量放弃
            del self.orders[order_id]
            return {"orderId": order_id, "status": "CANCELED"}
        return {"code": -2011}  # 订单不存在

    def cancel_algo_order(self, symbol, algo_id) -> Dict:
        if algo_id in self.algo_orders:
            del self.algo_orders[algo_id]  # 币安语义：撤单后消失
            return {"algoId": algo_id}
        return {"code": -2011}

    # ── 查询 ──
    def query_order(self, symbol, order_id) -> Dict:
        if order_id in self.orders:
            o = self.orders[order_id]
            # 模拟真实币安：完全成交(FILLED)/撤单(CANCELED)后，/fapi/v1/order 查询
            # 仍返回该订单的真实状态（status=FILLED + executedQty），只有「订单不存在」才 gone。
            # （testnet 实测结论：FILLED → status=FILLED，非 gone；-2013 才是订单不存在。）
            return dict(o)
        return {"__order_gone__": True}  # 订单不存在

    def query_algo_order(self, symbol, algo_id) -> Dict:
        """模拟币安 algo 单查询：存在并工作中 → algoStatus；不存在/已撤 → gone。"""
        if algo_id in self.algo_orders:
            o = self.algo_orders[algo_id]
            return {"__order_gone__": True} if o.get("algoStatus") == "CANCELED" else dict(o)
        return {"__order_gone__": True}  # algo 单不存在

    def get_position(self, symbol, position_side=None) -> Optional[Dict]:
        """返回 symbol 的持仓。

        模拟币安 /fapi/v2/account：position 对象带 positionAmt（币数量，做空为负）、
        notional（USDT 名义额 = abs(positionAmt) × markPrice，与币安语义一致）、markPrice。

        指定 position_side 时精确匹配该方向，未指定时返回第一个非零方向（与真实 client.py
        的语义一致，用于对齐生产代码的串仓修复）。
        """
        mark = self._prices.get(symbol, 0.0)
        if position_side is not None:
            amt = self.get_position_amt(symbol, position_side)
            if amt != 0:
                return {
                    "symbol": symbol, "positionSide": position_side,
                    "positionAmt": amt,
                    # 与真实币安一致：notional 是「有符号市值」，做多正、做空负。
                    "notional": amt * mark,
                    "markPrice": mark,
                }
            return {"symbol": symbol, "positionSide": position_side,
                    "positionAmt": 0.0, "notional": 0.0, "markPrice": mark}
        for side in ("LONG", "SHORT"):
            amt = self.get_position_amt(symbol, side)
            if amt != 0:
                return {
                    "symbol": symbol, "positionSide": side,
                    "positionAmt": amt,
                    "notional": amt * mark,
                    "markPrice": mark,
                }
        return {"symbol": symbol, "positionSide": "BOTH", "positionAmt": 0.0,
                "notional": 0.0, "markPrice": 0.0}

    def get_account(self) -> Dict:
        return {"totalWalletBalance": self.wallet_balance,
                "availableBalance": self.wallet_balance}

    def get_mark_price(self, symbol) -> float:
        # 优先返回最近成交价（_prices），否则返回可配置 _mark_price
        return self._prices.get(symbol, 0.0) or getattr(self, "_mark_price", 0.0)

    def get_user_trades(self, symbol, limit=20, start_time=None) -> List[Dict]:
        # 返回该 symbol 的成交记录
        return [t for t in self.user_trades if t["symbol"] == symbol]


class MockClient:
    """MockBroker.client 的实现，暴露 ExecWorker/RiskManager 所需的方法。

    production BinanceFutures 上被用到的方法：get_account / get_position /
    get_mark_price / get_open_orders。
    """

    def __init__(self, exchange: MockExchange):
        self.exchange = exchange

    def get_account(self):
        return self.exchange.get_account()

    def get_position(self, symbol, position_side=None):
        return self.exchange.get_position(symbol, position_side)

    def get_mark_price(self, symbol):
        return self.exchange.get_mark_price(symbol)

    def get_open_orders(self, symbol=None):
        return list(self.exchange.orders.values())


class MockBroker:
    """暴露与 production Broker 相同接口，底子是 MockExchange。

    ExecWorker 会调用 broker.round_price / round_qty / place_* / query_order /
    cancel_* / place_stop_market / place_take_profit_market / get_user_trades /
    set_leverage / get_max_leverage，以及 broker.client.get_position /
    get_mark_price / get_open_orders。

    精度对齐在这里简化为「原样返回」，避免 tickSize/stepSize 的 Decimal 复杂度
    干扰生命周期测试（精度对齐已在真实 broker 单独验证过）。
    """

    def __init__(self, exchange: Optional[MockExchange] = None):
        self.exchange = exchange or MockExchange()
        self.client = MockClient(self.exchange)  # 独立的 client 子对象

    # 精度对齐：测试里不做真实 tickSize 对齐，原样返回浮点
    def round_price(self, symbol, price, direction=""):
        return float(price)

    def round_qty(self, symbol, qty, rounding="DOWN"):
        return float(qty)

    def get_symbol_info(self, symbol):
        return {"tick_size": Decimal("0.01"), "step_size": Decimal("0.001")}

    def get_max_market_qty(self, symbol):
        return None  # 测试默认无市价单数量上限（需要拆分时可在用例里设）

    def get_min_notional(self, symbol):
        return 5.0

    def set_leverage(self, symbol, lev):
        return {"leverage": lev}

    def get_max_leverage(self, symbol):
        return 25

    # ── 下单 ──
    def place_limit_order(self, symbol, side, qty, price, position_side="BOTH"):
        return self.exchange.place_limit_order(symbol, side, qty, price, position_side)

    def place_market_order(self, symbol, side, qty, position_side="BOTH"):
        return self.exchange.place_market_order(symbol, side, qty, position_side)

    def place_stop_market(self, symbol, side, qty, stop_price, position_side="BOTH"):
        return self.exchange.place_stop_market(symbol, side, qty, stop_price, position_side)

    def place_take_profit_market(self, symbol, side, qty, tp_price, position_side="BOTH"):
        return self.exchange.place_take_profit_market(symbol, side, qty, tp_price, position_side)

    # ── 撤单 ──
    def cancel_order(self, symbol, order_id):
        return self.exchange.cancel_order(symbol, order_id)

    def cancel_algo_order(self, symbol, algo_id):
        return self.exchange.cancel_algo_order(symbol, algo_id)

    # ── 查询 ──
    def query_order(self, symbol, order_id):
        return self.exchange.query_order(symbol, order_id)

    def query_algo_order(self, symbol, algo_id):
        return self.exchange.query_algo_order(symbol, algo_id)

    def get_user_trades(self, symbol, limit=20, start_time=None):
        return self.exchange.get_user_trades(symbol, limit, start_time)

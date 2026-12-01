# -*- coding: utf-8 -*-
"""
币安 USDT 永续合约 REST 签名客户端。

这是系统的根基：所有带签名的请求都从这里发。
已继承旧印钞机程序踩平的坑：
  1. 时间戳漂移 → 启动校准 + 每 30 分钟重校准，避免 -1021
  2. 确定性错误不重试（-2011 订单不存在 / -4028 杠杆不支持 / -1106 参数错误）
  3. 科学计数法 → _fmt 固定小数位字符串
  4. 网络抖动 → 指数退避重试 5 次
"""
import hashlib
import hmac
import time
import urllib.parse
from decimal import Decimal
from typing import Optional, Dict, Any, List

import requests

FAPI_BASE = "https://fapi.binance.com"
TESTNET_BASE = "https://testnet.binancefuture.com"


class BinanceFutures:
    def __init__(self, api_key: str, api_secret: str, proxy: str = None,
                 testnet: bool = False):
        self.api_key = api_key
        self.api_secret = api_secret
        self.base = TESTNET_BASE if testnet else FAPI_BASE
        self.proxies = {"http": proxy, "https": proxy} if proxy else None
        self.session = requests.Session()
        self.session.headers.update({"X-MBX-APIKEY": api_key})

        # 时间戳偏移（毫秒）+ 周期性重校准
        self._time_offset_ms = 0
        self._last_calibrate_ts = 0.0
        self._calibrate_time()

    # ── 时间校准 ──
    def _calibrate_time(self):
        """拉币安服务器时间，算本地时钟偏移。"""
        try:
            url = f"{self.base}/fapi/v1/time"
            t0 = int(time.time() * 1000)
            resp = self.session.get(url, proxies=self.proxies, timeout=10)
            if resp.status_code == 200:
                server_ms = resp.json().get("serverTime", t0)
                t1 = int(time.time() * 1000)
                rtt = (t1 - t0) // 2
                local_mid = t0 + rtt
                self._time_offset_ms = server_ms - local_mid
        except Exception:
            self._time_offset_ms = 0

    def _server_timestamp(self) -> int:
        """返回修正后、接近币安服务器时间的毫秒时间戳。"""
        if time.time() - self._last_calibrate_ts >= 1800:
            self._calibrate_time()
            self._last_calibrate_ts = time.time()
        return int(time.time() * 1000) + self._time_offset_ms

    # ── 签名请求 ──
    def _signed(self, method: str, path: str, params: dict = None) -> dict:
        """带签名 + 重试。失败返回 {}。重试每次重新生成 timestamp。"""
        if params is None:
            params = {}

        for attempt in range(5):
            params["timestamp"] = self._server_timestamp()
            params.setdefault("recvWindow", 10000)
            qs = urllib.parse.urlencode(params)
            sig = hmac.new(self.api_secret.encode(), qs.encode(),
                           hashlib.sha256).hexdigest()
            qs += "&signature=" + sig
            url = f"{self.base}{path}?{qs}"

            try:
                if method == "GET":
                    resp = self.session.get(url, proxies=self.proxies, timeout=15)
                elif method == "POST":
                    resp = self.session.post(url, proxies=self.proxies, timeout=15)
                elif method == "DELETE":
                    resp = self.session.delete(url, proxies=self.proxies, timeout=15)
                else:
                    return {}

                if resp.status_code == 200:
                    return resp.json()

                # 确定性错误：重试无意义，直接返回
                if resp.status_code == 400:
                    text = resp.text
                    # -2011 订单不存在（旧）/ -2013 订单不存在（实际规律）
                    # 都表示「该订单已从订单簿消失」，不能据此判断是否成交，
                    # 需调用方去查真实成交(userTrades)或持仓反推。
                    if '"code":-2011' in text or '"code":-2013' in text:
                        return {"__order_gone__": True}
                    if ('"code":-4028' in text or '"code":-1106' in text
                            or '"code":-4005' in text   # 数量超 max，重试无用
                            or '"code":-1111' in text   # 精度错误，重试无用
                            or '"code":-4014' in text   # 限价单价格错误，重试无用
                            or '"code":-2019' in text): # 保证金不足，重试无用（等待资金到位才有意义）
                        return {}

                print(f"  [CLIENT] {method} {path} HTTP {resp.status_code}: "
                      f"{resp.text[:200]}, retry {attempt + 1}/5")
                if "ahead of the server" in resp.text or "Timestamp" in resp.text:
                    self._calibrate_time()
            except Exception as e:
                print(f"  [CLIENT] {method} {path} error: {e}, retry {attempt + 1}/5")
            time.sleep(2 ** attempt)
        return {}

    # ── 账户/持仓 ──
    def get_account(self) -> dict:
        return self._signed("GET", "/fapi/v2/account")

    def get_balance(self) -> float:
        a = self.get_account()
        try:
            return float(a.get("availableBalance", 0))
        except Exception:
            return 0.0

    def get_open_positions(self) -> List[dict]:
        a = self.get_account()
        out = []
        for p in a.get("positions", []):
            if float(p.get("positionAmt", 0)) != 0:
                out.append(p)
        return out

    def get_position(self, symbol: str, position_side: Optional[str] = None) -> Optional[dict]:
        for p in self.get_open_positions():
            if p.get("symbol") != symbol:
                continue
            if position_side is None:
                return p
            # 【根治串仓】双向持仓模式下，同一 symbol 的 LONG/SHORT 是两条独立持仓。
            # 必须按 positionSide 精确匹配，否则做空对账会串读做多持仓的 notional/positionAmt，
            # 导致止损数量挂错、止盈被误砍、止损崩缩（GRVT/MANTRA 双向实锤）。
            if p.get("positionSide") == position_side:
                return p
        # 未指定 side 时：若只有单一持仓（非双向），第一条即可；这里兜底返回第一条匹配
        if position_side is None:
            for p in self.get_open_positions():
                if p.get("symbol") == symbol:
                    return p
        return None

    def get_open_orders(self, symbol: str = None) -> List[dict]:
        params = {"symbol": symbol} if symbol else {}
        r = self._signed("GET", "/fapi/v1/openOrders", params)
        return r if isinstance(r, list) else []

    def get_mark_price(self, symbol: str) -> float:
        """标记价（币安判断 STOP/止盈止损触发的价格）。公共接口无需签名。"""
        try:
            r = self.session.get(self.base + "/fapi/v1/premiumIndex",
                                 params={"symbol": symbol},
                                 proxies=self.proxies, timeout=10)
            if r.status_code == 200:
                return float(r.json().get("markPrice", 0))
        except Exception:
            pass
        return 0.0

    def get_user_trades(self, symbol: str, limit: int = 20,
                        start_time: int = None, end_time: int = None) -> List[dict]:
        params = {"symbol": symbol, "limit": limit}
        if start_time is not None:
            params["startTime"] = start_time
        if end_time is not None:
            params["endTime"] = end_time
        r = self._signed("GET", "/fapi/v1/userTrades", params)
        return r if isinstance(r, list) else []

    @staticmethod
    def fmt(v, prec: int = 12) -> str:
        """浮点转字符串，避免科学计数法 + 避免 float 二进制误差。

        关键：价格/数量在传入前已由 Broker.round_price/round_qty 对齐到
        tickSize/stepSize，这里只需把对齐后的值准确序列化。若用
        f"{v:.{prec}f}" 会把 float 的二进制误差（如 54270.1 ->
        54270.099999999999）展开，导致币安报 -1111 Precision is over the
        maximum。因此用 Decimal(str(v)) 拿到最短 round-trip 精确值。
        """
        if v is None:
            return "0"
        d = Decimal(str(float(v)))
        s = format(d, 'f')  # 固定小数，不强制展开多余位
        if "." in s:
            s = s.rstrip("0").rstrip(".")
        return s

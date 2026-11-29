# -*- coding: utf-8 -*-
"""
行情数据拉取（USDT 永续枚举 + K线 + 24h 成交额）。

汲取旧程序经验：
  - 连接池复用（避免每请求新建 TCP+TLS，减少 Read timed out）
  - 代理可切换（切代理时重建连接池）
  - 超时 15s（币安 K线接口偶发 8~12s 慢请求，超时太短会误杀）
  - 重试带指数退避
"""
import os
import time
from typing import List, Dict

import requests

FAPI_BASE = "https://fapi.binance.com"
TESTNET_BASE = "https://testnet.binancefuture.com"

_proxy = None
_session = None
_base = FAPI_BASE


def set_base(base: str):
    """切换行情/币池数据源（主网 fapi.binance.com / 测试网 testnet.binancefuture.com）。
    必须与 client.py 的 testnet 参数一致，否则会出现「币池/K线来自主网、下单在测试网」的错位。"""
    global _base
    if base:
        _base = base
        _reset_session()


def set_testnet(enabled: bool):
    """按 testnet 开关切换数据源。"""
    set_base(TESTNET_BASE if enabled else FAPI_BASE)


def set_proxy(proxy: str):
    global _proxy
    _proxy = proxy or None
    _reset_session()


def _reset_session():
    global _session
    if _session is not None:
        try:
            _session.close()
        except Exception:
            pass
    _session = None


def _get_session() -> requests.Session:
    global _session
    if _session is None:
        s = requests.Session()
        proxies = _get_proxies()
        if proxies:
            s.proxies.update(proxies)
        adapter = requests.adapters.HTTPAdapter(
            pool_connections=32, pool_maxsize=32, max_retries=0)
        s.mount("https://", adapter)
        s.mount("http://", adapter)
        _session = s
    return _session


def _get_proxies() -> dict:
    p = _proxy or os.getenv("HTTP_PROXY", "") or os.getenv("HTTPS_PROXY", "")
    return {"http": p, "https": p} if p else None


def _fetch_json(url: str, params: dict = None, timeout: int = 15, max_retries: int = 2):
    expects_list = "klines" in url or "exchangeInfo" in url
    s = _get_session()
    for attempt in range(max_retries):
        try:
            resp = s.get(url, params=params, timeout=timeout)
            if resp.status_code == 200:
                return resp.json()
            print(f"  [REST] {url} HTTP {resp.status_code}, retry {attempt+1}/{max_retries}")
        except Exception as e:
            print(f"  [REST] {url} error: {e}, retry {attempt+1}/{max_retries}")
        time.sleep(2 ** attempt)
    print(f"  [REST] {url} retries exhausted")
    return [] if expects_list else {}


def get_all_usdt_perpetuals() -> List[str]:
    """所有 USDT 本位永续（TRADING）。"""
    data = _fetch_json(f"{_base}/fapi/v1/exchangeInfo")
    symbols = []
    if isinstance(data, list):
        return symbols
    for s in data.get("symbols", []):
        if (s.get("quoteAsset") == "USDT"
                and s.get("contractType") == "PERPETUAL"
                and s.get("status") == "TRADING"):
            symbols.append(s["symbol"])
    return symbols


def get_24hr_tickers() -> Dict[str, float]:
    """24h 成交额 {symbol: quoteVolume}。"""
    data = _fetch_json(f"{_base}/fapi/v1/ticker/24hr")
    volumes = {}
    if not isinstance(data, list):
        return volumes
    for t in data:
        symbol = t.get("symbol", "")
        if symbol.endswith("USDT"):
            volumes[symbol] = float(t.get("quoteVolume", 0))
    return volumes


def get_klines(symbol: str, interval: str, limit: int = 500,
               start_time: int = None, end_time: int = None) -> list:
    """K线 → [{t,o,h,l,c,v}]（旧→新）。"""
    url = f"{_base}/fapi/v1/klines"
    params = {"symbol": symbol, "interval": interval, "limit": limit}
    if start_time is not None:
        params["startTime"] = start_time
    if end_time is not None:
        params["endTime"] = end_time
    raw = _fetch_json(url, params)
    bars = []
    for k in raw:
        bars.append({"t": k[0], "o": float(k[1]), "h": float(k[2]),
                     "l": float(k[3]), "c": float(k[4]), "v": float(k[5])})
    return bars

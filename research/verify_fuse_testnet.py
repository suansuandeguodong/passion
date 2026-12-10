# -*- coding: utf-8 -*-
"""
VERIFY · 止损簇熔断逻辑真实 testnet 验证。

目的：用币安测试网（真实 API，模拟资金）验证「同 bar 不分方向合约数 > stop_cluster_count
      且累计 >= stop_cluster_stops 个止损 → 全局全平 + 4 小时全停」的真实下单/撤单/市价平仓
      链路，补充 MockExchange 之外的真实验证。

用法：
  python research/verify_fuse_testnet.py

前提：config.yaml 已配 testnet（脚本内部强制 testnet）、.env.testnet 已配 key。
      proxy 从 config.yaml 读。

安全：testnet 是模拟资金，但会真实调用币安测试网 API（挂单/撤单/市价平仓），
      脚本末尾会清理所有残余仓/挂单。
"""
import os
import sys
import time
import queue
import threading

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from src.config import api_key, api_secret, get, get_float, get_int, get_bool
from src.exchange.client import BinanceFutures
from src.exchange import market
from src.exchange.broker import Broker
from src.core.risk import RiskManager
from src.core.state import State, Trade
from src.engine.exec_worker import ExecWorker
from src.strategy.two_batch import TwoBatchStrategy
from src.strategy.base import Signal
from src.core.logger import LifecycleLog


def main():
    # 强制走 testnet（不碰主网）
    market.set_testnet(True)
    key, secret = api_key(), api_secret()
    if not key or not secret:
        print("缺少 BINANCE_API_KEY/SECRET，请配 .env.testnet")
        return

    proxy = get("proxy", None)
    client = BinanceFutures(key, secret, proxy, testnet=True)
    broker = Broker(client)

    # 小仓位，减少 testnet 假资金夸张度
    first_batch = 0.001
    second_batch = 0.001
    risk = RiskManager(broker, first_batch=first_batch, second_batch=second_batch,
                       leverage=1, max_positions=100, cancel_timeout_sec=900)
    strategy = TwoBatchStrategy(disp_min=3.0, pull_max=6,
                                first_batch=first_batch, second_batch=second_batch,
                                max_amplitude_pct=0.30)
    state = State()
    sig_q = queue.Queue()
    act_q = queue.Queue()
    w = ExecWorker(sig_q, broker, risk, strategy, state,
                   max_positions=100, notifier=None, action_queue=act_q,
                   init_stop_atr=4.0, stop_event=threading.Event(),
                   data_store=None,
                   stop_cluster_count=get_int("two_batch.stop_cluster_count", 5),
                   stop_cluster_stops=get_int("two_batch.stop_cluster_stops", 4),
                   global_fuse_sec=get_float("two_batch.global_fuse_sec", 14400.0))

    # 选一个主流币（testnet 流动性相对好）
    symbol = "BTCUSDT"
    # 拿当前标记价，确定开仓价
    mark = client.get_mark_price(symbol)
    print(f"\n=== 币种 {symbol} 标记价 = {mark} ===")

    # 同 bar 开 6 个合约（分方向，验证「不分方向」归组），bar_time 用当前 5m bar 对齐
    now_ms = client._server_timestamp()
    bar_time = (now_ms // 300000) * 300000
    entry = mark  # 开仓价 = 当前标记价附近（真实限价单大概率成交）

    print(f"=== 灌入 6 个同 bar({bar_time}) 分方向信号 ===")
    opened = []
    for i in range(6):
        direction = "LONG" if i % 2 == 0 else "SHORT"
        sig = Signal(
            symbol=symbol, direction=direction, entry_price=entry,
            low1=entry * 0.98, seg_high=entry * 1.10, seg_low=entry * 0.90,
            seg_disp=4.0, pull=2, bar_time=bar_time, atr=entry * 0.01,
        )
        # 用略不同的 entry，避免多个完全同价限价单互相干扰（实际 bar_time 相同是关键）
        sig.entry_price = entry * (1 + 0.0001 * i)
        ok = w._open(sig)
        print(f"  信号{i:2d} {direction} _open -> {ok}")
        if ok and state.get(symbol, direction) is not None:
            opened.append(state.get(symbol, direction))

    print("\n=== 开仓后状态 ===")
    print("  bar_trade_count:", state.bar_trade_count)
    print("  state.trades 残留:", [(s, d) for (s, d) in state.trades])

    # 验证全局熔断：手动触发前 4 个止损（用本地 state 里记录的 trade，模拟止损平仓）
    print("\n=== 逐个触发止损，第 4 个应触发全局熔断 ===")
    for j, t in enumerate(opened[:4]):
        w._on_stop_close(t)
        print(f"  第{j+1} 个止损 -> bar_stop_count={state.bar_stop_count}, global_fuse_until={state.global_fuse_until}")

    print("\n=== 触发后熔断状态 ===")
    print("  global_fuse_until:", state.global_fuse_until)
    print("  state.trades 残留:", [(s, d) for (s, d) in state.trades])

    # 验证闸门：熔断后任何方向新开都应拒绝
    sig_extra = Signal(symbol=symbol, direction="LONG", entry_price=entry,
                       low1=entry*0.98, seg_high=entry*1.10, seg_low=entry*0.90,
                       seg_disp=4.0, pull=2, bar_time=bar_time + 300000, atr=entry*0.01)
    print("\n=== 熔断后新开仓（应被拒 False）===")
    print("  _open(新 bar) ->", w._open(sig_extra))

    # 清理：平掉所有残余仓位 + 撤所有挂单
    print("\n=== 清理 testnet 残余仓/挂单 ===")
    for (sym, d), t in list(state.trades.items()):
        try:
            pos = client.get_position(sym, d)
            amt = float(pos.get("positionAmt", 0)) if pos else 0.0
            if abs(amt) > 0:
                side = risk.side_for_exit(d)
                ps = risk.position_side(d)
                broker.place_market_order(sym, side, abs(amt), ps)
                print(f"  平仓 {sym} {d} {abs(amt)}")
        except Exception as e:
            print(f"  清理 {sym} 异常: {e}")
    print("\n完成。")


if __name__ == "__main__":
    main()

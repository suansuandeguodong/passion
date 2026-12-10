# -*- coding: utf-8 -*-
"""
印钞机2 · 主入口

编排三个 worker（数据 → 信号 → 执行），加载配置，处理信号。

用法：
  python -m src.main
"""
import queue
import signal
import sys
import threading
import time
from pathlib import Path



from src.config import (get, get_str, get_float, get_int, get_bool,
                    api_key, api_secret, webhook_url)
from src.exchange.client import BinanceFutures
from src.exchange.broker import Broker
from src.exchange import market
from src.universe.selector import UniverseSelector
from src.strategy.two_batch import TwoBatchStrategy
from src.core.state import State
from src.core.data_store import DataStore
from src.core.risk import RiskManager
from src.core.logger import setup_app_logger, LifecycleLog
from src.core.startup import judge_startup
from src.core.notifier import Notifier
from src.engine.data_worker import DataWorker
from src.engine.signal_worker import SignalWorker
from src.engine.exec_worker import ExecWorker

stop_event = threading.Event()


def _handle_sig(signum, frame):
    print("\n  收到退出信号，正在停止…")
    stop_event.set()


def main():
    logger = setup_app_logger("main")

    # 网络代理 + 数据源环境（必须与 client 的 testnet 一致）
    proxy = get_str("proxy", "")
    market.set_proxy(proxy)
    market.set_testnet(get_bool("testnet", False))

    # 账户
    key, secret = api_key(), api_secret()
    if not key or not secret:
        logger.error("  缺少 API key，请在 .env 配置 BINANCE_API_KEY/SECRET")
        sys.exit(1)

    testnet = get_bool("testnet", False)
    client = BinanceFutures(key, secret, proxy, testnet)
    broker = Broker(client)

    # 币池
    selector = UniverseSelector(
        min_volume_usdt=get_float("min_volume_usdt", 20_000_000),
        max_symbols=get_int("max_symbols", 120),
        rescan_interval=get_int("rescan_interval", 86400),
    )

    # 策略
    strategy = TwoBatchStrategy(
        disp_min=get_float("two_batch.disp_min", 3.0),
        pull_max=get_int("two_batch.pull_max", 6),
        first_batch=get_float("two_batch.first_batch", 0.30),
        second_batch=get_float("two_batch.second_batch", 0.40),
        stop1_buffer_atr=get_float("two_batch.stop1_buffer_atr", 0.5),
        init_stop_atr=get_float("two_batch.init_stop_atr", 4.0),
        init_stop_r=get_float("two_batch.init_stop_r", 0.5),
        add_r=get_float("two_batch.add_r", 0.25),
        reduce_stop_r=get_float("two_batch.reduce_stop_r", 0.3),
        max_amplitude_pct=get_float("two_batch.amplitude_max_pct", 0.30),
        move_r=get_float("two_batch.move_r", 0.05),
        second_r=get("two_batch.second_r", [-0.20, -0.25, -0.30]),
        second_tp_r=get("two_batch.second_tp_r", [0.0, -0.05, -0.10]),
    )

    # 风控 + 状态
    risk = RiskManager(broker,
                       first_batch=get_float("two_batch.first_batch", 0.30),
                       second_batch=get_float("two_batch.second_batch", 0.40),
                       leverage=get_int("leverage", 10),
                       max_positions=get_int("max_positions", 7),
                       cancel_timeout_sec=get_int("cancel_timeout_sec", 900))
    state = State()
    data_store = DataStore(window_size=get_int("window_size", 300))

    # 推送通知器
    notifier = Notifier(webhook_url())

    # 队列
    kline_queue = queue.Queue(maxsize=10000)
    signal_queue = queue.Queue(maxsize=1000)
    action_queue = queue.Queue(maxsize=1000)

    # worker
    interval = get_str("signal_interval", "5m")
    data_worker = DataWorker(
        symbols_provider=lambda: selector.get_symbols(),
        interval=interval,
        warmup_limit=get_int("warmup_limit", 500),
        data_store=data_store,
        kline_queue=kline_queue,
        max_workers=get_int("max_workers", 20),
        batch_size=get_int("batch_size", 25),
        batch_interval=get_float("batch_interval", 1.5),
        stop_event=stop_event,
    )
    signal_worker = SignalWorker(kline_queue, signal_queue, action_queue,
                              strategy, state=state,
                              judge_workers=get_int("judge_workers", 8),
                              stop_event=stop_event)
    exec_worker = ExecWorker(signal_queue, broker, risk, strategy, state,
                             max_positions=get_int("max_positions", 7),
                             notifier=notifier,
                             action_queue=action_queue,
                             init_stop_atr=get_float("two_batch.init_stop_atr", 4.0),
                             stop_event=stop_event,
                             data_store=data_store,
                             stop_cluster_count=get_int("two_batch.stop_cluster_count", 5),
                             stop_cluster_stops=get_int("two_batch.stop_cluster_stops", 4),
                             global_fuse_sec=get_float("two_batch.global_fuse_sec", 14400.0))

    # 信号处理（Ctrl+C / SIGTERM）
    signal.signal(signal.SIGINT, _handle_sig)
    signal.signal(signal.SIGTERM, _handle_sig)

    logger.info(f"  启动完成，币池 {len(selector.get_symbols())} 个币，"
                f"testnet={testnet}")

    # ── 冷启动：预热第一个币池快照 + 判断补进场信号 ──
    try:
        symbols = selector.get_symbols()
        import time as _t
        _t0 = _t.time()
        # 同步预热：拉每个币的 warmup_limit 根历史 K 线
        from concurrent.futures import ThreadPoolExecutor, as_completed
        from src.exchange import market as _mk
        def _warm(sym):
            try:
                bars = _mk.get_klines(sym, interval, limit=get_int("warmup_limit", 500))
                if bars:
                    data_store.warmup(sym, bars)
                    return sym, bars
            except Exception as e:
                print("  [预热] %s 失败: %s" % (sym, e))
            return sym, None
        with ThreadPoolExecutor(max_workers=get_int("max_workers", 20)) as _ex:
            _fs = [_ex.submit(_warm, s) for s in symbols]
            for _f in as_completed(_fs):
                pass
        # 跑冷启动判定
        _startup_sigs = 0
        for sym in symbols:
            bars = data_store.get_bars(sym)
            if not bars:
                continue
            sigs = judge_startup(sym, bars, get_float("two_batch.disp_min", 3.0),
                                  get_int("two_batch.pull_max", 6),
                                  max_amplitude_pct=get_float("two_batch.amplitude_max_pct", 0.30),
                                  move_r=get_float("two_batch.move_r", 0.05))
            for sig in sigs:
                LifecycleLog.log(sig.symbol, sig.direction, "", "SIGNAL", "cold_start",
                                 preconditions="冷启动 judge_startup 识别出补进场信号",
                                 params={"entry": sig.entry_price, "low1": sig.low1,
                                         "seg_high": sig.seg_high, "seg_low": sig.seg_low,
                                         "seg_disp": sig.seg_disp, "pull": sig.pull,
                                         "atr": sig.atr, "bar_time": sig.bar_time,
                                         "force_seventy": sig.force_seventy})
                signal_queue.put(sig)
                _startup_sigs += 1
        logger.info("  冷启动完成: %d 个币预热, 补进场信号 %d 个, 耗时 %.1fs"
                    % (len(symbols), _startup_sigs, _t.time() - _t0))
    except Exception as e:
        logger.error("  冷启动预热/判定异常: %s" % e)

    data_worker.start()
    signal_worker.start()
    exec_worker.start()

    # 主循环：保持存活，直到停止信号
    try:
        while not stop_event.is_set():
            time.sleep(1)
    except KeyboardInterrupt:
        stop_event.set()

    logger.info("  程序已停止")


if __name__ == "__main__":
    main()

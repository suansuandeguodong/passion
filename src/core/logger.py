# -*- coding: utf-8 -*-
"""
日志 + 交易事件记录（继承旧程序 trade_log.py 踩坑经验）。

运行日志 → logs/app.log（按天滚动）
交易事件 → logs/trade_history.jsonl（JSONL 每行一个事件）

关键（避坑清单 #23/24/25）：
  - 每行立即 flush + fsync，程序崩溃不丢已写内容
  - 50MB 自动轮转归档，避免磁盘无限增长
  - trade_id 统一关联，JSONL 可按 trade_id 聚合整笔交易链路
"""
import json
import logging
import os
import time
from datetime import datetime
from pathlib import Path

LOG_DIR = Path(__file__).resolve().parent.parent.parent / "logs"
TRADE_LOG_MAX_BYTES = 50 * 1024 * 1024  # 50 MB


def _ensure_dir():
    LOG_DIR.mkdir(parents=True, exist_ok=True)


def setup_app_logger(name: str = "app") -> logging.Logger:
    _ensure_dir()
    logger = logging.getLogger(name)
    if logger.handlers:
        return logger
    logger.setLevel(logging.INFO)
    today = datetime.now().strftime("%Y-%m-%d")
    fh = logging.FileHandler(LOG_DIR / f"app_{today}.log", encoding="utf-8")
    fh.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(message)s"))
    logger.addHandler(fh)
    sh = logging.StreamHandler()
    sh.setFormatter(logging.Formatter("%(asctime)s %(message)s"))
    logger.addHandler(sh)
    return logger


class TradeLog:
    _path = None

    @classmethod
    def _get_path(cls):
        if cls._path is None:
            _ensure_dir()
            cls._path = LOG_DIR / "trade_history.jsonl"
        return cls._path

    @classmethod
    def _rotate_if_needed(cls):
        path = cls._get_path()
        try:
            if os.path.exists(path) and os.path.getsize(path) >= TRADE_LOG_MAX_BYTES:
                ts = datetime.now().strftime("%Y%m%d-%H%M%S")
                archive = LOG_DIR / f"trade_history-{ts}.jsonl"
                i = 1
                while archive.exists():
                    archive = LOG_DIR / f"trade_history-{ts}-{i}.jsonl"
                    i += 1
                os.rename(path, archive)
                print(f"  [日志] 已归档为 {archive.name}")
        except Exception as e:
            print(f"  [日志] 轮转失败: {e}")

    @classmethod
    def log(cls, event: str, symbol: str, trade_id: str = "",
            direction: str = "", **kwargs):
        rec = {
            "event": event,
            "ts": time.time(),
            "ts_iso": datetime.now().isoformat(timespec="milliseconds"),
            "symbol": symbol,
            "direction": direction,
            "trade_id": trade_id,
        }
        rec.update(kwargs)
        try:
            cls._rotate_if_needed()
            with open(cls._get_path(), "a", encoding="utf-8") as f:
                f.write(json.dumps(rec, ensure_ascii=False, default=str) + "\n")
                f.flush()
                os.fsync(f.fileno())
        except Exception as e:
            # 日志失败不影响主流程
            print(f"  [日志] 写入失败: {e}")

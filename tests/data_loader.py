# -*- coding: utf-8 -*-
"""
加载真实历史 K 线数据（来自旧「印钞机」项目 data/5m/ 目录，CSV 格式）。

这些是真实行情数据，用于信号状态机测试，天然覆盖各种市场形态，
比手工构造的合成 K 线更贴近实盘。

CSV 列：open_time,open,high,low,close,volume
"""
import csv
import os
from pathlib import Path


def _data_dir() -> Path:
    """返回旧印钞机项目的 5m 数据目录。"""
    # 印钞机2 在 D:\\zhangxinman\\印钞机2，数据在兄弟目录 D:\\zhangxinman\\印钞机\\data\\5m
    cwd = Path.cwd()
    for candidate in [
        cwd.parent / "印钞机" / "data" / "5m",
        cwd.parent / "印钞机" / "data" / "15m",
    ]:
        if candidate.exists():
            return candidate
    # 兜底：向上查找
    raise FileNotFoundError("找不到历史 K 线数据目录 (印钞机/data/5m)")


def load_csv(symbol: str, interval_dir: str = "5m") -> list:
    """加载某个 symbol 的完整 K 线列表（旧→新）。"""
    base = _data_dir().parent  # 回到 data 目录
    # 支持 5m / 15m
    csv_path = base / interval_dir / f"{symbol}.csv"
    if not csv_path.exists():
        raise FileNotFoundError(f"数据文件不存在: {csv_path}")
    bars = []
    with open(csv_path, encoding="utf-8") as f:
        for row in csv.DictReader(f):
            bars.append({
                "t": int(row["open_time"]),
                "o": float(row["open"]),
                "h": float(row["high"]),
                "l": float(row["low"]),
                "c": float(row["close"]),
                "v": float(row["volume"]),
            })
    return bars


def load_window(symbol: str, end_idx: int, window: int = 300) -> list:
    """加载以 end_idx 为结尾的滑动窗口（[end_idx-window, end_idx)）。"""
    bars = load_csv(symbol)
    return bars[end_idx - window:end_idx]

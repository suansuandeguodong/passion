# -*- coding: utf-8 -*-
"""
策略抽象接口（可插拔）。

引擎只依赖这个接口，不感知具体策略。换策略 = 新写一个子类，引擎不动。

Signal / Action 是两个核心数据对象：
  - Signal：信号识别阶段产出（尚未下单），表示"该开仓了"
  - Action：持仓管理阶段产出（下单后），表示"该平仓/加仓/减仓/调整止损"
"""
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from typing import Optional, List


@dataclass
class Signal:
    """一个开仓信号。"""
    symbol: str
    direction: str            # "LONG" / "SHORT"
    entry_price: float        # 建议入场价（第一拐头收盘价，已做 move_r 平移）
    low1: float               # 第一个低点（e..ft 最低）
    seg_high: float           # 段高 H（止盈目标）
    seg_low: float            # 段低 L
    seg_disp: float           # 段位移 disp
    pull: int                 # 回调根数
    bar_time: int             # 信号 K 线 openTime(ms)
    atr: float = 0.0          # 入场时 ATR（用于 low1-0.5ATR 止损）
    force_seventy: bool = False  # 冷启动时已破 low1，直接进 70%（30%+40%）
    recovered: bool = False   # 冷启动时已破 low1 且之后已收复 entry → 按已减仓处理，
                              # 只开 30% 底仓，初始止损 = low1∓0.5ATR（非 entry∓4ATR）
    raw_entry: Optional[float] = None  # 原始第一拐头收盘价（未平移），止损以它为准


@dataclass
class Action:
    """持仓管理动作。"""
    type: str                 # "ADD" 加仓 / "REDUCE" 减仓 / "CLOSE" 平仓 / "SET_STOP" 调整止损
    qty_ratio: float = 1.0    # 相对当前信号仓位比例
    price: Optional[float] = None
    stop_price: Optional[float] = None


class Strategy(ABC):
    """策略抽象基类。子类实现三个回调。"""

    @abstractmethod
    def on_bar(self, symbol: str, bars: list, ema: list, atr: list) -> Optional[Signal]:
        """
        每根 K 线更新后调用。
        bars: 全量 K 线（旧→新，含最新一根）
        ema/atr: 对应的指标序列
        返回 Signal（开仓）或 None。
        """
        ...

    @abstractmethod
    def on_fill(self, trade, fill_qty: float, avg_price: float):
        """开仓成交回调。策略可在此重算止损/止盈/记录加仓批次。"""
        ...

    @abstractmethod
    def on_bar_position(self, trade, bars: list, ema: list, atr: list) -> List[Action]:
        """持仓管理：每根 K 线更新后，返回一组动作（加仓/减仓/平仓/调整止损）。"""
        ...

    @abstractmethod
    def on_tick_position(self, trade, position: dict) -> List[Action]:
        """持仓管理（tick 级）：每次轮询持仓时调用，处理跌破/收复/止损。"""
        ...

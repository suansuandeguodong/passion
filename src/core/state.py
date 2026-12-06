# -*- coding: utf-8 -*-
"""
持仓账本：Trade 数据模型 + 状态管理。

Trade 承载一笔交易从信号到平仓的完整状态。策略是「两批建仓 + 收复减仓」。

止损合并：两批持有期止损价相同（entry∓4ATR / low2），故合并为一个止损单，
数量 = 当前实际持仓 positionAmt，价 = current_stop（单值演化）。

止盈独立：两个止盈单，批一 @ seg_high/low，批二 @ entry。
"""
from dataclasses import dataclass, field
from typing import Optional, Dict, Tuple, List
import time


@dataclass
class Trade:
    symbol: str
    direction: str                    # "LONG" / "SHORT"
    trade_id: str                     # 本地交易标识，落盘关联用

    # 信号核心价（与研究口径一致）
    entry_price: float                # 第一次拐头收盘价（批次加仓的基准）
    low1: float                       # 第一个低点（做空为 high1，涨破点）
    seg_high: float                   # 段高 H（做多止盈目标）
    seg_low: float                    # 段低 L（做空止盈目标）
    seg_disp: float                   # 段位移
    pull: int                         # 回调根数
    atr: float                        # 入场时 ATR（用于 ±4ATR/±0.5ATR 止损）
    bar_time: Optional[int] = None   # 该仓来自哪根 5m bar（用于同 bar 熔断定位）

    # 下单状态 —— 注意：以下 *_qty / *_remain 字段的数值口统一为「USDT 名义额」。
    # （单位统一 USDT：只有 broker 下单/查单的 quantity 字段才换回币数量，内部不存币数量。）
    qty_total: float = 0.0            # 目标总仓位（USDT 名义额）
    first_batch_qty: float = 0.0      # 第一批目标 USDT 名义额
    second_batch_qty: float = 0.0     # 第二批目标 USDT 名义额
    filled_qty: float = 0.0           # 第一批已成交 USDT 名义额
    second_filled_qty: float = 0.0    # 第二批已成交 USDT 名义额
    first_filled_coins: float = 0.0   # 第一批实际成交币数量（止盈单锚定它，非「名义额÷止盈价」）
    second_filled_coins: float = 0.0  # 第二批实际成交币数量
    second_added: bool = False        # 是否已下第二批单
    second_reduced: bool = False      # 第二批是否已减掉（收复后）

    # 订单 ID
    entry_order_id: Optional[int] = None   # 第一批开仓单
    entry2_order_id: Optional[int] = None  # 第二批开仓单
    stop_order_id: Optional[int] = None    # 合并止损单（STOP_MARKET，第一个拆分单 algoId，向后兼容）
    stop_order_ids: List[int] = field(default_factory=list)  # 所有拆分止损单 algoId（持仓超单笔上限时拆多笔）
    tp_order_id: Optional[int] = None      # 第一批止盈单（限价 @ seg_high/low）
    tp2_order_id: Optional[int] = None     # 第二批止盈单（限价 @ entry）

    # 当前止损价（合并单值，演化：entry∓4ATR → low2 → low1∓0.5ATR）
    current_stop: Optional[float] = None

    # 已挂止损单的实际参数（用于对账去重：价/数量没变就不撤旧挂新）
    stop_placed_price: Optional[float] = None   # 已挂止损单的 trigger 价
    stop_placed_qty: float = 0.0               # 已挂止损单总币数量（用于去重，币数量域）

    # 当前止盈单保护金额（USDT 名义额，用于对账，实时从交易所查 executedQty 反推更准）
    tp_qty: float = 0.0               # 第一批止盈单当前 USDT 名义额
    tp2_qty: float = 0.0              # 第二批止盈单当前 USDT 名义额

    # 各批剩余持仓（USDT 名义额，持久状态，对账增量更新；止盈单消失=该批已平）
    first_remain: float = 0.0         # 第一批当前剩余 USDT 名义额
    second_remain: float = 0.0        # 第二批当前剩余 USDT 名义额

    # low2 跟踪（跌破 low1 后、第二次 EMA 拐头结算的运行最低点）
    low2: Optional[float] = None           # 已结算的 low2 止损位
    low2_running: Optional[float] = None   # 等拐头期间跟踪的运行最低点
    low2_waiting: bool = False             # 是否已跌破 low1、进入等拐头态

    # 状态
    state: str = "PENDING"            # PENDING / FILLED / CLOSED
    open_time: float = field(default_factory=time.time)
    close_time: Optional[float] = None
    close_reason: Optional[str] = None


class State:
    """持仓账本。key = (symbol, positionSide)。"""
    def __init__(self):
        self.trades: Dict[Tuple[str, str], Trade] = {}
        # 同 bar 同方向计数： (bar_time, direction) -> 已开仓信号数；bar_time 每 5 分钟天然清零
        self.bar_dir_count: Dict[Tuple[int, str], int] = {}
        # 方向熔断截止时间：direction -> epoch 秒；到期自动解除
        self.direction_fuse_until: Dict[str, float] = {}
        # 去重水位：已开仓过的 (symbol, direction) -> set(bar_time)，跨平仓存续
        self.opened_bars: Dict[Tuple[str, str], set] = {}

    def mark_bar_opened(self, symbol: str, direction: str, bar_time: int):
        """记录某根 bar_time 已开过仓。跨平仓存续，挡住旧信号重开。"""
        if bar_time is None:
            return
        key = (symbol, direction)
        s = self.opened_bars.setdefault(key, set())
        s.add(bar_time)
        # 只保留最近 50 根，防止无限增长
        if len(s) > 50:
            keep = sorted(s)[-50:]
            self.opened_bars[key] = set(keep)

    def is_bar_opened(self, symbol: str, direction: str, bar_time: int) -> bool:
        """是否已为该根 bar_time 开过仓。"""
        if bar_time is None:
            return False
        return bar_time in self.opened_bars.get((symbol, direction), set())

    def key(self, symbol: str, direction: str) -> Tuple[str, str]:
        return (symbol, direction)

    def has(self, symbol: str, direction: str) -> bool:
        return self.key(symbol, direction) in self.trades

    def get(self, symbol: str, direction: str) -> Optional[Trade]:
        return self.trades.get(self.key(symbol, direction))

    def add(self, trade: Trade) -> bool:
        k = self.key(trade.symbol, trade.direction)
        if k in self.trades:
            return False
        self.trades[k] = trade
        return True

    def remove(self, symbol: str, direction: str):
        self.trades.pop(self.key(symbol, direction), None)

    def count(self) -> int:
        return len(self.trades)

    def all_active(self) -> List[Trade]:
        return [t for t in self.trades.values() if t.state != "CLOSED"]

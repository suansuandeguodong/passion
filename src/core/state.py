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
class SecondLeg:
    """第二批的一个子批次。第二批 30% 拆成 3 个各 10% 的独立子批次，
    每个子批次有自己的开仓价、止盈价、成交/止盈单，互不干扰。

    r / tp_r 是「相对原始 entry（raw_entry）」的 R 偏移（单位=段空间 span）。
    做多：r=-0.20/-0.25/-0.30、tp_r=0/-0.05/-0.10；做空镜像取正。
    """
    r: float                          # 开仓 R 偏移（做多负、做空正）
    tp_r: float                        # 止盈 R 偏移
    price: float = 0.0                 # 开仓挂单价（raw_entry + r*span）
    tp_price: float = 0.0              # 止盈价（raw_entry + tp_r*span）
    notional: float = 0.0              # 目标名义额（各 10%）
    entry_order_id: Optional[int] = None   # 本子批次开仓限价单
    filled_qty: float = 0.0            # 已成交 USDT 名义额
    filled_coins: float = 0.0          # 已成交币数量（止盈单锚定它）
    tp_order_id: Optional[int] = None  # 本子批次止盈限价单
    reduced: bool = False              # 是否已止盈离场/撤单（防重复处理）
    stop_triggered: bool = False       # 本子批次是否已观察到止损触发


@dataclass
class Trade:
    symbol: str
    direction: str                    # "LONG" / "SHORT"
    trade_id: str                     # 本地交易标识，落盘关联用

    # 信号核心价（与研究口径一致）
    entry_price: float                # 第一次拐头收盘价（批次加仓的基准，已做 move_r 平移）
    low1: float                       # 第一个低点（做空为 high1，涨破点）
    seg_high: float                   # 段高 H（做多止盈目标）
    seg_low: float                    # 段低 L（做空止盈目标）
    seg_disp: float                   # 段位移
    pull: int                         # 回调根数
    atr: float                        # 入场时 ATR（用于 ±4ATR/±0.5ATR 止损）
    bar_time: Optional[int] = None   # 该仓来自哪根 5m bar（用于同 bar 熔断定位）
    raw_entry: Optional[float] = None  # 原始拐头收盘价（未平移，未做 move_r），止损以它为准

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
    second_legs: List[SecondLeg] = field(default_factory=list)  # 第二批的三个子批次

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

    # 是否已观察到止损单被触发（algoStatus=TRIGGERED）。这是「止损平仓」的权威判据，
    # 不依赖 realizedPnl（后者可能因 userTrades 延迟/缺失而漏判，见 _reconcile 止损识别）。
    stop_triggered: bool = False

    # 状态
    state: str = "PENDING"            # PENDING / FILLED / CLOSED
    open_time: float = field(default_factory=time.time)
    close_time: Optional[float] = None
    close_reason: Optional[str] = None


class State:
    """持仓账本。key = (symbol, positionSide)。"""
    def __init__(self):
        self.trades: Dict[Tuple[str, str], Trade] = {}
        # 同 bar 合约计数（不分方向）： bar_time -> 已开仓信号数；bar_time 每 5 分钟天然清零
        self.bar_trade_count: Dict[int, int] = {}
        # 同 bar 止损计数（不分方向）： bar_time -> 该 bar 内累计被止损平仓的贸易数
        self.bar_stop_count: Dict[int, int] = {}
        # 全局熔断截止时间：epoch 秒；到期自动解除（所有币种、所有方向都不开新仓）
        self.global_fuse_until: Optional[float] = None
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

    def prune_bar_counts(self, anchor_bar_time: int, keep: int = 100):
        """清理过期的 bar 计数（bar_trade_count / bar_stop_count）。

        止损簇熔断只关心「同一根 bar 短时间内的成批止损」，bar 开仓后其止损通常在
        几分钟~几小时内发生。只保留距离 anchor_bar_time 最近 `keep` 根 5m bar 的计数，
        更早的（已结束且不可能再凑够止损簇的）bar 计数清除，防止长时间运行内存无限增长。
        """
        if anchor_bar_time is None:
            return
        cutoff = anchor_bar_time - keep * 300000  # 5m bar 间隔
        for d in (self.bar_trade_count, self.bar_stop_count):
            for k in [k for k in d if k < cutoff]:
                d.pop(k, None)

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

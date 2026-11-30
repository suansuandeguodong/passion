# 生命周期 · 状态转移 · 时序 · 并发  穷举覆盖地图

> 本文件是「系统性测试」的清单依据，目标是覆盖**所有**可达状态转移、时序交错、并发竞争。
> 每写一个测试，在此勾选。DONE=已测，TODO=待测，BUG=已钉死的红灯。

---

## 0. 状态空间（Trade，36 字段）

分成 5 组：

### A. 身份/静态（信号时即定，之后不变）
symbol, direction, trade_id, entry_price, low1, seg_high, seg_low, seg_disp, pull, atr

### B. 目标仓位（开仓时算，不变）
qty_total, first_batch_qty, second_batch_qty

### C. 成交进度（随成交轮询演化）← 最容易错
filled_qty, second_filled_qty

### D. 持仓剩余（对账演化）← 脱轨源
first_remain, second_remain

### E. 订单 ID（挂/撤演化）
entry_order_id, entry2_order_id, stop_order_id, tp_order_id, tp2_order_id

### F. 止损/止盈价（演化：单一 current_stop + 已挂快照）
current_stop, stop_placed_price, stop_placed_qty, tp_qty, tp2_qty

### G. low2 状态机（两批加仓后的拐头跟踪）
low2, low2_running, low2_waiting

### H. 生命周期状态
state (PENDING/FILLED/CLOSED), open_time, close_time, close_reason, second_added, second_reduced

---

## 1. 主状态机：Trade 生命周期

```
[信号] → PENDING(挂第一批限价) 
        ├─ 成交(部分/全) → FILLED
        │                  ├─ 挂止损+止盈
        │                  ├─ 跌破low1 → 挂第二批 → 成交 → 两批持仓
        │                  │            ├─ 第二拐头 → 止损上移low2
        │                  │            ├─ 收复entry → 减第二批 + 止损上移low1∓0.5ATR
        │                  │            └─ 摸段高/低 → 全平
        │                  └─ 摸段高/低 → 全平（未加第二批）
        ├─ 超时未成交 → 撤单 → ？(应清理，不能 ghost)
        └─ 撤单后部分成交 → ？(应保留已成交部分)
```

### 1.1 状态转移表（每个 = 一个测试）

| # | 当前状态 | 事件 | 下一状态 | 关键断言 | 状态 |
|---|---|---|---|---|---|
| S1 | 无 | 信号到达 | PENDING | state.add, entry_order_id 非空 | DONE |
| S2 | PENDING | 第一批全成交 | FILLED | filled_qty=first_batch_qty | DONE |
| S3 | PENDING | 第一批部分成交 | FILLED(部分) | filled_qty=executed | DONE |
| S4 | PENDING | 超时 | 撤单 | filled_qty 保持正确 | TODO(补) |
| S5 | PENDING | 撤单(未成交) | 应清理 | 不 ghost，filled_qty=0 | BUG |
| S6 | FILLED(部分) | 补成交 | FILLED(全) | filled_qty 累加 | TODO |
| S7 | FILLED | 挂止损止盈 | 止损止盈单非空 | stop_order_id/tp_order_id | DONE |
| S8 | FILLED | 跌破low1 | 挂第二批 | second_added, entry2_order_id | DONE |
| S9 | 两批 | 第二批成交 | 两批持仓 | second_filled_qty | DONE |
| S10 | 两批 | 第二拐头 | 止损上移low2 | current_stop=low2 | DONE |
| S11 | 两批 | 收复entry | 减第二批+止损上移 | second_reduced, current_stop | DONE |
| S12 | 任一持仓 | 摸段高/低 | CLOSED | state=CLOSED, remove | DONE |
| S13 | 两批 | 平仓 | CLOSED + 撤孤儿单 | 止损/止盈单都撤 | DONE |
| S14 | 交易所归零 | 止损触发 | 本地清理 | 不残留 | DONE |

---

## 2. 时序交错（并发信号/成交的先后）

### 2.1 信号涌入时序

| # | 场景 | 断言 | 状态 |
|---|---|---|---|
| T1 | 冷启动一批 N 信号一起进，max_positions 截断 | 只开 max 个 | DONE |
| T2 | 满仓后新信号被拒 | 不新增 trade | DONE |
| T3 | 同 bar_time 重复信号 | 去重，不重开 | DONE |
| T4 | 撤单后同 bar_time 信号再进来 | 不应重开（opened_bars 跨平仓） | TODO |
| T5 | 不同 bar_time 同 symbol 新信号（旧仓已平） | 应能重开 | TODO |

### 2.2 成交/订单时序

| # | 场景 | 断言 | 状态 |
|---|---|---|---|
| T6 | 开仓单延迟成交（挂出后多轮才成交） | pending 期不 ghost | DONE |
| T7 | 止盈单先成交，第二批未成交 | 剩余反推正确 | TODO |
| T8 | 止损单触发 vs 止盈单触发竞态 | 只有一边生效，另一边撤 | TODO |
| T9 | 撤单过程中订单又成交 | __order_gone__ 三歧义 | BUG(需补) |
| T10 | 部分成交后撤单，剩量复活 | 撤单后校验 executedQty | TODO |

---

## 3. 并发竞争（多线程读写同一 Trade）

### 3.1 已知并发风险

| # | 风险 | 说明 | 状态 |
|---|---|---|---|
| C1 | on_bar_position(SignalWorker judge池) 写 trade.second_added/low2 | 与 ExecWorker 写冲突 | TODO(需钉) |
| C2 | state.trades 被多线程遍历 + 修改 | signal_worker 读，exec_worker 删 | TODO |
| C3 | opened_bars 跨线程读写 | mark_bar_opened vs is_bar_opened | TODO |

> ⚠️ C1 是评审发现的**真实隐患**：signal_worker.py 注释声称
> "on_bar_position 只读 State 不写"，但 two_batch.py 的 on_bar_position
> 实际写了 trade.second_added / second_reduced / low2 / low2_running /
> low2_waiting。这是注释与实现不符 + 潜在数据竞争。

---

## 4. 对账脱轨检测

| # | 场景 | 断言 | 状态 |
|---|---|---|---|
| R1 | 本地认为有持仓，交易所 positionAmt=0 | 清理 | DONE |
| R2 | 本地 remain 与 positionAmt 不一致 | 短缺优先砍第二批 | DONE |
| R3 | 止损单数量 ≠ 实际持仓 | 重建止损数量=positionAmt | 部分DONE |
| R4 | 止损单在交易所消失，本地仍记录 | 检测并重挂/告警 | TODO |
| R5 | 止盈单成交→批次剩余反推 | first_remain/second_remain | TODO |
| R6 | 幽灵持仓（交易所有多余持仓本地不知）| 检测 | TODO |

---

## 5. SHORT 镜像完整性

| # | 场景 | 状态 |
|---|---|---|
| M1 | SHORT 全生命周期（开→加→收复→止损→平）| DONE |
| M2 | SHORT low1=high1 语义、止盈 @ seg_low | DONE |
| M3 | SHORT 收复止损上移 low1+0.5ATR（镜像）| DONE |
| M4 | SHORT force70 | TODO |

---

## 6. force_seventy 冷启动分支

| # | 场景 | 状态 |
|---|---|---|
| F1 | 已破 low1 → 直接开 70%（30+40）| DONE |
| F2 | 已破 low1 且已摸段高 → 失效 | TODO |
| F3 | 已破 low1 且跌破 low2 → 失效 | TODO |
| F4 | SHORT 的 force70 镜像 | TODO |

---

## 7. 信号状态机剩余分支（evaluate_entry）

| # | 分支 | 状态 |
|---|---|---|
| E1 | legs 为空 → None | DONE |
| E2 | ei >= n-1（段未结束）→ None | 弱断言 |
| E3 | ft 为 None → None | TODO |
| E4 | ft-ei > pull_max → None | DONE |
| E5 | cur_high>=H 或 cur_low<=L → None（摸段高/破段低）| 弱断言 |
| E6 | cur_low >= low1 → 正常信号 | DONE |
| E7 | ft2 为 None → force70 | DONE |
| E8 | low2_cand < low1 且 cur_low < low2_cand → None（破low2）| TODO |
| E9 | 其余 → force70 | DONE |

---

## 统计

- 状态转移表：14 项（DONE 11, BUG 1, TODO 2）
- 时序交错：10 项
- 并发竞争：3 项
- 对账脱轨：6 项
- SHORT 镜像：4 项
- force70：4 项
- 信号分支：9 项

**合计约 50 个测试点**，当前已 DONE 约 27 个。

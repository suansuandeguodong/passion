# 印钞机2 · 实盘量化交易程序

币安 USDT 永续合约的 **EMA20 拐头反转 · 两批建仓** 策略实盘程序。

策略经由研究阶段（`research/`）完整统计验证后定稿，本程序将定稿口径落地为可实盘的
工程实现，采用「流式三级流水线 + 双向持仓 + 收盘后驱动」架构。

---

## 一、策略概述（定稿口径）

做多为例（做空镜像）：

| 环节 | 规则 |
|---|---|
| 信号 | 快速上涨段（disp≥3.0、pull≤6），第一次拐头后开仓 |
| 第一批 | 拐头收盘价 entry 进 **30%**，挂限价单 |
| 止损 | 初始 `entry − 4ATR`，合并单，数量跟随实际持仓 |
| 加仓 | 跌破 low1 → 第二批 **40%**，挂限价 @ low1 |
| 第二批止盈 | 挂限价卖单 @ entry（收复减仓） |
| low2 止损 | 第二个拐头 → 止损上移 low2 |
| 收复减仓 | 价格摸 entry → 第二批止盈成交，止损上移 `low1 − 0.5ATR` |
| 止盈 | 摸段高 H → 第一批限价卖单成交，全平 |

**仓位**：每批 = 不含浮盈的钱包余额 × 比例（30% / 40%），实时计算。

**杠杆**：`min(10, 币种最大杠杆)`。

---

## 二、架构

三级流水线（生产者 - 消费者流式）：

```
DataWorker ──(kline_queue)──▶ SignalWorker(judge池) ──(signal_queue/action_queue)──▶ ExecWorker
  拉K线/预热                      识别信号 + 持仓管理动作                          下单 + 周期对账
```

- **DataWorker**：预热 + 精确增量拉取（对齐 5min 整数倍）+ 只缓存已收盘 K 线
- **SignalWorker**：judge 线程池并发，找开仓信号 + 持仓管理动作
- **ExecWorker**：串行下单 + 每 15 秒周期对账（合并止损 + 独立止盈 + 部分成交保护）

详细设计见 `docs/架构设计.md`，踩坑经验见 `docs/避坑清单.md`。

---

## 三、目录结构

```
印钞机2/
├── config.yaml           # 主配置
├── .env                  # 密钥（不入库）
├── .env.example          # 密钥模板
├── requirements.txt
├── src/
│   ├── main.py           # 入口
│   ├── config.py         # 配置加载
│   ├── exchange/         # client / broker / market
│   ├── universe/         # 币池筛选
│   ├── strategy/         # indicators / base / two_batch
│   ├── engine/           # data_worker / signal_worker / exec_worker
│   └── core/             # state / risk / data_store / logger / notifier / startup
├── docs/                 # 架构 + 避坑清单
├── research/             # 研究定稿（策略文档 + 统计脚本）
└── logs/                 # 运行日志 + 交易事件（不入库）
```

---

## 四、安装

```bash
pip install -r requirements.txt
```

依赖：`requests` / `pyyaml` / `python-dotenv`（Python 3.8+）。

---

## 五、配置

### 1. 密钥 `.env`

复制 `.env.example` 为 `.env`，填入：

```bash
BINANCE_API_KEY=你的API_KEY
BINANCE_API_SECRET=你的API_SECRET
WEBHOOK_URL=企业微信群机器人webhook（可选）
```

### 2. 主配置 `config.yaml`

关键项：

- `testnet`: `false`=真实合约，`true`=测试网
- `min_volume_usdt`: 币池 24h 成交额下限
- `signal_interval`: 信号周期（默认 `5m`）
- `leverage`: 杠杆（默认 `10`）
- `two_batch.*`: 策略参数（dis/pm，分批比例，止损缓冲）

---

## 六、运行

```bash
python -m src.main
```

启动后自动执行：预热 → 冷启动时段判定 → 进入 5 分钟收盘驱动循环。

退出用 `Ctrl+C`（SIGINT）或 `SIGTERM`。

---

## 七、Testnet 联调说明

⚠️ **币安主网和测试网的 API key 不通用**，需分别申请。

- 主网：`https://fapi.binance.com`
- 测试网：`https://testnet.binancefuture.com`

做 testnet 联调前，需单独在币安 Futures Testnet 申请一套 testnet key，填入 `.env`，
并把 `config.yaml` 的 `testnet` 设为 `true`。

---

## 八、日志与通知

- 运行日志：`logs/app_YYYY-MM-DD.log`
- 交易事件：`logs/trade_history.jsonl`（每行一个事件，flush + fsync）
- 通知：企业微信群机器人（开仓/平仓/异常），未配置自动降级跳过

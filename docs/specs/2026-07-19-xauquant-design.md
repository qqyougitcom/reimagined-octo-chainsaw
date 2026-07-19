# XAUQuant 黄金量化交易系统设计文档

- **日期**: 2026-07-19
- **标的**: XAU/USD 现货黄金
- **交付范围**: 一次性全栈交付(后端 + 前端 + 生产化基础设施)
- **执行模式**: 纸面撮合 + 预留实盘 broker 适配器接口
- **状态**: 已与用户确认,进入实现计划阶段

---

## 1. 目标与非目标

### 1.1 目标

1. 内置 9 个策略(8 个常规 + 1 个强化学习),覆盖 4 类方法论(趋势/均值回归/多因子/ML)和 3 档频率(分钟/小时/日线)
2. 事件驱动回测引擎,输出符合业界标准的绩效报告(夏普、最大回撤、卡玛比、胜率等)
3. 实时纸面撮合引擎,WebSocket 推送持仓与盈亏
4. 适配器模式的数据层,默认本地合成数据,可零改动接入 yfinance 等真实数据源
5. PyTorch 训练 + 推理全流程,含模型版本管理(MLflow)和超参搜索(Optuna)
6. React + Ant Design + ECharts 的可视化看板
7. docker-compose 一键拉起完整生产化栈(Postgres+Timescale、Redis、Prometheus、Grafana、Loki、Vector)
8. 完整单测 + 集成测 + 压测

### 1.2 非目标

- 不接真实经纪商实盘(只预留接口)
- 不做用户系统/多租户/权限(单用户场景)
- 不做高频 tick 级策略(最小粒度为 1 分钟 K 线)
- 不做其他品种(只 XAU/USD)

---

## 2. 架构总览

```
┌─────────────────────────────────────────────────────────────┐
│              Web UI (React 18 + AntD 5 + ECharts)          │
└──────────────────────┬──────────────────────────────────────┘
                       │ REST + WebSocket
┌──────────────────────┴──────────────────────────────────────┐
│                  API Gateway (FastAPI)                      │
├──────────────────────────────────────────────────────────────┤
│ 策略管理 │ 回测引擎 │ 纸面撮合 │ 风控 │ ML训练/推理 │ 调度  │
├──────────────────────────────────────────────────────────────┤
│  数据适配器(本地合成 / yfinance / 自定义)                  │
├──────────────────────────────────────────────────────────────┤
│ PostgreSQL+TimescaleDB │ Redis(实时行情) │ Parquet(归档)  │
└──────────────────────────────────────────────────────────────┘
                       │
              docker-compose 一键拉起
        + Prometheus + Grafana + Loki + Vector
```

---

## 3. 模块拆分

每个模块独立可测,通过明确接口通信。

| 模块 | 路径 | 职责 | 关键接口 |
|---|---|---|---|
| 核心 | `backend/core/` | 数据模型、事件总线、配置 | `Bar`, `Tick`, `Order`, `Position`, `Event`, `EventBus` |
| 数据 | `backend/data/` | 数据适配器 | `DataSource.fetch_bars()`, `StreamSource.stream()` |
| 策略 | `backend/strategy/` | 策略基类 + 9 个实现 | `Strategy.on_bar()`, `Strategy.generate_signal()` |
| 回测 | `backend/backtest/` | 事件驱动回测引擎 | `BacktestEngine.run()` → `BacktestResult` |
| 撮合 | `backend/execution/` | 纸面撮合 + broker 适配器接口 | `BrokerAdapter.place_order()` |
| 风控 | `backend/risk/` | 仓位/止损/频次风控 | `RiskChecker.check(order)` |
| ML | `backend/ml/` | PyTorch 训练 + 推理 + 模型版本 | `Trainer.fit()`, `Predictor.predict()` |
| 调度 | `backend/scheduler/` | APScheduler 调度策略运行 | `Scheduler.add_strategy()` |
| API | `backend/api/` | FastAPI REST + WebSocket | `/backtest`, `/strategies`, `/positions`, WS `/stream` |
| 前端 | `web/` | React 应用 | 行情、持仓、回测、绩效页 |
| 基础设施 | `infra/` | docker-compose、监控、日志 | `docker-compose.yml`, `prometheus.yml` |

---

## 4. 数据模型

### 4.1 核心数据结构

```python
@dataclass
class Bar:
    symbol: str
    timeframe: Timeframe        # M1, M5, M15, H1, H4, D1
    ts: datetime                # bar 开始时间(UTC)
    open: Decimal
    high: Decimal
    low: Decimal
    close: Decimal
    volume: Decimal

@dataclass
class Tick:
    symbol: str
    ts: datetime
    bid: Decimal
    ask: Decimal
    last: Decimal

@dataclass
class Order:
    id: UUID
    strategy_id: str
    symbol: str
    side: Side                  # BUY / SELL
    type: OrderType             # MARKET / LIMIT / STOP
    qty: Decimal
    price: Optional[Decimal]    # 限价/止损价
    stop_loss: Optional[Decimal]
    take_profit: Optional[Decimal]
    status: OrderStatus         # PENDING / FILLED / CANCELLED / REJECTED
    created_at: datetime
    filled_at: Optional[datetime]
    filled_price: Optional[Decimal]

@dataclass
class Position:
    symbol: str
    side: Side
    qty: Decimal
    avg_price: Decimal
    unrealized_pnl: Decimal
    realized_pnl: Decimal
    opened_at: datetime

@dataclass
class Signal:
    strategy_id: str
    symbol: str
    side: Side
    strength: float             # 0-1,信号强度
    suggested_qty: Optional[Decimal]
    stop_loss: Optional[Decimal]
    take_profit: Optional[Decimal]
    ts: datetime
    meta: dict
```

### 4.2 数据库 Schema(PostgreSQL + TimescaleDB)

```sql
-- 行情数据(hypertable,按 ts 自动分区+压缩)
CREATE TABLE bars (
    symbol      TEXT NOT NULL,
    timeframe   TEXT NOT NULL,
    ts          TIMESTAMPTZ NOT NULL,
    open        NUMERIC(18,5),
    high        NUMERIC(18,5),
    low         NUMERIC(18,5),
    close       NUMERIC(18,5),
    volume      NUMERIC(18,5),
    PRIMARY KEY (symbol, timeframe, ts)
);
SELECT create_hypertable('bars', 'ts');
ALTER TABLE bars SET (timescaledb.compress, timescaledb.compress_segmentby = 'symbol,timeframe');

-- 订单
CREATE TABLE orders (
    id          UUID PRIMARY KEY,
    strategy_id TEXT NOT NULL,
    symbol      TEXT NOT NULL,
    side        TEXT NOT NULL,
    type        TEXT NOT NULL,
    qty         NUMERIC(18,5) NOT NULL,
    price       NUMERIC(18,5),
    stop_loss   NUMERIC(18,5),
    take_profit NUMERIC(18,5),
    status      TEXT NOT NULL,
    created_at  TIMESTAMPTZ NOT NULL,
    filled_at   TIMESTAMPTZ,
    filled_price NUMERIC(18,5)
);
CREATE INDEX idx_orders_strategy ON orders(strategy_id, created_at DESC);

-- 持仓快照
CREATE TABLE positions (
    id          BIGSERIAL PRIMARY KEY,
    strategy_id TEXT NOT NULL,
    symbol      TEXT NOT NULL,
    side        TEXT NOT NULL,
    qty         NUMERIC(18,5) NOT NULL,
    avg_price   NUMERIC(18,5) NOT NULL,
    ts          TIMESTAMPTZ NOT NULL
);
SELECT create_hypertable('positions', 'ts');

-- 回测结果
CREATE TABLE backtest_results (
    id          UUID PRIMARY KEY,
    strategy_id TEXT NOT NULL,
    symbol      TEXT NOT NULL,
    timeframe   TEXT NOT NULL,
    start_ts    TIMESTAMPTZ NOT NULL,
    end_ts      TIMESTAMPTZ NOT NULL,
    params      JSONB NOT NULL,
    metrics     JSONB NOT NULL,        -- sharpe, max_dd, etc.
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- ML 模型版本(MLflow 也会管,这里冗余存便于查询)
CREATE TABLE ml_models (
    id          UUID PRIMARY KEY,
    name        TEXT NOT NULL,
    version     INT NOT NULL,
    type        TEXT NOT NULL,          -- lstm / transformer / xgboost / dqn
    trained_at  TIMESTAMPTZ NOT NULL,
    metrics     JSONB NOT NULL,
    artifact_path TEXT NOT NULL,
    UNIQUE(name, version)
);
```

---

## 5. 数据流

### 5.1 回测流

```
historical bars → EventBus → Strategy.on_bar()
                              → Signal
                              → RiskChecker.check()
                              → BacktestBroker.fill()
                              → Position 更新
                              → 落 orders/positions 表
最终聚合 → BacktestResult(metrics + equity_curve + trades)
       → 落 backtest_results 表
       → 生成 HTML 报告
```

### 5.2 纸面交易流

```
Scheduler 定时触发策略
  → StreamSource.stream() 拉最新 Bar
  → Strategy.on_bar()
  → Signal
  → RiskChecker.check()
  → PaperBroker.fill()
  → WebSocket 推送前端(position_update, order_update, pnl_update)
  → 落库
```

### 5.3 ML 训练流

```
历史 bars + 特征工程 → Dataset → PyTorch DataLoader
  → Trainer.fit(epochs)
  → Optuna 超参搜索(可选)
  → 评估(test set)
  → MLflow 注册模型版本
  → 落 ml_models 表
```

---

## 6. 内置策略

| # | 类别 | 名称 | 频率 | 描述 |
|---|---|---|---|---|
| 1 | 趋势跟随 | `MAcrossStrategy` | 1H/4H/D1 | 双均线(快慢线)交叉,加 ATR 过滤 |
| 2 | 趋势跟随 | `DonchianBreakoutStrategy` | 4H/D1 | N 日高低点突破,海龟交易法变体 |
| 3 | 均值回归 | `BollingerRSIStrategy` | 15m/1H | 布林带触及上下轨 + RSI 极值反转 |
| 4 | 均值回归 | `ZscoreReversionStrategy` | 1H | 价格偏离均值 N 个标准差后反转 |
| 5 | 多因子 | `MomentumVolStrategy` | 4H/D1 | 动量 + 波动率 + 价量加权打分 |
| 6 | ML | `LSTMPredictStrategy` | 1H/4H | LSTM 预测下一根 close 涨跌方向 |
| 7 | ML | `TransformerStrategy` | 1H/4H | 时序 Transformer 多步预测 |
| 8 | ML | `XGBoostFactorStrategy` | 1H/4H | 因子工程 + XGBoost 二分类 |
| 9 | ML(强化学习) | `DQNTradeStrategy` | 1H | DQN agent,状态=技术指标,动作=多/空/平 |

> 注:共 9 个策略,8 个常规 + 1 个强化学习。

### 6.1 策略基类

```python
class Strategy(ABC):
    name: str
    timeframe: Timeframe
    required_bars: int          # 预热需要的 bar 数

    @abstractmethod
    def on_bar(self, bar: Bar, ctx: StrategyContext) -> Optional[Signal]:
        ...

    def on_init(self, ctx: StrategyContext) -> None: ...
    def on_exit(self, ctx: StrategyContext) -> None: ...
```

---

## 7. 回测引擎

事件驱动设计,撮合模型可选:

- **Next-bar fill**: 下一根 bar 开盘价成交(默认,保守)
- **Same-bar fill**: 当前 bar 收盘价成交(乐观,用于快速验证)
- **VWAP fill**: 按 bar 内 VWAP 成交

支持滑点配置、手续费配置、点差配置。

输出 `BacktestResult`:
- equity_curve: pd.Series
- trades: List[Trade]
- metrics: dict(annual_return, sharpe, sortino, max_drawdown, calmar, win_rate, profit_factor, expectancy)
- monthly_returns: pd.Series

---

## 8. 纸面撮合引擎

- 内存撮合,模拟真实经纪商行为
- 支持市价/限价/止损单
- 滑点 + 点差 + 手续费
- 持仓盈亏实时计算(基于最新 Bar close)
- WebSocket 实时推送前端

### 8.1 Broker 适配器接口(预留实盘)

```python
class BrokerAdapter(ABC):
    @abstractmethod
    async def place_order(self, order: Order) -> Order: ...
    @abstractmethod
    async def cancel_order(self, order_id: UUID) -> bool: ...
    @abstractmethod
    async def get_position(self, symbol: str) -> Optional[Position]: ...
    @abstractmethod
    async def get_account(self) -> Account: ...
```

实现:
- `PaperBroker`:内存撮合(默认)
- `OandaBroker`:适配 OANDA REST API(占位,需 API Key)
- `IGBroker`:适配 IG Markets API(占位)

---

## 9. 风控

`RiskChecker.check(order, position, account)` 返回 `RiskDecision`:

- 最大持仓限制(单策略/总)
- 最大单笔风险(账户净值的 X%)
- 日内最大亏损(触发停止交易)
- 最大下单频次
- 强制止损(每单必须有 stop_loss)
- 隔夜持仓限制(可配置)

---

## 10. ML 模块

### 10.1 训练流程

```python
class Trainer:
    def fit(self, dataset: MLDataset, config: TrainConfig) -> ModelArtifact:
        # 1. 加载数据
        # 2. 特征工程(技术指标、统计特征)
        # 3. 划分 train/val/test
        # 4. PyTorch 训练(早停)
        # 5. Optuna 超参搜索(可选)
        # 6. 评估 test set
        # 7. MLflow 注册
        # 8. 返回 ModelArtifact
```

### 10.2 推理

```python
class Predictor:
    def load(self, model_id: UUID) -> None: ...
    def predict(self, bars: List[Bar]) -> Prediction:
        # 取最新 N 根 bar
        # 特征工程
        # 模型 forward
        # 返回方向 + 概率
```

### 10.3 模型清单

| 名称 | 类型 | 输入 | 输出 |
|---|---|---|---|
| LSTM | 2 层 LSTM + FC | 60 根 bar + 6 个指标 | 二分类涨/跌概率 |
| Transformer | 4 层 encoder | 60 根 bar + 8 个指标 | 多步价格预测 |
| XGBoost | XGBClassifier | 30 个技术因子 | 二分类涨/跌 |
| DQN | 3 层 MLP + Replay Buffer | 状态向量(20 维) | 离散动作(多/空/平) |

---

## 11. API 设计

### 11.1 REST

| Method | Path | 说明 |
|---|---|---|
| GET | `/api/health` | 健康检查 |
| GET | `/api/bars` | 查询历史 K 线 `?symbol=XAUUSD&timeframe=1H&from=...&to=...` |
| GET | `/api/strategies` | 列出已注册策略 |
| POST | `/api/backtest` | 触发回测 |
| GET | `/api/backtest/{id}` | 查询回测结果 |
| GET | `/api/backtest/{id}/report` | 下载 HTML 报告 |
| GET | `/api/positions` | 当前持仓 |
| GET | `/api/orders` | 历史订单 |
| POST | `/api/paper/start` | 启动纸面交易 |
| POST | `/api/paper/stop` | 停止纸面交易 |
| GET | `/api/ml/models` | 列出 ML 模型 |
| POST | `/api/ml/train` | 触发训练任务 |
| GET | `/api/ml/train/{job_id}` | 查询训练任务状态 |

### 11.2 WebSocket

```
ws://host/api/stream
```

事件类型:
- `bar` - 新 K 线
- `signal` - 策略信号
- `order` - 订单状态变更
- `position` - 持仓更新
- `pnl` - 盈亏更新
- `log` - 系统日志

---

## 12. 前端设计

### 12.1 页面

| 页面 | 路由 | 内容 |
|---|---|---|
| 仪表盘 | `/` | 关键指标卡(账户净值/今日盈亏/持仓数/活跃策略)、迷你权益曲线、最新信号 |
| 行情 | `/market` | K 线图 + 技术指标(MA/BOLL/MACD/RSI)、多周期切换 |
| 持仓 | `/positions` | 持仓表、订单历史、盈亏分析 |
| 策略 | `/strategies` | 策略列表、参数配置、启停 |
| 回测 | `/backtest` | 配置回测参数、运行、查看结果(权益曲线/回撤/绩效/月度热力图) |
| ML 模型 | `/ml` | 模型列表、训练任务、对比指标 |
| 监控 | `/monitor` | 嵌入 Grafana iframe、系统日志 |

### 12.2 技术栈

- React 18 + TypeScript
- Vite 5
- Ant Design 5
- ECharts 5(图表)
- Zustand(状态管理)
- TanStack Query(数据获取)
- React Router 6

---

## 13. 生产化基础设施

### 13.1 docker-compose 服务

| 服务 | 镜像 | 端口 | 说明 |
|---|---|---|---|
| `postgres` | timescale/timescaledb:2.14-pg16 | 5432 | 主数据库 |
| `redis` | redis:7-alpine | 6379 | 实时行情缓存 |
| `backend` | 本地构建 | 8000 | FastAPI |
| `web` | 本地构建(nginx) | 80 | React 前端 |
| `prometheus` | prom/prometheus:v2.50 | 9090 | 指标采集 |
| `grafana` | grafana/grafana:10.3 | 3000 | 可视化面板 |
| `loki` | grafana/loki:2.9 | 3100 | 日志聚合 |
| `vector` | timberio/vector:0.36-debian | - | 日志采集 |
| `mlflow` | ghcr.io/mlflow/mlflow:v2.10 | 5000 | 模型管理 |

### 13.2 监控指标(Prometheus)

- 业务:`xauquant_orders_total`, `xauquant_pnl_current`, `xauquant_positions_open`, `xauquant_strategy_signal_count`
- 系统:`http_request_duration_seconds`, `process_cpu_usage`, `db_connections_active`

### 13.3 日志

- Python `structlog` 输出 JSON
- Vector 采集容器 stdout,转发到 Loki
- Grafana 查询

### 13.4 配置

- 环境变量优先(`.env` 文件)
- `config/settings.yaml` 默认值
- Pydantic Settings 加载

---

## 14. 测试策略

| 层级 | 工具 | 范围 |
|---|---|---|
| 单元测试 | pytest + pytest-asyncio | 每个模块独立测,覆盖率 ≥ 70% |
| 集成测试 | pytest + testcontainers | DB + API 端到端 |
| 回测验证 | 固定 fixture | 已知策略在已知数据上预期收益 |
| ML 模型 | pytest + 小数据集 | 训练 1 epoch 跑通流程 |
| 前端 | Vitest + Testing Library | 组件单测 |
| 压测 | Locust | API 吞吐 + WS 推送延迟 |

---

## 15. 工程结构

```
xauquant/
├── backend/
│   ├── pyproject.toml
│   ├── core/
│   │   ├── models.py          # Bar, Order, Position, Signal
│   │   ├── event.py           # EventBus
│   │   ├── config.py          # Pydantic Settings
│   │   └── enums.py
│   ├── data/
│   │   ├── base.py            # DataSource / StreamSource 抽象
│   │   ├── synthetic.py       # 本地合成(GBM + 跳跃)
│   │   ├── yfinance_source.py # yfinance 适配器
│   │   ├── csv_source.py
│   │   └── repository.py      # DB 读写
│   ├── strategy/
│   │   ├── base.py
│   │   ├── ma_cross.py
│   │   ├── donchian.py
│   │   ├── bollinger_rsi.py
│   │   ├── zscore_reversion.py
│   │   ├── momentum_vol.py
│   │   ├── lstm_predict.py
│   │   ├── transformer.py
│   │   ├── xgboost_factor.py
│   │   └── dqn_trade.py
│   ├── backtest/
│   │   ├── engine.py
│   │   ├── broker.py          # 回测撮合
│   │   ├── metrics.py
│   │   └── report.py          # HTML 报告生成
│   ├── execution/
│   │   ├── base.py            # BrokerAdapter 抽象
│   │   ├── paper_broker.py
│   │   ├── oanda.py           # 占位
│   │   └── ig.py              # 占位
│   ├── risk/
│   │   └── checker.py
│   ├── ml/
│   │   ├── dataset.py
│   │   ├── features.py
│   │   ├── models/
│   │   │   ├── lstm.py
│   │   │   ├── transformer.py
│   │   │   ├── xgboost_model.py
│   │   │   └── dqn.py
│   │   ├── trainer.py
│   │   ├── predictor.py
│   │   └── mlflow_client.py
│   ├── scheduler/
│   │   └── scheduler.py
│   ├── api/
│   │   ├── main.py            # FastAPI app
│   │   ├── routes/
│   │   │   ├── bars.py
│   │   │   ├── strategies.py
│   │   │   ├── backtest.py
│   │   │   ├── positions.py
│   │   │   ├── paper.py
│   │   │   └── ml.py
│   │   └── ws/
│   │       └── stream.py
│   ├── db/
│   │   ├── migrations/        # alembic
│   │   └── session.py
│   ├── tests/
│   │   ├── unit/
│   │   ├── integration/
│   │   └── conftest.py
│   └── scripts/
│       ├── seed_data.py       # 生成合成历史数据
│       └── train_model.py
├── web/
│   ├── package.json
│   ├── vite.config.ts
│   ├── src/
│   │   ├── main.tsx
│   │   ├── App.tsx
│   │   ├── pages/
│   │   │   ├── Dashboard.tsx
│   │   │   ├── Market.tsx
│   │   │   ├── Positions.tsx
│   │   │   ├── Strategies.tsx
│   │   │   ├── Backtest.tsx
│   │   │   ├── MLModels.tsx
│   │   │   └── Monitor.tsx
│   │   ├── components/
│   │   ├── stores/
│   │   ├── api/
│   │   └── types/
│   └── tests/
├── infra/
│   ├── docker-compose.yml
│   ├── docker-compose.prod.yml
│   ├── prometheus/prometheus.yml
│   ├── grafana/dashboards/
│   ├── grafana/provisioning/
│   ├── loki/loki-config.yml
│   ├── vector/vector.toml
│   └── mlflow/
├── docs/
│   └── specs/
│       └── 2026-07-19-xauquant-design.md
├── Makefile
├── .env.example
├── .gitignore
└── README.md
```

---

## 16. Makefile 命令

```makefile
make install          # 安装前后端依赖
make dev              # 本地起 backend + web(开发模式)
make test             # 跑全套测试
make lint             # ruff + mypy + eslint
make backtest         # 跑回测示例
make paper-trade      # 启动纸面交易
make train            # 训练 ML 模型
make docker-up        # 拉起完整生产化栈
make docker-down
make seed-data        # 灌入合成历史数据
make migrate          # 跑 DB migration
```

---

## 17. 验收清单

- [ ] `make docker-up` 一键拉起所有服务,健康检查全绿
- [ ] `make seed-data` 灌入 1 年 XAU/USD 1H 合成数据
- [ ] 9 个策略每个跑一次回测,生成 HTML 报告
- [ ] 启动纸面交易,Web 看板实时显示持仓和盈亏
- [ ] ML 训练任务跑通,MLflow 注册成功
- [ ] Grafana 看板显示业务 + 系统指标
- [ ] 单元测试覆盖率 ≥ 70%
- [ ] 前端 7 个页面全部可用

---

## 18. 技术决策记录

| 决策 | 选择 | 理由 |
|---|---|---|
| 语言 | Python 3.11 | 量化生态、ML 生态最成熟 |
| Web 框架 | FastAPI | 异步、自动 OpenAPI、类型友好 |
| 时序存储 | PostgreSQL + TimescaleDB | 单库搞定关系+时序,运维简单 |
| 缓存 | Redis 7 | 实时行情推送缓存 |
| ML 框架 | PyTorch 2.x | 动态图、生态新 |
| 模型管理 | MLflow | 业界标准 |
| 超参搜索 | Optuna | TPE 算法、易用 |
| 前端 | React 18 + Vite | 主流、生态丰富 |
| UI 库 | Ant Design 5 | 中文金融场景组件全 |
| 图表 | ECharts 5 | 金融图表能力强(K 线、热力图) |
| 监控 | Prometheus + Grafana | 业界标准 |
| 日志 | Loki + Vector | 与 Grafana 集成无缝 |
| 容器 | docker-compose | 单机部署足够 |
| 数据适配器 | 适配器模式 | 默认本地,后续零改动接真实源 |

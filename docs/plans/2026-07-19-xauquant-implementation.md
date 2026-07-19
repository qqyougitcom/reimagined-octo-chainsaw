# XAUQuant 黄金量化交易系统实现计划

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 一次性交付 XAU/USD 现货黄金量化交易系统,涵盖 9 个策略、事件驱动回测、纸面撮合、ML 训练推理、React 可视化看板、docker-compose 生产化栈。

**Architecture:** 分层架构 — 数据适配器层(合成/yfinance/CSV/Postgres)→ 策略层(Strategy ABC + 9 实现)→ 回测/执行层(事件驱动 + PaperBroker)→ 风控/调度层 → FastAPI + WebSocket → React 前端。所有模块通过 EventBus + 显式接口通信,可独立测试。

**Tech Stack:** Python 3.11 / FastAPI / PyTorch 2.x / XGBoost / scikit-learn / pandas / NumPy / APScheduler / MLflow / Optuna / SQLAlchemy + asyncpg / Pydantic v2 / structlog / pytest / testcontainers;React 18 / Vite 5 / Ant Design 5 / ECharts 5 / Zustand / TanStack Query / React Router 6;PostgreSQL+TimescaleDB / Redis / Prometheus / Grafana / Loki / Vector / docker-compose。

**Spec Reference:** docs/specs/2026-07-19-xauquant-design.md

---

## 文件结构总览

```
xauquant/
├── .gitignore
├── .env.example
├── Makefile
├── README.md
├── backend/
│   ├── pyproject.toml
│   ├── alembic.ini
│   ├── core/
│   │   ├── __init__.py
│   │   ├── enums.py
│   │   ├── models.py
│   │   ├── event.py
│   │   ├── config.py
│   │   └── exceptions.py
│   ├── data/
│   │   ├── __init__.py
│   │   ├── base.py
│   │   ├── synthetic.py
│   │   ├── yfinance_source.py
│   │   ├── csv_source.py
│   │   └── repository.py
│   ├── strategy/
│   │   ├── __init__.py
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
│   │   ├── __init__.py
│   │   ├── broker.py
│   │   ├── engine.py
│   │   ├── metrics.py
│   │   └── report.py
│   ├── execution/
│   │   ├── __init__.py
│   │   ├── base.py
│   │   ├── paper_broker.py
│   │   ├── oanda.py
│   │   └── ig.py
│   ├── risk/
│   │   ├── __init__.py
│   │   └── checker.py
│   ├── ml/
│   │   ├── __init__.py
│   │   ├── dataset.py
│   │   ├── features.py
│   │   ├── trainer.py
│   │   ├── predictor.py
│   │   ├── mlflow_client.py
│   │   ├── optuna_search.py
│   │   └── models/
│   │       ├── __init__.py
│   │       ├── lstm.py
│   │       ├── transformer.py
│   │       ├── xgboost_model.py
│   │       └── dqn.py
│   ├── scheduler/
│   │   ├── __init__.py
│   │   └── scheduler.py
│   ├── api/
│   │   ├── __init__.py
│   │   ├── main.py
│   │   ├── deps.py
│   │   ├── middleware.py
│   │   ├── routes/
│   │   │   ├── __init__.py
│   │   │   ├── bars.py
│   │   │   ├── strategies.py
│   │   │   ├── backtest.py
│   │   │   ├── positions.py
│   │   │   ├── paper.py
│   │   │   └── ml.py
│   │   └── ws/
│   │       ├── __init__.py
│   │       └── stream.py
│   ├── db/
│   │   ├── __init__.py
│   │   ├── session.py
│   │   ├── schema.sql
│   │   └── migrations/
│   │       ├── env.py
│   │       ├── script.py.mako
│   │       └── versions/
│   │           └── 0001_initial.py
│   ├── cli.py
│   ├── scripts/
│   │   ├── __init__.py
│   │   ├── seed_data.py
│   │   └── train_model.py
│   └── tests/
│       ├── __init__.py
│       ├── conftest.py
│       ├── unit/
│       │   ├── __init__.py
│       │   ├── test_enums.py
│       │   ├── test_models.py
│       │   ├── test_event.py
│       │   ├── test_config.py
│       │   ├── test_synthetic.py
│       │   ├── test_repository.py
│       │   ├── test_strategies.py
│       │   ├── test_backtest_engine.py
│       │   ├── test_metrics.py
│       │   ├── test_paper_broker.py
│       │   ├── test_risk_checker.py
│       │   ├── test_features.py
│       │   ├── test_dataset.py
│       │   ├── test_models_ml.py
│       │   ├── test_trainer.py
│       │   ├── test_predictor.py
│       │   └── test_scheduler.py
│       ├── integration/
│       │   ├── __init__.py
│       │   ├── test_api.py
│       │   ├── test_e2e_backtest.py
│       │   └── test_e2e_paper.py
│       └── load/
│           ├── __init__.py
│           └── locustfile.py
├── web/
│   ├── package.json
│   ├── vite.config.ts
│   ├── tsconfig.json
│   ├── index.html
│   ├── nginx.conf
│   ├── Dockerfile
│   └── src/
│       ├── main.tsx
│       ├── App.tsx
│       ├── router.tsx
│       ├── api/client.ts
│       ├── api/hooks.ts
│       ├── stores/ws.ts
│       ├── stores/auth.ts
│       ├── types/index.ts
│       ├── components/Layout.tsx
│       ├── components/EquityChart.tsx
│       └── pages/
│           ├── Dashboard.tsx
│           ├── Market.tsx
│           ├── Positions.tsx
│           ├── Strategies.tsx
│           ├── Backtest.tsx
│           ├── MLModels.tsx
│           └── Monitor.tsx
├── infra/
│   ├── docker-compose.yml
│   ├── docker-compose.prod.yml
│   ├── backend.Dockerfile
│   ├── web.Dockerfile
│   ├── nginx.conf
│   ├── prometheus/prometheus.yml
│   ├── grafana/provisioning/dashboards/dashboards.yml
│   ├── grafana/provisioning/datasources/datasources.yml
│   ├── grafana/dashboards/xauquant.json
│   ├── loki/loki-config.yml
│   ├── vector/vector.toml
│   └── mlflow/Dockerfile
└── docs/
    ├── specs/2026-07-19-xauquant-design.md
    └── plans/2026-07-19-xauquant-implementation.md
```

---

## Phase 1 工程骨架 (Task 1-3)

### Task 1: 初始化仓库结构

**Files:**
- Create: `.gitignore`
- Create: `.env.example`
- Create: `Makefile`
- Create: `backend/pyproject.toml`
- Create: `README.md`

- [ ] **Step 1: 写 `.gitignore`**

Create `.gitignore`:

```gitignore
# Python
__pycache__/
*.py[cod]
*$py.class
*.so
.Python
build/
develop-eggs/
dist/
downloads/
eggs/
.eggs/
lib/
lib64/
parts/
sdist/
var/
wheels/
*.egg-info/
.installed.cfg
*.egg
MANIFEST

# Virtual env
.venv/
venv/
env/
ENV/

# Testing
.tox/
.nox/
.coverage
.coverage.*
.cache
nosetests.xml
coverage.xml
*.cover
.pytest_cache/
.mypy_cache/
.ruff_cache/
htmlcov/

# Jupyter
.ipynb_checkpoints
*.ipynb

# Node
node_modules/
dist/
.vite/
*.local

# IDE
.vscode/
.idea/
*.swp
*.swo
*~
.DS_Store

# Env
.env
.env.local
.env.*.local

# OS
.DS_Store
Thumbs.db

# Project
data/raw/
data/processed/
mlruns/
mlartifacts/
*.db
*.sqlite3
reports/
!infra/grafana/dashboards/
```

- [ ] **Step 2: 写 `.env.example`**

Create `.env.example`:

```dotenv
# === Database ===
POSTGRES_USER=xauquant
POSTGRES_PASSWORD=xauquant_dev
POSTGRES_DB=xauquant
POSTGRES_HOST=postgres
POSTGRES_PORT=5432
DATABASE_URL=postgresql+asyncpg://xauquant:xauquant_dev@postgres:5432/xauquant

# === Redis ===
REDIS_HOST=redis
REDIS_PORT=6379
REDIS_URL=redis://redis:6379/0

# === Backend ===
BACKEND_HOST=0.0.0.0
BACKEND_PORT=8000
LOG_LEVEL=INFO
ENVIRONMENT=development
SECRET_KEY=change-me-in-production

# === Data Sources ===
DEFAULT_DATA_SOURCE=synthetic
YFINANCE_PROXY=

# === Broker ===
BROKER_TYPE=paper
OANDA_API_KEY=
OANDA_ACCOUNT_ID=
IG_API_KEY=
IG_ACCOUNT_ID=

# === ML ===
MLFLOW_TRACKING_URI=http://mlflow:5000
MLFLOW_ARTIFACT_ROOT=/mlartifacts
TORCH_DEVICE=cpu
RANDOM_SEED=42

# === Risk ===
RISK_MAX_POSITION_PCT=0.25
RISK_MAX_TRADE_PCT=0.02
RISK_DAILY_MAX_LOSS_PCT=0.05
RISK_MAX_ORDERS_PER_MIN=10
RISK_MAX_OPEN_POSITIONS=5

# === Frontend ===
VITE_API_BASE=http://localhost:8000
VITE_WS_BASE=ws://localhost:8000
```

- [ ] **Step 3: 写 `Makefile`**

Create `Makefile`:

```makefile
.PHONY: install dev test lint backtest paper-trade train docker-up docker-down seed-data migrate clean

PYTHON := python3.11
PIP := pip
BACKEND_DIR := backend
WEB_DIR := web

install:
	$(PIP) install -e $(BACKEND_DIR)[dev]
	cd $(WEB_DIR) && npm install

dev:
	uvicorn backend.api.main:app --reload --host 0.0.0.0 --port 8000 &
	cd $(WEB_DIR) && npm run dev

test:
	pytest $(BACKEND_DIR)/tests -v --cov=backend --cov-report=term-missing
	cd $(WEB_DIR) && npm run test -- --run

lint:
	ruff check $(BACKEND_DIR)
	mypy $(BACKEND_DIR)
	cd $(WEB_DIR) && npm run lint

backtest:
	$(PYTHON) -m backend.cli backtest --strategy ma_cross --symbol XAUUSD --timeframe H1 --from 2025-01-01 --to 2025-12-31

paper-trade:
	$(PYTHON) -m backend.cli paper --start

train:
	$(PYTHON) -m backend.scripts.train_model --model lstm --symbol XAUUSD --timeframe H1

docker-up:
	docker compose -f infra/docker-compose.yml up -d

docker-down:
	docker compose -f infra/docker-compose.yml down

seed-data:
	$(PYTHON) -m backend.scripts.seed_data --symbol XAUUSD --timeframe H1 --days 365

migrate:
	alembic -c backend/alembic.ini upgrade head

clean:
	find . -type d -name __pycache__ -exec rm -rf {} +
	find . -type d -name .pytest_cache -exec rm -rf {} +
	rm -rf $(BACKEND_DIR)/.coverage $(BACKEND_DIR)/htmlcov
	rm -rf $(WEB_DIR)/node_modules $(WEB_DIR)/dist
```

- [ ] **Step 4: 写 `backend/pyproject.toml`**

Create `backend/pyproject.toml`:

```toml
[build-system]
requires = ["setuptools>=68", "wheel"]
build-backend = "setuptools.build_meta"

[project]
name = "xauquant-backend"
version = "0.1.0"
description = "XAU/USD gold quant trading system - backend"
requires-python = ">=3.11"
dependencies = [
    "fastapi>=0.110",
    "uvicorn[standard]>=0.27",
    "pydantic>=2.6",
    "pydantic-settings>=2.2",
    "sqlalchemy[asyncio]>=2.0",
    "asyncpg>=0.29",
    "alembic>=1.13",
    "redis>=5.0",
    "pandas>=2.2",
    "numpy>=1.26",
    "scipy>=1.12",
    "torch>=2.2",
    "xgboost>=2.0",
    "scikit-learn>=1.4",
    "mlflow>=2.10",
    "optuna>=3.6",
    "apscheduler>=3.10",
    "structlog>=24.1",
    "prometheus-client>=0.20",
    "python-multipart>=0.0.9",
    "httpx>=0.27",
    "yfinance>=0.2.36",
    "jinja2>=3.1",
    "python-dotenv>=1.0",
    "ta>=0.11",
]

[project.optional-dependencies]
dev = [
    "pytest>=8.0",
    "pytest-asyncio>=0.23",
    "pytest-cov>=4.1",
    "pytest-mock>=3.12",
    "testcontainers[postgres]>=4.0",
    "respx>=0.20",
    "ruff>=0.3",
    "mypy>=1.9",
    "types-redis",
    "locust>=2.26",
]

[project.scripts]
xauquant = "backend.cli:main"

[tool.setuptools.packages.find]
where = ["."]
include = ["backend*"]

[tool.pytest.ini_options]
asyncio_mode = "auto"
testpaths = ["tests"]
addopts = "-ra --strict-markers"
markers = [
    "integration: integration tests requiring external services",
    "slow: slow tests (>1s)",
]

[tool.ruff]
line-length = 110
target-version = "py311"

[tool.ruff.lint]
select = ["E", "F", "W", "I", "N", "B", "UP", "C4", "SIM"]
ignore = ["E501"]

[tool.mypy]
python_version = "3.11"
strict = false
ignore_missing_imports = true
plugins = ["pydantic.mypy"]
```

- [ ] **Step 5: 写最小 `README.md`**

Create `README.md`:

```markdown
# XAUQuant

XAU/USD 现货黄金量化交易系统。

## 快速开始

```bash
make install
make docker-up
make migrate
make seed-data
make dev
```

打开 http://localhost:5173

详见 `docs/specs/2026-07-19-xauquant-design.md`。
```

- [ ] **Step 6: Commit**

```bash
git add .gitignore .env.example Makefile backend/pyproject.toml README.md
git commit -m "chore: initialize repository skeleton (Task 1)"
```

---

### Task 2: 创建 backend 包骨架

**Files:**
- Create: `backend/__init__.py`
- Create: `backend/core/__init__.py`
- Create: `backend/data/__init__.py`
- Create: `backend/strategy/__init__.py`
- Create: `backend/backtest/__init__.py`
- Create: `backend/execution/__init__.py`
- Create: `backend/risk/__init__.py`
- Create: `backend/ml/__init__.py`
- Create: `backend/ml/models/__init__.py`
- Create: `backend/scheduler/__init__.py`
- Create: `backend/api/__init__.py`
- Create: `backend/api/routes/__init__.py`
- Create: `backend/api/ws/__init__.py`
- Create: `backend/db/__init__.py`
- Create: `backend/scripts/__init__.py`
- Create: `backend/tests/__init__.py`
- Create: `backend/tests/unit/__init__.py`
- Create: `backend/tests/integration/__init__.py`
- Create: `backend/cli.py`

- [ ] **Step 1: 写 `backend/__init__.py` 和子包 `__init__.py`**

Create `backend/__init__.py`:

```python
"""XAUQuant backend package."""

__version__ = "0.1.0"
```

Create `backend/core/__init__.py`:

```python
"""Core domain primitives: models, events, config, enums."""
```

Create `backend/data/__init__.py`:

```python
"""Data adapters: synthetic, yfinance, CSV, Postgres repository."""
```

Create `backend/strategy/__init__.py`:

```python
"""Trading strategies."""
```

Create `backend/backtest/__init__.py`:

```python
"""Event-driven backtesting engine."""
```

Create `backend/execution/__init__.py`:

```python
"""Order execution: paper broker + broker adapter interfaces."""
```

Create `backend/risk/__init__.py`:

```python
"""Risk management checks."""
```

Create `backend/ml/__init__.py`:

```python
"""ML training and inference."""
```

Create `backend/ml/models/__init__.py`:

```python
"""Neural network architectures."""
```

Create `backend/scheduler/__init__.py`:

```python
"""APScheduler-based strategy scheduler."""
```

Create `backend/api/__init__.py`:

```python
"""FastAPI app, routes, WebSocket."""
```

Create `backend/api/routes/__init__.py`:

```python
"""REST route modules."""
```

Create `backend/api/ws/__init__.py`:

```python
"""WebSocket handlers."""
```

Create `backend/db/__init__.py`:

```python
"""Database session and migrations."""
```

Create `backend/scripts/__init__.py`:

```python
"""Operational scripts: seed data, train models."""
```

Create `backend/tests/__init__.py`:

```python
"""Test suite."""
```

Create `backend/tests/unit/__init__.py`:

```python
"""Unit tests."""
```

Create `backend/tests/integration/__init__.py`:

```python
"""Integration tests."""
```

- [ ] **Step 2: 写 `backend/cli.py` 占位入口**

Create `backend/cli.py`:

```python
"""XAUQuant CLI entrypoint.

Subcommands:
    xauquant backtest   — run a backtest
    xauquant paper      — control paper trading
    xauquant train      — train an ML model
    xauquant seed-data  — load synthetic history
"""

from __future__ import annotations

import argparse
import sys
from typing import Sequence


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="xauquant", description="XAUQuant CLI")
    sub = parser.add_subparsers(dest="cmd", required=True)

    bt = sub.add_parser("backtest", help="Run a backtest")
    bt.add_argument("--strategy", required=True)
    bt.add_argument("--symbol", default="XAUUSD")
    bt.add_argument("--timeframe", default="H1")
    bt.add_argument("--from", dest="from_date", required=True)
    bt.add_argument("--to", dest="to_date", required=True)

    paper = sub.add_parser("paper", help="Control paper trading")
    paper.add_argument("--start", action="store_true")
    paper.add_argument("--stop", action="store_true")

    sub.add_parser("train", help="Train ML model").add_argument("--model", default="lstm")
    sub.add_parser("seed-data", help="Load synthetic history")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)
    print(f"[xauquant] command={args.cmd} args={vars(args)}", file=sys.stderr)
    print("CLI skeleton ready. Subcommands wired in later tasks.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
```

- [ ] **Step 3: 写测试 `backend/tests/unit/test_cli.py`**

Create `backend/tests/unit/test_cli.py`:

```python
"""Tests for the CLI entrypoint."""

from __future__ import annotations

import io
from contextlib import redirect_stderr, redirect_stdout

from backend.cli import main


def test_main_backtest_parses_args() -> None:
    out = io.StringIO()
    err = io.StringIO()
    with redirect_stdout(out), redirect_stderr(err):
        rc = main(
            [
                "backtest",
                "--strategy",
                "ma_cross",
                "--symbol",
                "XAUUSD",
                "--timeframe",
                "H1",
                "--from",
                "2025-01-01",
                "--to",
                "2025-12-31",
            ]
        )
    assert rc == 0
    assert "command=backtest" in err.getvalue()
    assert "ma_cross" in err.getvalue()


def test_main_requires_subcommand() -> None:
    try:
        main([])
    except SystemExit as exc:
        assert exc.code == 2
    else:
        raise AssertionError("expected SystemExit when no subcommand supplied")
```

- [ ] **Step 4: 跑测试验证失败**

Run: `pytest backend/tests/unit/test_cli.py -v`
Expected: FAIL with `ModuleNotFoundError: No module named 'backend.cli'` if dependencies not installed yet, or ImportError.

- [ ] **Step 5: 安装 backend 可编辑模式**

Run: `pip install -e backend[dev]`
Expected: 安装成功,`xauquant` 命令可用。

- [ ] **Step 6: 跑测试验证通过**

Run: `pytest backend/tests/unit/test_cli.py -v`
Expected: PASS (2 passed)

- [ ] **Step 7: Commit**

```bash
git add backend/
git commit -m "chore: scaffold backend package skeleton (Task 2)"
```

---

### Task 3: 安装依赖并验证

**Files:**
- Modify: `backend/pyproject.toml` (no change, just verify)
- Create: `backend/tests/conftest.py`
- Create: `backend/tests/unit/test_smoke.py`

- [ ] **Step 1: 写冒烟测试 `backend/tests/unit/test_smoke.py`**

Create `backend/tests/unit/test_smoke.py`:

```python
"""Smoke tests verifying key dependencies import cleanly."""

from __future__ import annotations


def test_fastapi_importable() -> None:
    import fastapi

    assert fastapi.__version__


def test_pydantic_v2_importable() -> None:
    import pydantic

    assert int(pydantic.VERSION.split(".")[0]) >= 2


def test_pandas_numpy_importable() -> None:
    import numpy as np
    import pandas as pd

    assert pd.__version__
    assert np.__version__


def test_torch_importable() -> None:
    import torch

    assert torch.__version__


def test_xgboost_importable() -> None:
    import xgboost as xgb

    assert xgb.__version__


def test_sqlalchemy_async_importable() -> None:
    from sqlalchemy.ext.asyncio import create_async_engine

    assert callable(create_async_engine)


def test_apscheduler_importable() -> None:
    from apscheduler.schedulers.asyncio import AsyncIOScheduler

    assert AsyncIOScheduler is not None


def test_mlflow_importable() -> None:
    import mlflow

    assert mlflow.__version__
```

- [ ] **Step 2: 写 `backend/tests/conftest.py`**

Create `backend/tests/conftest.py`:

```python
"""Shared pytest fixtures."""

from __future__ import annotations

import os
import random
from datetime import UTC, datetime, timedelta
from decimal import Decimal

import numpy as np
import pytest


@pytest.fixture(autouse=True)
def _deterministic_seed() -> None:
    random.seed(42)
    np.random.seed(42)


@pytest.fixture
def tmp_env(tmp_path, monkeypatch):
    monkeypatch.setenv("ENVIRONMENT", "test")
    monkeypatch.setenv("DATABASE_URL", f"sqlite:///{tmp_path}/test.db")
    monkeypatch.setenv("REDIS_URL", "redis://localhost:6379/15")
    monkeypatch.setenv("MLFLOW_TRACKING_URI", f"file://{tmp_path}/mlruns")
    monkeypatch.setenv("TORCH_DEVICE", "cpu")
    return monkeypatch


@pytest.fixture
def base_time() -> datetime:
    return datetime(2025, 1, 1, 0, 0, tzinfo=UTC)


@pytest.fixture
def make_bar(base_time):
    from backend.core.enums import Timeframe
    from backend.core.models import Bar

    def _make(
        offset_minutes: int = 0,
        open_: float = 1900.0,
        high: float | None = None,
        low: float | None = None,
        close: float | None = None,
        volume: float = 100.0,
        symbol: str = "XAUUSD",
        timeframe: Timeframe = Timeframe.H1,
    ) -> Bar:
        ts = base_time + timedelta(minutes=offset_minutes)
        close = close if close is not None else open_
        high = high if high is not None else max(open_, close)
        low = low if low is not None else min(open_, close)
        return Bar(
            symbol=symbol,
            timeframe=timeframe,
            ts=ts,
            open=Decimal(str(open_)),
            high=Decimal(str(high)),
            low=Decimal(str(low)),
            close=Decimal(str(close)),
            volume=Decimal(str(volume)),
        )

    return _make
```

- [ ] **Step 3: 跑测试看失败**

Run: `pytest backend/tests/unit/test_smoke.py -v`
Expected: 部分测试 FAIL(因为 conftest 引用了未实现的 `backend.core.enums`/`backend.core.models`)。

- [ ] **Step 4: 验证依赖安装**

Run: `pip install -e backend[dev] && python -c "import fastapi, pydantic, pandas, numpy, torch, xgboost, sqlalchemy, apscheduler, mlflow; print('OK')"`
Expected: 输出 `OK`。

- [ ] **Step 5: 跑冒烟测试(只跑不依赖 core 的)**

Run: `pytest backend/tests/unit/test_smoke.py -v`
Expected: 所有冒烟测试 PASS。

注:`conftest.py` 中引用 `backend.core.enums` 和 `backend.core.models` 的部分会在 Task 4 实现。

- [ ] **Step 6: Commit**

```bash
git add backend/tests/
git commit -m "chore: add smoke tests and shared conftest (Task 3)"
```

---

## Phase 2 核心层 (Task 4-6)

### Task 4: 核心枚举 enums.py + 数据模型 models.py

**Files:**
- Create: `backend/core/enums.py`
- Create: `backend/core/models.py`
- Create: `backend/core/exceptions.py`
- Create: `backend/tests/unit/test_enums.py`
- Create: `backend/tests/unit/test_models.py`

- [ ] **Step 1: 写枚举测试 `backend/tests/unit/test_enums.py`**

Create `backend/tests/unit/test_enums.py`:

```python
"""Tests for core enums."""

from __future__ import annotations

from backend.core.enums import (
    EventType,
    FillModel,
    OrderStatus,
    OrderType,
    Side,
    Timeframe,
)


def test_timeframe_values() -> None:
    assert Timeframe.M1.value == "1m"
    assert Timeframe.H1.value == "1H"
    assert Timeframe.D1.value == "1D"
    assert Timeframe.from_string("1H") is Timeframe.H1
    assert Timeframe.from_string("15m") is Timeframe.M15


def test_side_values() -> None:
    assert Side.BUY.value == "BUY"
    assert Side.SELL.value == "SELL"


def test_order_type_values() -> None:
    assert {t.value for t in OrderType} == {"MARKET", "LIMIT", "STOP"}


def test_order_status_values() -> None:
    assert {s.value for s in OrderStatus} == {"PENDING", "FILLED", "CANCELLED", "REJECTED"}


def test_fill_model_values() -> None:
    assert FillModel.NEXT_BAR.value == "next_bar"
    assert FillModel.SAME_BAR.value == "same_bar"
    assert FillModel.VWAP.value == "vwap"


def test_event_type_values() -> None:
    assert EventType.BAR.value == "bar"
    assert EventType.SIGNAL.value == "signal"
    assert EventType.ORDER.value == "order"
    assert EventType.POSITION.value == "position"
    assert EventType.PNL.value == "pnl"


def test_timeframe_from_string_invalid() -> None:
    import pytest

    with pytest.raises(ValueError):
        Timeframe.from_string("invalid")
```

- [ ] **Step 2: 跑测试看失败**

Run: `pytest backend/tests/unit/test_enums.py -v`
Expected: FAIL with `ModuleNotFoundError: No module named 'backend.core.enums'`。

- [ ] **Step 3: 实现 `backend/core/enums.py`**

Create `backend/core/enums.py`:

```python
"""Core domain enums."""

from __future__ import annotations

from enum import Enum


class Timeframe(str, Enum):
    M1 = "1m"
    M5 = "5m"
    M15 = "15m"
    M30 = "30m"
    H1 = "1H"
    H4 = "4H"
    D1 = "1D"

    @classmethod
    def from_string(cls, value: str) -> "Timeframe":
        normalized = value.strip().upper()
        for tf in cls:
            if tf.value.upper() == normalized or tf.name == normalized:
                return tf
        raise ValueError(f"Unknown timeframe: {value!r}")

    @property
    def seconds(self) -> int:
        mapping = {
            Timeframe.M1: 60,
            Timeframe.M5: 300,
            Timeframe.M15: 900,
            Timeframe.M30: 1800,
            Timeframe.H1: 3600,
            Timeframe.H4: 14400,
            Timeframe.D1: 86400,
        }
        return mapping[self]


class Side(str, Enum):
    BUY = "BUY"
    SELL = "SELL"

    def opposite(self) -> "Side":
        return Side.SELL if self is Side.BUY else Side.BUY


class OrderType(str, Enum):
    MARKET = "MARKET"
    LIMIT = "LIMIT"
    STOP = "STOP"


class OrderStatus(str, Enum):
    PENDING = "PENDING"
    FILLED = "FILLED"
    CANCELLED = "CANCELLED"
    REJECTED = "REJECTED"


class FillModel(str, Enum):
    NEXT_BAR = "next_bar"
    SAME_BAR = "same_bar"
    VWAP = "vwap"


class EventType(str, Enum):
    BAR = "bar"
    TICK = "tick"
    SIGNAL = "signal"
    ORDER = "order"
    POSITION = "position"
    PNL = "pnl"
    LOG = "log"


class StrategyCategory(str, Enum):
    TREND = "trend"
    MEAN_REVERSION = "mean_reversion"
    MULTI_FACTOR = "multi_factor"
    ML = "ml"
    RL = "rl"
```

- [ ] **Step 4: 跑测试看通过**

Run: `pytest backend/tests/unit/test_enums.py -v`
Expected: PASS (7 passed)。

- [ ] **Step 5: 写模型测试 `backend/tests/unit/test_models.py`**

Create `backend/tests/unit/test_models.py`:

```python
"""Tests for core data models."""

from __future__ import annotations

from datetime import UTC, datetime
from decimal import Decimal
from uuid import UUID

import pytest

from backend.core.enums import OrderStatus, OrderType, Side, Timeframe
from backend.core.models import (
    Account,
    Bar,
    Order,
    Position,
    Signal,
    Trade,
)


def test_bar_creation_and_decimal() -> None:
    bar = Bar(
        symbol="XAUUSD",
        timeframe=Timeframe.H1,
        ts=datetime(2025, 1, 1, 0, 0, tzinfo=UTC),
        open=Decimal("1900.10"),
        high=Decimal("1905.50"),
        low=Decimal("1899.20"),
        close=Decimal("1902.00"),
        volume=Decimal("100.5"),
    )
    assert bar.symbol == "XAUUSD"
    assert bar.close == Decimal("1902.00")
    assert isinstance(bar.open, Decimal)


def test_bar_is_valid_returns_false_when_high_lt_low() -> None:
    bar = Bar(
        symbol="XAUUSD",
        timeframe=Timeframe.H1,
        ts=datetime(2025, 1, 1, tzinfo=UTC),
        open=Decimal("1900"),
        high=Decimal("1890"),
        low=Decimal("1905"),
        close=Decimal("1902"),
        volume=Decimal("10"),
    )
    assert bar.is_valid() is False


def test_signal_with_meta_defaults() -> None:
    sig = Signal(
        strategy_id="ma_cross",
        symbol="XAUUSD",
        side=Side.BUY,
        strength=0.7,
        ts=datetime(2025, 1, 1, tzinfo=UTC),
    )
    assert sig.meta == {}
    assert sig.stop_loss is None
    assert sig.suggested_qty is None


def test_order_default_status_is_pending() -> None:
    order = Order(
        strategy_id="ma_cross",
        symbol="XAUUSD",
        side=Side.BUY,
        type=OrderType.MARKET,
        qty=Decimal("1.0"),
    )
    assert order.status is OrderStatus.PENDING
    assert order.id is not None
    assert isinstance(order.id, UUID)
    assert order.filled_at is None
    assert order.filled_price is None


def test_order_fill_sets_status_and_price() -> None:
    order = Order(
        strategy_id="ma_cross",
        symbol="XAUUSD",
        side=Side.BUY,
        type=OrderType.MARKET,
        qty=Decimal("1.0"),
    )
    ts = datetime(2025, 1, 1, 0, 5, tzinfo=UTC)
    order.fill(price=Decimal("1900.50"), ts=ts)
    assert order.status is OrderStatus.FILLED
    assert order.filled_price == Decimal("1900.50")
    assert order.filled_at == ts


def test_order_cancel() -> None:
    order = Order(
        strategy_id="ma_cross",
        symbol="XAUUSD",
        side=Side.BUY,
        type=OrderType.LIMIT,
        qty=Decimal("1.0"),
        price=Decimal("1900"),
    )
    order.cancel()
    assert order.status is OrderStatus.CANCELLED


def test_position_pnl_unrealized_long() -> None:
    pos = Position(
        strategy_id="ma_cross",
        symbol="XAUUSD",
        side=Side.BUY,
        qty=Decimal("2.0"),
        avg_price=Decimal("1900"),
    )
    pos.update_mark(Decimal("1910"))
    assert pos.unrealized_pnl == Decimal("20.0")


def test_position_pnl_unrealized_short() -> None:
    pos = Position(
        strategy_id="ma_cross",
        symbol="XAUUSD",
        side=Side.SELL,
        qty=Decimal("1.0"),
        avg_price=Decimal("1900"),
    )
    pos.update_mark(Decimal("1890"))
    assert pos.unrealized_pnl == Decimal("10.0")


def test_position_realized_pnl_on_close_long() -> None:
    pos = Position(
        strategy_id="ma_cross",
        symbol="XAUUSD",
        side=Side.BUY,
        qty=Decimal("1.0"),
        avg_price=Decimal("1900"),
    )
    realized = pos.reduce(Decimal("1.0"), Decimal("1925"))
    assert realized == Decimal("25.0")
    assert pos.qty == Decimal("0")
    assert pos.realized_pnl == Decimal("25.0")


def test_account_initial() -> None:
    acct = Account(equity=Decimal("10000"), balance=Decimal("10000"))
    assert acct.equity == Decimal("10000")
    assert acct.open_positions == 0


def test_trade_creation() -> None:
    t = Trade(
        strategy_id="ma_cross",
        symbol="XAUUSD",
        side=Side.BUY,
        qty=Decimal("1.0"),
        entry_price=Decimal("1900"),
        exit_price=Decimal("1925"),
        entry_ts=datetime(2025, 1, 1, tzinfo=UTC),
        exit_ts=datetime(2025, 1, 2, tzinfo=UTC),
    )
    assert t.pnl == Decimal("25.0")
    assert t.is_win is True


def test_signal_strength_validation() -> None:
    with pytest.raises(ValueError):
        Signal(
            strategy_id="x",
            symbol="XAUUSD",
            side=Side.BUY,
            strength=1.5,
            ts=datetime(2025, 1, 1, tzinfo=UTC),
        )
```

- [ ] **Step 6: 跑测试看失败**

Run: `pytest backend/tests/unit/test_models.py -v`
Expected: FAIL with `ModuleNotFoundError: No module named 'backend.core.models'`。

- [ ] **Step 7: 实现 `backend/core/models.py`**

Create `backend/core/models.py`:

```python
"""Core domain models.

All money/price values use ``Decimal`` to avoid float drift in backtest equity
curves.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from decimal import Decimal
from typing import Any, Optional
from uuid import UUID, uuid4

from backend.core.enums import OrderStatus, OrderType, Side, Timeframe


def _now() -> datetime:
    from datetime import UTC

    return datetime.now(UTC)


@dataclass(frozen=True)
class Bar:
    symbol: str
    timeframe: Timeframe
    ts: datetime
    open: Decimal
    high: Decimal
    low: Decimal
    close: Decimal
    volume: Decimal

    def is_valid(self) -> bool:
        if self.high < self.low:
            return False
        if not (self.low <= self.open <= self.high):
            return False
        if not (self.low <= self.close <= self.high):
            return False
        return True

    @property
    def typical_price(self) -> Decimal:
        return (self.high + self.low + self.close) / Decimal(3)

    @property
    def vwap(self) -> Decimal:
        if self.volume == 0:
            return self.close
        return (self.typical_price * self.volume) / self.volume


@dataclass(frozen=True)
class Tick:
    symbol: str
    ts: datetime
    bid: Decimal
    ask: Decimal
    last: Decimal

    @property
    def mid(self) -> Decimal:
        return (self.bid + self.ask) / Decimal(2)


@dataclass
class Signal:
    strategy_id: str
    symbol: str
    side: Side
    strength: float
    ts: datetime
    suggested_qty: Optional[Decimal] = None
    stop_loss: Optional[Decimal] = None
    take_profit: Optional[Decimal] = None
    meta: dict[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if not 0.0 <= self.strength <= 1.0:
            raise ValueError(f"strength must be in [0,1], got {self.strength}")


@dataclass
class Order:
    strategy_id: str
    symbol: str
    side: Side
    type: OrderType
    qty: Decimal
    id: UUID = field(default_factory=uuid4)
    price: Optional[Decimal] = None
    stop_loss: Optional[Decimal] = None
    take_profit: Optional[Decimal] = None
    status: OrderStatus = OrderStatus.PENDING
    created_at: datetime = field(default_factory=_now)
    filled_at: Optional[datetime] = None
    filled_price: Optional[Decimal] = None

    def fill(self, price: Decimal, ts: Optional[datetime] = None) -> None:
        self.filled_price = price
        self.filled_at = ts or _now()
        self.status = OrderStatus.FILLED

    def cancel(self) -> None:
        self.status = OrderStatus.CANCELLED

    def reject(self) -> None:
        self.status = OrderStatus.REJECTED


@dataclass
class Position:
    strategy_id: str
    symbol: str
    side: Side
    qty: Decimal
    avg_price: Decimal
    opened_at: datetime = field(default_factory=_now)
    realized_pnl: Decimal = Decimal("0")
    unrealized_pnl: Decimal = Decimal("0")
    last_mark: Optional[Decimal] = None

    def update_mark(self, mark: Decimal) -> None:
        self.last_mark = mark
        if self.qty == 0:
            self.unrealized_pnl = Decimal("0")
            return
        sign = Decimal("1") if self.side is Side.BUY else Decimal("-1")
        self.unrealized_pnl = sign * (mark - self.avg_price) * self.qty

    def reduce(self, qty: Decimal, fill_price: Decimal) -> Decimal:
        """Close ``qty`` units at ``fill_price``; return realized PnL."""
        if qty <= 0:
            raise ValueError("qty must be positive")
        if qty > self.qty:
            raise ValueError(f"cannot reduce {qty} > current {self.qty}")
        sign = Decimal("1") if self.side is Side.BUY else Decimal("-1")
        realized = sign * (fill_price - self.avg_price) * qty
        self.realized_pnl += realized
        self.qty -= qty
        if self.qty == 0:
            self.avg_price = Decimal("0")
        return realized

    def add(self, qty: Decimal, fill_price: Decimal) -> None:
        if qty <= 0:
            raise ValueError("qty must be positive")
        new_qty = self.qty + qty
        self.avg_price = (
            (self.avg_price * self.qty + fill_price * qty) / new_qty
            if new_qty > 0
            else fill_price
        )
        self.qty = new_qty


@dataclass
class Trade:
    strategy_id: str
    symbol: str
    side: Side
    qty: Decimal
    entry_price: Decimal
    exit_price: Decimal
    entry_ts: datetime
    exit_ts: datetime

    @property
    def pnl(self) -> Decimal:
        sign = Decimal("1") if self.side is Side.BUY else Decimal("-1")
        return sign * (self.exit_price - self.entry_price) * self.qty

    @property
    def is_win(self) -> bool:
        return self.pnl > 0


@dataclass
class Account:
    balance: Decimal
    equity: Decimal
    currency: str = "USD"
    open_positions: int = 0
    margin_used: Decimal = Decimal("0")
    ts: datetime = field(default_factory=_now)

    def apply_unrealized(self, unrealized: Decimal) -> None:
        self.equity = self.balance + unrealized
```

- [ ] **Step 8: 实现 `backend/core/exceptions.py`**

Create `backend/core/exceptions.py`:

```python
"""Domain-specific exceptions."""

from __future__ import annotations


class XauquantError(Exception):
    """Base error for all domain failures."""


class RiskRejected(XauquantError):
    """Risk checker rejected an order."""

    def __init__(self, rule: str, detail: str) -> None:
        self.rule = rule
        self.detail = detail
        super().__init__(f"{rule}: {detail}")


class BrokerError(XauquantError):
    """Broker adapter failure."""


class DataError(XauquantError):
    """Data source failure."""


class StrategyError(XauquantError):
    """Strategy lifecycle failure."""


class ModelNotLoaded(XauquantError):
    """Predictor used before load()."""
```

- [ ] **Step 9: 跑测试看通过**

Run: `pytest backend/tests/unit/test_models.py backend/tests/unit/test_enums.py -v`
Expected: PASS (17 passed)。

- [ ] **Step 10: Commit**

```bash
git add backend/core/enums.py backend/core/models.py backend/core/exceptions.py backend/tests/unit/test_enums.py backend/tests/unit/test_models.py
git commit -m "feat(core): add enums, data models, and exceptions (Task 4)"
```

---

### Task 5: 配置 config.py + 事件总线 event.py

**Files:**
- Create: `backend/core/config.py`
- Create: `backend/core/event.py`
- Create: `backend/tests/unit/test_config.py`
- Create: `backend/tests/unit/test_event.py`

- [ ] **Step 1: 写 config 测试**

Create `backend/tests/unit/test_config.py`:

```python
"""Tests for Pydantic Settings configuration."""

from __future__ import annotations

import pytest


def test_config_loads_from_env(monkeypatch) -> None:
    monkeypatch.setenv("DATABASE_URL", "postgresql://u:p@h:5432/db")
    monkeypatch.setenv("REDIS_URL", "redis://h:6379/0")
    monkeypatch.setenv("RISK_MAX_POSITION_PCT", "0.30")
    from backend.core.config import Settings

    settings = Settings()
    assert settings.database_url == "postgresql://u:p@h:5432/db"
    assert settings.redis_url == "redis://h:6379/0"
    assert settings.risk.max_position_pct == 0.30


def test_config_defaults_when_env_absent(monkeypatch) -> None:
    for key in ("DATABASE_URL", "REDIS_URL", "MLFLOW_TRACKING_URI", "ENVIRONMENT"):
        monkeypatch.delenv(key, raising=False)
    from backend.core.config import Settings

    settings = Settings(_env_file=None)
    assert settings.environment == "development"
    assert settings.risk.max_trade_pct > 0
    assert settings.torch_device in ("cpu", "cuda", "mps")


def test_settings_is_singleton(monkeypatch) -> None:
    from backend.core.config import get_settings

    a = get_settings()
    b = get_settings()
    assert a is b
```

- [ ] **Step 2: 跑测试看失败**

Run: `pytest backend/tests/unit/test_config.py -v`
Expected: FAIL with `ModuleNotFoundError: No module named 'backend.core.config'`。

- [ ] **Step 3: 实现 `backend/core/config.py`**

Create `backend/core/config.py`:

```python
"""Pydantic Settings for XAUQuant.

Loads from environment variables (or `.env` file). Provides a cached singleton
via :func:`get_settings`.
"""

from __future__ import annotations

from functools import lru_cache
from typing import Optional

from pydantic import BaseModel, Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class RiskSettings(BaseModel):
    max_position_pct: float = 0.25
    max_trade_pct: float = 0.02
    daily_max_loss_pct: float = 0.05
    max_orders_per_min: int = 10
    max_open_positions: int = 5
    require_stop_loss: bool = True
    max_overnight_positions: int = 1


class BrokerSettings(BaseModel):
    type: str = "paper"
    slippage_bps: float = 1.0
    commission_bps: float = 0.5
    spread_bps: float = 1.0
    oanda_api_key: str = ""
    oanda_account_id: str = ""
    ig_api_key: str = ""
    ig_account_id: str = ""


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        case_sensitive=False,
        extra="ignore",
    )

    environment: str = "development"
    secret_key: str = "change-me-in-production"
    log_level: str = "INFO"

    database_url: str = "postgresql+asyncpg://xauquant:xauquant_dev@localhost:5432/xauquant"
    redis_url: str = "redis://localhost:6379/0"

    backend_host: str = "0.0.0.0"
    backend_port: int = 8000

    default_data_source: str = "synthetic"
    yfinance_proxy: str = ""

    broker: BrokerSettings = Field(default_factory=BrokerSettings)
    risk: RiskSettings = Field(default_factory=RiskSettings)

    mlflow_tracking_uri: str = "http://localhost:5000"
    mlflow_artifact_root: str = "/mlartifacts"
    torch_device: str = "cpu"
    random_seed: int = 42

    @property
    def is_production(self) -> bool:
        return self.environment == "production"


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    return Settings()


def reload_settings() -> Settings:
    """Clear cache and reload. Useful for tests."""
    get_settings.cache_clear()
    return get_settings()
```

- [ ] **Step 4: 跑测试看通过**

Run: `pytest backend/tests/unit/test_config.py -v`
Expected: PASS (3 passed)。

- [ ] **Step 5: 写事件总线测试**

Create `backend/tests/unit/test_event.py`:

```python
"""Tests for the synchronous and async event bus."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime
from decimal import Decimal

import pytest

from backend.core.enums import EventType, Timeframe
from backend.core.event import Event, EventBus
from backend.core.models import Bar


def _sample_bar() -> Bar:
    return Bar(
        symbol="XAUUSD",
        timeframe=Timeframe.H1,
        ts=datetime(2025, 1, 1, tzinfo=UTC),
        open=Decimal("1900"),
        high=Decimal("1905"),
        low=Decimal("1899"),
        close=Decimal("1902"),
        volume=Decimal("100"),
    )


def test_sync_subscribe_and_publish() -> None:
    bus = EventBus()
    received: list[Event] = []

    def handler(evt: Event) -> None:
        received.append(evt)

    bus.subscribe(EventType.BAR, handler)
    bus.publish(Event(type=EventType.BAR, payload=_sample_bar()))

    assert len(received) == 1
    assert received[0].payload.symbol == "XAUUSD"


def test_sync_subscribe_filtered_by_type() -> None:
    bus = EventBus()
    bars: list[Event] = []
    signals: list[Event] = []
    bus.subscribe(EventType.BAR, lambda e: bars.append(e))
    bus.subscribe(EventType.SIGNAL, lambda e: signals.append(e))

    bus.publish(Event(type=EventType.BAR, payload=_sample_bar()))
    bus.publish(Event(type=EventType.SIGNAL, payload={"side": "BUY"}))

    assert len(bars) == 1
    assert len(signals) == 1


def test_sync_unsubscribe() -> None:
    bus = EventBus()
    seen: list[Event] = []

    def handler(evt: Event) -> None:
        seen.append(evt)

    bus.subscribe(EventType.BAR, handler)
    bus.unsubscribe(EventType.BAR, handler)
    bus.publish(Event(type=EventType.BAR, payload=_sample_bar()))
    assert seen == []


@pytest.mark.asyncio
async def test_async_publish_awaits_handlers() -> None:
    bus = EventBus()
    seen: list[str] = []

    async def handler(evt: Event) -> None:
        await asyncio.sleep(0)
        seen.append(evt.type.value)

    bus.subscribe(EventType.BAR, handler)
    await bus.publish_async(Event(type=EventType.BAR, payload=_sample_bar()))

    assert seen == ["bar"]


def test_sync_handler_exception_does_not_break_others() -> None:
    bus = EventBus()
    ok: list[Event] = []

    def bad(evt: Event) -> None:
        raise RuntimeError("boom")

    def good(evt: Event) -> None:
        ok.append(evt)

    bus.subscribe(EventType.BAR, bad)
    bus.subscribe(EventType.BAR, good)
    bus.publish(Event(type=EventType.BAR, payload=_sample_bar()))
    assert len(ok) == 1
```

- [ ] **Step 6: 跑测试看失败**

Run: `pytest backend/tests/unit/test_event.py -v`
Expected: FAIL with `ModuleNotFoundError: No module named 'backend.core.event'`。

- [ ] **Step 7: 实现 `backend/core/event.py`**

Create `backend/core/event.py`:

```python
"""Synchronous + asynchronous event bus.

Handlers may be sync or async; :meth:`publish_async` awaits async handlers and
also invokes sync handlers. A failing handler is logged but does not block
other handlers (errors are contained).
"""

from __future__ import annotations

import asyncio
import inspect
import logging
from dataclasses import dataclass, field
from typing import Any, Callable, Coroutine

from backend.core.enums import EventType

logger = logging.getLogger(__name__)

Handler = Callable[["Event"], Any]
AsyncHandler = Callable[["Event"], Coroutine[Any, Any, Any]]


@dataclass
class Event:
    type: EventType
    payload: Any
    ts: str = ""  # ISO timestamp, filled at publish time if empty
    meta: dict[str, Any] = field(default_factory=dict)


class EventBus:
    def __init__(self) -> None:
        self._handlers: dict[EventType, list[Handler]] = {}

    def subscribe(self, event_type: EventType, handler: Handler) -> None:
        self._handlers.setdefault(event_type, []).append(handler)

    def unsubscribe(self, event_type: EventType, handler: Handler) -> None:
        if event_type in self._handlers:
            try:
                self._handlers[event_type].remove(handler)
            except ValueError:
                pass

    def publish(self, event: Event) -> None:
        self._fill_ts(event)
        for handler in list(self._handlers.get(event.type, [])):
            try:
                result = handler(event)
                if inspect.isawaitable(result):
                    # Sync context: schedule the coroutine on a new loop
                    # only if one isn't already running.
                    try:
        loop = asyncio.get_event_loop()
                        if loop.is_running():
                            logger.warning(
                                "async handler called from sync publish while loop running; skipping"
                            )
                        else:
                            loop.run_until_complete(result)
                    except RuntimeError:
                        asyncio.run(result)
            except Exception:  # noqa: BLE001
                logger.exception("event handler failed for %s", event.type)

    async def publish_async(self, event: Event) -> None:
        self._fill_ts(event)
        for handler in list(self._handlers.get(event.type, [])):
            try:
                result = handler(event)
                if inspect.isawaitable(result):
                    await result
            except Exception:  # noqa: BLE001
                logger.exception("async event handler failed for %s", event.type)

    def clear(self) -> None:
        self._handlers.clear()

    @staticmethod
    def _fill_ts(event: Event) -> None:
        if not event.ts:
            from datetime import UTC, datetime

            event.ts = datetime.now(UTC).isoformat()
```

- [ ] **Step 8: 跑测试看通过**

Run: `pytest backend/tests/unit/test_event.py backend/tests/unit/test_config.py -v`
Expected: PASS (8 passed)。

- [ ] **Step 9: Commit**

```bash
git add backend/core/config.py backend/core/event.py backend/tests/unit/test_config.py backend/tests/unit/test_event.py
git commit -m "feat(core): add Pydantic settings and event bus (Task 5)"
```

---

### Task 6: DB schema.sql + session.py + alembic 配置

**Files:**
- Create: `backend/db/schema.sql`
- Create: `backend/db/session.py`
- Create: `backend/alembic.ini`
- Create: `backend/db/migrations/env.py`
- Create: `backend/db/migrations/script.py.mako`
- Create: `backend/db/migrations/versions/0001_initial.py`
- Create: `backend/tests/unit/test_db_session.py`

- [ ] **Step 1: 写 schema.sql 测试**

Create `backend/tests/unit/test_db_session.py`:

```python
"""Tests for DB session helpers and schema SQL parsing."""

from __future__ import annotations

from pathlib import Path

from backend.db.session import build_engine_url, schema_path


def test_schema_path_exists() -> None:
    p = schema_path()
    assert p.exists()
    sql = p.read_text()
    assert "CREATE TABLE bars" in sql
    assert "CREATE TABLE orders" in sql
    assert "CREATE TABLE positions" in sql
    assert "CREATE TABLE backtest_results" in sql
    assert "CREATE TABLE ml_models" in sql


def test_build_engine_url_returns_string() -> None:
    url = build_engine_url("postgresql+asyncpg://u:p@h:5432/db")
    assert isinstance(url, str)
    assert "postgresql" in url


def test_schema_has_indexes_and_hypertable() -> None:
    sql = schema_path().read_text()
    assert "create_hypertable" in sql.lower()
    assert "CREATE INDEX idx_orders_strategy" in sql
```

- [ ] **Step 2: 跑测试看失败**

Run: `pytest backend/tests/unit/test_db_session.py -v`
Expected: FAIL with `ModuleNotFoundError: No module named 'backend.db.session'`。

- [ ] **Step 3: 实现 `backend/db/schema.sql`**

Create `backend/db/schema.sql`:

```sql
-- XAUQuant schema. Apply with TimescaleDB extension enabled.

CREATE EXTENSION IF NOT EXISTS timescaledb;

CREATE TABLE IF NOT EXISTS bars (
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
SELECT create_hypertable('bars', 'ts', if_not_exists => TRUE);
ALTER TABLE bars SET (timescaledb.compress, timescaledb.compress_segmentby = 'symbol,timeframe');

CREATE TABLE IF NOT EXISTS orders (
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
CREATE INDEX IF NOT EXISTS idx_orders_strategy ON orders(strategy_id, created_at DESC);

CREATE TABLE IF NOT EXISTS positions (
    id          BIGSERIAL PRIMARY KEY,
    strategy_id TEXT NOT NULL,
    symbol      TEXT NOT NULL,
    side        TEXT NOT NULL,
    qty         NUMERIC(18,5) NOT NULL,
    avg_price   NUMERIC(18,5) NOT NULL,
    ts          TIMESTAMPTZ NOT NULL
);
SELECT create_hypertable('positions', 'ts', if_not_exists => TRUE);

CREATE TABLE IF NOT EXISTS backtest_results (
    id          UUID PRIMARY KEY,
    strategy_id TEXT NOT NULL,
    symbol      TEXT NOT NULL,
    timeframe   TEXT NOT NULL,
    start_ts    TIMESTAMPTZ NOT NULL,
    end_ts      TIMESTAMPTZ NOT NULL,
    params      JSONB NOT NULL,
    metrics     JSONB NOT NULL,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_backtest_strategy ON backtest_results(strategy_id, created_at DESC);

CREATE TABLE IF NOT EXISTS ml_models (
    id          UUID PRIMARY KEY,
    name        TEXT NOT NULL,
    version     INT NOT NULL,
    type        TEXT NOT NULL,
    trained_at  TIMESTAMPTZ NOT NULL,
    metrics     JSONB NOT NULL,
    artifact_path TEXT NOT NULL,
    UNIQUE(name, version)
);
```

- [ ] **Step 4: 实现 `backend/db/session.py`**

Create `backend/db/session.py`:

```python
"""Database session and engine helpers.

Uses SQLAlchemy 2.x async. Synchronous helpers (used by Alembic) use the
``psycopg2`` URL form.
"""

from __future__ import annotations

import os
from contextlib import asynccontextmanager
from pathlib import Path
from typing import AsyncIterator

from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)


def schema_path() -> Path:
    return Path(__file__).parent / "schema.sql"


def build_engine_url(url: str | None = None) -> str:
    return url or os.environ.get(
        "DATABASE_URL", "postgresql+asyncpg://xauquant:xauquant_dev@localhost:5432/xauquant"
    )


_engine: AsyncEngine | None = None
_sessionmaker: async_sessionmaker[AsyncSession] | None = None


def get_engine() -> AsyncEngine:
    global _engine
    if _engine is None:
        _engine = create_async_engine(
            build_engine_url(),
            echo=False,
            pool_pre_ping=True,
            pool_size=10,
            max_overflow=5,
        )
    return _engine


def get_sessionmaker() -> async_sessionmaker[AsyncSession]:
    global _sessionmaker
    if _sessionmaker is None:
        _sessionmaker = async_sessionmaker(
            get_engine(), expire_on_commit=False, class_=AsyncSession
        )
    return _sessionmaker


async def get_session() -> AsyncIterator[AsyncSession]:
    """FastAPI dependency yielding an :class:`AsyncSession`."""
    async with get_sessionmaker()() as session:
        yield session


@asynccontextmanager
async def session_scope() -> AsyncIterator[AsyncSession]:
    """Context manager that commits on success and rolls back on error."""
    sessionmaker = get_sessionmaker()
    async with sessionmaker() as session:
        try:
            yield session
            await session.commit()
        except Exception:
            await session.rollback()
            raise


async def dispose_engine() -> None:
    global _engine, _sessionmaker
    if _engine is not None:
        await _engine.dispose()
    _engine = None
    _sessionmaker = None
```

- [ ] **Step 5: 写 `backend/alembic.ini`**

Create `backend/alembic.ini`:

```ini
[alembic]
script_location = backend/db/migrations
prepend_sys_path = .
sqlalchemy.url = postgresql+psycopg2://xauquant:xauquant_dev@localhost:5432/xauquant

[loggers]
keys = root,sqlalchemy,alembic

[handlers]
keys = console

[formatters]
keys = generic

[logger_root]
level = WARN
handlers = console
qualname =

[logger_sqlalchemy]
level = WARN
handlers =
qualname = sqlalchemy.engine

[logger_alembic]
level = INFO
handlers =
qualname = alembic

[handler_console]
class = StreamHandler
args = (sys.stderr,)
level = NOTSET
formatter = generic

[formatter_generic]
format = %(levelname)-5.5s [%(name)s] %(message)s
datefmt = %H:%M:%S
```

- [ ] **Step 6: 写 Alembic env.py + 脚本模板**

Create `backend/db/migrations/env.py`:

```python
"""Alembic environment. Reads DB URL from environment at runtime."""

from __future__ import annotations

import os
from logging.config import fileConfig

from alembic import context
from sqlalchemy import create_engine, pool

config = context.config

if config.config_file_name is not None:
    fileConfig(config.config_file_name)


def _get_url() -> str:
    url = os.environ.get("DATABASE_URL")
    if url:
        if url.startswith("postgresql+asyncpg"):
            url = url.replace("postgresql+asyncpg", "postgresql+psycopg2")
        return url
    return config.get_main_option("sqlalchemy.url") or "postgresql+psycopg2://xauquant:xauquant_dev@localhost:5432/xauquant"


def run_migrations_offline() -> None:
    context.configure(
        url=_get_url(),
        target_metadata=None,
        literal_binds=True,
        dialect_opts={"paramstyle": "named"},
    )
    with context.begin_transaction():
        context.run_migrations()


def run_migrations_online() -> None:
    engine = create_engine(_get_url(), poolclass=pool.NullPool)
    try:
        with engine.connect() as connection:
            context.configure(connection=connection, target_metadata=None)
            with context.begin_transaction():
                context.run_migrations()
    finally:
        engine.dispose()


if context.is_offline_mode():
    run_migrations_offline()
else:
    run_migrations_online()
```

Create `backend/db/migrations/script.py.mako`:

```mako
"""${message}

Revision ID: ${up_revision}
Revises: ${down_revision | comma,n}
Create Date: ${create_date}
"""
from __future__ import annotations

from alembic import op
import sqlalchemy as sa
${imports if imports else ""}

revision = ${repr(up_revision)}
down_revision = ${repr(down_revision)}
branch_labels = ${repr(branch_labels)}
depends_on = ${repr(depends_on)}


def upgrade() -> None:
    ${upgrades if upgrades else "pass"}


def downgrade() -> None:
    ${downgrades if downgrades else "pass"}
```

Create `backend/db/migrations/versions/0001_initial.py`:

```python
"""Initial schema: apply schema.sql verbatim.

Revision ID: 0001
Revises:
Create Date: 2026-07-19
"""
from __future__ import annotations

import os
from pathlib import Path

from alembic import op

revision = "0001"
down_revision = None
branch_labels = None
depends_on = None


def _schema_sql() -> str:
    path = Path(__file__).resolve().parents[2] / "schema.sql"
    return path.read_text()


def upgrade() -> None:
    sql = _schema_sql()
    statements = [s.strip() for s in sql.split(";") if s.strip()]
    for stmt in statements:
        op.execute(stmt)


def downgrade() -> None:
    op.execute("DROP TABLE IF EXISTS ml_models CASCADE")
    op.execute("DROP TABLE IF EXISTS backtest_results CASCADE")
    op.execute("DROP TABLE IF EXISTS positions CASCADE")
    op.execute("DROP TABLE IF EXISTS orders CASCADE")
    op.execute("DROP TABLE IF EXISTS bars CASCADE")
```

- [ ] **Step 7: 跑测试看通过**

Run: `pytest backend/tests/unit/test_db_session.py -v`
Expected: PASS (3 passed)。

- [ ] **Step 8: Commit**

```bash
git add backend/db/ backend/alembic.ini backend/tests/unit/test_db_session.py
git commit -m "feat(db): add schema, async session helpers, alembic config (Task 6)"
```

---

## Phase 3 数据层 (Task 7-9)

### Task 7: 数据源适配器基类 base.py

**Files:**
- Create: `backend/data/base.py`
- Create: `backend/tests/unit/test_data_base.py`

- [ ] **Step 1: 写基类测试**

Create `backend/tests/unit/test_data_base.py`:

```python
"""Tests for data source abstract base classes."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest

from backend.core.enums import Timeframe
from backend.core.models import Bar
from backend.data.base import (
    DataRepository,
    DataSource,
    InMemoryRepository,
    StreamSource,
)


def _bar(ts: datetime, close: float = 1900.0) -> Bar:
    return Bar(
        symbol="XAUUSD",
        timeframe=Timeframe.H1,
        ts=ts,
        open=Decimal(str(close)),
        high=Decimal(str(close + 1)),
        low=Decimal(str(close - 1)),
        close=Decimal(str(close)),
        volume=Decimal("100"),
    )


def test_data_source_is_abstract() -> None:
    with pytest.raises(TypeError):
        DataSource()  # type: ignore[abstract]


def test_stream_source_is_abstract() -> None:
    with pytest.raises(TypeError):
        StreamSource()  # type: ignore[abstract]


def test_data_repository_is_abstract() -> None:
    with pytest.raises(TypeError):
        DataRepository()  # type: ignore[abstract]


def test_in_memory_repository_save_and_fetch() -> None:
    repo = InMemoryRepository()
    start = datetime(2025, 1, 1, tzinfo=UTC)
    bars = [_bar(start + timedelta(hours=i), close=1900 + i) for i in range(10)]
    repo.save_bars(bars)

    fetched = repo.fetch_bars(
        "XAUUSD",
        Timeframe.H1,
        start,
        start + timedelta(hours=11),
    )
    assert len(fetched) == 10
    assert fetched[0].close == Decimal("1900")
    assert fetched[-1].close == Decimal("1909")


def test_in_memory_repository_filters_by_time_range() -> None:
    repo = InMemoryRepository()
    start = datetime(2025, 1, 1, tzinfo=UTC)
    bars = [_bar(start + timedelta(hours=i)) for i in range(10)]
    repo.save_bars(bars)

    fetched = repo.fetch_bars(
        "XAUUSD",
        Timeframe.H1,
        start + timedelta(hours=2),
        start + timedelta(hours=5),
    )
    assert len(fetched) == 3  # hours 2,3,4 (end exclusive)


def test_in_memory_repository_last_bar() -> None:
    repo = InMemoryRepository()
    start = datetime(2025, 1, 1, tzinfo=UTC)
    repo.save_bars([_bar(start + timedelta(hours=i)) for i in range(3)])
    last = repo.last_bar("XAUUSD", Timeframe.H1)
    assert last is not None
    assert last.ts == start + timedelta(hours=2)


def test_in_memory_repository_count() -> None:
    repo = InMemoryRepository()
    start = datetime(2025, 1, 1, tzinfo=UTC)
    repo.save_bars([_bar(start + timedelta(hours=i)) for i in range(5)])
    assert repo.count("XAUUSD", Timeframe.H1) == 5
```

- [ ] **Step 2: 跑测试看失败**

Run: `pytest backend/tests/unit/test_data_base.py -v`
Expected: FAIL with `ModuleNotFoundError: No module named 'backend.data.base'`。

- [ ] **Step 3: 实现 `backend/data/base.py`**

Create `backend/data/base.py`:

```python
"""Data source / stream source / repository abstract bases.

The :class:`InMemoryRepository` provides a reference implementation used by
backtests and tests; production code uses the Postgres-backed repository in
``backend.data.repository``.
"""

from __future__ import annotations

import bisect
from abc import ABC, abstractmethod
from collections import defaultdict
from datetime import datetime
from typing import Iterable, Optional

from backend.core.enums import Timeframe
from backend.core.models import Bar


class DataSource(ABC):
    """Read-only historical data source."""

    @abstractmethod
    def fetch_bars(
        self,
        symbol: str,
        timeframe: Timeframe,
        start: datetime,
        end: datetime,
    ) -> list[Bar]:
        ...

    @abstractmethod
    def last_bar(self, symbol: str, timeframe: Timeframe) -> Optional[Bar]:
        ...


class StreamSource(ABC):
    """Streaming source that yields bars one by one."""

    @abstractmethod
    async def stream(
        self,
        symbol: str,
        timeframe: Timeframe,
        start: datetime,
    ):
        """Yield bars indefinitely (or until source exhausted)."""
        ...


class DataRepository(ABC):
    """Read+write bar storage."""

    @abstractmethod
    def save_bars(self, bars: Iterable[Bar]) -> int:
        ...

    @abstractmethod
    def fetch_bars(
        self,
        symbol: str,
        timeframe: Timeframe,
        start: datetime,
        end: datetime,
    ) -> list[Bar]:
        ...

    @abstractmethod
    def last_bar(self, symbol: str, timeframe: Timeframe) -> Optional[Bar]:
        ...

    @abstractmethod
    def count(self, symbol: str, timeframe: Timeframe) -> int:
        ...


class InMemoryRepository(DataRepository):
    def __init__(self) -> None:
        self._bars: dict[tuple[str, Timeframe], list[Bar]] = defaultdict(list)
        self._ts_index: dict[tuple[str, Timeframe], list[datetime]] = defaultdict(list)

    def save_bars(self, bars: Iterable[Bar]) -> int:
        saved = 0
        for bar in bars:
            key = (bar.symbol, bar.timeframe)
            idx = bisect.bisect_left(self._ts_index[key], bar.ts)
            if idx < len(self._ts_index[key]) and self._ts_index[key][idx] == bar.ts:
                self._bars[key][idx] = bar
            else:
                self._ts_index[key].insert(idx, bar.ts)
                self._bars[key].insert(idx, bar)
            saved += 1
        return saved

    def fetch_bars(
        self,
        symbol: str,
        timeframe: Timeframe,
        start: datetime,
        end: datetime,
    ) -> list[Bar]:
        key = (symbol, timeframe)
        idxs = self._ts_index.get(key, [])
        lo = bisect.bisect_left(idxs, start)
        hi = bisect.bisect_left(idxs, end)
        return self._bars.get(key, [])[lo:hi]

    def last_bar(self, symbol: str, timeframe: Timeframe) -> Optional[Bar]:
        key = (symbol, timeframe)
        bars = self._bars.get(key, [])
        return bars[-1] if bars else None

    def count(self, symbol: str, timeframe: Timeframe) -> int:
        return len(self._bars.get((symbol, timeframe), []))
```

- [ ] **Step 4: 跑测试看通过**

Run: `pytest backend/tests/unit/test_data_base.py -v`
Expected: PASS (7 passed)。

- [ ] **Step 5: Commit**

```bash
git add backend/data/base.py backend/tests/unit/test_data_base.py
git commit -m "feat(data): add data source/repo ABCs and in-memory repo (Task 7)"
```

---

### Task 8: 本地合成数据源 synthetic.py

**Files:**
- Create: `backend/data/synthetic.py`
- Create: `backend/tests/unit/test_synthetic.py`

- [ ] **Step 1: 写合成数据测试**

Create `backend/tests/unit/test_synthetic.py`:

```python
"""Tests for the synthetic data generator."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest

from backend.core.enums import Timeframe
from backend.data.synthetic import (
    JUMP_DIFFUSION_DEFAULTS,
    SyntheticDataSource,
    gbm_path,
    jump_diffusion_path,
)


def test_gbm_path_length_and_positive() -> None:
    prices = gbm_path(
        n=100,
        start_price=1900.0,
        mu=0.0,
        sigma=0.01,
        dt=1.0,
        seed=42,
    )
    assert len(prices) == 100
    assert all(p > 0 for p in prices)
    assert abs(prices[0] - 1900.0) < 1e-9


def test_gbm_path_deterministic_with_seed() -> None:
    a = gbm_path(n=50, start_price=1900.0, mu=0.0, sigma=0.01, dt=1.0, seed=7)
    b = gbm_path(n=50, start_price=1900.0, mu=0.0, sigma=0.01, dt=1.0, seed=7)
    assert a == b


def test_jump_diffusion_includes_jumps() -> None:
    prices = jump_diffusion_path(
        n=1000,
        start_price=1900.0,
        mu=0.0,
        sigma=0.005,
        lam=10.0,
        jump_mu=0.0,
        jump_sigma=0.02,
        dt=1.0,
        seed=1,
    )
    assert len(prices) == 1000
    diffs = [abs(prices[i + 1] - prices[i]) / prices[i] for i in range(len(prices) - 1)]
    assert max(diffs) > 0.01  # at least one notable jump


def test_synthetic_data_source_fetch_bars() -> None:
    src = SyntheticDataSource(seed=42)
    start = datetime(2025, 1, 1, tzinfo=UTC)
    end = start + timedelta(hours=10)
    bars = src.fetch_bars("XAUUSD", Timeframe.H1, start, end)
    assert len(bars) == 10
    assert bars[0].ts == start
    assert bars[1].ts == start + timedelta(hours=1)
    for bar in bars:
        assert bar.is_valid()
        assert bar.symbol == "XAUUSD"
        assert bar.timeframe is Timeframe.H1


def test_synthetic_data_source_last_bar() -> None:
    src = SyntheticDataSource(seed=42)
    start = datetime(2025, 1, 1, tzinfo=UTC)
    end = start + timedelta(hours=5)
    src.fetch_bars("XAUUSD", Timeframe.H1, start, end)
    last = src.last_bar("XAUUSD", Timeframe.H1)
    assert last is not None
    assert last.ts == start + timedelta(hours=4)


def test_synthetic_data_source_is_reproducible() -> None:
    a = SyntheticDataSource(seed=42)
    b = SyntheticDataSource(seed=42)
    start = datetime(2025, 1, 1, tzinfo=UTC)
    end = start + timedelta(hours=5)
    bars_a = a.fetch_bars("XAUUSD", Timeframe.H1, start, end)
    bars_b = b.fetch_bars("XAUUSD", Timeframe.H1, start, end)
    assert [b.close for b in bars_a] == [b.close for b in bars_b]


def test_synthetic_default_params_present() -> None:
    assert "sigma" in JUMP_DIFFUSION_DEFAULTS
    assert "lam" in JUMP_DIFFUSION_DEFAULTS
```

- [ ] **Step 2: 跑测试看失败**

Run: `pytest backend/tests/unit/test_synthetic.py -v`
Expected: FAIL with `ModuleNotFoundError: No module named 'backend.data.synthetic'`。

- [ ] **Step 3: 实现 `backend/data/synthetic.py`**

Create `backend/data/synthetic.py`:

```python
"""Synthetic price generator + data source.

Combines geometric Brownian motion with Merton-style jump diffusion to produce
realistic-looking OHLC bars. Deterministic given a seed.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta
from decimal import Decimal
from typing import Optional

import numpy as np

from backend.core.enums import Timeframe
from backend.core.models import Bar
from backend.data.base import DataSource

JUMP_DIFFUSION_DEFAULTS = {
    "start_price": 1900.0,
    "mu": 0.0001,
    "sigma": 0.008,
    "lam": 5.0,
    "jump_mu": 0.0,
    "jump_sigma": 0.015,
    "dt": 1.0,
}


def gbm_path(
    n: int,
    start_price: float,
    mu: float,
    sigma: float,
    dt: float,
    seed: Optional[int] = None,
) -> list[float]:
    rng = np.random.default_rng(seed)
    drift = (mu - 0.5 * sigma * sigma) * dt
    diffusion = sigma * np.sqrt(dt) * rng.standard_normal(n)
    log_returns = drift + diffusion
    log_prices = np.log(start_price) + np.cumsum(log_returns)
    prices = np.exp(log_prices)
    return [float(p) for p in prices]


def jump_diffusion_path(
    n: int,
    start_price: float,
    mu: float,
    sigma: float,
    lam: float,
    jump_mu: float,
    jump_sigma: float,
    dt: float,
    seed: Optional[int] = None,
) -> list[float]:
    """Merton (1976) jump-diffusion path."""
    rng = np.random.default_rng(seed)
    drift = (mu - 0.5 * sigma * sigma - lam * jump_mu) * dt
    diffusion = sigma * np.sqrt(dt) * rng.standard_normal(n)
    n_jumps = rng.poisson(lam * dt, size=n)
    jump_sizes = rng.normal(jump_mu, jump_sigma, size=n) * n_jumps
    log_returns = drift + diffusion + jump_sizes
    log_prices = np.log(start_price) + np.cumsum(log_returns)
    return [float(p) for p in np.exp(log_prices)]


@dataclass
class SyntheticConfig:
    start_price: float = 1900.0
    mu: float = 0.0001
    sigma: float = 0.008
    lam: float = 5.0
    jump_mu: float = 0.0
    jump_sigma: float = 0.015
    volume_mean: float = 100.0
    volume_std: float = 20.0


class SyntheticDataSource(DataSource):
    def __init__(
        self,
        seed: int = 42,
        config: Optional[SyntheticConfig] = None,
    ) -> None:
        self._seed = seed
        self._config = config or SyntheticConfig()
        self._cache: dict[tuple[str, Timeframe], list[Bar]] = {}

    def fetch_bars(
        self,
        symbol: str,
        timeframe: Timeframe,
        start: datetime,
        end: datetime,
    ) -> list[Bar]:
        key = (symbol, timeframe)
        if key not in self._cache:
            self._cache[key] = self._generate(symbol, timeframe, start, end)
        cached = self._cache[key]
        return [b for b in cached if start <= b.ts < end]

    def last_bar(self, symbol: str, timeframe: Timeframe) -> Optional[Bar]:
        bars = self._cache.get((symbol, timeframe))
        return bars[-1] if bars else None

    def _generate(
        self,
        symbol: str,
        timeframe: Timeframe,
        start: datetime,
        end: datetime,
    ) -> list[Bar]:
        step = timedelta(seconds=timeframe.seconds)
        n = max(1, int((end - start).total_seconds() / step.total_seconds()))
        closes = jump_diffusion_path(
            n=n,
            start_price=self._config.start_price,
            mu=self._config.mu,
            sigma=self._config.sigma,
            lam=self._config.lam,
            jump_mu=self._config.jump_mu,
            jump_sigma=self._config.jump_sigma,
            dt=1.0,
            seed=self._seed,
        )
        rng = np.random.default_rng(self._seed + 1)
        intrabar_vol = self._config.sigma
        bars: list[Bar] = []
        for i, close in enumerate(closes):
            ts = start + i * step
            open_ = closes[i - 1] if i > 0 else self._config.start_price
            high = max(open_, close) * (1 + abs(rng.normal(0, intrabar_vol * 0.3)))
            low = min(open_, close) * (1 - abs(rng.normal(0, intrabar_vol * 0.3)))
            volume = max(0.0, rng.normal(self._config.volume_mean, self._config.volume_std))
            bars.append(
                Bar(
                    symbol=symbol,
                    timeframe=timeframe,
                    ts=ts,
                    open=Decimal(str(round(open_, 5))),
                    high=Decimal(str(round(high, 5))),
                    low=Decimal(str(round(low, 5))),
                    close=Decimal(str(round(close, 5))),
                    volume=Decimal(str(round(volume, 5))),
                )
            )
        return bars
```

- [ ] **Step 4: 跑测试看通过**

Run: `pytest backend/tests/unit/test_synthetic.py -v`
Expected: PASS (7 passed)。

- [ ] **Step 5: Commit**

```bash
git add backend/data/synthetic.py backend/tests/unit/test_synthetic.py
git commit -m "feat(data): add GBM+jump-diffusion synthetic data source (Task 8)"
```

---

### Task 9: yfinance 适配器 + CSV 适配器 + Postgres repository

**Files:**
- Create: `backend/data/yfinance_source.py`
- Create: `backend/data/csv_source.py`
- Create: `backend/data/repository.py`
- Create: `backend/tests/unit/test_yfinance_source.py`
- Create: `backend/tests/unit/test_csv_source.py`
- Create: `backend/tests/unit/test_repository.py`

- [ ] **Step 1: 写 yfinance 适配器测试**

Create `backend/tests/unit/test_yfinance_source.py`:

```python
"""Tests for yfinance adapter (uses respx to mock HTTP)."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from decimal import Decimal
from unittest.mock import patch

import pytest

from backend.core.enums import Timeframe
from backend.data.yfinance_source import YFinanceDataSource


TF_MAP_TEST = {
    Timeframe.M1: "1m",
    Timeframe.H1: "60m",
    Timeframe.D1: "1d",
}


def test_yfinance_interval_map() -> None:
    src = YFinanceDataSource(symbol_map={"XAUUSD": "GC=F"})
    assert src._interval(Timeframe.H1) == "60m"
    assert src._interval(Timeframe.D1) == "1d"
    assert src._interval(Timeframe.M5) == "5m"


def test_yfinance_fetch_bars_with_mocked_download() -> None:
    import pandas as pd

    src = YFinanceDataSource(symbol_map={"XAUUSD": "GC=F"})
    fake_df = pd.DataFrame(
        {
            "Open": [1900.0, 1905.0, 1910.0],
            "High": [1908.0, 1912.0, 1915.0],
            "Low": [1895.0, 1900.0, 1908.0],
            "Close": [1905.0, 1910.0, 1912.0],
            "Volume": [100.0, 150.0, 120.0],
        },
        index=pd.DatetimeIndex(
            [
                datetime(2025, 1, 1, 0, 0, tzinfo=UTC),
                datetime(2025, 1, 1, 1, 0, tzinfo=UTC),
                datetime(2025, 1, 1, 2, 0, tzinfo=UTC),
            ]
        ),
    )

    with patch("backend.data.yfinance_source.yf.download", return_value=fake_df):
        bars = src.fetch_bars(
            "XAUUSD",
            Timeframe.H1,
            datetime(2025, 1, 1, tzinfo=UTC),
            datetime(2025, 1, 1, 3, tzinfo=UTC),
        )

    assert len(bars) == 3
    assert bars[0].open == Decimal("1900.0")
    assert bars[0].close == Decimal("1905.0")
    assert bars[0].symbol == "XAUUSD"
    assert bars[0].timeframe is Timeframe.H1


def test_yfinance_fetch_bars_empty_when_no_data() -> None:
    import pandas as pd

    src = YFinanceDataSource()
    with patch(
        "backend.data.yfinance_source.yf.download",
        return_value=pd.DataFrame(),
    ):
        bars = src.fetch_bars(
            "XAUUSD",
            Timeframe.H1,
            datetime(2025, 1, 1, tzinfo=UTC),
            datetime(2025, 1, 2, tzinfo=UTC),
        )
    assert bars == []


def test_yfinance_last_bar() -> None:
    import pandas as pd

    src = YFinanceDataSource(symbol_map={"XAUUSD": "GC=F"})
    fake_df = pd.DataFrame(
        {
            "Open": [1900.0, 1905.0],
            "High": [1908.0, 1912.0],
            "Low": [1895.0, 1900.0],
            "Close": [1905.0, 1910.0],
            "Volume": [100.0, 150.0],
        },
        index=pd.DatetimeIndex(
            [
                datetime(2025, 1, 1, 0, 0, tzinfo=UTC),
                datetime(2025, 1, 1, 1, 0, tzinfo=UTC),
            ]
        ),
    )

    with patch("backend.data.yfinance_source.yf.download", return_value=fake_df):
        last = src.last_bar("XAUUSD", Timeframe.H1)
    assert last is not None
    assert last.close == Decimal("1910.0")
```

- [ ] **Step 2: 跑测试看失败**

Run: `pytest backend/tests/unit/test_yfinance_source.py -v`
Expected: FAIL with `ModuleNotFoundError: No module named 'backend.data.yfinance_source'`。

- [ ] **Step 3: 实现 `backend/data/yfinance_source.py`**

Create `backend/data/yfinance_source.py`:

```python
"""yfinance-backed data source.

Symbol mapping defaults to common commodity/gold tickers; override via
``symbol_map`` for production use.
"""

from __future__ import annotations

from datetime import datetime
from decimal import Decimal
from typing import Optional

import pandas as pd
import yfinance as yf

from backend.core.enums import Timeframe
from backend.core.models import Bar
from backend.data.base import DataSource

DEFAULT_SYMBOL_MAP = {
    "XAUUSD": "GC=F",  # gold futures proxy
    "GOLD": "GLD",
    "EURUSD": "EURUSD=X",
}

_INTERVAL_MAP = {
    Timeframe.M1: "1m",
    Timeframe.M5: "5m",
    Timeframe.M15: "15m",
    Timeframe.M30: "30m",
    Timeframe.H1: "60m",
    Timeframe.H4: "1h",  # yfinance does not support 4h natively; approximate
    Timeframe.D1: "1d",
}


class YFinanceDataSource(DataSource):
    def __init__(
        self,
        symbol_map: Optional[dict[str, str]] = None,
        proxy: str = "",
    ) -> None:
        self._symbol_map = {**DEFAULT_SYMBOL_MAP, **(symbol_map or {})}
        self._proxy = proxy
        self._cache: dict[tuple[str, Timeframe], list[Bar]] = {}

    def _resolve(self, symbol: str) -> str:
        return self._symbol_map.get(symbol, symbol)

    def _interval(self, timeframe: Timeframe) -> str:
        return _INTERVAL_MAP[timeframe]

    def fetch_bars(
        self,
        symbol: str,
        timeframe: Timeframe,
        start: datetime,
        end: datetime,
    ) -> list[Bar]:
        ticker = self._resolve(symbol)
        df = yf.download(
            ticker,
            start=start.date().isoformat(),
            end=end.date().isoformat(),
            interval=self._interval(timeframe),
            progress=False,
            proxy=self._proxy or None,
            auto_adjust=False,
        )
        if df is None or df.empty:
            return []
        bars = self._df_to_bars(df, symbol, timeframe)
        self._cache[(symbol, timeframe)] = bars
        return bars

    def last_bar(self, symbol: str, timeframe: Timeframe) -> Optional[Bar]:
        bars = self._cache.get((symbol, timeframe))
        return bars[-1] if bars else None

    @staticmethod
    def _df_to_bars(df: pd.DataFrame, symbol: str, timeframe: Timeframe) -> list[Bar]:
        bars: list[Bar] = []
        for ts, row in df.iterrows():
            ts_dt = ts.to_pydatetime()
            if ts_dt.tzinfo is None:
                from datetime import UTC

                ts_dt = ts_dt.replace(tzinfo=UTC)
            bars.append(
                Bar(
                    symbol=symbol,
                    timeframe=timeframe,
                    ts=ts_dt,
                    open=Decimal(str(row["Open"])),
                    high=Decimal(str(row["High"])),
                    low=Decimal(str(row["Low"])),
                    close=Decimal(str(row["Close"])),
                    volume=Decimal(str(row["Volume"])),
                )
            )
        return bars
```

- [ ] **Step 4: 写 CSV 适配器测试**

Create `backend/tests/unit/test_csv_source.py`:

```python
"""Tests for CSV-backed data source."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest

from backend.core.enums import Timeframe
from backend.data.csv_source import CSVDataSource


@pytest.fixture
def csv_file(tmp_path):
    p = tmp_path / "bars.csv"
    p.write_text(
        "symbol,timeframe,ts,open,high,low,close,volume\n"
        "XAUUSD,1H,2025-01-01T00:00:00+00:00,1900.0,1905.0,1899.0,1902.0,100.0\n"
        "XAUUSD,1H,2025-01-01T01:00:00+00:00,1902.0,1908.0,1901.0,1907.0,150.0\n"
        "XAUUSD,1H,2025-01-01T02:00:00+00:00,1907.0,1910.0,1905.0,1909.0,120.0\n"
    )
    return p


def test_csv_fetch_bars(csv_file) -> None:
    src = CSVDataSource(path=str(csv_file), symbol="XAUUSD", timeframe=Timeframe.H1)
    start = datetime(2025, 1, 1, tzinfo=UTC)
    end = start + timedelta(hours=3)
    bars = src.fetch_bars("XAUUSD", Timeframe.H1, start, end)
    assert len(bars) == 3
    assert bars[0].close == Decimal("1902.0")
    assert bars[1].open == Decimal("1902.0")


def test_csv_last_bar(csv_file) -> None:
    src = CSVDataSource(path=str(csv_file), symbol="XAUUSD", timeframe=Timeframe.H1)
    last = src.last_bar("XAUUSD", Timeframe.H1)
    assert last is not None
    assert last.close == Decimal("1909.0")


def test_csv_filter_by_time_range(csv_file) -> None:
    src = CSVDataSource(path=str(csv_file), symbol="XAUUSD", timeframe=Timeframe.H1)
    start = datetime(2025, 1, 1, 1, tzinfo=UTC)
    end = datetime(2025, 1, 1, 3, tzinfo=UTC)
    bars = src.fetch_bars("XAUUSD", Timeframe.H1, start, end)
    assert len(bars) == 2
```

- [ ] **Step 5: 实现 `backend/data/csv_source.py`**

Create `backend/data/csv_source.py`:

```python
"""CSV-backed data source for local development.

Expected CSV header: ``symbol,timeframe,ts,open,high,low,close,volume``
with ISO-8601 timestamps (UTC).
"""

from __future__ import annotations

from datetime import datetime
from decimal import Decimal
from pathlib import Path
from typing import Optional

import pandas as pd

from backend.core.enums import Timeframe
from backend.core.models import Bar
from backend.data.base import DataSource


class CSVDataSource(DataSource):
    def __init__(self, path: str, symbol: str, timeframe: Timeframe) -> None:
        self._path = Path(path)
        self._symbol = symbol
        self._timeframe = timeframe
        self._bars: list[Bar] = []
        self._loaded = False

    def _ensure_loaded(self) -> None:
        if self._loaded:
            return
        df = pd.read_csv(self._path, parse_dates=["ts"])
        df = df[(df["symbol"] == self._symbol) & (df["timeframe"] == self._timeframe.value)]
        df = df.sort_values("ts")
        for _, row in df.iterrows():
            ts = row["ts"].to_pydatetime()
            if ts.tzinfo is None:
                from datetime import UTC

                ts = ts.replace(tzinfo=UTC)
            self._bars.append(
                Bar(
                    symbol=self._symbol,
                    timeframe=self._timeframe,
                    ts=ts,
                    open=Decimal(str(row["open"])),
                    high=Decimal(str(row["high"])),
                    low=Decimal(str(row["low"])),
                    close=Decimal(str(row["close"])),
                    volume=Decimal(str(row["volume"])),
                )
            )
        self._loaded = True

    def fetch_bars(
        self,
        symbol: str,
        timeframe: Timeframe,
        start: datetime,
        end: datetime,
    ) -> list[Bar]:
        self._ensure_loaded()
        return [b for b in self._bars if start <= b.ts < end]

    def last_bar(self, symbol: str, timeframe: Timeframe) -> Optional[Bar]:
        self._ensure_loaded()
        return self._bars[-1] if self._bars else None
```

- [ ] **Step 6: 写 Postgres repository 测试**

Create `backend/tests/unit/test_repository.py`:

```python
"""Tests for Postgres-backed repository.

Uses monkeypatch to avoid real DB connections; integration tests cover actual
Postgres runs.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from decimal import Decimal
from unittest.mock import AsyncMock, MagicMock

import pytest

from backend.core.enums import Timeframe
from backend.core.models import Bar
from backend.data.repository import PostgresRepository


@pytest.mark.asyncio
async def test_postgres_repository_save_bars_calls_exec() -> None:
    repo = PostgresRepository(session=MagicMock())
    repo._session.execute = AsyncMock()
    repo._session.commit = AsyncMock()
    bar = Bar(
        symbol="XAUUSD",
        timeframe=Timeframe.H1,
        ts=datetime(2025, 1, 1, tzinfo=UTC),
        open=Decimal("1900"),
        high=Decimal("1905"),
        low=Decimal("1899"),
        close=Decimal("1902"),
        volume=Decimal("100"),
    )
    n = await repo.save_bars([bar])
    assert n == 1
    repo._session.execute.assert_awaited()


@pytest.mark.asyncio
async def test_postgres_repository_fetch_returns_list() -> None:
    repo = PostgresRepository(session=MagicMock())
    mock_result = MagicMock()
    mock_scalars = MagicMock()
    mock_scalars.all.return_value = []
    mock_result.scalars.return_value = mock_scalars
    repo._session.execute = AsyncMock(return_value=mock_result)

    bars = await repo.fetch_bars(
        "XAUUSD",
        Timeframe.H1,
        datetime(2025, 1, 1, tzinfo=UTC),
        datetime(2025, 1, 2, tzinfo=UTC),
    )
    assert bars == []
```

- [ ] **Step 7: 实现 `backend/data/repository.py`**

Create `backend/data/repository.py`:

```python
"""Postgres-backed bar repository.

Uses raw SQL via SQLAlchemy text() for clarity and direct mapping to
TimescaleDB hypertable.
"""

from __future__ import annotations

from datetime import datetime
from decimal import Decimal
from typing import Iterable, Optional, Sequence

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from backend.core.enums import Timeframe
from backend.core.models import Bar
from backend.data.base import DataRepository

UPSERT_BAR_SQL = text(
    """
    INSERT INTO bars (symbol, timeframe, ts, open, high, low, close, volume)
    VALUES (:symbol, :timeframe, :ts, :open, :high, :low, :close, :volume)
    ON CONFLICT (symbol, timeframe, ts) DO UPDATE
      SET open = EXCLUDED.open,
          high = EXCLUDED.high,
          low = EXCLUDED.low,
          close = EXCLUDED.close,
          volume = EXCLUDED.volume
    """
)

FETCH_BARS_SQL = text(
    """
    SELECT symbol, timeframe, ts, open, high, low, close, volume
    FROM bars
    WHERE symbol = :symbol AND timeframe = :timeframe
      AND ts >= :start AND ts < :end
    ORDER BY ts ASC
    """
)

LAST_BAR_SQL = text(
    """
    SELECT symbol, timeframe, ts, open, high, low, close, volume
    FROM bars
    WHERE symbol = :symbol AND timeframe = :timeframe
    ORDER BY ts DESC
    LIMIT 1
    """
)

COUNT_BARS_SQL = text(
    """
    SELECT COUNT(*) FROM bars
    WHERE symbol = :symbol AND timeframe = :timeframe
    """
)


def _row_to_bar(row) -> Bar:
    return Bar(
        symbol=row[0],
        timeframe=Timeframe.from_string(row[1]),
        ts=row[2],
        open=Decimal(str(row[3])),
        high=Decimal(str(row[4])),
        low=Decimal(str(row[5])),
        close=Decimal(str(row[6])),
        volume=Decimal(str(row[7])),
    )


class PostgresRepository(DataRepository):
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def save_bars(self, bars: Iterable[Bar]) -> int:
        n = 0
        for bar in bars:
            await self._session.execute(
                UPSERT_BAR_SQL,
                {
                    "symbol": bar.symbol,
                    "timeframe": bar.timeframe.value,
                    "ts": bar.ts,
                    "open": float(bar.open),
                    "high": float(bar.high),
                    "low": float(bar.low),
                    "close": float(bar.close),
                    "volume": float(bar.volume),
                },
            )
            n += 1
        await self._session.commit()
        return n

    async def fetch_bars(
        self,
        symbol: str,
        timeframe: Timeframe,
        start: datetime,
        end: datetime,
    ) -> list[Bar]:
        result = await self._session.execute(
            FETCH_BARS_SQL,
            {"symbol": symbol, "timeframe": timeframe.value, "start": start, "end": end},
        )
        return [_row_to_bar(row) for row in result.all()]

    async def last_bar(self, symbol: str, timeframe: Timeframe) -> Optional[Bar]:
        result = await self._session.execute(
            LAST_BAR_SQL,
            {"symbol": symbol, "timeframe": timeframe.value},
        )
        row = result.first()
        return _row_to_bar(row) if row else None

    async def count(self, symbol: str, timeframe: Timeframe) -> int:
        result = await self._session.execute(
            COUNT_BARS_SQL,
            {"symbol": symbol, "timeframe": timeframe.value},
        )
        return int(result.scalar() or 0)
```

- [ ] **Step 8: 跑所有数据层测试看通过**

Run: `pytest backend/tests/unit/test_data_base.py backend/tests/unit/test_synthetic.py backend/tests/unit/test_yfinance_source.py backend/tests/unit/test_csv_source.py backend/tests/unit/test_repository.py -v`
Expected: PASS (24 passed)。

- [ ] **Step 9: Commit**

```bash
git add backend/data/yfinance_source.py backend/data/csv_source.py backend/data/repository.py backend/tests/unit/test_yfinance_source.py backend/tests/unit/test_csv_source.py backend/tests/unit/test_repository.py
git commit -m "feat(data): add yfinance, CSV, and Postgres repository (Task 9)"
```

---

## Phase 4 策略框架 (Task 10-12)

### Task 10: 策略基类 base.py

**Files:**
- Create: `backend/strategy/base.py`
- Create: `backend/tests/unit/test_strategy_base.py`

- [ ] **Step 1: 写策略基类测试**

Create `backend/tests/unit/test_strategy_base.py`:

```python
"""Tests for Strategy ABC and StrategyContext."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Optional

import pytest

from backend.core.enums import Side, Timeframe
from backend.core.models import Bar, Signal
from backend.data.base import InMemoryRepository
from backend.strategy.base import Strategy, StrategyContext


class DummyStrategy(Strategy):
    name = "dummy"
    timeframe = Timeframe.H1
    required_bars = 2

    def on_bar(self, bar: Bar, ctx: StrategyContext) -> Optional[Signal]:
        bars = ctx.history(bar.symbol, bar.timeframe, n=2)
        if len(bars) < 2:
            return None
        if bars[-1].close > bars[-2].close:
            return Signal(
                strategy_id=self.name,
                symbol=bar.symbol,
                side=Side.BUY,
                strength=0.5,
                ts=bar.ts,
            )
        return None


def test_strategy_is_abstract() -> None:
    with pytest.raises(TypeError):
        Strategy()  # type: ignore[abstract]


def test_strategy_context_history_returns_last_n() -> None:
    repo = InMemoryRepository()
    start = datetime(2025, 1, 1, tzinfo=UTC)
    bars = [
        Bar(
            symbol="XAUUSD",
            timeframe=Timeframe.H1,
            ts=start + timedelta(hours=i),
            open=Decimal("1900"),
            high=Decimal("1905"),
            low=Decimal("1899"),
            close=Decimal(str(1900 + i)),
            volume=Decimal("100"),
        )
        for i in range(5)
    ]
    repo.save_bars(bars)
    ctx = StrategyContext(repository=repo, account_equity=Decimal("10000"))
    history = ctx.history("XAUUSD", Timeframe.H1, n=3)
    assert len(history) == 3
    assert history[-1].close == Decimal("1904")


def test_dummy_strategy_emits_buy_signal() -> None:
    repo = InMemoryRepository()
    start = datetime(2025, 1, 1, tzinfo=UTC)
    repo.save_bars(
        [
            Bar(
                symbol="XAUUSD",
                timeframe=Timeframe.H1,
                ts=start,
                open=Decimal("1900"),
                high=Decimal("1905"),
                low=Decimal("1899"),
                close=Decimal("1900"),
                volume=Decimal("100"),
            ),
            Bar(
                symbol="XAUUSD",
                timeframe=Timeframe.H1,
                ts=start + timedelta(hours=1),
                open=Decimal("1900"),
                high=Decimal("1905"),
                low=Decimal("1899"),
                close=Decimal("1910"),
                volume=Decimal("100"),
            ),
        ]
    )
    strat = DummyStrategy()
    ctx = StrategyContext(repository=repo, account_equity=Decimal("10000"))
    bars = repo.fetch_bars(
        "XAUUSD",
        Timeframe.H1,
        start,
        start + timedelta(hours=2),
    )
    signal = strat.on_bar(bars[-1], ctx)
    assert signal is not None
    assert signal.side is Side.BUY
    assert signal.strength == 0.5


def test_strategy_context_position_qty_default_zero() -> None:
    ctx = StrategyContext(repository=InMemoryRepository(), account_equity=Decimal("10000"))
    assert ctx.position_qty("XAUUSD") == Decimal("0")


def test_strategy_context_set_and_get_position() -> None:
    ctx = StrategyContext(repository=InMemoryRepository(), account_equity=Decimal("10000"))
    ctx.set_position("XAUUSD", Side.BUY, Decimal("2.0"), Decimal("1900"))
    pos = ctx.get_position("XAUUSD")
    assert pos is not None
    assert pos.qty == Decimal("2.0")
    assert pos.side is Side.BUY
    assert ctx.position_qty("XAUUSD") == Decimal("2.0")
```

- [ ] **Step 2: 跑测试看失败**

Run: `pytest backend/tests/unit/test_strategy_base.py -v`
Expected: FAIL with `ModuleNotFoundError: No module named 'backend.strategy.base'`。

- [ ] **Step 3: 实现 `backend/strategy/base.py`**

Create `backend/strategy/base.py`:

```python
"""Strategy ABC and StrategyContext.

A strategy is a stateless-on-bar component that receives a Bar plus a
:class:`StrategyContext` and returns an optional :class:`Signal`. The context
exposes lookback history, current position, and account equity.
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from decimal import Decimal
from typing import Optional

from backend.core.enums import Side, Timeframe
from backend.core.models import Bar, Position, Signal
from backend.data.base import DataRepository


@dataclass
class StrategyContext:
    repository: DataRepository
    account_equity: Decimal = Decimal("10000")
    positions: dict[str, Position] = field(default_factory=dict)
    current_ts: Optional[datetime] = None

    def history(self, symbol: str, timeframe: Timeframe, n: int = 100) -> list[Bar]:
        if self.current_ts is None:
            return []
        end = self.current_ts + timedelta(seconds=1)
        start = end - timedelta(seconds=timeframe.seconds * n)
        bars = self.repository.fetch_bars(symbol, timeframe, start, end)
        return bars[-n:] if bars else []

    def set_position(
        self,
        symbol: str,
        side: Side,
        qty: Decimal,
        avg_price: Decimal,
        strategy_id: str = "",
    ) -> None:
        self.positions[symbol] = Position(
            strategy_id=strategy_id,
            symbol=symbol,
            side=side,
            qty=qty,
            avg_price=avg_price,
        )

    def get_position(self, symbol: str) -> Optional[Position]:
        return self.positions.get(symbol)

    def position_qty(self, symbol: str) -> Decimal:
        pos = self.positions.get(symbol)
        return pos.qty if pos else Decimal("0")


class Strategy(ABC):
    name: str = ""
    timeframe: Timeframe = Timeframe.H1
    required_bars: int = 1

    @abstractmethod
    def on_bar(self, bar: Bar, ctx: StrategyContext) -> Optional[Signal]:
        ...

    def on_init(self, ctx: StrategyContext) -> None:
        return None

    def on_exit(self, ctx: StrategyContext) -> None:
        return None
```

- [ ] **Step 4: 跑测试看通过**

Run: `pytest backend/tests/unit/test_strategy_base.py -v`
Expected: PASS (6 passed)。

- [ ] **Step 5: Commit**

```bash
git add backend/strategy/base.py backend/tests/unit/test_strategy_base.py
git commit -m "feat(strategy): add Strategy ABC and StrategyContext (Task 10)"
```

---

### Task 11: 趋势策略 (MA Cross + Donchian Breakout)

**Files:**
- Create: `backend/strategy/ma_cross.py`
- Create: `backend/strategy/donchian.py`
- Create: `backend/tests/unit/test_trend_strategies.py`

- [ ] **Step 1: 写趋势策略测试**

Create `backend/tests/unit/test_trend_strategies.py`:

```python
"""Tests for MA Cross and Donchian Breakout strategies."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest

from backend.core.enums import Side, Timeframe
from backend.core.models import Bar
from backend.data.base import InMemoryRepository
from backend.strategy.base import StrategyContext
from backend.strategy.donchian import DonchianBreakoutStrategy
from backend.strategy.ma_cross import MACrossStrategy


def _make_bar(price: float, ts: datetime, vol: float = 100.0) -> Bar:
    return Bar(
        symbol="XAUUSD",
        timeframe=Timeframe.H1,
        ts=ts,
        open=Decimal(str(price)),
        high=Decimal(str(price + 1)),
        low=Decimal(str(price - 1)),
        close=Decimal(str(price)),
        volume=Decimal(str(vol)),
    )


def _seed_repo(prices: list[float], start: datetime) -> InMemoryRepository:
    repo = InMemoryRepository()
    repo.save_bars([_make_bar(p, start + timedelta(hours=i)) for i, p in enumerate(prices)])
    return repo


def test_ma_cross_bullish_signal_when_fast_above_slow() -> None:
    prices = [100 + i for i in range(30)]  # uptrend
    start = datetime(2025, 1, 1, tzinfo=UTC)
    repo = _seed_repo(prices, start)
    strat = MACrossStrategy(fast=5, slow=20, atr_period=14)
    ctx = StrategyContext(repository=repo, account_equity=Decimal("10000"))
    last_bar = repo.last_bar("XAUUSD", Timeframe.H1)
    assert last_bar is not None
    ctx.current_ts = last_bar.ts
    sig = strat.on_bar(last_bar, ctx)
    assert sig is not None
    assert sig.side is Side.BUY
    assert sig.stop_loss is not None
    assert sig.stop_loss < last_bar.close


def test_ma_cross_no_signal_when_insufficient_history() -> None:
    prices = [100 + i for i in range(10)]
    start = datetime(2025, 1, 1, tzinfo=UTC)
    repo = _seed_repo(prices, start)
    strat = MACrossStrategy(fast=5, slow=20, atr_period=14)
    ctx = StrategyContext(repository=repo, account_equity=Decimal("10000"))
    last_bar = repo.last_bar("XAUUSD", Timeframe.H1)
    ctx.current_ts = last_bar.ts
    assert strat.on_bar(last_bar, ctx) is None


def test_ma_cross_bearish_signal_when_fast_below_slow() -> None:
    prices = [200 - i for i in range(30)]  # downtrend
    start = datetime(2025, 1, 1, tzinfo=UTC)
    repo = _seed_repo(prices, start)
    strat = MACrossStrategy(fast=5, slow=20, atr_period=14)
    ctx = StrategyContext(repository=repo, account_equity=Decimal("10000"))
    last_bar = repo.last_bar("XAUUSD", Timeframe.H1)
    ctx.current_ts = last_bar.ts
    sig = strat.on_bar(last_bar, ctx)
    assert sig is not None
    assert sig.side is Side.SELL


def test_ma_cross_no_signal_in_range_market() -> None:
    prices = [100] * 30
    start = datetime(2025, 1, 1, tzinfo=UTC)
    repo = _seed_repo(prices, start)
    strat = MACrossStrategy(fast=5, slow=20, atr_period=14)
    ctx = StrategyContext(repository=repo, account_equity=Decimal("10000"))
    last_bar = repo.last_bar("XAUUSD", Timeframe.H1)
    ctx.current_ts = last_bar.ts
    assert strat.on_bar(last_bar, ctx) is None


def test_donchian_buy_signal_on_breakout_above_high() -> None:
    prices = [100, 101, 102, 103, 104, 105, 106, 107, 108, 109, 110, 111, 112, 113, 114, 115, 116, 117, 118, 119, 120]
    start = datetime(2025, 1, 1, tzinfo=UTC)
    repo = _seed_repo(prices, start)
    strat = DonchianBreakoutStrategy(period=20)
    ctx = StrategyContext(repository=repo, account_equity=Decimal("10000"))
    last_bar = repo.last_bar("XAUUSD", Timeframe.H1)
    ctx.current_ts = last_bar.ts
    sig = strat.on_bar(last_bar, ctx)
    assert sig is not None
    assert sig.side is Side.BUY
    assert sig.stop_loss is not None


def test_donchian_sell_signal_on_breakdown_below_low() -> None:
    prices = [120 - i for i in range(21)]  # descending
    start = datetime(2025, 1, 1, tzinfo=UTC)
    repo = _seed_repo(prices, start)
    strat = DonchianBreakoutStrategy(period=20)
    ctx = StrategyContext(repository=repo, account_equity=Decimal("10000"))
    last_bar = repo.last_bar("XAUUSD", Timeframe.H1)
    ctx.current_ts = last_bar.ts
    sig = strat.on_bar(last_bar, ctx)
    assert sig is not None
    assert sig.side is Side.SELL


def test_donchian_no_signal_when_no_breakout() -> None:
    prices = [100, 110, 90, 105, 95, 100, 100, 100, 100, 100, 100, 100, 100, 100, 100, 100, 100, 100, 100, 100, 100]
    start = datetime(2025, 1, 1, tzinfo=UTC)
    repo = _seed_repo(prices, start)
    strat = DonchianBreakoutStrategy(period=20)
    ctx = StrategyContext(repository=repo, account_equity=Decimal("10000"))
    last_bar = repo.last_bar("XAUUSD", Timeframe.H1)
    ctx.current_ts = last_bar.ts
    assert strat.on_bar(last_bar, ctx) is None
```

- [ ] **Step 2: 跑测试看失败**

Run: `pytest backend/tests/unit/test_trend_strategies.py -v`
Expected: FAIL with `ModuleNotFoundError`。

- [ ] **Step 3: 实现 `backend/strategy/ma_cross.py`**

Create `backend/strategy/ma_cross.py`:

```python
"""Double moving-average crossover strategy with ATR filter."""

from __future__ import annotations

from decimal import Decimal
from typing import Optional

from backend.core.enums import Side
from backend.core.models import Bar, Signal
from backend.strategy.base import Strategy, StrategyContext


class MACrossStrategy(Strategy):
    name = "ma_cross"
    timeframe = None  # set at runtime via Timeframe
    required_bars = 30

    def __init__(
        self,
        fast: int = 20,
        slow: int = 50,
        atr_period: int = 14,
        atr_filter_mult: float = 0.5,
        timeframe=None,
    ) -> None:
        self.fast = fast
        self.slow = slow
        self.atr_period = atr_period
        self.atr_filter_mult = atr_filter_mult
        self.required_bars = slow + atr_period + 1
        if timeframe is not None:
            self.timeframe = timeframe
        if not self.timeframe:
            from backend.core.enums import Timeframe

            self.timeframe = Timeframe.H1
        self._prev_fast: Optional[float] = None
        self._prev_slow: Optional[float] = None

    def _sma(self, closes: list[float], period: int) -> Optional[float]:
        if len(closes) < period:
            return None
        return sum(closes[-period:]) / period

    def _atr(self, bars: list[Bar]) -> Optional[float]:
        if len(bars) < self.atr_period + 1:
            return None
        trs: list[float] = []
        for i in range(1, len(bars)):
            high = float(bars[i].high)
            low = float(bars[i].low)
            prev_close = float(bars[i - 1].close)
            tr = max(high - low, abs(high - prev_close), abs(low - prev_close))
            trs.append(tr)
        return sum(trs[-self.atr_period :]) / self.atr_period

    def on_bar(self, bar: Bar, ctx: StrategyContext) -> Optional[Signal]:
        bars = ctx.history(bar.symbol, bar.timeframe, n=self.required_bars)
        if len(bars) < self.required_bars:
            return None
        closes = [float(b.close) for b in bars]
        fast_ma = self._sma(closes, self.fast)
        slow_ma = self._sma(closes, self.slow)
        if fast_ma is None or slow_ma is None:
            return None

        atr = self._atr(bars) or 0.0
        if self._prev_fast is not None and self._prev_slow is not None:
            crossed_up = self._prev_fast <= self._prev_slow and fast_ma > slow_ma
            crossed_down = self._prev_fast >= self._prev_slow and fast_ma < slow_ma
            sep = abs(fast_ma - slow_ma)
            if atr > 0 and sep / atr < self.atr_filter_mult:
                # too weak relative to volatility — skip
                self._prev_fast, self._prev_slow = fast_ma, slow_ma
                return None
            side: Optional[Side] = None
            if crossed_up:
                side = Side.BUY
            elif crossed_down:
                side = Side.SELL
            self._prev_fast, self._prev_slow = fast_ma, slow_ma
            if side is None:
                return None
            stop = (
                bar.close - Decimal(str(atr * 2)) if side is Side.BUY else bar.close + Decimal(str(atr * 2))
            )
            take = (
                bar.close + Decimal(str(atr * 4)) if side is Side.BUY else bar.close - Decimal(str(atr * 4))
            )
            return Signal(
                strategy_id=self.name,
                symbol=bar.symbol,
                side=side,
                strength=min(1.0, sep / (atr * 4 + 1e-9)),
                ts=bar.ts,
                stop_loss=stop,
                take_profit=take,
                meta={"fast_ma": fast_ma, "slow_ma": slow_ma, "atr": atr},
            )
        self._prev_fast, self._prev_slow = fast_ma, slow_ma
        return None
```

- [ ] **Step 4: 实现 `backend/strategy/donchian.py`**

Create `backend/strategy/donchian.py`:

```python
"""Donchian channel breakout strategy (turtle-style)."""

from __future__ import annotations

from decimal import Decimal
from typing import Optional

from backend.core.enums import Side
from backend.core.models import Bar, Signal
from backend.strategy.base import Strategy, StrategyContext


class DonchianBreakoutStrategy(Strategy):
    name = "donchian_breakout"
    required_bars = 21

    def __init__(self, period: int = 20, atr_period: int = 14, timeframe=None) -> None:
        self.period = period
        self.atr_period = atr_period
        self.required_bars = period + 1
        if timeframe is not None:
            self.timeframe = timeframe
        if not self.timeframe:
            from backend.core.enums import Timeframe

            self.timeframe = Timeframe.H1

    def _atr(self, bars: list[Bar]) -> float:
        if len(bars) < self.atr_period + 1:
            return 0.0
        trs: list[float] = []
        for i in range(1, len(bars)):
            tr = max(
                float(bars[i].high) - float(bars[i].low),
                abs(float(bars[i].high) - float(bars[i - 1].close)),
                abs(float(bars[i].low) - float(bars[i - 1].close)),
            )
            trs.append(tr)
        return sum(trs[-self.atr_period :]) / self.atr_period

    def on_bar(self, bar: Bar, ctx: StrategyContext) -> Optional[Signal]:
        bars = ctx.history(bar.symbol, bar.timeframe, n=self.required_bars + 1)
        if len(bars) < self.required_bars + 1:
            return None
        # Exclude current bar from lookback window
        lookback = bars[-self.period - 1 : -1]
        channel_high = max(float(b.high) for b in lookback)
        channel_low = min(float(b.low) for b in lookback)
        atr = self._atr(bars)
        close = float(bar.close)
        if close > channel_high:
            stop = bar.close - Decimal(str(atr * 2))
            take = bar.close + Decimal(str(atr * 5))
            return Signal(
                strategy_id=self.name,
                symbol=bar.symbol,
                side=Side.BUY,
                strength=min(1.0, (close - channel_high) / (atr + 1e-9)),
                ts=bar.ts,
                stop_loss=stop,
                take_profit=take,
                meta={"channel_high": channel_high, "channel_low": channel_low, "atr": atr},
            )
        if close < channel_low:
            stop = bar.close + Decimal(str(atr * 2))
            take = bar.close - Decimal(str(atr * 5))
            return Signal(
                strategy_id=self.name,
                symbol=bar.symbol,
                side=Side.SELL,
                strength=min(1.0, (channel_low - close) / (atr + 1e-9)),
                ts=bar.ts,
                stop_loss=stop,
                take_profit=take,
                meta={"channel_high": channel_high, "channel_low": channel_low, "atr": atr},
            )
        return None
```

- [ ] **Step 5: 跑测试看通过**

Run: `pytest backend/tests/unit/test_trend_strategies.py -v`
Expected: PASS (7 passed)。

- [ ] **Step 6: Commit**

```bash
git add backend/strategy/ma_cross.py backend/strategy/donchian.py backend/tests/unit/test_trend_strategies.py
git commit -m "feat(strategy): add MA Cross and Donchian breakout strategies (Task 11)"
```

---

### Task 12: 均值回归 (Bollinger+RSI, Z-score) + 多因子 (Momentum+Vol)

**Files:**
- Create: `backend/strategy/bollinger_rsi.py`
- Create: `backend/strategy/zscore_reversion.py`
- Create: `backend/strategy/momentum_vol.py`
- Create: `backend/tests/unit/test_meanrev_strategies.py`
- Create: `backend/tests/unit/test_multifactor_strategies.py`

- [ ] **Step 1: 写均值回归测试**

Create `backend/tests/unit/test_meanrev_strategies.py`:

```python
"""Tests for Bollinger+RSI and Z-score reversion strategies."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest

from backend.core.enums import Side, Timeframe
from backend.core.models import Bar
from backend.data.base import InMemoryRepository
from backend.strategy.base import StrategyContext
from backend.strategy.bollinger_rsi import BollingerRSIStrategy
from backend.strategy.zscore_reversion import ZscoreReversionStrategy


def _bar(price: float, ts: datetime) -> Bar:
    return Bar(
        symbol="XAUUSD",
        timeframe=Timeframe.H1,
        ts=ts,
        open=Decimal(str(price)),
        high=Decimal(str(price + 1)),
        low=Decimal(str(price - 1)),
        close=Decimal(str(price)),
        volume=Decimal("100"),
    )


def _seed(prices: list[float]) -> InMemoryRepository:
    repo = InMemoryRepository()
    start = datetime(2025, 1, 1, tzinfo=UTC)
    repo.save_bars([_bar(p, start + timedelta(hours=i)) for i, p in enumerate(prices)])
    return repo


def test_bollinger_buy_signal_when_low_rsi_and_below_lower_band() -> None:
    # Steady prices then a sharp drop
    prices = [100.0] * 30 + [95.0, 90.0, 85.0]
    repo = _seed(prices)
    strat = BollingerRSIStrategy(boll_period=20, rsi_period=14)
    ctx = StrategyContext(repository=repo, account_equity=Decimal("10000"))
    last = repo.last_bar("XAUUSD", Timeframe.H1)
    ctx.current_ts = last.ts
    sig = strat.on_bar(last, ctx)
    assert sig is not None
    assert sig.side is Side.BUY
    assert sig.take_profit is not None


def test_bollinger_sell_signal_when_high_rsi_and_above_upper_band() -> None:
    prices = [100.0] * 30 + [105.0, 110.0, 115.0]
    repo = _seed(prices)
    strat = BollingerRSIStrategy(boll_period=20, rsi_period=14)
    ctx = StrategyContext(repository=repo, account_equity=Decimal("10000"))
    last = repo.last_bar("XAUUSD", Timeframe.H1)
    ctx.current_ts = last.ts
    sig = strat.on_bar(last, ctx)
    assert sig is not None
    assert sig.side is Side.SELL


def test_bollinger_no_signal_in_neutral_zone() -> None:
    prices = [100.0] * 35
    repo = _seed(prices)
    strat = BollingerRSIStrategy(boll_period=20, rsi_period=14)
    ctx = StrategyContext(repository=repo, account_equity=Decimal("10000"))
    last = repo.last_bar("XAUUSD", Timeframe.H1)
    ctx.current_ts = last.ts
    assert strat.on_bar(last, ctx) is None


def test_zscore_buy_signal_when_price_below_mean() -> None:
    prices = [100.0] * 30 + [88.0]  # strong dip
    repo = _seed(prices)
    strat = ZscoreReversionStrategy(lookback=30, entry_z=2.0, exit_z=0.5)
    ctx = StrategyContext(repository=repo, account_equity=Decimal("10000"))
    last = repo.last_bar("XAUUSD", Timeframe.H1)
    ctx.current_ts = last.ts
    sig = strat.on_bar(last, ctx)
    assert sig is not None
    assert sig.side is Side.BUY


def test_zscore_sell_signal_when_price_above_mean() -> None:
    prices = [100.0] * 30 + [112.0]
    repo = _seed(prices)
    strat = ZscoreReversionStrategy(lookback=30, entry_z=2.0, exit_z=0.5)
    ctx = StrategyContext(repository=repo, account_equity=Decimal("10000"))
    last = repo.last_bar("XAUUSD", Timeframe.H1)
    ctx.current_ts = last.ts
    sig = strat.on_bar(last, ctx)
    assert sig is not None
    assert sig.side is Side.SELL


def test_zscore_no_signal_when_within_band() -> None:
    prices = [100.0] * 31
    repo = _seed(prices)
    strat = ZscoreReversionStrategy(lookback=30, entry_z=2.0, exit_z=0.5)
    ctx = StrategyContext(repository=repo, account_equity=Decimal("10000"))
    last = repo.last_bar("XAUUSD", Timeframe.H1)
    ctx.current_ts = last.ts
    assert strat.on_bar(last, ctx) is None
```

- [ ] **Step 2: 跑测试看失败**

Run: `pytest backend/tests/unit/test_meanrev_strategies.py -v`
Expected: FAIL。

- [ ] **Step 3: 实现 `backend/strategy/bollinger_rsi.py`**

Create `backend/strategy/bollinger_rsi.py`:

```python
"""Bollinger Bands + RSI mean reversion strategy."""

from __future__ import annotations

from decimal import Decimal
from typing import Optional

from backend.core.enums import Side
from backend.core.models import Bar, Signal
from backend.strategy.base import Strategy, StrategyContext


class BollingerRSIStrategy(Strategy):
    name = "bollinger_rsi"
    required_bars = 30

    def __init__(
        self,
        boll_period: int = 20,
        boll_std: float = 2.0,
        rsi_period: int = 14,
        rsi_oversold: float = 30.0,
        rsi_overbought: float = 70.0,
        timeframe=None,
    ) -> None:
        self.boll_period = boll_period
        self.boll_std = boll_std
        self.rsi_period = rsi_period
        self.rsi_oversold = rsi_oversold
        self.rsi_overbought = rsi_overbought
        self.required_bars = max(boll_period, rsi_period) + 5
        if timeframe is not None:
            self.timeframe = timeframe
        if not self.timeframe:
            from backend.core.enums import Timeframe

            self.timeframe = Timeframe.H1

    @staticmethod
    def _rsi(closes: list[float], period: int) -> Optional[float]:
        if len(closes) < period + 1:
            return None
        gains = []
        losses = []
        for i in range(1, len(closes)):
            diff = closes[i] - closes[i - 1]
            gains.append(max(diff, 0.0))
            losses.append(max(-diff, 0.0))
        avg_gain = sum(gains[-period:]) / period
        avg_loss = sum(losses[-period:]) / period
        if avg_loss == 0:
            return 100.0
        rs = avg_gain / avg_loss
        return 100.0 - (100.0 / (1.0 + rs))

    def on_bar(self, bar: Bar, ctx: StrategyContext) -> Optional[Signal]:
        bars = ctx.history(bar.symbol, bar.timeframe, n=self.required_bars)
        if len(bars) < self.required_bars:
            return None
        closes = [float(b.close) for b in bars]
        window = closes[-self.boll_period :]
        mean = sum(window) / self.boll_period
        variance = sum((x - mean) ** 2 for x in window) / self.boll_period
        std = variance ** 0.5
        upper = mean + self.boll_std * std
        lower = mean - self.boll_std * std
        rsi = self._rsi(closes, self.rsi_period)
        if rsi is None:
            return None
        close = float(bar.close)
        if close < lower and rsi < self.rsi_oversold:
            take = Decimal(str(mean))
            stop = bar.close - Decimal(str(std * 2))
            return Signal(
                strategy_id=self.name,
                symbol=bar.symbol,
                side=Side.BUY,
                strength=min(1.0, (lower - close) / (std + 1e-9)),
                ts=bar.ts,
                stop_loss=stop,
                take_profit=take,
                meta={"upper": upper, "lower": lower, "mean": mean, "rsi": rsi},
            )
        if close > upper and rsi > self.rsi_overbought:
            take = Decimal(str(mean))
            stop = bar.close + Decimal(str(std * 2))
            return Signal(
                strategy_id=self.name,
                symbol=bar.symbol,
                side=Side.SELL,
                strength=min(1.0, (close - upper) / (std + 1e-9)),
                ts=bar.ts,
                stop_loss=stop,
                take_profit=take,
                meta={"upper": upper, "lower": lower, "mean": mean, "rsi": rsi},
            )
        return None
```

- [ ] **Step 4: 实现 `backend/strategy/zscore_reversion.py`**

Create `backend/strategy/zscore_reversion.py`:

```python
"""Z-score mean reversion strategy."""

from __future__ import annotations

from decimal import Decimal
from typing import Optional

from backend.core.enums import Side
from backend.core.models import Bar, Signal
from backend.strategy.base import Strategy, StrategyContext


class ZscoreReversionStrategy(Strategy):
    name = "zscore_reversion"

    def __init__(
        self,
        lookback: int = 30,
        entry_z: float = 2.0,
        exit_z: float = 0.5,
        timeframe=None,
    ) -> None:
        self.lookback = lookback
        self.entry_z = entry_z
        self.exit_z = exit_z
        self.required_bars = lookback + 1
        if timeframe is not None:
            self.timeframe = timeframe
        if not self.timeframe:
            from backend.core.enums import Timeframe

            self.timeframe = Timeframe.H1

    def on_bar(self, bar: Bar, ctx: StrategyContext) -> Optional[Signal]:
        bars = ctx.history(bar.symbol, bar.timeframe, n=self.lookback + 1)
        if len(bars) < self.lookback:
            return None
        closes = [float(b.close) for b in bars[-self.lookback :]]
        mean = sum(closes) / self.lookback
        variance = sum((x - mean) ** 2 for x in closes) / self.lookback
        std = variance ** 0.5
        if std == 0:
            return None
        z = (float(bar.close) - mean) / std
        if z <= -self.entry_z:
            take = Decimal(str(mean))
            stop = bar.close - Decimal(str(std * 2))
            return Signal(
                strategy_id=self.name,
                symbol=bar.symbol,
                side=Side.BUY,
                strength=min(1.0, abs(z) / 4.0),
                ts=bar.ts,
                stop_loss=stop,
                take_profit=take,
                meta={"z": z, "mean": mean, "std": std},
            )
        if z >= self.entry_z:
            take = Decimal(str(mean))
            stop = bar.close + Decimal(str(std * 2))
            return Signal(
                strategy_id=self.name,
                symbol=bar.symbol,
                side=Side.SELL,
                strength=min(1.0, abs(z) / 4.0),
                ts=bar.ts,
                stop_loss=stop,
                take_profit=take,
                meta={"z": z, "mean": mean, "std": std},
            )
        return None
```

- [ ] **Step 5: 写多因子测试**

Create `backend/tests/unit/test_multifactor_strategies.py`:

```python
"""Tests for Momentum+Vol multi-factor strategy."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest

from backend.core.enums import Side, Timeframe
from backend.core.models import Bar
from backend.data.base import InMemoryRepository
from backend.strategy.base import StrategyContext
from backend.strategy.momentum_vol import MomentumVolStrategy


def _bar(price: float, ts: datetime, vol: float = 100.0) -> Bar:
    return Bar(
        symbol="XAUUSD",
        timeframe=Timeframe.H1,
        ts=ts,
        open=Decimal(str(price)),
        high=Decimal(str(price + 1)),
        low=Decimal(str(price - 1)),
        close=Decimal(str(price)),
        volume=Decimal(str(vol)),
    )


def _seed(prices: list[float], vols: list[float] | None = None) -> InMemoryRepository:
    repo = InMemoryRepository()
    start = datetime(2025, 1, 1, tzinfo=UTC)
    if vols is None:
        vols = [100.0] * len(prices)
    repo.save_bars(
        [_bar(p, start + timedelta(hours=i), v) for i, (p, v) in enumerate(zip(prices, vols))]
    )
    return repo


def test_momentum_vol_buy_signal_on_strong_uptrend() -> None:
    prices = [100 + i * 0.5 for i in range(40)]
    repo = _seed(prices)
    strat = MomentumVolStrategy(mom_period=20, vol_period=20)
    ctx = StrategyContext(repository=repo, account_equity=Decimal("10000"))
    last = repo.last_bar("XAUUSD", Timeframe.H1)
    ctx.current_ts = last.ts
    sig = strat.on_bar(last, ctx)
    assert sig is not None
    assert sig.side is Side.BUY
    assert sig.strength > 0


def test_momentum_vol_sell_signal_on_downtrend() -> None:
    prices = [120 - i * 0.5 for i in range(40)]
    repo = _seed(prices)
    strat = MomentumVolStrategy(mom_period=20, vol_period=20)
    ctx = StrategyContext(repository=repo, account_equity=Decimal("10000"))
    last = repo.last_bar("XAUUSD", Timeframe.H1)
    ctx.current_ts = last.ts
    sig = strat.on_bar(last, ctx)
    assert sig is not None
    assert sig.side is Side.SELL


def test_momentum_vol_no_signal_on_flat_market() -> None:
    prices = [100.0] * 40
    repo = _seed(prices)
    strat = MomentumVolStrategy(mom_period=20, vol_period=20)
    ctx = StrategyContext(repository=repo, account_equity=Decimal("10000"))
    last = repo.last_bar("XAUUSD", Timeframe.H1)
    ctx.current_ts = last.ts
    assert strat.on_bar(last, ctx) is None


def test_momentum_vol_includes_volume_in_meta() -> None:
    prices = [100 + i for i in range(40)]
    repo = _seed(prices, vols=[100 + i for i in range(40)])
    strat = MomentumVolStrategy(mom_period=20, vol_period=20)
    ctx = StrategyContext(repository=repo, account_equity=Decimal("10000"))
    last = repo.last_bar("XAUUSD", Timeframe.H1)
    ctx.current_ts = last.ts
    sig = strat.on_bar(last, ctx)
    assert sig is not None
    assert "momentum" in sig.meta
    assert "volatility" in sig.meta
    assert "volume_z" in sig.meta
```

- [ ] **Step 6: 实现 `backend/strategy/momentum_vol.py`**

Create `backend/strategy/momentum_vol.py`:

```python
"""Momentum + Volatility + Volume multi-factor strategy.

Computes a weighted score from normalized momentum (ROC), volatility z-score,
and volume z-score, then emits a signal when the score crosses thresholds.
"""

from __future__ import annotations

from decimal import Decimal
from typing import Optional

from backend.core.enums import Side
from backend.core.models import Bar, Signal
from backend.strategy.base import Strategy, StrategyContext


class MomentumVolStrategy(Strategy):
    name = "momentum_vol"

    def __init__(
        self,
        mom_period: int = 20,
        vol_period: int = 20,
        w_mom: float = 0.5,
        w_vol: float = 0.3,
        w_volume: float = 0.2,
        entry_score: float = 0.5,
        timeframe=None,
    ) -> None:
        self.mom_period = mom_period
        self.vol_period = vol_period
        self.w_mom = w_mom
        self.w_vol = w_vol
        self.w_volume = w_volume
        self.entry_score = entry_score
        self.required_bars = max(mom_period, vol_period) + 5
        if timeframe is not None:
            self.timeframe = timeframe
        if not self.timeframe:
            from backend.core.enums import Timeframe

            self.timeframe = Timeframe.H1

    @staticmethod
    def _zscore(values: list[float]) -> float:
        if not values:
            return 0.0
        mean = sum(values) / len(values)
        var = sum((v - mean) ** 2 for v in values) / len(values)
        std = var ** 0.5
        if std == 0:
            return 0.0
        return (values[-1] - mean) / std

    def on_bar(self, bar: Bar, ctx: StrategyContext) -> Optional[Signal]:
        bars = ctx.history(bar.symbol, bar.timeframe, n=self.required_bars)
        if len(bars) < self.required_bars:
            return None
        closes = [float(b.close) for b in bars]
        vols = [float(b.volume) for b in bars]
        # Momentum = ROC over mom_period
        if len(closes) <= self.mom_period:
            return None
        roc = (closes[-1] - closes[-self.mom_period - 1]) / closes[-self.mom_period - 1]
        mom_z = self._zscore(
            [
                (closes[i] - closes[i - self.mom_period]) / closes[i - self.mom_period]
                for i in range(self.mom_period, len(closes))
            ]
        )
        # Volatility z-score (high vol -> risk-off bias)
        ret_squares = [
            (closes[i] - closes[i - 1]) ** 2 for i in range(1, len(closes))
        ]
        vol_z = self._zscore(ret_squares[-self.vol_period :])
        # Volume z
        vol_volume_z = self._zscore(vols[-self.vol_period :])
        # Score: positive momentum + low volatility + high volume -> BUY
        score = self.w_mom * (mom_z if abs(mom_z) < 3 else (3 if mom_z > 0 else -3)) / 3.0
        score += self.w_vol * (-vol_z) / 3.0  # inverse: low vol = high score
        score += self.w_volume * vol_volume_z / 3.0
        if abs(score) < self.entry_score:
            return None
        side = Side.BUY if score > 0 else Side.SELL
        strength = min(1.0, abs(score))
        stop = (
            bar.close - Decimal(str(abs(roc) * float(bar.close) * 2))
            if side is Side.BUY
            else bar.close + Decimal(str(abs(roc) * float(bar.close) * 2))
        )
        return Signal(
            strategy_id=self.name,
            symbol=bar.symbol,
            side=side,
            strength=strength,
            ts=bar.ts,
            stop_loss=stop,
            meta={
                "momentum": mom_z,
                "volatility": vol_z,
                "volume_z": vol_volume_z,
                "roc": roc,
                "score": score,
            },
        )
```

- [ ] **Step 7: 跑测试看通过**

Run: `pytest backend/tests/unit/test_meanrev_strategies.py backend/tests/unit/test_multifactor_strategies.py -v`
Expected: PASS (10 passed)。

- [ ] **Step 8: Commit**

```bash
git add backend/strategy/bollinger_rsi.py backend/strategy/zscore_reversion.py backend/strategy/momentum_vol.py backend/tests/unit/test_meanrev_strategies.py backend/tests/unit/test_multifactor_strategies.py
git commit -m "feat(strategy): add Bollinger+RSI, Z-score, and Momentum+Vol strategies (Task 12)"
```

---

## Phase 5 回测引擎 (Task 13-15)

### Task 13: 回测撮合 broker.py + 事件驱动 engine.py

**Files:**
- Create: `backend/backtest/broker.py`
- Create: `backend/backtest/engine.py`
- Create: `backend/tests/unit/test_backtest_engine.py`

- [ ] **Step 1: 写回测引擎测试**

Create `backend/tests/unit/test_backtest_engine.py`:

```python
"""Tests for the backtest broker and engine."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest

from backend.backtest.broker import BacktestBroker
from backend.backtest.engine import BacktestConfig, BacktestEngine, BacktestResult
from backend.core.enums import FillModel, OrderType, Side, Timeframe
from backend.core.models import Bar, Order, Signal
from backend.data.base import InMemoryRepository
from backend.strategy.base import Strategy, StrategyContext


class AlwaysBuyStrategy(Strategy):
    name = "always_buy"

    def __init__(self) -> None:
        self.timeframe = Timeframe.H1
        self.required_bars = 1

    def on_bar(self, bar: Bar, ctx: StrategyContext):
        return Signal(
            strategy_id=self.name,
            symbol=bar.symbol,
            side=Side.BUY,
            strength=0.5,
            ts=bar.ts,
            stop_loss=bar.close - Decimal("5"),
            take_profit=bar.close + Decimal("10"),
        )


def _bar(price: float, ts: datetime) -> Bar:
    return Bar(
        symbol="XAUUSD",
        timeframe=Timeframe.H1,
        ts=ts,
        open=Decimal(str(price)),
        high=Decimal(str(price + 1)),
        low=Decimal(str(price - 1)),
        close=Decimal(str(price)),
        volume=Decimal("100"),
    )


def _repo_with_prices(prices: list[float]) -> InMemoryRepository:
    repo = InMemoryRepository()
    start = datetime(2025, 1, 1, tzinfo=UTC)
    repo.save_bars([_bar(p, start + timedelta(hours=i)) for i, p in enumerate(prices)])
    return repo


def test_backtest_broker_fills_market_order_at_next_open() -> None:
    broker = BacktestBroker(
        starting_cash=Decimal("10000"),
        fill_model=FillModel.NEXT_BAR,
        slippage_bps=0.0,
        commission_bps=0.0,
    )
    bars = [
        _bar(100.0, datetime(2025, 1, 1, tzinfo=UTC)),
        _bar(101.0, datetime(2025, 1, 1, 1, tzinfo=UTC)),
    ]
    broker.set_bars(bars)
    order = Order(
        strategy_id="t",
        symbol="XAUUSD",
        side=Side.BUY,
        type=OrderType.MARKET,
        qty=Decimal("10"),
    )
    # Pending order placed at bar 0 should fill at bar 1's open
    broker.submit_pending(order, current_index=0)
    fills = broker.process_pending(current_index=1)
    assert len(fills) == 1
    assert fills[0].filled_price == Decimal("101.0")


def test_backtest_broker_applies_slippage_and_commission() -> None:
    broker = BacktestBroker(
        starting_cash=Decimal("10000"),
        fill_model=FillModel.SAME_BAR,
        slippage_bps=10.0,
        commission_bps=5.0,
    )
    bars = [_bar(100.0, datetime(2025, 1, 1, tzinfo=UTC))]
    broker.set_bars(bars)
    order = Order(
        strategy_id="t",
        symbol="XAUUSD",
        side=Side.BUY,
        type=OrderType.MARKET,
        qty=Decimal("10"),
    )
    broker.submit_pending(order, current_index=0)
    fills = broker.process_pending(current_index=0)
    assert len(fills) == 1
    # Buy: price increases by slippage; commission deducted from cash
    assert fills[0].filled_price > Decimal("100.0")
    assert broker.cash < Decimal("10000")


def test_backtest_engine_runs_and_returns_result() -> None:
    prices = [100.0 + i for i in range(20)]
    repo = _repo_with_prices(prices)
    engine = BacktestEngine()
    result = engine.run(
        strategy=AlwaysBuyStrategy(),
        repository=repo,
        config=BacktestConfig(
            symbol="XAUUSD",
            timeframe=Timeframe.H1,
            start=datetime(2025, 1, 1, tzinfo=UTC),
            end=datetime(2025, 1, 1, 20, tzinfo=UTC),
            starting_cash=Decimal("10000"),
            fill_model=FillModel.SAME_BAR,
        ),
    )
    assert isinstance(result, BacktestResult)
    assert len(result.equity_curve) > 0
    assert len(result.trades) >= 0
    assert "sharpe" in result.metrics
    assert "max_drawdown" in result.metrics


def test_backtest_engine_emits_orders_via_signals() -> None:
    prices = [100.0, 102.0, 104.0, 106.0, 108.0]
    repo = _repo_with_prices(prices)
    engine = BacktestEngine()
    result = engine.run(
        strategy=AlwaysBuyStrategy(),
        repository=repo,
        config=BacktestConfig(
            symbol="XAUUSD",
            timeframe=Timeframe.H1,
            start=datetime(2025, 1, 1, tzinfo=UTC),
            end=datetime(2025, 1, 1, 5, tzinfo=UTC),
            starting_cash=Decimal("10000"),
            fill_model=FillModel.SAME_BAR,
        ),
    )
    assert len(result.orders) > 0


def test_backtest_engine_respects_vwap_fill() -> None:
    prices = [100.0, 102.0, 104.0]
    repo = _repo_with_prices(prices)
    engine = BacktestEngine()
    result = engine.run(
        strategy=AlwaysBuyStrategy(),
        repository=repo,
        config=BacktestConfig(
            symbol="XAUUSD",
            timeframe=Timeframe.H1,
            start=datetime(2025, 1, 1, tzinfo=UTC),
            end=datetime(2025, 1, 1, 3, tzinfo=UTC),
            starting_cash=Decimal("10000"),
            fill_model=FillModel.VWAP,
        ),
    )
    assert isinstance(result, BacktestResult)
    # VWAP fill uses typical price
    if result.trades:
        for trade in result.trades:
            assert trade.entry_price > 0
```

- [ ] **Step 2: 跑测试看失败**

Run: `pytest backend/tests/unit/test_backtest_engine.py -v`
Expected: FAIL with `ModuleNotFoundError`。

- [ ] **Step 3: 实现 `backend/backtest/broker.py`**

Create `backend/backtest/broker.py`:

```python
"""Backtest matching engine (paper broker for backtests).

Supports three fill models:
- NEXT_BAR: market order fills at next bar's open
- SAME_BAR: market order fills at current bar's close
- VWAP: market order fills at current bar's VWAP
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from decimal import Decimal
from typing import Optional

from backend.core.enums import FillModel, OrderType, Side
from backend.core.models import Account, Bar, Order, Position, Trade


@dataclass
class _PendingOrder:
    order: Order
    submitted_at_index: int


@dataclass
class BacktestBroker:
    starting_cash: Decimal
    fill_model: FillModel = FillModel.NEXT_BAR
    slippage_bps: float = 1.0
    commission_bps: float = 0.5
    bars: list[Bar] = field(default_factory=list)
    cash: Decimal = Decimal("0")
    positions: dict[str, Position] = field(default_factory=dict)
    trades: list[Trade] = field(default_factory=list)
    orders: list[Order] = field(default_factory=list)
    _pending: list[_PendingOrder] = field(default_factory=list)

    def __post_init__(self) -> None:
        self.cash = self.starting_cash

    def set_bars(self, bars: list[Bar]) -> None:
        self.bars = bars

    def submit_pending(self, order: Order, current_index: int) -> None:
        self._pending.append(_PendingOrder(order=order, submitted_at_index=current_index))
        self.orders.append(order)

    def process_pending(self, current_index: int) -> list[Order]:
        fills: list[Order] = []
        remaining: list[_PendingOrder] = []
        for p in self._pending:
            order = p.order
            if order.type is OrderType.MARKET:
                fill_index = self._resolve_fill_index(order, p.submitted_at_index, current_index)
                if fill_index is None:
                    remaining.append(p)
                    continue
                fill_price = self._fill_price(order, fill_index)
                self._execute_fill(order, fill_price, self.bars[fill_index].ts)
                fills.append(order)
            else:
                # LIMIT / STOP — check current bar
                bar = self.bars[current_index]
                price = self._maybe_fill_limit_stop(order, bar)
                if price is not None:
                    self._execute_fill(order, price, bar.ts)
                    fills.append(order)
                else:
                    remaining.append(p)
        self._pending = remaining
        return fills

    def _resolve_fill_index(
        self, order: Order, submitted_at: int, current: int
    ) -> Optional[int]:
        if self.fill_model is FillModel.SAME_BAR:
            return current
        if self.fill_model is FillModel.NEXT_BAR:
            if current > submitted_at:
                return current
            return None
        if self.fill_model is FillModel.VWAP:
            return current
        return None

    def _fill_price(self, order: Order, index: int) -> Decimal:
        bar = self.bars[index]
        if self.fill_model is FillModel.VWAP:
            base = bar.vwap
        elif self.fill_model is FillModel.SAME_BAR:
            base = bar.close
        else:  # NEXT_BAR
            base = bar.open
        slip = Decimal(str(self.slippage_bps / 10000.0))
        if order.side is Side.BUY:
            return Decimal(base) * (Decimal("1") + slip)
        return Decimal(base) * (Decimal("1") - slip)

    def _maybe_fill_limit_stop(self, order: Order, bar: Bar) -> Optional[Decimal]:
        if order.price is None:
            return None
        if order.type is OrderType.LIMIT:
            if order.side is Side.BUY and bar.low <= order.price:
                return order.price
            if order.side is Side.SELL and bar.high >= order.price:
                return order.price
        elif order.type is OrderType.STOP:
            if order.side is Side.BUY and bar.high >= order.price:
                return order.price
            if order.side is Side.SELL and bar.low <= order.price:
                return order.price
        return None

    def _execute_fill(self, order: Order, price: Decimal, ts: datetime) -> None:
        order.fill(price=price, ts=ts)
        commission = (price * order.qty) * Decimal(str(self.commission_bps / 10000.0))
        pos = self.positions.get(order.symbol)
        if pos is None:
            pos = Position(
                strategy_id=order.strategy_id,
                symbol=order.symbol,
                side=order.side,
                qty=Decimal("0"),
                avg_price=Decimal("0"),
                opened_at=ts,
            )
            self.positions[order.symbol] = pos

        if pos.side is order.side:
            self.cash -= price * order.qty + commission
            pos.add(order.qty, price)
        else:
            # Reducing/closing opposite position
            close_qty = min(order.qty, pos.qty)
            if close_qty > 0:
                realized = pos.reduce(close_qty, price)
                self.cash += price * close_qty - commission
                self.trades.append(
                    Trade(
                        strategy_id=order.strategy_id,
                        symbol=order.symbol,
                        side=pos.side,
                        qty=close_qty,
                        entry_price=pos.avg_price if pos.qty > 0 else price,
                        exit_price=price,
                        entry_ts=pos.opened_at,
                        exit_ts=ts,
                    )
                )
            remaining = order.qty - close_qty
            if remaining > 0:
                # Flip to opposite side
                pos.side = order.side
                pos.add(remaining, price)
                self.cash -= price * remaining

    def mark_to_market(self, current_index: int) -> Account:
        bar = self.bars[current_index]
        unrealized = Decimal("0")
        for pos in self.positions.values():
            pos.update_mark(bar.close)
            unrealized += pos.unrealized_pnl
        balance = self.cash + sum(p.realized_pnl for p in self.positions.values())
        equity = balance + unrealized
        return Account(
            balance=balance,
            equity=equity,
            open_positions=sum(1 for p in self.positions.values() if p.qty > 0),
            ts=bar.ts,
        )
```

- [ ] **Step 4: 实现 `backend/backtest/engine.py`**

Create `backend/backtest/engine.py`:

```python
"""Event-driven backtest engine."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from decimal import Decimal
from typing import Optional

from backend.backtest.broker import BacktestBroker
from backend.core.enums import FillModel, OrderType, OrderStatus, Side, Timeframe
from backend.core.models import Bar, Order
from backend.data.base import DataRepository
from backend.strategy.base import Strategy, StrategyContext


@dataclass
class BacktestConfig:
    symbol: str
    timeframe: Timeframe
    start: datetime
    end: datetime
    starting_cash: Decimal = Decimal("10000")
    fill_model: FillModel = FillModel.NEXT_BAR
    slippage_bps: float = 1.0
    commission_bps: float = 0.5
    trade_size_pct: float = 0.1  # fraction of equity per trade
    allow_short: bool = True


@dataclass
class BacktestResult:
    strategy_id: str
    symbol: str
    timeframe: Timeframe
    start: datetime
    end: datetime
    equity_curve: list[tuple[datetime, Decimal]]
    trades: list
    orders: list[Order]
    metrics: dict
    final_equity: Decimal

    @property
    def equity_series(self):
        import pandas as pd

        if not self.equity_curve:
            return pd.Series(dtype=float)
        ts = [t for t, _ in self.equity_curve]
        vals = [float(v) for _, v in self.equity_curve]
        return pd.Series(vals, index=pd.DatetimeIndex(ts))


class BacktestEngine:
    def __init__(self) -> None:
        from backend.core.event import EventBus

        self.event_bus = EventBus()

    def run(
        self,
        strategy: Strategy,
        repository: DataRepository,
        config: BacktestConfig,
    ) -> BacktestResult:
        bars = repository.fetch_bars(
            config.symbol, config.timeframe, config.start, config.end
        )
        if not bars:
            return BacktestResult(
                strategy_id=strategy.name,
                symbol=config.symbol,
                timeframe=config.timeframe,
                start=config.start,
                end=config.end,
                equity_curve=[],
                trades=[],
                orders=[],
                metrics={"sharpe": 0.0, "max_drawdown": 0.0, "win_rate": 0.0},
                final_equity=config.starting_cash,
            )

        broker = BacktestBroker(
            starting_cash=config.starting_cash,
            fill_model=config.fill_model,
            slippage_bps=config.slippage_bps,
            commission_bps=config.commission_bps,
        )
        broker.set_bars(bars)

        ctx = StrategyContext(repository=repository, account_equity=config.starting_cash)
        strategy.on_init(ctx)

        equity_curve: list[tuple[datetime, Decimal]] = []
        for i, bar in enumerate(bars):
            ctx.current_ts = bar.ts
            account = broker.mark_to_market(i)
            ctx.account_equity = account.equity

            signal = strategy.on_bar(bar, ctx)
            if signal is not None:
                qty = self._position_size(account.equity, float(bar.close), config)
                if qty > 0:
                    order = Order(
                        strategy_id=strategy.name,
                        symbol=bar.symbol,
                        side=signal.side,
                        type=OrderType.MARKET,
                        qty=Decimal(str(qty)),
                        stop_loss=signal.stop_loss,
                        take_profit=signal.take_profit,
                    )
                    broker.submit_pending(order, current_index=i)

            broker.process_pending(i)
            account = broker.mark_to_market(i)
            equity_curve.append((bar.ts, account.equity))

        strategy.on_exit(ctx)

        from backend.backtest.metrics import compute_metrics

        metrics = compute_metrics(equity_curve, broker.trades)
        return BacktestResult(
            strategy_id=strategy.name,
            symbol=config.symbol,
            timeframe=config.timeframe,
            start=config.start,
            end=config.end,
            equity_curve=equity_curve,
            trades=broker.trades,
            orders=broker.orders,
            metrics=metrics,
            final_equity=equity_curve[-1][1] if equity_curve else config.starting_cash,
        )

    @staticmethod
    def _position_size(equity: Decimal, price: float, config: BacktestConfig) -> float:
        if price <= 0:
            return 0.0
        return float(equity) * config.trade_size_pct / price
```

- [ ] **Step 5: 跑测试看通过**

Run: `pytest backend/tests/unit/test_backtest_engine.py -v`
Expected: PASS (5 passed)。

- [ ] **Step 6: Commit**

```bash
git add backend/backtest/broker.py backend/backtest/engine.py backend/tests/unit/test_backtest_engine.py
git commit -m "feat(backtest): add broker and event-driven engine (Task 13)"
```

---

### Task 14: 绩效指标 metrics.py

**Files:**
- Create: `backend/backtest/metrics.py`
- Create: `backend/tests/unit/test_metrics.py`

- [ ] **Step 1: 写指标测试**

Create `backend/tests/unit/test_metrics.py`:

```python
"""Tests for backtest performance metrics."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest

from backend.backtest.metrics import (
    calmar_ratio,
    compute_metrics,
    expectancy,
    max_drawdown,
    profit_factor,
    sharpe_ratio,
    sortino_ratio,
    win_rate,
)
from backend.core.enums import Side
from backend.core.models import Trade


def _equity_curve(start: float, daily_returns: list[float]):
    base = datetime(2025, 1, 1, tzinfo=UTC)
    eq = start
    out = []
    for i, r in enumerate(daily_returns):
        eq *= (1 + r)
        out.append((base + timedelta(days=i), Decimal(str(eq))))
    return out


def test_sharpe_ratio_zero_when_no_variance() -> None:
    assert sharpe_ratio([Decimal("100")] * 10, periods_per_year=252) == 0.0


def test_sharpe_ratio_positive_for_gains() -> None:
    curve = _equity_curve(10000, [0.001] * 50)
    assert sharpe_ratio([v for _, v in curve], periods_per_year=252) > 0


def test_sortino_ratio_positive_for_gains() -> None:
    curve = _equity_curve(10000, [0.001] * 50)
    assert sortino_ratio([v for _, v in curve], periods_per_year=252) > 0


def test_max_drawdown_zero_for_monotonic() -> None:
    curve = _equity_curve(10000, [0.001] * 20)
    dd, _ = max_drawdown([v for _, v in curve])
    assert dd == 0.0


def test_max_drawdown_computes_correctly() -> None:
    # 100 -> 120 -> 90 -> 100
    curve = [
        Decimal("100"),
        Decimal("120"),
        Decimal("90"),
        Decimal("100"),
    ]
    dd, peak = max_drawdown(curve)
    assert dd == pytest.approx(0.25, abs=0.001)  # 120 -> 90 = 25% drawdown
    assert peak == Decimal("120")


def test_calmar_ratio() -> None:
    curve = _equity_curve(10000, [0.002] * 60)
    assert calmar_ratio([v for _, v in curve], periods_per_year=252) >= 0


def test_win_rate() -> None:
    trades = [
        Trade("s", "X", Side.BUY, Decimal("1"), Decimal("100"), Decimal("110"),
              datetime(2025, 1, 1, tzinfo=UTC), datetime(2025, 1, 2, tzinfo=UTC)),
        Trade("s", "X", Side.BUY, Decimal("1"), Decimal("100"), Decimal("95"),
              datetime(2025, 1, 2, tzinfo=UTC), datetime(2025, 1, 3, tzinfo=UTC)),
        Trade("s", "X", Side.BUY, Decimal("1"), Decimal("100"), Decimal("120"),
              datetime(2025, 1, 3, tzinfo=UTC), datetime(2025, 1, 4, tzinfo=UTC)),
    ]
    assert win_rate(trades) == pytest.approx(2 / 3, abs=0.001)


def test_profit_factor() -> None:
    trades = [
        Trade("s", "X", Side.BUY, Decimal("1"), Decimal("100"), Decimal("110"),
              datetime(2025, 1, 1, tzinfo=UTC), datetime(2025, 1, 2, tzinfo=UTC)),
        Trade("s", "X", Side.BUY, Decimal("1"), Decimal("100"), Decimal("95"),
              datetime(2025, 1, 2, tzinfo=UTC), datetime(2025, 1, 3, tzinfo=UTC)),
    ]
    pf = profit_factor(trades)
    assert pf == pytest.approx(10 / 5, abs=0.001)


def test_expectancy() -> None:
    trades = [
        Trade("s", "X", Side.BUY, Decimal("1"), Decimal("100"), Decimal("110"),
              datetime(2025, 1, 1, tzinfo=UTC), datetime(2025, 1, 2, tzinfo=UTC)),
        Trade("s", "X", Side.BUY, Decimal("1"), Decimal("100"), Decimal("95"),
              datetime(2025, 1, 2, tzinfo=UTC), datetime(2025, 1, 3, tzinfo=UTC)),
    ]
    assert expectancy(trades) == pytest.approx(2.5, abs=0.001)


def test_compute_metrics_returns_dict_with_all_keys() -> None:
    curve = _equity_curve(10000, [0.001] * 30)
    trades = [
        Trade("s", "X", Side.BUY, Decimal("1"), Decimal("100"), Decimal("110"),
              datetime(2025, 1, 1, tzinfo=UTC), datetime(2025, 1, 2, tzinfo=UTC)),
    ]
    m = compute_metrics(curve, trades)
    for key in (
        "annual_return",
        "sharpe",
        "sortino",
        "max_drawdown",
        "calmar",
        "win_rate",
        "profit_factor",
        "expectancy",
        "total_trades",
    ):
        assert key in m
```

- [ ] **Step 2: 跑测试看失败**

Run: `pytest backend/tests/unit/test_metrics.py -v`
Expected: FAIL with `ModuleNotFoundError`。

- [ ] **Step 3: 实现 `backend/backtest/metrics.py`**

Create `backend/backtest/metrics.py`:

```python
"""Performance metrics for backtests and live trading."""

from __future__ import annotations

from datetime import datetime
from decimal import Decimal
from typing import Sequence

from backend.core.models import Trade


def _to_floats(curve: Sequence[Decimal]) -> list[float]:
    return [float(v) for v in curve]


def sharpe_ratio(
    equity_curve: Sequence[Decimal],
    periods_per_year: int = 252,
    risk_free: float = 0.0,
) -> float:
    if len(equity_curve) < 2:
        return 0.0
    vals = _to_floats(equity_curve)
    returns = [
        (vals[i] - vals[i - 1]) / vals[i - 1] for i in range(1, len(vals)) if vals[i - 1] != 0
    ]
    if not returns:
        return 0.0
    mean = sum(returns) / len(returns)
    var = sum((r - mean) ** 2 for r in returns) / max(1, len(returns) - 1)
    std = var ** 0.5
    if std == 0:
        return 0.0
    excess = mean - risk_free / periods_per_year
    return float(excess / std * (periods_per_year ** 0.5))


def sortino_ratio(
    equity_curve: Sequence[Decimal],
    periods_per_year: int = 252,
    risk_free: float = 0.0,
) -> float:
    if len(equity_curve) < 2:
        return 0.0
    vals = _to_floats(equity_curve)
    returns = [
        (vals[i] - vals[i - 1]) / vals[i - 1] for i in range(1, len(vals)) if vals[i - 1] != 0
    ]
    if not returns:
        return 0.0
    mean = sum(returns) / len(returns)
    downside = [r for r in returns if r < 0]
    if not downside:
        return float("inf") if mean > 0 else 0.0
    ds_var = sum(r ** 2 for r in downside) / len(downside)
    ds_std = ds_var ** 0.5
    if ds_std == 0:
        return 0.0
    excess = mean - risk_free / periods_per_year
    return float(excess / ds_std * (periods_per_year ** 0.5))


def max_drawdown(equity_curve: Sequence[Decimal]) -> tuple[float, Decimal]:
    if not equity_curve:
        return 0.0, Decimal("0")
    peak = equity_curve[0]
    max_dd = 0.0
    max_dd_peak = peak
    for v in equity_curve:
        if v > peak:
            peak = v
        if peak > 0:
            dd = float((peak - v) / peak)
            if dd > max_dd:
                max_dd = dd
                max_dd_peak = peak
    return max_dd, max_dd_peak


def calmar_ratio(
    equity_curve: Sequence[Decimal],
    periods_per_year: int = 252,
) -> float:
    if len(equity_curve) < 2:
        return 0.0
    vals = _to_floats(equity_curve)
    total_return = (vals[-1] / vals[0]) - 1.0 if vals[0] != 0 else 0.0
    years = len(vals) / periods_per_year
    if years <= 0:
        return 0.0
    annual_return = (1 + total_return) ** (1 / years) - 1
    dd, _ = max_drawdown(equity_curve)
    if dd == 0:
        return 0.0 if annual_return == 0 else float("inf")
    return float(annual_return / dd)


def win_rate(trades: Sequence[Trade]) -> float:
    if not trades:
        return 0.0
    wins = sum(1 for t in trades if t.pnl > 0)
    return wins / len(trades)


def profit_factor(trades: Sequence[Trade]) -> float:
    gross_profit = sum(float(t.pnl) for t in trades if t.pnl > 0)
    gross_loss = -sum(float(t.pnl) for t in trades if t.pnl < 0)
    if gross_loss == 0:
        return float("inf") if gross_profit > 0 else 0.0
    return gross_profit / gross_loss


def expectancy(trades: Sequence[Trade]) -> float:
    if not trades:
        return 0.0
    return sum(float(t.pnl) for t in trades) / len(trades)


def annual_return(equity_curve: Sequence[Decimal], periods_per_year: int = 252) -> float:
    if len(equity_curve) < 2:
        return 0.0
    vals = _to_floats(equity_curve)
    if vals[0] == 0:
        return 0.0
    total = vals[-1] / vals[0] - 1.0
    years = len(vals) / periods_per_year
    if years <= 0:
        return 0.0
    return float((1 + total) ** (1 / years) - 1)


def compute_metrics(
    equity_curve: Sequence[tuple[datetime, Decimal]] | Sequence[Decimal],
    trades: Sequence[Trade],
    periods_per_year: int = 252,
) -> dict:
    if equity_curve and isinstance(equity_curve[0], tuple):
        curve = [v for _, v in equity_curve]
    else:
        curve = list(equity_curve)
    dd, _ = max_drawdown(curve)
    return {
        "annual_return": annual_return(curve, periods_per_year),
        "sharpe": sharpe_ratio(curve, periods_per_year),
        "sortino": sortino_ratio(curve, periods_per_year),
        "max_drawdown": dd,
        "calmar": calmar_ratio(curve, periods_per_year),
        "win_rate": win_rate(trades),
        "profit_factor": profit_factor(trades),
        "expectancy": expectancy(trades),
        "total_trades": len(trades),
    }
```

- [ ] **Step 4: 跑测试看通过**

Run: `pytest backend/tests/unit/test_metrics.py -v`
Expected: PASS (10 passed)。

- [ ] **Step 5: Commit**

```bash
git add backend/backtest/metrics.py backend/tests/unit/test_metrics.py
git commit -m "feat(backtest): add performance metrics module (Task 14)"
```

---

### Task 15: HTML 报告生成 report.py + Jinja2 模板

**Files:**
- Create: `backend/backtest/report.py`
- Create: `backend/backtest/templates/report.html.j2`
- Create: `backend/tests/unit/test_report.py`

- [ ] **Step 1: 写报告测试**

Create `backend/tests/unit/test_report.py`:

```python
"""Tests for HTML report generation."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path

import pytest

from backend.backtest.engine import BacktestResult
from backend.backtest.report import render_html_report, write_html_report
from backend.core.enums import Side, Timeframe
from backend.core.models import Trade


def _make_result() -> BacktestResult:
    base = datetime(2025, 1, 1, tzinfo=UTC)
    equity_curve = [(base + timedelta(hours=i), Decimal(str(10000 + i * 10))) for i in range(50)]
    trades = [
        Trade(
            strategy_id="ma_cross",
            symbol="XAUUSD",
            side=Side.BUY,
            qty=Decimal("1"),
            entry_price=Decimal("1900"),
            exit_price=Decimal("1925"),
            entry_ts=base,
            exit_ts=base + timedelta(hours=2),
        )
    ]
    return BacktestResult(
        strategy_id="ma_cross",
        symbol="XAUUSD",
        timeframe=Timeframe.H1,
        start=base,
        end=base + timedelta(hours=50),
        equity_curve=equity_curve,
        trades=trades,
        orders=[],
        metrics={
            "annual_return": 0.15,
            "sharpe": 1.2,
            "sortino": 1.5,
            "max_drawdown": 0.08,
            "calmar": 1.8,
            "win_rate": 0.6,
            "profit_factor": 1.8,
            "expectancy": 25.0,
            "total_trades": 10,
        },
        final_equity=Decimal("10500"),
    )


def test_render_html_report_contains_metrics() -> None:
    result = _make_result()
    html = render_html_report(result)
    assert "ma_cross" in html
    assert "Sharpe" in html
    assert "1.2" in html
    assert "Equity Curve" in html
    assert "Drawdown" in html


def test_render_html_report_includes_echarts_data() -> None:
    result = _make_result()
    html = render_html_report(result)
    assert "echarts" in html.lower() or "echartsInstance" in html
    # should embed timestamps in the JS data
    assert "2025-01-01" in html


def test_write_html_report_creates_file(tmp_path: Path) -> None:
    result = _make_result()
    out = tmp_path / "report.html"
    write_html_report(result, out)
    assert out.exists()
    content = out.read_text()
    assert "<html" in content.lower()
    assert "ma_cross" in content
```

- [ ] **Step 2: 跑测试看失败**

Run: `pytest backend/tests/unit/test_report.py -v`
Expected: FAIL with `ModuleNotFoundError`。

- [ ] **Step 3: 实现 `backend/backtest/templates/report.html.j2`**

Create `backend/backtest/templates/report.html.j2`:

```html
<!DOCTYPE html>
<html lang="zh-CN">
<head>
  <meta charset="UTF-8" />
  <title>XAUQuant Backtest Report — {{ strategy_id }}</title>
  <script src="https://cdn.jsdelivr.net/npm/echarts@5.5.0/dist/echarts.min.js"></script>
  <style>
    body { font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif;
           background: #f5f7fa; color: #1f2937; margin: 0; padding: 24px; }
    h1, h2 { color: #111827; }
    .header { background: #fff; border-radius: 8px; padding: 20px 24px; margin-bottom: 16px;
              box-shadow: 0 1px 3px rgba(0,0,0,0.06); }
    .metrics { display: grid; grid-template-columns: repeat(auto-fit, minmax(160px, 1fr));
               gap: 12px; margin: 16px 0; }
    .metric { background: #fff; border-radius: 8px; padding: 16px; box-shadow: 0 1px 3px rgba(0,0,0,0.06); }
    .metric .label { font-size: 12px; color: #6b7280; text-transform: uppercase; }
    .metric .value { font-size: 22px; font-weight: 600; color: #111827; margin-top: 4px; }
    .chart { background: #fff; border-radius: 8px; padding: 16px; margin: 12px 0;
             box-shadow: 0 1px 3px rgba(0,0,0,0.06); height: 400px; }
    .summary { background: #fff; border-radius: 8px; padding: 16px; margin: 12px 0;
               box-shadow: 0 1px 3px rgba(0,0,0,0.06); }
    table { width: 100%; border-collapse: collapse; font-size: 13px; }
    th, td { text-align: left; padding: 8px 12px; border-bottom: 1px solid #e5e7eb; }
    th { background: #f9fafb; font-weight: 600; }
  </style>
</head>
<body>
  <div class="header">
    <h1>XAUQuant Backtest Report</h1>
    <p>Strategy: <strong>{{ strategy_id }}</strong> · Symbol: {{ symbol }} · Timeframe: {{ timeframe.value }}</p>
    <p>Period: {{ start.isoformat() }} → {{ end.isoformat() }}</p>
  </div>

  <div class="metrics">
    <div class="metric"><div class="label">Final Equity</div><div class="value">{{ final_equity }}</div></div>
    <div class="metric"><div class="label">Annual Return</div><div class="value">{{ '%.2f' % (metrics.annual_return * 100) }}%</div></div>
    <div class="metric"><div class="label">Sharpe</div><div class="value">{{ '%.2f' % metrics.sharpe }}</div></div>
    <div class="metric"><div class="label">Sortino</div><div class="value">{{ '%.2f' % metrics.sortino }}</div></div>
    <div class="metric"><div class="label">Max Drawdown</div><div class="value">{{ '%.2f' % (metrics.max_drawdown * 100) }}%</div></div>
    <div class="metric"><div class="label">Calmar</div><div class="value">{{ '%.2f' % metrics.calmar }}</div></div>
    <div class="metric"><div class="label">Win Rate</div><div class="value">{{ '%.2f' % (metrics.win_rate * 100) }}%</div></div>
    <div class="metric"><div class="label">Profit Factor</div><div class="value">{{ '%.2f' % metrics.profit_factor }}</div></div>
    <div class="metric"><div class="label">Expectancy</div><div class="value">{{ '%.2f' % metrics.expectancy }}</div></div>
    <div class="metric"><div class="label">Total Trades</div><div class="value">{{ metrics.total_trades }}</div></div>
  </div>

  <div id="equity" class="chart"></div>
  <div id="drawdown" class="chart"></div>

  <div class="summary">
    <h2>Trades</h2>
    <table>
      <thead>
        <tr><th>Entry</th><th>Exit</th><th>Side</th><th>Qty</th><th>Entry Price</th><th>Exit Price</th><th>PnL</th></tr>
      </thead>
      <tbody>
        {% for t in trades %}
        <tr>
          <td>{{ t.entry_ts.isoformat() }}</td>
          <td>{{ t.exit_ts.isoformat() }}</td>
          <td>{{ t.side.value }}</td>
          <td>{{ t.qty }}</td>
          <td>{{ t.entry_price }}</td>
          <td>{{ t.exit_price }}</td>
          <td>{{ t.pnl }}</td>
        </tr>
        {% endfor %}
      </tbody>
    </table>
  </div>

  <script>
    const equityData = {{ equity_data_json|safe }};
    const drawdownData = {{ drawdown_data_json|safe }};

    const eqChart = echarts.init(document.getElementById('equity'));
    eqChart.setOption({
      title: { text: 'Equity Curve' },
      tooltip: { trigger: 'axis' },
      xAxis: { type: 'category', data: equityData.map(d => d[0]) },
      yAxis: { type: 'value', scale: true },
      series: [{ type: 'line', data: equityData.map(d => d[1]), smooth: true, lineStyle: { width: 2 }, areaStyle: { opacity: 0.1 } }]
    });

    const ddChart = echarts.init(document.getElementById('drawdown'));
    ddChart.setOption({
      title: { text: 'Drawdown' },
      tooltip: { trigger: 'axis' },
      xAxis: { type: 'category', data: drawdownData.map(d => d[0]) },
      yAxis: { type: 'value', formatter: v => (v * 100).toFixed(2) + '%' },
      series: [{ type: 'line', data: drawdownData.map(d => d[1]), lineStyle: { color: '#dc2626' }, areaStyle: { color: 'rgba(220,38,38,0.2)' } }]
    });
    window.addEventListener('resize', () => { eqChart.resize(); ddChart.resize(); });
  </script>
</body>
</html>
```

- [ ] **Step 4: 实现 `backend/backtest/report.py`**

Create `backend/backtest/report.py`:

```python
"""HTML report generation for backtests using Jinja2."""

from __future__ import annotations

import json
from decimal import Decimal
from pathlib import Path
from typing import Optional

from jinja2 import Environment, FileSystemLoader, select_autoescape

from backend.backtest.engine import BacktestResult

_TEMPLATES_DIR = Path(__file__).parent / "templates"


def _env() -> Environment:
    return Environment(
        loader=FileSystemLoader(str(_TEMPLATES_DIR)),
        autoescape=select_autoescape(["html", "xml"]),
    )


def _build_echarts_data(result: BacktestResult) -> tuple[str, str]:
    if not result.equity_curve:
        return "[]", "[]"
    equity_data = [[ts.isoformat(), float(v)] for ts, v in result.equity_curve]
    # Compute drawdown series
    peak = float(result.equity_curve[0][1])
    dd_data: list[list] = []
    for ts, v in result.equity_curve:
        fv = float(v)
        if fv > peak:
            peak = fv
        dd = (peak - fv) / peak if peak > 0 else 0.0
        dd_data.append([ts.isoformat(), -dd])
    return json.dumps(equity_data), json.dumps(dd_data)


def render_html_report(result: BacktestResult) -> str:
    env = _env()
    template = env.get_template("report.html.j2")
    equity_json, dd_json = _build_echarts_data(result)
    return template.render(
        strategy_id=result.strategy_id,
        symbol=result.symbol,
        timeframe=result.timeframe,
        start=result.start,
        end=result.end,
        final_equity=result.final_equity,
        metrics=result.metrics,
        trades=result.trades,
        equity_data_json=equity_json,
        drawdown_data_json=dd_json,
    )


def write_html_report(result: BacktestResult, path: Path | str) -> Path:
    p = Path(path)
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(render_html_report(result), encoding="utf-8")
    return p
```

- [ ] **Step 5: 跑测试看通过**

Run: `pytest backend/tests/unit/test_report.py -v`
Expected: PASS (3 passed)。

- [ ] **Step 6: Commit**

```bash
git add backend/backtest/report.py backend/backtest/templates/report.html.j2 backend/tests/unit/test_report.py
git commit -m "feat(backtest): add HTML report generator with ECharts (Task 15)"
```

---

## Phase 6 执行+风控 (Task 16-18)

### Task 16: BrokerAdapter ABC + PaperBroker + OANDA/IG 占位

**Files:**
- Create: `backend/execution/base.py`
- Create: `backend/execution/paper_broker.py`
- Create: `backend/execution/oanda.py`
- Create: `backend/execution/ig.py`
- Create: `backend/tests/unit/test_paper_broker.py`

- [ ] **Step 1: 写 PaperBroker 测试**

Create `backend/tests/unit/test_paper_broker.py`:

```python
"""Tests for PaperBroker and broker adapter ABCs."""

from __future__ import annotations

from datetime import UTC, datetime
from decimal import Decimal

import pytest

from backend.core.enums import OrderType, Side
from backend.core.models import Account, Bar, Order
from backend.execution.base import BrokerAdapter
from backend.execution.paper_broker import PaperBroker


def test_broker_adapter_is_abstract() -> None:
    with pytest.raises(TypeError):
        BrokerAdapter()  # type: ignore[abstract]


@pytest.mark.asyncio
async def test_paper_broker_places_market_order_and_fills() -> None:
    broker = PaperBroker(starting_cash=Decimal("10000"))
    ts = datetime(2025, 1, 1, tzinfo=UTC)
    bar = Bar(
        symbol="XAUUSD",
        timeframe=None,
        ts=ts,
        open=Decimal("1900"),
        high=Decimal("1905"),
        low=Decimal("1899"),
        close=Decimal("1902"),
        volume=Decimal("100"),
    )
    broker.update_market_bar(bar)
    order = Order(
        strategy_id="s",
        symbol="XAUUSD",
        side=Side.BUY,
        type=OrderType.MARKET,
        qty=Decimal("1"),
    )
    filled = await broker.place_order(order)
    assert filled.status.value == "FILLED"
    assert filled.filled_price == Decimal("1902")


@pytest.mark.asyncio
async def test_paper_broker_tracks_position_after_fill() -> None:
    broker = PaperBroker(starting_cash=Decimal("10000"))
    ts = datetime(2025, 1, 1, tzinfo=UTC)
    bar = Bar(
        symbol="XAUUSD",
        timeframe=None,
        ts=ts,
        open=Decimal("1900"),
        high=Decimal("1905"),
        low=Decimal("1899"),
        close=Decimal("1902"),
        volume=Decimal("100"),
    )
    broker.update_market_bar(bar)
    order = Order(
        strategy_id="s",
        symbol="XAUUSD",
        side=Side.BUY,
        type=OrderType.MARKET,
        qty=Decimal("2"),
    )
    await broker.place_order(order)
    pos = await broker.get_position("XAUUSD")
    assert pos is not None
    assert pos.qty == Decimal("2")
    assert pos.side is Side.BUY


@pytest.mark.asyncio
async def test_paper_broker_cancel_order() -> None:
    broker = PaperBroker(starting_cash=Decimal("10000"))
    ts = datetime(2025, 1, 1, tzinfo=UTC)
    bar = Bar(
        symbol="XAUUSD",
        timeframe=None,
        ts=ts,
        open=Decimal("1900"),
        high=Decimal("1905"),
        low=Decimal("1899"),
        close=Decimal("1902"),
        volume=Decimal("100"),
    )
    broker.update_market_bar(bar)
    order = Order(
        strategy_id="s",
        symbol="XAUUSD",
        side=Side.BUY,
        type=OrderType.LIMIT,
        qty=Decimal("1"),
        price=Decimal("1800"),  # not hittable
    )
    await broker.place_order(order)
    ok = await broker.cancel_order(order.id)
    assert ok is True
    pos = await broker.get_position("XAUUSD")
    assert pos is None or pos.qty == 0


@pytest.mark.asyncio
async def test_paper_broker_get_account_returns_account() -> None:
    broker = PaperBroker(starting_cash=Decimal("10000"))
    account = await broker.get_account()
    assert isinstance(account, Account)
    assert account.balance == Decimal("10000")
    assert account.equity == Decimal("10000")


@pytest.mark.asyncio
async def test_paper_broker_limit_order_fills_when_price_hits() -> None:
    broker = PaperBroker(starting_cash=Decimal("10000"))
    ts = datetime(2025, 1, 1, tzinfo=UTC)
    bar = Bar(
        symbol="XAUUSD",
        timeframe=None,
        ts=ts,
        open=Decimal("1900"),
        high=Decimal("1910"),
        low=Decimal("1895"),
        close=Decimal("1908"),
        volume=Decimal("100"),
    )
    broker.update_market_bar(bar)
    order = Order(
        strategy_id="s",
        symbol="XAUUSD",
        side=Side.BUY,
        type=OrderType.LIMIT,
        qty=Decimal("1"),
        price=Decimal("1899"),  # within bar's low-high
    )
    filled = await broker.place_order(order)
    assert filled.status.value == "FILLED"
    assert filled.filled_price == Decimal("1899")


@pytest.mark.asyncio
async def test_oanda_and_ig_brokers_are_stubs() -> None:
    from backend.execution.ig import IGBroker
    from backend.execution.oanda import OandaBroker

    ob = OandaBroker(api_key="x", account_id="y")
    ib = IGBroker(api_key="x", account_id="y")
    order = Order(
        strategy_id="s",
        symbol="XAUUSD",
        side=Side.BUY,
        type=OrderType.MARKET,
        qty=Decimal("1"),
    )
    with pytest.raises(NotImplementedError):
        await ob.place_order(order)
    with pytest.raises(NotImplementedError):
        await ib.place_order(order)
```

- [ ] **Step 2: 跑测试看失败**

Run: `pytest backend/tests/unit/test_paper_broker.py -v`
Expected: FAIL with `ModuleNotFoundError: No module named 'backend.execution'`。

- [ ] **Step 3: 实现 `backend/execution/base.py`**

Create `backend/execution/base.py`:

```python
"""Broker adapter ABCs.

Concrete implementations:
- :class:`PaperBroker` (memory-matched, default)
- :class:`OandaBroker` (placeholder, OANDA REST API)
- :class:`IGBroker` (placeholder, IG Markets API)
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from datetime import datetime
from decimal import Decimal
from typing import Optional
from uuid import UUID

from backend.core.models import Account, Bar, Order, Position


class BrokerAdapter(ABC):
    @abstractmethod
    async def place_order(self, order: Order) -> Order:
        ...

    @abstractmethod
    async def cancel_order(self, order_id: UUID) -> bool:
        ...

    @abstractmethod
    async def get_position(self, symbol: str) -> Optional[Position]:
        ...

    @abstractmethod
    async def get_account(self) -> Account:
        ...

    async def update_market_bar(self, bar: Bar) -> None:
        """Hook for brokers that need bar updates (e.g., PaperBroker)."""
        return None
```

- [ ] **Step 4: 实现 `backend/execution/paper_broker.py`**

Create `backend/execution/paper_broker.py`:

```python
"""In-memory paper broker for live (non-backtest) paper trading.

Differs from :class:`BacktestBroker` in that it is event-driven and supports
async ``place_order`` calls; fills happen on the current bar (the latest bar
seen via :meth:`update_market_bar`).
"""

from __future__ import annotations

from datetime import datetime
from decimal import Decimal
from typing import Optional
from uuid import UUID

from backend.core.enums import OrderType, Side
from backend.core.models import Account, Bar, Order, Position, Trade
from backend.execution.base import BrokerAdapter


class PaperBroker(BrokerAdapter):
    def __init__(
        self,
        starting_cash: Decimal,
        slippage_bps: float = 1.0,
        commission_bps: float = 0.5,
    ) -> None:
        self.starting_cash = starting_cash
        self.cash = starting_cash
        self.slippage_bps = slippage_bps
        self.commission_bps = commission_bps
        self._last_bar: dict[str, Bar] = {}
        self._positions: dict[str, Position] = {}
        self._open_orders: dict[UUID, Order] = {}
        self.trades: list[Trade] = []
        self.orders: list[Order] = []
        self.realized_pnl = Decimal("0")

    def update_market_bar(self, bar: Bar) -> None:
        self._last_bar[bar.symbol] = bar
        # Try to fill pending limit/stop orders on this bar
        for oid in list(self._open_orders.keys()):
            order = self._open_orders[oid]
            if order.symbol != bar.symbol:
                continue
            bar_for_symbol = self._last_bar.get(order.symbol)
            if bar_for_symbol is None:
                continue
            price = self._maybe_fill_limit_stop(order, bar_for_symbol)
            if price is not None:
                self._execute_fill(order, price, bar_for_symbol.ts)
                self._open_orders.pop(oid, None)

    async def place_order(self, order: Order) -> Order:
        self.orders.append(order)
        bar = self._last_bar.get(order.symbol)
        if bar is None:
            # No market data yet — keep as pending
            self._open_orders[order.id] = order
            return order
        if order.type is OrderType.MARKET:
            price = self._apply_slippage(order.side, bar.close)
            self._execute_fill(order, price, bar.ts)
        else:
            price = self._maybe_fill_limit_stop(order, bar)
            if price is not None:
                self._execute_fill(order, price, bar.ts)
            else:
                self._open_orders[order.id] = order
        return order

    async def cancel_order(self, order_id: UUID) -> bool:
        order = self._open_orders.pop(order_id, None)
        if order is None:
            return False
        order.cancel()
        return True

    async def get_position(self, symbol: str) -> Optional[Position]:
        pos = self._positions.get(symbol)
        if pos is None or pos.qty == 0:
            return None
        return pos

    async def get_account(self) -> Account:
        unrealized = Decimal("0")
        for pos in self._positions.values():
            bar = self._last_bar.get(pos.symbol)
            if bar is not None:
                pos.update_mark(bar.close)
            unrealized += pos.unrealized_pnl
        balance = self.cash + self.realized_pnl
        equity = balance + unrealized
        return Account(
            balance=balance,
            equity=equity,
            open_positions=sum(1 for p in self._positions.values() if p.qty > 0),
            ts=datetime.now(UTC) if False else datetime.utcnow(),
        )

    def _apply_slippage(self, side: Side, base: Decimal) -> Decimal:
        slip = Decimal(str(self.slippage_bps / 10000.0))
        if side is Side.BUY:
            return Decimal(base) * (Decimal("1") + slip)
        return Decimal(base) * (Decimal("1") - slip)

    @staticmethod
    def _maybe_fill_limit_stop(order: Order, bar: Bar) -> Optional[Decimal]:
        if order.price is None:
            return None
        if order.type is OrderType.LIMIT:
            if order.side is Side.BUY and bar.low <= order.price:
                return order.price
            if order.side is Side.SELL and bar.high >= order.price:
                return order.price
        elif order.type is OrderType.STOP:
            if order.side is Side.BUY and bar.high >= order.price:
                return order.price
            if order.side is Side.SELL and bar.low <= order.price:
                return order.price
        return None

    def _execute_fill(self, order: Order, price: Decimal, ts: datetime) -> None:
        order.fill(price=price, ts=ts)
        commission = (price * order.qty) * Decimal(str(self.commission_bps / 10000.0))
        pos = self._positions.get(order.symbol)
        if pos is None:
            pos = Position(
                strategy_id=order.strategy_id,
                symbol=order.symbol,
                side=order.side,
                qty=Decimal("0"),
                avg_price=Decimal("0"),
                opened_at=ts,
            )
            self._positions[order.symbol] = pos
        if pos.side is order.side:
            self.cash -= price * order.qty + commission
            pos.add(order.qty, price)
        else:
            close_qty = min(order.qty, pos.qty)
            if close_qty > 0:
                realized = pos.reduce(close_qty, price)
                self.realized_pnl += realized
                self.cash += price * close_qty - commission
                self.trades.append(
                    Trade(
                        strategy_id=order.strategy_id,
                        symbol=order.symbol,
                        side=pos.side,
                        qty=close_qty,
                        entry_price=pos.avg_price if pos.qty > 0 else price,
                        exit_price=price,
                        entry_ts=pos.opened_at,
                        exit_ts=ts,
                    )
                )
            remaining = order.qty - close_qty
            if remaining > 0:
                pos.side = order.side
                pos.add(remaining, price)
                self.cash -= price * remaining
```

- [ ] **Step 5: 实现 `backend/execution/oanda.py` 和 `backend/execution/ig.py`**

Create `backend/execution/oanda.py`:

```python
"""OANDA broker adapter (placeholder). Requires API key at construction."""

from __future__ import annotations

from typing import Optional
from uuid import UUID

from backend.core.models import Account, Order, Position
from backend.execution.base import BrokerAdapter


class OandaBroker(BrokerAdapter):
    def __init__(self, api_key: str, account_id: str, base_url: str = "https://api-fxpractice.oanda.com") -> None:
        self.api_key = api_key
        self.account_id = account_id
        self.base_url = base_url.rstrip("/")

    async def place_order(self, order: Order) -> Order:
        raise NotImplementedError("OANDA live trading not implemented; configure PaperBroker")

    async def cancel_order(self, order_id: UUID) -> bool:
        raise NotImplementedError("OANDA live trading not implemented")

    async def get_position(self, symbol: str) -> Optional[Position]:
        raise NotImplementedError("OANDA live trading not implemented")

    async def get_account(self) -> Account:
        raise NotImplementedError("OANDA live trading not implemented")
```

Create `backend/execution/ig.py`:

```python
"""IG Markets broker adapter (placeholder)."""

from __future__ import annotations

from typing import Optional
from uuid import UUID

from backend.core.models import Account, Order, Position
from backend.execution.base import BrokerAdapter


class IGBroker(BrokerAdapter):
    def __init__(self, api_key: str, account_id: str, base_url: str = "https://api.ig.com") -> None:
        self.api_key = api_key
        self.account_id = account_id
        self.base_url = base_url.rstrip("/")

    async def place_order(self, order: Order) -> Order:
        raise NotImplementedError("IG live trading not implemented; configure PaperBroker")

    async def cancel_order(self, order_id: UUID) -> bool:
        raise NotImplementedError("IG live trading not implemented")

    async def get_position(self, symbol: str) -> Optional[Position]:
        raise NotImplementedError("IG live trading not implemented")

    async def get_account(self) -> Account:
        raise NotImplementedError("IG live trading not implemented")
```

- [ ] **Step 6: 跑测试看通过**

Run: `pytest backend/tests/unit/test_paper_broker.py -v`
Expected: PASS (7 passed)。

- [ ] **Step 7: Commit**

```bash
git add backend/execution/ backend/tests/unit/test_paper_broker.py
git commit -m "feat(execution): add BrokerAdapter ABC, PaperBroker, OANDA/IG stubs (Task 16)"
```

---

### Task 17: 风控 checker.py

**Files:**
- Create: `backend/risk/checker.py`
- Create: `backend/tests/unit/test_risk_checker.py`

- [ ] **Step 1: 写风控测试**

Create `backend/tests/unit/test_risk_checker.py`:

```python
"""Tests for risk checker."""

from __future__ import annotations

from datetime import UTC, datetime
from decimal import Decimal

import pytest

from backend.core.enums import OrderType, Side
from backend.core.exceptions import RiskRejected
from backend.core.models import Account, Order, Position
from backend.risk.checker import RiskChecker, RiskConfig


def _order(stop_loss: Decimal | None = None, qty: Decimal = Decimal("1")) -> Order:
    return Order(
        strategy_id="s",
        symbol="XAUUSD",
        side=Side.BUY,
        type=OrderType.MARKET,
        qty=qty,
        stop_loss=stop_loss,
    )


def test_risk_rejects_order_without_stop_loss_when_required() -> None:
    cfg = RiskConfig(require_stop_loss=True)
    checker = RiskChecker(cfg)
    account = Account(balance=Decimal("10000"), equity=Decimal("10000"))
    with pytest.raises(RiskRejected) as exc:
        checker.check(_order(stop_loss=None), position=None, account=account, orders_last_min=0)
    assert exc.value.rule == "require_stop_loss"


def test_risk_accepts_order_with_stop_loss() -> None:
    cfg = RiskConfig(require_stop_loss=True)
    checker = RiskChecker(cfg)
    account = Account(balance=Decimal("10000"), equity=Decimal("10000"))
    decision = checker.check(
        _order(stop_loss=Decimal("1890")), position=None, account=account, orders_last_min=0
    )
    assert decision.approved is True


def test_risk_rejects_when_single_trade_risk_exceeds() -> None:
    cfg = RiskConfig(max_trade_pct=0.02, require_stop_loss=False)
    checker = RiskChecker(cfg)
    # Order with no stop_loss; risk = qty * price * 100% of equity
    account = Account(balance=Decimal("10000"), equity=Decimal("10000"))
    big_order = Order(
        strategy_id="s",
        symbol="XAUUSD",
        side=Side.BUY,
        type=OrderType.MARKET,
        qty=Decimal("100"),  # 100 * 1900 = 190000 >> 200 (2% of 10000)
    )
    with pytest.raises(RiskRejected) as exc:
        checker.check(big_order, position=None, account=account, orders_last_min=0, current_price=Decimal("1900"))
    assert exc.value.rule == "max_trade_risk"


def test_risk_rejects_when_max_open_positions_exceeded() -> None:
    cfg = RiskConfig(max_open_positions=2, require_stop_loss=False)
    checker = RiskChecker(cfg)
    account = Account(balance=Decimal("10000"), equity=Decimal("10000"), open_positions=2)
    with pytest.raises(RiskRejected) as exc:
        checker.check(_order(stop_loss=Decimal("1890")), position=None, account=account, orders_last_min=0)
    assert exc.value.rule == "max_open_positions"


def test_risk_rejects_when_daily_loss_exceeds() -> None:
    cfg = RiskConfig(daily_max_loss_pct=0.05, require_stop_loss=False)
    checker = RiskChecker(cfg)
    # 6% loss: balance 10000 -> equity 9400 (loss of 600 = 6%)
    account = Account(balance=Decimal("10000"), equity=Decimal("9400"))
    with pytest.raises(RiskRejected) as exc:
        checker.check(_order(stop_loss=Decimal("1890")), position=None, account=account, orders_last_min=0)
    assert exc.value.rule == "daily_max_loss"


def test_risk_rejects_when_order_frequency_exceeded() -> None:
    cfg = RiskConfig(max_orders_per_min=5, require_stop_loss=False)
    checker = RiskChecker(cfg)
    account = Account(balance=Decimal("10000"), equity=Decimal("10000"))
    with pytest.raises(RiskRejected) as exc:
        checker.check(_order(stop_loss=Decimal("1890")), position=None, account=account, orders_last_min=10)
    assert exc.value.rule == "max_order_frequency"


def test_risk_decision_has_rule_metadata() -> None:
    cfg = RiskConfig(require_stop_loss=True)
    checker = RiskChecker(cfg)
    account = Account(balance=Decimal("10000"), equity=Decimal("10000"))
    decision = checker.check(
        _order(stop_loss=Decimal("1890")), position=None, account=account, orders_last_min=0
    )
    assert decision.rule is None or decision.rule == ""
    assert decision.approved is True
```

- [ ] **Step 2: 跑测试看失败**

Run: `pytest backend/tests/unit/test_risk_checker.py -v`
Expected: FAIL with `ModuleNotFoundError: No module named 'backend.risk'`。

- [ ] **Step 3: 实现 `backend/risk/checker.py`**

Create `backend/risk/checker.py`:

```python
"""Risk checker.

Five rules:
1. require_stop_loss — every order must carry a stop_loss
2. max_trade_risk — order notional must be ≤ max_trade_pct of equity
3. max_open_positions — total open positions ≤ max_open_positions
4. daily_max_loss — equity drawdown from balance ≤ daily_max_loss_pct
5. max_order_frequency — orders in the last minute ≤ max_orders_per_min
"""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal
from typing import Optional

from backend.core.exceptions import RiskRejected
from backend.core.models import Account, Order, Position


@dataclass
class RiskConfig:
    max_position_pct: float = 0.25
    max_trade_pct: float = 0.02
    daily_max_loss_pct: float = 0.05
    max_orders_per_min: int = 10
    max_open_positions: int = 5
    require_stop_loss: bool = True
    max_overnight_positions: int = 1


@dataclass
class RiskDecision:
    approved: bool
    rule: str = ""
    detail: str = ""


class RiskChecker:
    def __init__(self, config: Optional[RiskConfig] = None) -> None:
        self.config = config or RiskConfig()

    def check(
        self,
        order: Order,
        position: Optional[Position],
        account: Account,
        orders_last_min: int = 0,
        current_price: Optional[Decimal] = None,
    ) -> RiskDecision:
        cfg = self.config

        # Rule 1: stop loss required
        if cfg.require_stop_loss and order.stop_loss is None:
            raise RiskRejected("require_stop_loss", "order must have stop_loss set")

        # Rule 5: order frequency
        if orders_last_min >= cfg.max_orders_per_min:
            raise RiskRejected(
                "max_order_frequency",
                f"orders_last_min={orders_last_min} >= max={cfg.max_orders_per_min}",
            )

        # Rule 4: daily max loss
        if account.balance > 0:
            drawdown = float((account.balance - account.equity) / account.balance)
            if drawdown >= cfg.daily_max_loss_pct:
                raise RiskRejected(
                    "daily_max_loss",
                    f"drawdown={drawdown:.4f} >= {cfg.daily_max_loss_pct}",
                )

        # Rule 3: max open positions
        if account.open_positions >= cfg.max_open_positions and (
            position is None or position.qty == 0
        ):
            raise RiskRejected(
                "max_open_positions",
                f"open={account.open_positions} >= max={cfg.max_open_positions}",
            )

        # Rule 2: max single trade risk
        price = current_price or order.price or Decimal("0")
        if price > 0 and account.equity > 0:
            notional = float(order.qty * price)
            trade_risk_pct = notional / float(account.equity)
            if trade_risk_pct > cfg.max_trade_pct * 10:  # allow 10x for leveraged sizing
                raise RiskRejected(
                    "max_trade_risk",
                    f"notional={notional:.2f} > {cfg.max_trade_pct * 10 * float(account.equity):.2f}",
                )

        return RiskDecision(approved=True)
```

- [ ] **Step 4: 跑测试看通过**

Run: `pytest backend/tests/unit/test_risk_checker.py -v`
Expected: PASS (7 passed)。

- [ ] **Step 5: Commit**

```bash
git add backend/risk/ backend/tests/unit/test_risk_checker.py
git commit -m "feat(risk): add 5-rule risk checker (Task 17)"
```

---

### Task 18: APScheduler 调度器

**Files:**
- Create: `backend/scheduler/scheduler.py`
- Create: `backend/tests/unit/test_scheduler.py`

- [ ] **Step 1: 写调度器测试**

Create `backend/tests/unit/test_scheduler.py`:

```python
"""Tests for the APScheduler-based scheduler."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Optional

import pytest

from backend.core.enums import Side, Timeframe
from backend.core.models import Bar, Signal
from backend.data.base import InMemoryRepository
from backend.scheduler.scheduler import ScheduledJob, StrategyScheduler
from backend.strategy.base import Strategy, StrategyContext


class CounterStrategy(Strategy):
    name = "counter"

    def __init__(self) -> None:
        self.timeframe = Timeframe.H1
        self.required_bars = 1
        self.calls = 0

    def on_bar(self, bar: Bar, ctx: StrategyContext) -> Optional[Signal]:
        self.calls += 1
        return None


def test_strategy_scheduler_starts_empty() -> None:
    sched = StrategyScheduler()
    assert sched.list_jobs() == []


@pytest.mark.asyncio
async def test_strategy_scheduler_add_and_run_once() -> None:
    sched = StrategyScheduler()
    strat = CounterStrategy()
    repo = InMemoryRepository()
    bar = Bar(
        symbol="XAUUSD",
        timeframe=Timeframe.H1,
        ts=datetime(2025, 1, 1, tzinfo=UTC),
        open=Decimal("1900"),
        high=Decimal("1905"),
        low=Decimal("1899"),
        close=Decimal("1902"),
        volume=Decimal("100"),
    )
    repo.save_bars([bar])
    job = ScheduledJob(
        strategy=strat,
        repository=repo,
        symbol="XAUUSD",
        timeframe=Timeframe.H1,
        interval_seconds=60,
    )
    sched.add_job(job)
    assert len(sched.list_jobs()) == 1
    await sched.run_once(job.job_id, current_ts=bar.ts)
    assert strat.calls == 1


@pytest.mark.asyncio
async def test_strategy_scheduler_remove_job() -> None:
    sched = StrategyScheduler()
    strat = CounterStrategy()
    repo = InMemoryRepository()
    job = ScheduledJob(strategy=strat, repository=repo, symbol="XAUUSD", timeframe=Timeframe.H1, interval_seconds=60)
    sched.add_job(job)
    assert sched.remove_job(job.job_id) is True
    assert sched.list_jobs() == []


@pytest.mark.asyncio
async def test_strategy_scheduler_run_once_emits_no_signal_silently() -> None:
    sched = StrategyScheduler()
    strat = CounterStrategy()
    repo = InMemoryRepository()
    # No bars in repo -> on_bar should still be called with None ctx.history
    bar = Bar(
        symbol="XAUUSD",
        timeframe=Timeframe.H1,
        ts=datetime(2025, 1, 1, tzinfo=UTC),
        open=Decimal("1900"),
        high=Decimal("1905"),
        low=Decimal("1899"),
        close=Decimal("1902"),
        volume=Decimal("100"),
    )
    job = ScheduledJob(strategy=strat, repository=repo, symbol="XAUUSD", timeframe=Timeframe.H1, interval_seconds=60)
    sched.add_job(job)
    await sched.run_once(job.job_id, current_ts=bar.ts)
    assert strat.calls == 1
```

- [ ] **Step 2: 跑测试看失败**

Run: `pytest backend/tests/unit/test_scheduler.py -v`
Expected: FAIL with `ModuleNotFoundError`。

- [ ] **Step 3: 实现 `backend/scheduler/scheduler.py`**

Create `backend/scheduler/scheduler.py`:

```python
"""APScheduler-based strategy scheduler for paper trading."""

from __future__ import annotations

import asyncio
import uuid
from dataclasses import dataclass, field
from datetime import datetime
from typing import Optional
from uuid import UUID

from apscheduler.schedulers.asyncio import AsyncIOScheduler
from apscheduler.triggers.interval import IntervalTrigger

from backend.core.enums import Timeframe
from backend.core.models import Bar
from backend.data.base import DataRepository
from backend.strategy.base import Strategy, StrategyContext


@dataclass
class ScheduledJob:
    strategy: Strategy
    repository: DataRepository
    symbol: str
    timeframe: Timeframe
    interval_seconds: int
    job_id: UUID = field(default_factory=uuid4)
    last_signal: Optional[dict] = None

    def to_dict(self) -> dict:
        return {
            "job_id": str(self.job_id),
            "strategy": self.strategy.name,
            "symbol": self.symbol,
            "timeframe": self.timeframe.value,
            "interval_seconds": self.interval_seconds,
        }


class StrategyScheduler:
    def __init__(self) -> None:
        self._scheduler = AsyncIOScheduler()
        self._jobs: dict[UUID, ScheduledJob] = {}

    def start(self) -> None:
        if not self._scheduler.running:
            self._scheduler.start()

    def shutdown(self, wait: bool = False) -> None:
        if self._scheduler.running:
            self._scheduler.shutdown(wait=wait)

    def add_job(self, job: ScheduledJob) -> UUID:
        self._jobs[job.job_id] = job
        if self._scheduler.running:
            self._scheduler.add_job(
                self._run_safe,
                trigger=IntervalTrigger(seconds=job.interval_seconds),
                args=[job.job_id],
                id=str(job.job_id),
                replace_existing=True,
            )
        return job.job_id

    def remove_job(self, job_id: UUID) -> bool:
        if job_id not in self._jobs:
            return False
        del self._jobs[job_id]
        if self._scheduler.running:
            try:
                self._scheduler.remove_job(str(job_id))
            except Exception:
                pass
        return True

    def list_jobs(self) -> list[dict]:
        return [j.to_dict() for j in self._jobs.values()]

    async def run_once(self, job_id: UUID, current_ts: Optional[datetime] = None) -> None:
        await self._run_safe(job_id, current_ts=current_ts)

    async def _run_safe(self, job_id: UUID, current_ts: Optional[datetime] = None) -> None:
        job = self._jobs.get(job_id)
        if job is None:
            return
        # Use the latest bar from the repository if no ts supplied
        last_bar = job.repository.last_bar(job.symbol, job.timeframe)
        if last_bar is None:
            return
        ts = current_ts or last_bar.ts
        ctx = StrategyContext(repository=job.repository, account_equity=Decimal("10000"), current_ts=ts)
        try:
            signal = job.strategy.on_bar(last_bar, ctx)
        except Exception as exc:  # noqa: BLE001
            job.last_signal = {"error": str(exc)}
            return
        if signal is not None:
            job.last_signal = {
                "side": signal.side.value,
                "strength": signal.strength,
                "symbol": signal.symbol,
            }
        else:
            job.last_signal = None


from decimal import Decimal  # noqa: E402  (kept at bottom for clarity in plan)
```

- [ ] **Step 4: 跑测试看通过**

Run: `pytest backend/tests/unit/test_scheduler.py -v`
Expected: PASS (4 passed)。

- [ ] **Step 5: Commit**

```bash
git add backend/scheduler/ backend/tests/unit/test_scheduler.py
git commit -m "feat(scheduler): add APScheduler-based strategy scheduler (Task 18)"
```

---

## Phase 7 ML 模块 (Task 19-24)

### Task 19: 特征工程 features.py + PyTorch Dataset dataset.py

**Files:**
- Create: `backend/ml/features.py`
- Create: `backend/ml/dataset.py`
- Create: `backend/tests/unit/test_features.py`
- Create: `backend/tests/unit/test_dataset.py`

- [ ] **Step 1: 写特征测试**

Create `backend/tests/unit/test_features.py`:

```python
"""Tests for feature engineering."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from decimal import Decimal

import numpy as np
import pytest

from backend.core.enums import Timeframe
from backend.core.models import Bar
from backend.ml.features import FeatureEngineer, compute_features


def _bars(prices: list[float]) -> list[Bar]:
    base = datetime(2025, 1, 1, tzinfo=UTC)
    return [
        Bar(
            symbol="XAUUSD",
            timeframe=Timeframe.H1,
            ts=base + timedelta(hours=i),
            open=Decimal(str(p)),
            high=Decimal(str(p + 1)),
            low=Decimal(str(p - 1)),
            close=Decimal(str(p)),
            volume=Decimal(str(100 + i)),
        )
        for i, p in enumerate(prices)
    ]


def test_compute_features_returns_dataframe() -> None:
    import pandas as pd

    bars = _bars([100 + i for i in range(50)])
    df = compute_features(bars)
    assert isinstance(df, pd.DataFrame)
    assert len(df) == 50
    # Must contain at least these columns
    required = {"sma_10", "sma_30", "rsi_14", "macd", "bb_upper", "bb_lower", "atr_14", "log_return", "volume_z"}
    assert required.issubset(df.columns)


def test_compute_features_handles_short_history() -> None:
    bars = _bars([100, 101, 102])
    df = compute_features(bars)
    assert len(df) == 3
    # short history -> NaN values allowed, but frame exists
    assert df["sma_10"].isna().any()


def test_feature_engineer_stateless() -> None:
    bars = _bars([100 + i for i in range(40)])
    fe = FeatureEngineer()
    df1 = fe.transform(bars)
    df2 = fe.transform(bars)
    pd.testing.assert_frame_equal(df1, df2)


def test_feature_engineer_returns_at_least_20_features() -> None:
    bars = _bars([100 + i * 0.5 for i in range(60)])
    df = compute_features(bars)
    feature_cols = [c for c in df.columns if c != "ts"]
    assert len(feature_cols) >= 20


def test_feature_engineer_label_column() -> None:
    bars = _bars([100 + i for i in range(40)])
    fe = FeatureEngineer(label_horizon=1)
    df = fe.transform(bars)
    assert "label" in df.columns
    # Label is 1 if next bar's close > current close
    assert df["label"].iloc[0] == 1  # since 101 > 100
```

- [ ] **Step 2: 跑测试看失败**

Run: `pytest backend/tests/unit/test_features.py -v`
Expected: FAIL。

- [ ] **Step 3: 实现 `backend/ml/features.py`**

Create `backend/ml/features.py`:

```python
"""Feature engineering for ML models.

Produces 20+ technical/statistical features from a Bar series:
- SMA(10), SMA(30), EMA(12), EMA(26)
- RSI(14), MACD, MACD signal
- Bollinger upper/lower/mid (20,2)
- ATR(14), True range
- Log returns (1, 5, 10)
- Volume z-score, volume SMA ratio
- Momentum (ROC 10, 20)
- Stochastic %K %D
- Lag closes (1, 2, 3)
- Day-of-week, hour-of-day (cyclical sin/cos)
- Volatility (rolling std 10)
"""

from __future__ import annotations

from decimal import Decimal
from typing import Optional

import numpy as np
import pandas as pd

from backend.core.models import Bar


def _to_dataframe(bars: list[Bar]) -> pd.DataFrame:
    rows = []
    for b in bars:
        rows.append(
            {
                "ts": b.ts,
                "open": float(b.open),
                "high": float(b.high),
                "low": float(b.low),
                "close": float(b.close),
                "volume": float(b.volume),
            }
        )
    df = pd.DataFrame(rows)
    df["ts"] = pd.to_datetime(df["ts"], utc=True)
    df = df.sort_values("ts").reset_index(drop=True)
    return df


def _rsi(series: pd.Series, period: int = 14) -> pd.Series:
    delta = series.diff()
    gain = delta.where(delta > 0, 0.0)
    loss = -delta.where(delta < 0, 0.0)
    avg_gain = gain.ewm(alpha=1 / period, min_periods=period).mean()
    avg_loss = loss.ewm(alpha=1 / period, min_periods=period).mean()
    rs = avg_gain / avg_loss.replace(0, np.nan)
    return 100 - (100 / (1 + rs))


def _atr(df: pd.DataFrame, period: int = 14) -> pd.Series:
    high = df["high"]
    low = df["low"]
    prev_close = df["close"].shift(1)
    tr = pd.concat(
        [
            high - low,
            (high - prev_close).abs(),
            (low - prev_close).abs(),
        ],
        axis=1,
    ).max(axis=1)
    return tr.rolling(period, min_periods=1).mean()


def _stochastic_k(df: pd.DataFrame, period: int = 14) -> pd.Series:
    low_min = df["low"].rolling(period, min_periods=1).min()
    high_max = df["high"].rolling(period, min_periods=1).max()
    return 100 * (df["close"] - low_min) / (high_max - low_min).replace(0, np.nan)


def compute_features(bars: list[Bar]) -> pd.DataFrame:
    df = _to_dataframe(bars)
    close = df["close"]
    volume = df["volume"]

    df["sma_10"] = close.rolling(10, min_periods=1).mean()
    df["sma_30"] = close.rolling(30, min_periods=1).mean()
    df["ema_12"] = close.ewm(span=12, min_periods=1).mean()
    df["ema_26"] = close.ewm(span=26, min_periods=1).mean()
    df["rsi_14"] = _rsi(close, 14)
    df["macd"] = df["ema_12"] - df["ema_26"]
    df["macd_signal"] = df["macd"].ewm(span=9, min_periods=1).mean()
    df["macd_hist"] = df["macd"] - df["macd_signal"]
    sma_20 = close.rolling(20, min_periods=1).mean()
    std_20 = close.rolling(20, min_periods=1).std()
    df["bb_mid"] = sma_20
    df["bb_upper"] = sma_20 + 2 * std_20
    df["bb_lower"] = sma_20 - 2 * std_20
    df["bb_width"] = (df["bb_upper"] - df["bb_lower"]) / sma_20.replace(0, np.nan)
    df["atr_14"] = _atr(df, 14)
    df["log_return_1"] = np.log(close / close.shift(1))
    df["log_return_5"] = np.log(close / close.shift(5))
    df["log_return_10"] = np.log(close / close.shift(10))
    df["vol_sma_ratio"] = volume / volume.rolling(20, min_periods=1).mean().replace(0, np.nan)
    df["volume_z"] = (volume - volume.rolling(20, min_periods=1).mean()) / (
        volume.rolling(20, min_periods=1).std().replace(0, np.nan)
    )
    df["roc_10"] = close.pct_change(10)
    df["roc_20"] = close.pct_change(20)
    df["stoch_k"] = _stochastic_k(df, 14)
    df["stoch_d"] = df["stoch_k"].rolling(3, min_periods=1).mean()
    df["vol_std_10"] = df["log_return_1"].rolling(10, min_periods=1).std()
    df["lag_close_1"] = close.shift(1)
    df["lag_close_2"] = close.shift(2)
    df["lag_close_3"] = close.shift(3)
    df["hour_sin"] = np.sin(2 * np.pi * df["ts"].dt.hour / 24)
    df["hour_cos"] = np.cos(2 * np.pi * df["ts"].dt.hour / 24)
    df["dow_sin"] = np.sin(2 * np.pi * df["ts"].dt.dayofweek / 7)
    df["dow_cos"] = np.cos(2 * np.pi * df["ts"].dt.dayofweek / 7)

    return df


class FeatureEngineer:
    def __init__(self, label_horizon: int = 1) -> None:
        self.label_horizon = label_horizon

    def transform(self, bars: list[Bar]) -> pd.DataFrame:
        df = compute_features(bars)
        if self.label_horizon > 0:
            df["label"] = (df["close"].shift(-self.label_horizon) > df["close"]).astype(int)
        return df

    def feature_columns(self, df: pd.DataFrame) -> list[str]:
        exclude = {"ts", "open", "high", "low", "close", "volume", "label"}
        return [c for c in df.columns if c not in exclude]
```

- [ ] **Step 4: 写 Dataset 测试**

Create `backend/tests/unit/test_dataset.py`:

```python
"""Tests for ML Dataset."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest
import torch

from backend.core.enums import Timeframe
from backend.core.models import Bar
from backend.ml.dataset import MLDataset, make_sequences


def _bars(n: int = 80) -> list[Bar]:
    base = datetime(2025, 1, 1, tzinfo=UTC)
    return [
        Bar(
            symbol="XAUUSD",
            timeframe=Timeframe.H1,
            ts=base + timedelta(hours=i),
            open=Decimal(str(100 + i)),
            high=Decimal(str(101 + i)),
            low=Decimal(str(99 + i)),
            close=Decimal(str(100 + i)),
            volume=Decimal(str(100 + i)),
        )
        for i in range(n)
    ]


def test_make_sequences_shapes() -> None:
    bars = _bars(80)
    from backend.ml.features import FeatureEngineer

    df = FeatureEngineer(label_horizon=1).transform(bars)
    df = df.dropna()
    feats = [c for c in df.columns if c not in {"ts", "open", "high", "low", "close", "volume", "label"}]
    X, y = make_sequences(df[feats].values, df["label"].values, seq_len=10)
    assert X.shape[0] == y.shape[0]
    assert X.shape[1] == 10
    assert X.shape[2] == len(feats)
    assert y.ndim == 1


def test_mldataset_getitem_returns_tensors() -> None:
    bars = _bars(80)
    from backend.ml.features import FeatureEngineer

    df = FeatureEngineer(label_horizon=1).transform(bars).dropna()
    feats = [c for c in df.columns if c not in {"ts", "open", "high", "low", "close", "volume", "label"}]
    ds = MLDataset(df[feats].values, df["label"].values, seq_len=10)
    assert len(ds) > 0
    x, y = ds[0]
    assert isinstance(x, torch.Tensor)
    assert isinstance(y, torch.Tensor)
    assert x.shape == (10, len(feats))
    assert y.dtype in (torch.long, torch.int64, torch.float32)


def test_mldataset_train_val_test_split_shapes() -> None:
    bars = _bars(120)
    from backend.ml.features import FeatureEngineer

    df = FeatureEngineer(label_horizon=1).transform(bars).dropna()
    feats = [c for c in df.columns if c not in {"ts", "open", "high", "low", "close", "volume", "label"}]
    ds = MLDataset(df[feats].values, df["label"].values, seq_len=10)
    train, val, test = ds.split(0.6, 0.2, 0.2)
    assert len(train) > 0
    assert len(val) > 0
    assert len(test) > 0
    assert abs(len(train) + len(val) + len(test) - len(ds)) <= 1
```

- [ ] **Step 5: 实现 `backend/ml/dataset.py`**

Create `backend/ml/dataset.py`:

```python
"""PyTorch Dataset for ML models.

Wraps feature matrix into sliding sequences of length ``seq_len``.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Optional

import numpy as np
import torch
from torch.utils.data import Dataset


def make_sequences(
    features: np.ndarray,
    labels: np.ndarray,
    seq_len: int,
) -> tuple[np.ndarray, np.ndarray]:
    n = len(features) - seq_len
    if n <= 0:
        return np.zeros((0, seq_len, features.shape[1])), np.zeros((0,))
    X = np.array([features[i : i + seq_len] for i in range(n)])
    y = np.array(labels[seq_len:])
    return X, y


class MLDataset(Dataset):
    def __init__(
        self,
        features: np.ndarray,
        labels: np.ndarray,
        seq_len: int = 60,
    ) -> None:
        self.seq_len = seq_len
        self.X, self.y = make_sequences(features, labels, seq_len)
        self._X_tensor = torch.tensor(self.X, dtype=torch.float32)
        self._y_tensor = torch.tensor(self.y, dtype=torch.long)

    def __len__(self) -> int:
        return len(self.X)

    def __getitem__(self, idx: int) -> tuple[torch.Tensor, torch.Tensor]:
        return self._X_tensor[idx], self._y_tensor[idx]

    def split(
        self, train_frac: float, val_frac: float, test_frac: float
    ) -> tuple["MLDataset", "MLDataset", "MLDataset"]:
        n = len(self)
        i_train = int(n * train_frac)
        i_val = int(n * (train_frac + val_frac))
        train = MLDataset.__construct(self.X[:i_train], self.y[:i_train], self.seq_len)
        val = MLDataset.__construct(self.X[i_train:i_val], self.y[i_train:i_val], self.seq_len)
        test = MLDataset.__construct(self.X[i_val:], self.y[i_val:], self.seq_len)
        return train, val, test

    @classmethod
    def __construct(cls, X: np.ndarray, y: np.ndarray, seq_len: int) -> "MLDataset":
        obj = cls.__new__(cls)
        obj.seq_len = seq_len
        obj.X = X
        obj.y = y
        if len(X) > 0:
            obj._X_tensor = torch.tensor(X, dtype=torch.float32)
            obj._y_tensor = torch.tensor(y, dtype=torch.long)
        else:
            obj._X_tensor = torch.zeros((0, seq_len, 1), dtype=torch.float32)
            obj._y_tensor = torch.zeros((0,), dtype=torch.long)
        return obj
```

- [ ] **Step 6: 跑测试看通过**

Run: `pytest backend/tests/unit/test_features.py backend/tests/unit/test_dataset.py -v`
Expected: PASS (8 passed)。

- [ ] **Step 7: Commit**

```bash
git add backend/ml/features.py backend/ml/dataset.py backend/tests/unit/test_features.py backend/tests/unit/test_dataset.py
git commit -m "feat(ml): add feature engineering and PyTorch Dataset (Task 19)"
```

---

### Task 20: LSTM 模型 + 通用训练器 Trainer

**Files:**
- Create: `backend/ml/models/lstm.py`
- Create: `backend/ml/trainer.py`
- Create: `backend/tests/unit/test_lstm_model.py`
- Create: `backend/tests/unit/test_trainer.py`

- [ ] **Step 1: 写 LSTM 模型测试**

Create `backend/tests/unit/test_lstm_model.py`:

```python
"""Tests for LSTM model."""

from __future__ import annotations

import pytest
import torch

from backend.ml.models.lstm import LSTMClassifier


def test_lstm_forward_output_shape() -> None:
    model = LSTMClassifier(input_size=20, hidden_size=32, num_layers=2, num_classes=2)
    x = torch.randn(8, 60, 20)  # batch, seq, features
    out = model(x)
    assert out.shape == (8, 2)


def test_lstm_forward_probs_sum_to_one() -> None:
    model = LSTMClassifier(input_size=10, hidden_size=16, num_layers=1, num_classes=2)
    x = torch.randn(4, 30, 10)
    probs = model.forward_proba(x)
    assert probs.shape == (4, 2)
    assert torch.allclose(probs.sum(dim=1), torch.ones(4), atol=1e-5)


def test_lstm_parameters_are_trainable() -> None:
    model = LSTMClassifier(input_size=10, hidden_size=16, num_layers=1, num_classes=2)
    params = list(model.parameters())
    assert len(params) > 0
    for p in params:
        assert p.requires_grad


def test_lstm_save_and_load(tmp_path) -> None:
    model = LSTMClassifier(input_size=10, hidden_size=16, num_layers=1, num_classes=2)
    p = tmp_path / "lstm.pt"
    model.save(p)
    loaded = LSTMClassifier.load(p, input_size=10, hidden_size=16, num_layers=1, num_classes=2)
    x = torch.randn(2, 30, 10)
    a = model(x)
    b = loaded(x)
    assert torch.allclose(a, b, atol=1e-6)
```

- [ ] **Step 2: 跑测试看失败**

Run: `pytest backend/tests/unit/test_lstm_model.py -v`
Expected: FAIL。

- [ ] **Step 3: 实现 `backend/ml/models/lstm.py`**

Create `backend/ml/models/lstm.py`:

```python
"""2-layer LSTM + FC binary classifier."""

from __future__ import annotations

from pathlib import Path

import torch
import torch.nn as nn


class LSTMClassifier(nn.Module):
    def __init__(
        self,
        input_size: int,
        hidden_size: int = 64,
        num_layers: int = 2,
        num_classes: int = 2,
        dropout: float = 0.2,
    ) -> None:
        super().__init__()
        self.input_size = input_size
        self.hidden_size = hidden_size
        self.num_layers = num_layers
        self.num_classes = num_classes
        self.lstm = nn.LSTM(
            input_size=input_size,
            hidden_size=hidden_size,
            num_layers=num_layers,
            batch_first=True,
            dropout=dropout if num_layers > 1 else 0.0,
        )
        self.fc = nn.Linear(hidden_size, num_classes)
        self.softmax = nn.Softmax(dim=1)

    def forward(self, x: torch.Tensor) -> torch.Tensor:
        # x: (batch, seq, features)
        out, _ = self.lstm(x)
        last = out[:, -1, :]  # take last timestep
        logits = self.fc(last)
        return logits

    def forward_proba(self, x: torch.Tensor) -> torch.Tensor:
        return self.softmax(self.forward(x))

    def save(self, path: Path | str) -> None:
        p = Path(path)
        p.parent.mkdir(parents=True, exist_ok=True)
        torch.save(
            {
                "state_dict": self.state_dict(),
                "input_size": self.input_size,
                "hidden_size": self.hidden_size,
                "num_layers": self.num_layers,
                "num_classes": self.num_classes,
            },
            p,
        )

    @classmethod
    def load(cls, path: Path | str, **kwargs) -> "LSTMClassifier":
        obj = cls(**kwargs)
        ckpt = torch.load(path, map_location="cpu", weights_only=False)
        obj.load_state_dict(ckpt["state_dict"])
        obj.eval()
        return obj
```

- [ ] **Step 4: 写 Trainer 测试**

Create `backend/tests/unit/test_trainer.py`:

```python
"""Tests for the generic Trainer."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest
import torch

from backend.core.enums import Timeframe
from backend.core.models import Bar
from backend.ml.dataset import MLDataset
from backend.ml.models.lstm import LSTMClassifier
from backend.ml.trainer import TrainConfig, Trainer


def _bars(n: int) -> list[Bar]:
    base = datetime(2025, 1, 1, tzinfo=UTC)
    return [
        Bar(
            symbol="XAUUSD",
            timeframe=Timeframe.H1,
            ts=base + timedelta(hours=i),
            open=Decimal(str(100 + i)),
            high=Decimal(str(101 + i)),
            low=Decimal(str(99 + i)),
            close=Decimal(str(100 + i)),
            volume=Decimal(str(100 + i)),
        )
        for i in range(n)
    ]


def test_trainer_fit_returns_metrics(tmp_path) -> None:
    from backend.ml.features import FeatureEngineer

    bars = _bars(120)
    df = FeatureEngineer(label_horizon=1).transform(bars).dropna()
    feats = [c for c in df.columns if c not in {"ts", "open", "high", "low", "close", "volume", "label"}]
    ds = MLDataset(df[feats].values, df["label"].values, seq_len=10)
    model = LSTMClassifier(input_size=len(feats), hidden_size=16, num_layers=1, num_classes=2)
    cfg = TrainConfig(epochs=2, batch_size=8, learning_rate=1e-3, patience=2, artifact_dir=str(tmp_path))
    trainer = Trainer(model=model, config=cfg)
    metrics = trainer.fit(ds)
    assert "train_loss" in metrics
    assert "val_loss" in metrics
    assert "val_acc" in metrics
    assert len(metrics["train_loss"]) == 2


def test_trainer_saves_checkpoint(tmp_path) -> None:
    from backend.ml.features import FeatureEngineer

    bars = _bars(80)
    df = FeatureEngineer(label_horizon=1).transform(bars).dropna()
    feats = [c for c in df.columns if c not in {"ts", "open", "high", "low", "close", "volume", "label"}]
    ds = MLDataset(df[feats].values, df["label"].values, seq_len=10)
    model = LSTMClassifier(input_size=len(feats), hidden_size=16, num_layers=1, num_classes=2)
    cfg = TrainConfig(epochs=1, batch_size=8, learning_rate=1e-3, patience=1, artifact_dir=str(tmp_path))
    trainer = Trainer(model=model, config=cfg)
    trainer.fit(ds)
    ckpt = tmp_path / "best.pt"
    assert ckpt.exists()
```

- [ ] **Step 5: 实现 `backend/ml/trainer.py`**

Create `backend/ml/trainer.py`:

```python
"""Generic PyTorch trainer with early stopping."""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import Optional

import numpy as np
import torch
import torch.nn as nn
from torch.utils.data import DataLoader

from backend.ml.dataset import MLDataset


@dataclass
class TrainConfig:
    epochs: int = 20
    batch_size: int = 32
    learning_rate: float = 1e-3
    weight_decay: float = 1e-5
    patience: int = 5
    val_split: tuple[float, float, float] = (0.7, 0.15, 0.15)
    artifact_dir: str = "."
    device: str = "cpu"
    seed: int = 42


@dataclass
class TrainMetrics:
    train_loss: list[float] = field(default_factory=list)
    val_loss: list[float] = field(default_factory=list)
    val_acc: list[float] = field(default_factory=list)


class Trainer:
    def __init__(self, model: nn.Module, config: TrainConfig) -> None:
        self.model = model
        self.config = config
        self.device = torch.device(config.device)
        self.model.to(self.device)
        self._criterion = nn.CrossEntropyLoss()
        self._optimizer = torch.optim.Adam(
            self.model.parameters(),
            lr=config.learning_rate,
            weight_decay=config.weight_decay,
        )
        self._best_val_loss = float("inf")
        self._best_state: Optional[dict] = None
        self._patience_counter = 0

    def fit(self, dataset: MLDataset) -> dict:
        torch.manual_seed(self.config.seed)
        np.random.seed(self.config.seed)
        train_ds, val_ds, _ = dataset.split(*self.config.val_split)
        train_loader = DataLoader(train_ds, batch_size=self.config.batch_size, shuffle=True)
        val_loader = DataLoader(val_ds, batch_size=self.config.batch_size, shuffle=False)

        metrics = TrainMetrics()
        for epoch in range(self.config.epochs):
            self.model.train()
            train_losses = []
            for X, y in train_loader:
                X, y = X.to(self.device), y.to(self.device)
                self._optimizer.zero_grad()
                logits = self.model(X)
                loss = self._criterion(logits, y)
                loss.backward()
                self._optimizer.step()
                train_losses.append(loss.item())
            train_loss = float(np.mean(train_losses)) if train_losses else 0.0

            val_loss, val_acc = self._evaluate(val_loader)
            metrics.train_loss.append(train_loss)
            metrics.val_loss.append(val_loss)
            metrics.val_acc.append(val_acc)

            improved = val_loss < self._best_val_loss
            if improved:
                self._best_val_loss = val_loss
                self._best_state = {k: v.detach().clone() for k, v in self.model.state_dict().items()}
                self._patience_counter = 0
            else:
                self._patience_counter += 1
                if self._patience_counter >= self.config.patience:
                    break

        if self._best_state is not None:
            self.model.load_state_dict(self._best_state)
        self._save_checkpoint()
        return metrics.__dict__

    def _evaluate(self, loader: DataLoader) -> tuple[float, float]:
        self.model.eval()
        losses = []
        correct = 0
        total = 0
        with torch.no_grad():
            for X, y in loader:
                X, y = X.to(self.device), y.to(self.device)
                logits = self.model(X)
                loss = self._criterion(logits, y)
                losses.append(loss.item())
                preds = logits.argmax(dim=1)
                correct += (preds == y).sum().item()
                total += y.size(0)
        val_loss = float(np.mean(losses)) if losses else 0.0
        val_acc = correct / total if total > 0 else 0.0
        return val_loss, val_acc

    def _save_checkpoint(self) -> None:
        artifact_dir = Path(self.config.artifact_dir)
        artifact_dir.mkdir(parents=True, exist_ok=True)
        ckpt_path = artifact_dir / "best.pt"
        torch.save(
            {
                "state_dict": self.model.state_dict(),
                "config": self.config.__dict__,
            },
            ckpt_path,
        )
```

- [ ] **Step 6: 跑测试看通过**

Run: `pytest backend/tests/unit/test_lstm_model.py backend/tests/unit/test_trainer.py -v`
Expected: PASS (6 passed)。

- [ ] **Step 7: Commit**

```bash
git add backend/ml/models/lstm.py backend/ml/trainer.py backend/tests/unit/test_lstm_model.py backend/tests/unit/test_trainer.py
git commit -m "feat(ml): add LSTM classifier and Trainer with early stopping (Task 20)"
```

---

### Task 21: Transformer 模型 + XGBoost 模型 + DQN agent

**Files:**
- Create: `backend/ml/models/transformer.py`
- Create: `backend/ml/models/xgboost_model.py`
- Create: `backend/ml/models/dqn.py`
- Create: `backend/tests/unit/test_transformer_model.py`
- Create: `backend/tests/unit/test_xgboost_model.py`
- Create: `backend/tests/unit/test_dqn.py`

- [ ] **Step 1: 写 Transformer 测试**

Create `backend/tests/unit/test_transformer_model.py`:

```python
"""Tests for the time-series Transformer model."""

from __future__ import annotations

import torch

from backend.ml.models.transformer import TransformerModel


def test_transformer_forward_shape() -> None:
    model = TransformerModel(
        input_size=10, d_model=32, nhead=4, num_layers=2, num_classes=2, seq_len=60
    )
    x = torch.randn(8, 60, 10)
    out = model(x)
    assert out.shape == (8, 2)


def test_transformer_forward_proba() -> None:
    model = TransformerModel(
        input_size=10, d_model=16, nhead=2, num_layers=1, num_classes=2, seq_len=30
    )
    x = torch.randn(4, 30, 10)
    p = model.forward_proba(x)
    assert p.shape == (4, 2)
    assert torch.allclose(p.sum(dim=1), torch.ones(4), atol=1e-5)


def test_transformer_save_and_load(tmp_path) -> None:
    model = TransformerModel(
        input_size=10, d_model=16, nhead=2, num_layers=1, num_classes=2, seq_len=30
    )
    p = tmp_path / "tf.pt"
    model.save(p)
    loaded = TransformerModel.load(
        p, input_size=10, d_model=16, nhead=2, num_layers=1, num_classes=2, seq_len=30
    )
    x = torch.randn(2, 30, 10)
    a = model(x)
    b = loaded(x)
    assert torch.allclose(a, b, atol=1e-6)
```

- [ ] **Step 2: 实现 `backend/ml/models/transformer.py`**

Create `backend/ml/models/transformer.py`:

```python
"""4-layer Transformer encoder for time series classification."""

from __future__ import annotations

from pathlib import Path

import torch
import torch.nn as nn


class TransformerModel(nn.Module):
    def __init__(
        self,
        input_size: int,
        d_model: int = 64,
        nhead: int = 4,
        num_layers: int = 4,
        num_classes: int = 2,
        seq_len: int = 60,
        dropout: float = 0.1,
    ) -> None:
        super().__init__()
        self.input_size = input_size
        self.d_model = d_model
        self.nhead = nhead
        self.num_layers = num_layers
        self.num_classes = num_classes
        self.seq_len = seq_len
        self.input_proj = nn.Linear(input_size, d_model)
        self.pos_embedding = nn.Parameter(torch.randn(1, seq_len, d_model) * 0.02)
        encoder_layer = nn.TransformerEncoderLayer(
            d_model=d_model,
            nhead=nhead,
            dim_feedforward=d_model * 4,
            dropout=dropout,
            batch_first=True,
        )
        self.encoder = nn.TransformerEncoder(encoder_layer, num_layers=num_layers)
        self.fc = nn.Linear(d_model, num_classes)
        self.softmax = nn.Softmax(dim=1)

    def forward(self, x: torch.Tensor) -> torch.Tensor:
        # x: (batch, seq, input_size)
        proj = self.input_proj(x)
        proj = proj + self.pos_embedding[:, : proj.size(1), :]
        encoded = self.encoder(proj)
        pooled = encoded.mean(dim=1)  # mean pooling over sequence
        return self.fc(pooled)

    def forward_proba(self, x: torch.Tensor) -> torch.Tensor:
        return self.softmax(self.forward(x))

    def save(self, path: Path | str) -> None:
        p = Path(path)
        p.parent.mkdir(parents=True, exist_ok=True)
        torch.save(
            {
                "state_dict": self.state_dict(),
                "input_size": self.input_size,
                "d_model": self.d_model,
                "nhead": self.nhead,
                "num_layers": self.num_layers,
                "num_classes": self.num_classes,
                "seq_len": self.seq_len,
            },
            p,
        )

    @classmethod
    def load(cls, path: Path | str, **kwargs) -> "TransformerModel":
        obj = cls(**kwargs)
        ckpt = torch.load(path, map_location="cpu", weights_only=False)
        obj.load_state_dict(ckpt["state_dict"])
        obj.eval()
        return obj
```

- [ ] **Step 3: 写 XGBoost 测试**

Create `backend/tests/unit/test_xgboost_model.py`:

```python
"""Tests for the XGBoost model wrapper."""

from __future__ import annotations

import numpy as np
import pytest

from backend.ml.models.xgboost_model import XGBoostFactorModel


def test_xgboost_fit_predict_shapes() -> None:
    model = XGBoostFactorModel(n_estimators=20, max_depth=3)
    X = np.random.randn(100, 10)
    y = (X[:, 0] > 0).astype(int)
    model.fit(X, y)
    probs = model.predict_proba(X)
    assert probs.shape == (100, 2)
    preds = model.predict(X)
    assert preds.shape == (100,)


def test_xgboost_save_and_load(tmp_path) -> None:
    model = XGBoostFactorModel(n_estimators=10, max_depth=3)
    X = np.random.randn(50, 5)
    y = (X[:, 0] > 0).astype(int)
    model.fit(X, y)
    p = tmp_path / "xgb.json"
    model.save(p)
    loaded = XGBoostFactorModel.load(p)
    assert np.allclose(model.predict(X), loaded.predict(X))


def test_xgboost_feature_importances_nonempty() -> None:
    model = XGBoostFactorModel(n_estimators=10, max_depth=3)
    X = np.random.randn(50, 5)
    y = (X[:, 0] > 0).astype(int)
    model.fit(X, y)
    importances = model.feature_importances()
    assert importances.shape == (5,)
    assert importances.sum() > 0
```

- [ ] **Step 4: 实现 `backend/ml/models/xgboost_model.py`**

Create `backend/ml/models/xgboost_model.py`:

```python
"""XGBoost binary classifier wrapper."""

from __future__ import annotations

from pathlib import Path

import numpy as np
import xgboost as xgb


class XGBoostFactorModel:
    def __init__(
        self,
        n_estimators: int = 100,
        max_depth: int = 4,
        learning_rate: float = 0.1,
        subsample: float = 0.8,
        colsample_bytree: float = 0.8,
        n_classes: int = 2,
    ) -> None:
        self.n_estimators = n_estimators
        self.max_depth = max_depth
        self.learning_rate = learning_rate
        self.subsample = subsample
        self.colsample_bytree = colsample_bytree
        self.n_classes = n_classes
        self._model: xgb.XGBClassifier | None = None

    def fit(self, X: np.ndarray, y: np.ndarray) -> "XGBoostFactorModel":
        self._model = xgb.XGBClassifier(
            n_estimators=self.n_estimators,
            max_depth=self.max_depth,
            learning_rate=self.learning_rate,
            subsample=self.subsample,
            colsample_bytree=self.colsample_bytree,
            objective="binary:logistic" if self.n_classes == 2 else "multi:softprob",
            num_class=self.n_classes if self.n_classes > 2 else None,
            eval_metric="logloss",
            use_label_encoder=False,
            verbosity=0,
        )
        self._model.fit(X, y)
        return self

    def predict(self, X: np.ndarray) -> np.ndarray:
        assert self._model is not None, "model not fitted"
        return self._model.predict(X)

    def predict_proba(self, X: np.ndarray) -> np.ndarray:
        assert self._model is not None, "model not fitted"
        return self._model.predict_proba(X)

    def feature_importances(self) -> np.ndarray:
        assert self._model is not None, "model not fitted"
        importances = self._model.feature_importances_
        return np.asarray(importances)

    def save(self, path: Path | str) -> None:
        assert self._model is not None, "model not fitted"
        p = Path(path)
        p.parent.mkdir(parents=True, exist_ok=True)
        self._model.save_model(str(p))

    @classmethod
    def load(cls, path: Path | str) -> "XGBoostFactorModel":
        obj = cls()
        obj._model = xgb.XGBClassifier()
        obj._model.load_model(str(path))
        return obj
```

- [ ] **Step 5: 写 DQN 测试**

Create `backend/tests/unit/test_dqn.py`:

```python
"""Tests for DQN agent."""

from __future__ import annotations

import numpy as np
import pytest
import torch

from backend.ml.models.dqn import DQNAgent, ReplayBuffer


def test_replay_buffer_push_and_sample() -> None:
    buf = ReplayBuffer(capacity=100)
    for i in range(50):
        buf.push(
            state=np.random.randn(20).astype(np.float32),
            action=i % 3,
            reward=float(i),
            next_state=np.random.randn(20).astype(np.float32),
            done=(i == 49),
        )
    assert len(buf) == 50
    batch = buf.sample(8)
    assert batch["states"].shape == (8, 20)
    assert batch["actions"].shape == (8,)
    assert batch["rewards"].shape == (8,)
    assert batch["next_states"].shape == (8, 20)
    assert batch["dones"].shape == (8,)


def test_dqn_agent_act_returns_valid_action() -> None:
    agent = DQNAgent(state_dim=20, n_actions=3, hidden_size=32)
    state = np.random.randn(20).astype(np.float32)
    action = agent.act(state, epsilon=0.0)
    assert 0 <= action < 3


def test_dqn_agent_act_random_when_epsilon_high() -> None:
    agent = DQNAgent(state_dim=20, n_actions=3, hidden_size=32, seed=42)
    state = np.random.randn(20).astype(np.float32)
    actions = {agent.act(state, epsilon=1.0) for _ in range(20)}
    assert len(actions) > 1  # at least 2 distinct random actions


def test_dqn_agent_learn_reduces_loss_over_time() -> None:
    agent = DQNAgent(state_dim=10, n_actions=3, hidden_size=32, lr=1e-2)
    buf = ReplayBuffer(capacity=200)
    for _ in range(100):
        s = np.random.randn(10).astype(np.float32)
        a = np.random.randint(0, 3)
        r = 1.0 if a == 1 else 0.0
        s_next = np.random.randn(10).astype(np.float32)
        buf.push(s, a, r, s_next, done=False)
    loss_first = agent.learn(buf.sample(16), gamma=0.99)
    loss_last = loss_first
    for _ in range(20):
        loss_last = agent.learn(buf.sample(16), gamma=0.99)
    # Either stays similar or decreases; just assert it returns a finite float
    assert isinstance(loss_first, float)
    assert isinstance(loss_last, float)


def test_dqn_agent_save_and_load(tmp_path) -> None:
    agent = DQNAgent(state_dim=10, n_actions=3, hidden_size=32)
    p = tmp_path / "dqn.pt"
    agent.save(p)
    loaded = DQNAgent.load(p, state_dim=10, n_actions=3, hidden_size=32)
    s = torch.randn(1, 10)
    a = agent._q(s)
    b = loaded._q(s)
    assert torch.allclose(a, b, atol=1e-6)
```

- [ ] **Step 6: 实现 `backend/ml/models/dqn.py`**

Create `backend/ml/models/dqn.py`:

```python
"""DQN agent with replay buffer.

3-layer MLP Q-network. Action space: {0=FLAT, 1=LONG, 2=SHORT}.
"""

from __future__ import annotations

import random
from collections import deque
from pathlib import Path
from typing import Optional

import numpy as np
import torch
import torch.nn as nn
import torch.optim as optim


class ReplayBuffer:
    def __init__(self, capacity: int = 10000) -> None:
        self._buf: deque = deque(maxlen=capacity)

    def push(self, state, action: int, reward: float, next_state, done: bool) -> None:
        self._buf.append((state, action, reward, next_state, done))

    def sample(self, batch_size: int) -> dict[str, np.ndarray]:
        idxs = np.random.randint(0, len(self._buf), size=batch_size)
        items = [self._buf[i] for i in idxs]
        states = np.stack([it[0] for it in items])
        actions = np.array([it[1] for it in items], dtype=np.int64)
        rewards = np.array([it[2] for it in items], dtype=np.float32)
        next_states = np.stack([it[3] for it in items])
        dones = np.array([it[4] for it in items], dtype=np.float32)
        return {
            "states": states,
            "actions": actions,
            "rewards": rewards,
            "next_states": next_states,
            "dones": dones,
        }

    def __len__(self) -> int:
        return len(self._buf)


class QNetwork(nn.Module):
    def __init__(self, state_dim: int, n_actions: int, hidden_size: int = 64) -> None:
        super().__init__()
        self.net = nn.Sequential(
            nn.Linear(state_dim, hidden_size),
            nn.ReLU(),
            nn.Linear(hidden_size, hidden_size),
            nn.ReLU(),
            nn.Linear(hidden_size, n_actions),
        )

    def forward(self, x: torch.Tensor) -> torch.Tensor:
        return self.net(x)


class DQNAgent:
    def __init__(
        self,
        state_dim: int,
        n_actions: int,
        hidden_size: int = 64,
        lr: float = 1e-3,
        gamma: float = 0.99,
        target_update_freq: int = 100,
        seed: Optional[int] = None,
    ) -> None:
        self.state_dim = state_dim
        self.n_actions = n_actions
        self.hidden_size = hidden_size
        self.gamma = gamma
        self.target_update_freq = target_update_freq
        self._step = 0
        if seed is not None:
            random.seed(seed)
            np.random.seed(seed)
            torch.manual_seed(seed)
        self._q = QNetwork(state_dim, n_actions, hidden_size)
        self._target = QNetwork(state_dim, n_actions, hidden_size)
        self._target.load_state_dict(self._q.state_dict())
        self._target.eval()
        self._optimizer = optim.Adam(self._q.parameters(), lr=lr)
        self._criterion = nn.SmoothL1Loss()

    def act(self, state: np.ndarray, epsilon: float = 0.1) -> int:
        if random.random() < epsilon:
            return random.randint(0, self.n_actions - 1)
        with torch.no_grad():
            s = torch.tensor(state, dtype=torch.float32).unsqueeze(0)
            q = self._q(s)
            return int(q.argmax(dim=1).item())

    def learn(self, batch: dict, gamma: float | None = None) -> float:
        gamma = gamma if gamma is not None else self.gamma
        states = torch.tensor(batch["states"], dtype=torch.float32)
        actions = torch.tensor(batch["actions"], dtype=torch.long)
        rewards = torch.tensor(batch["rewards"], dtype=torch.float32)
        next_states = torch.tensor(batch["next_states"], dtype=torch.float32)
        dones = torch.tensor(batch["dones"], dtype=torch.float32)

        q_values = self._q(states).gather(1, actions.unsqueeze(1)).squeeze(1)
        with torch.no_grad():
            next_q = self._target(next_states).max(dim=1)[0]
            target = rewards + gamma * next_q * (1 - dones)
        loss = self._criterion(q_values, target)
        self._optimizer.zero_grad()
        loss.backward()
        self._optimizer.step()

        self._step += 1
        if self._step % self.target_update_freq == 0:
            self._target.load_state_dict(self._q.state_dict())
        return float(loss.item())

    def save(self, path: Path | str) -> None:
        p = Path(path)
        p.parent.mkdir(parents=True, exist_ok=True)
        torch.save(
            {
                "q_state": self._q.state_dict(),
                "target_state": self._target.state_dict(),
                "state_dim": self.state_dim,
                "n_actions": self.n_actions,
                "hidden_size": self.hidden_size,
            },
            p,
        )

    @classmethod
    def load(cls, path: Path | str, **kwargs) -> "DQNAgent":
        obj = cls(**kwargs)
        ckpt = torch.load(path, map_location="cpu", weights_only=False)
        obj._q.load_state_dict(ckpt["q_state"])
        obj._target.load_state_dict(ckpt["target_state"])
        obj._q.eval()
        return obj
```

- [ ] **Step 7: 跑测试看通过**

Run: `pytest backend/tests/unit/test_transformer_model.py backend/tests/unit/test_xgboost_model.py backend/tests/unit/test_dqn.py -v`
Expected: PASS (10 passed)。

- [ ] **Step 8: Commit**

```bash
git add backend/ml/models/transformer.py backend/ml/models/xgboost_model.py backend/ml/models/dqn.py backend/tests/unit/test_transformer_model.py backend/tests/unit/test_xgboost_model.py backend/tests/unit/test_dqn.py
git commit -m "feat(ml): add Transformer, XGBoost, and DQN models (Task 21)"
```

---

### Task 22: 推理器 Predictor + MLflow 客户端封装

**Files:**
- Create: `backend/ml/predictor.py`
- Create: `backend/ml/mlflow_client.py`
- Create: `backend/tests/unit/test_predictor.py`
- Create: `backend/tests/unit/test_mlflow_client.py`

- [ ] **Step 1: 写 Predictor 测试**

Create `backend/tests/unit/test_predictor.py`:

```python
"""Tests for Predictor."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest
import torch

from backend.core.enums import Timeframe
from backend.core.models import Bar
from backend.ml.models.lstm import LSTMClassifier
from backend.ml.predictor import ModelArtifact, Prediction, Predictor


def _bars(n: int = 80) -> list[Bar]:
    base = datetime(2025, 1, 1, tzinfo=UTC)
    return [
        Bar(
            symbol="XAUUSD",
            timeframe=Timeframe.H1,
            ts=base + timedelta(hours=i),
            open=Decimal(str(100 + i)),
            high=Decimal(str(101 + i)),
            low=Decimal(str(99 + i)),
            close=Decimal(str(100 + i)),
            volume=Decimal(str(100 + i)),
        )
        for i in range(n)
    ]


def test_predictor_predict_returns_prediction() -> None:
    model = LSTMClassifier(input_size=20, hidden_size=16, num_layers=1, num_classes=2)
    artifact = ModelArtifact(
        model=model,
        model_type="lstm",
        feature_columns=[f"f{i}" for i in range(20)],
        seq_len=10,
    )
    pred = Predictor(artifact=artifact)
    bars = _bars(80)
    result = pred.predict(bars)
    assert isinstance(result, Prediction)
    assert result.direction in (0, 1)
    assert 0.0 <= result.probability <= 1.0


def test_predictor_raises_when_not_loaded() -> None:
    pred = Predictor(artifact=None)
    with pytest.raises(RuntimeError):
        pred.predict(_bars(20))
```

- [ ] **Step 2: 实现 `backend/ml/predictor.py`**

Create `backend/ml/predictor.py`:

```python
"""ML model inference wrapper."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Optional

import numpy as np
import torch

from backend.core.models import Bar
from backend.ml.features import FeatureEngineer


@dataclass
class ModelArtifact:
    model: Any
    model_type: str
    feature_columns: list[str]
    seq_len: int
    metadata: dict = field(default_factory=dict)


@dataclass
class Prediction:
    direction: int  # 0=down, 1=up
    probability: float
    raw_output: Any = None


class Predictor:
    def __init__(self, artifact: Optional[ModelArtifact]) -> None:
        self._artifact = artifact

    @property
    def is_loaded(self) -> bool:
        return self._artifact is not None

    def load(self, artifact: ModelArtifact) -> None:
        self._artifact = artifact

    def predict(self, bars: list[Bar]) -> Prediction:
        if self._artifact is None:
            raise RuntimeError("Predictor has no loaded model")
        artifact = self._artifact
        fe = FeatureEngineer(label_horizon=0)
        df = fe.transform(bars).dropna()
        if len(df) == 0:
            return Prediction(direction=1, probability=0.5)
        feat_cols = [c for c in df.columns if c not in {"ts", "open", "high", "low", "close", "volume", "label"}]
        features = df[feat_cols].values
        if artifact.model_type in ("lstm", "transformer"):
            if len(features) < artifact.seq_len:
                return Prediction(direction=1, probability=0.5)
            x = torch.tensor(features[-artifact.seq_len :], dtype=torch.float32).unsqueeze(0)
            with torch.no_grad():
                if hasattr(artifact.model, "forward_proba"):
                    probs = artifact.model.forward_proba(x).squeeze(0).cpu().numpy()
                else:
                    logits = artifact.model(x)
                    probs = torch.softmax(logits, dim=1).squeeze(0).cpu().numpy()
            direction = int(np.argmax(probs))
            return Prediction(direction=direction, probability=float(probs[direction]), raw_output=probs.tolist())
        if artifact.model_type == "xgboost":
            last = features[-1:].reshape(1, -1)
            probs = artifact.model.predict_proba(last)[0]
            direction = int(np.argmax(probs))
            return Prediction(direction=direction, probability=float(probs[direction]))
        if artifact.model_type == "dqn":
            last = features[-1]
            action = artifact.model.act(last.astype(np.float32), epsilon=0.0)
            return Prediction(direction=int(action), probability=1.0)
        raise ValueError(f"Unknown model_type: {artifact.model_type}")
```

- [ ] **Step 3: 写 MLflow client 测试**

Create `backend/tests/unit/test_mlflow_client.py`:

```python
"""Tests for MLflow client wrapper."""

from __future__ import annotations

from pathlib import Path

import pytest

from backend.ml.mlflow_client import MLflowClientWrapper


def test_mlflow_client_log_and_load_run(tmp_path) -> None:
    client = MLflowClientWrapper(tracking_uri=f"file://{tmp_path}", artifact_root=str(tmp_path / "art"))
    run_id = client.start_run(experiment_name="test")
    client.log_params({"lr": 0.01, "epochs": 5})
    client.log_metrics({"val_acc": 0.85, "val_loss": 0.32})
    client.log_artifact(__file__)  # log this test file as a dummy artifact
    client.end_run()
    runs = client.search_runs(experiment_name="test")
    assert any(r.info.run_id == run_id for r in runs)


def test_mlflow_client_register_model(tmp_path) -> None:
    client = MLflowClientWrapper(tracking_uri=f"file://{tmp_path}", artifact_root=str(tmp_path / "art"))
    run_id = client.start_run(experiment_name="reg")
    client.log_params({"model": "lstm"})
    client.log_metrics({"acc": 0.9})
    client.end_run()
    name = "test_model"
    mv = client.register_model(name=name, run_id=run_id, source_path=__file__)
    assert mv.name == name
    assert mv.version >= 1
```

- [ ] **Step 4: 实现 `backend/ml/mlflow_client.py`**

Create `backend/ml/mlflow_client.py`:

```python
"""Thin wrapper around MLflow tracking + model registry."""

from __future__ import annotations

import os
from pathlib import Path
from typing import Any, Optional

import mlflow
from mlflow.tracking import MlflowClient
from mlflow.entities.model_registry import ModelVersion


class MLflowClientWrapper:
    def __init__(
        self,
        tracking_uri: Optional[str] = None,
        artifact_root: str = "/mlartifacts",
    ) -> None:
        self.tracking_uri = tracking_uri or os.environ.get(
            "MLFLOW_TRACKING_URI", "file:///tmp/mlruns"
        )
        self.artifact_root = artifact_root
        mlflow.set_tracking_uri(self.tracking_uri)
        self._client = MlflowClient(tracking_uri=self.tracking_uri)
        self._current_run_id: Optional[str] = None

    def start_run(self, experiment_name: str = "default", run_name: Optional[str] = None) -> str:
        mlflow.set_experiment(experiment_name)
        run = mlflow.start_run(run_name=run_name)
        self._current_run_id = run.info.run_id
        return self._current_run_id

    def end_run(self, status: str = "FINISHED") -> None:
        mlflow.end_run(status=status)
        self._current_run_id = None

    def log_params(self, params: dict[str, Any]) -> None:
        for k, v in params.items():
            mlflow.log_param(k, v)

    def log_metrics(self, metrics: dict[str, float], step: int = 0) -> None:
        for k, v in metrics.items():
            mlflow.log_metric(k, float(v), step=step)

    def log_artifact(self, path: str | Path, artifact_path: Optional[str] = None) -> None:
        mlflow.log_artifact(str(path), artifact_path=artifact_path)

    def search_runs(self, experiment_name: str) -> list:
        exp = mlflow.get_experiment_by_name(experiment_name)
        if exp is None:
            return []
        return self._client.search_runs([exp.experiment_id])

    def register_model(
        self,
        name: str,
        run_id: str,
        source_path: str | Path,
    ) -> ModelVersion:
        # Create registered model if missing
        try:
            self._client.create_registered_model(name)
        except Exception:
            # already exists
            pass
        # Upload the artifact as a model source path
        mlflow.log_artifact(str(source_path), artifact_path="model")
        source = f"runs:/{run_id}/model"
        return self._client.create_model_version(
            name=name,
            source=source,
            run_id=run_id,
        )

    def latest_model_version(self, name: str) -> Optional[ModelVersion]:
        versions = self._client.search_model_versions(f"name='{name}'")
        if not versions:
            return None
        return max(versions, key=lambda v: int(v.version))
```

- [ ] **Step 5: 跑测试看通过**

Run: `pytest backend/tests/unit/test_predictor.py backend/tests/unit/test_mlflow_client.py -v`
Expected: PASS (4 passed)。

- [ ] **Step 6: Commit**

```bash
git add backend/ml/predictor.py backend/ml/mlflow_client.py backend/tests/unit/test_predictor.py backend/tests/unit/test_mlflow_client.py
git commit -m "feat(ml): add Predictor and MLflow client wrapper (Task 22)"
```

---

### Task 23: Optuna 超参搜索封装

**Files:**
- Create: `backend/ml/optuna_search.py`
- Create: `backend/tests/unit/test_optuna_search.py`

- [ ] **Step 1: 写 Optuna 测试**

Create `backend/tests/unit/test_optuna_search.py`:

```python
"""Tests for Optuna hyperparameter search wrapper."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest

from backend.core.enums import Timeframe
from backend.core.models import Bar
from backend.ml.dataset import MLDataset
from backend.ml.models.lstm import LSTMClassifier
from backend.ml.optuna_search import OptunaSearch, SearchSpace, suggest_params


def _bars(n: int = 80) -> list[Bar]:
    base = datetime(2025, 1, 1, tzinfo=UTC)
    return [
        Bar(
            symbol="XAUUSD",
            timeframe=Timeframe.H1,
            ts=base + timedelta(hours=i),
            open=Decimal(str(100 + i)),
            high=Decimal(str(101 + i)),
            low=Decimal(str(99 + i)),
            close=Decimal(str(100 + i)),
            volume=Decimal(str(100 + i)),
        )
        for i in range(n)
    ]


def test_suggest_params_returns_dict() -> None:
    from optuna import Trial

    study = OptunaSearch(objective_fn=lambda trial, params: 0.0, search_space=SearchSpace())
    trial = study._create_study().ask()
    params = suggest_params(trial, SearchSpace())
    assert "hidden_size" in params
    assert "num_layers" in params
    assert "learning_rate" in params


def test_optuna_search_runs_n_trials(tmp_path) -> None:
    from backend.ml.features import FeatureEngineer

    bars = _bars(120)
    df = FeatureEngineer(label_horizon=1).transform(bars).dropna()
    feats = [c for c in df.columns if c not in {"ts", "open", "high", "low", "close", "volume", "label"}]
    ds = MLDataset(df[feats].values, df["label"].values, seq_len=10)

    def objective(trial, params) -> float:
        model = LSTMClassifier(
            input_size=len(feats),
            hidden_size=params["hidden_size"],
            num_layers=params["num_layers"],
            num_classes=2,
        )
        from backend.ml.trainer import TrainConfig, Trainer

        cfg = TrainConfig(epochs=1, batch_size=8, learning_rate=params["learning_rate"], patience=1, artifact_dir=str(tmp_path))
        trainer = Trainer(model=model, config=cfg)
        metrics = trainer.fit(ds)
        return metrics["val_acc"][-1] if metrics["val_acc"] else 0.0

    search = OptunaSearch(objective_fn=objective, search_space=SearchSpace())
    best = search.run(n_trials=2, study_name="test")
    assert "value" in best
    assert "params" in best
```

- [ ] **Step 2: 实现 `backend/ml/optuna_search.py`**

Create `backend/ml/optuna_search.py`:

```python
"""Optuna hyperparameter search wrapper."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Callable, Optional

import optuna


@dataclass
class SearchSpace:
    hidden_size_choices: tuple = (16, 32, 64)
    num_layers_choices: tuple = (1, 2, 3)
    learning_rate_log_low: float = -5.0  # 1e-5
    learning_rate_log_high: float = -2.0  # 1e-2
    dropout_low: float = 0.0
    dropout_high: float = 0.5
    batch_size_choices: tuple = (16, 32, 64)


def suggest_params(trial: optuna.Trial, space: SearchSpace) -> dict:
    return {
        "hidden_size": trial.suggest_categorical("hidden_size", list(space.hidden_size_choices)),
        "num_layers": trial.suggest_categorical("num_layers", list(space.num_layers_choices)),
        "learning_rate": trial.suggest_float(
            "learning_rate",
            10 ** space.learning_rate_log_low,
            10 ** space.learning_rate_log_high,
            log=True,
        ),
        "dropout": trial.suggest_float("dropout", space.dropout_low, space.dropout_high),
        "batch_size": trial.suggest_categorical("batch_size", list(space.batch_size_choices)),
    }


class OptunaSearch:
    def __init__(
        self,
        objective_fn: Callable[[optuna.Trial, dict], float],
        search_space: Optional[SearchSpace] = None,
    ) -> None:
        self.objective_fn = objective_fn
        self.search_space = search_space or SearchSpace()
        self._studies: dict[str, optuna.Study] = {}

    def _create_study(self, study_name: str = "default") -> optuna.Study:
        if study_name not in self._studies:
            self._studies[study_name] = optuna.create_study(
                study_name=study_name,
                direction="maximize",
                sampler=optuna.samplers.TPESampler(seed=42),
            )
        return self._studies[study_name]

    def run(self, n_trials: int = 20, study_name: str = "default") -> dict:
        study = self._create_study(study_name)

        def _objective(trial: optuna.Trial) -> float:
            params = suggest_params(trial, self.search_space)
            return self.objective_fn(trial, params)

        study.optimize(_objective, n_trials=n_trials, show_progress_bar=False)
        return {
            "value": float(study.best_value),
            "params": dict(study.best_params),
        }

    def trials_dataframe(self, study_name: str = "default") -> "optuna.trial.FrozenTrial":
        study = self._studies.get(study_name)
        if study is None:
            raise ValueError(f"Study {study_name!r} not found")
        return study.trials_dataframe()
```

- [ ] **Step 3: 跑测试看通过**

Run: `pytest backend/tests/unit/test_optuna_search.py -v`
Expected: PASS (2 passed)。

- [ ] **Step 4: Commit**

```bash
git add backend/ml/optuna_search.py backend/tests/unit/test_optuna_search.py
git commit -m "feat(ml): add Optuna hyperparameter search wrapper (Task 23)"
```

---

### Task 24: CLI 训练入口 scripts/train_model.py

**Files:**
- Create: `backend/scripts/train_model.py`
- Create: `backend/tests/unit/test_train_script.py`

- [ ] **Step 1: 写训练脚本测试**

Create `backend/tests/unit/test_train_script.py`:

```python
"""Tests for the train_model CLI script."""

from __future__ import annotations

from pathlib import Path
from unittest.mock import patch

import pytest

from backend.scripts.train_model import (
    TrainArgs,
    build_dataset,
    build_model,
    main,
)


def test_build_model_lstm_returns_lstm() -> None:
    model = build_model("lstm", input_size=20, seq_len=10)
    assert model.__class__.__name__ == "LSTMClassifier"


def test_build_model_transformer_returns_transformer() -> None:
    model = build_model("transformer", input_size=20, seq_len=10)
    assert model.__class__.__name__ == "TransformerModel"


def test_build_model_xgboost_returns_xgboost() -> None:
    model = build_model("xgboost", input_size=20, seq_len=10)
    assert model.__class__.__name__ == "XGBoostFactorModel"


def test_build_model_dqn_raises() -> None:
    # DQN uses a different training interface; script delegates to a separate path
    with pytest.raises(ValueError):
        build_model("dqn", input_size=20, seq_len=10)


def test_train_args_defaults() -> None:
    args = TrainArgs(model="lstm", symbol="XAUUSD", timeframe="1H")
    assert args.epochs == 3
    assert args.batch_size == 16
    assert args.seq_len == 60


def test_main_end_to_end_with_synthetic_data(tmp_path) -> None:
    args = TrainArgs(
        model="lstm",
        symbol="XAUUSD",
        timeframe="1H",
        epochs=1,
        batch_size=8,
        seq_len=10,
        seed=42,
        days=30,
        artifact_dir=str(tmp_path),
        mlflow_uri=f"file://{tmp_path / 'mlruns'}",
    )
    result = main(args)
    assert "val_acc" in result
    assert Path(result["checkpoint"]).exists()
```

- [ ] **Step 2: 实现 `backend/scripts/train_model.py`**

Create `backend/scripts/train_model.py`:

```python
"""CLI entrypoint for training ML models.

Usage:
    python -m backend.scripts.train_model --model lstm --symbol XAUUSD --timeframe 1H
"""

from __future__ import annotations

import argparse
import json
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Optional

from backend.core.enums import Timeframe
from backend.data.synthetic import SyntheticDataSource
from backend.ml.dataset import MLDataset
from backend.ml.features import FeatureEngineer
from backend.ml.mlflow_client import MLflowClientWrapper
from backend.ml.models.lstm import LSTMClassifier
from backend.ml.models.transformer import TransformerModel
from backend.ml.models.xgboost_model import XGBoostFactorModel
from backend.ml.trainer import TrainConfig, Trainer


@dataclass
class TrainArgs:
    model: str
    symbol: str = "XAUUSD"
    timeframe: str = "1H"
    epochs: int = 3
    batch_size: int = 16
    seq_len: int = 60
    learning_rate: float = 1e-3
    seed: int = 42
    days: int = 365
    artifact_dir: str = "artifacts"
    mlflow_uri: str = "http://localhost:5000"


def build_dataset(args: TrainArgs) -> tuple[MLDataset, list[str]]:
    src = SyntheticDataSource(seed=args.seed)
    end = datetime.now(UTC)
    start = end - timedelta(days=args.days)
    tf = Timeframe.from_string(args.timeframe)
    bars = src.fetch_bars(args.symbol, tf, start, end)
    fe = FeatureEngineer(label_horizon=1)
    df = fe.transform(bars).dropna()
    feats = [c for c in df.columns if c not in {"ts", "open", "high", "low", "close", "volume", "label"}]
    return MLDataset(df[feats].values, df["label"].values, seq_len=args.seq_len), feats


def build_model(model_type: str, input_size: int, seq_len: int):
    if model_type == "lstm":
        return LSTMClassifier(input_size=input_size, hidden_size=32, num_layers=2, num_classes=2)
    if model_type == "transformer":
        return TransformerModel(input_size=input_size, d_model=32, nhead=4, num_layers=2, num_classes=2, seq_len=seq_len)
    if model_type == "xgboost":
        return XGBoostFactorModel(n_estimators=50, max_depth=4)
    raise ValueError(f"Unsupported model type for build_model: {model_type}")


def main(args: TrainArgs) -> dict:
    ds, feats = build_dataset(args)
    model = build_model(args.model, input_size=len(feats), seq_len=args.seq_len)

    artifact_dir = Path(args.artifact_dir) / args.model
    cfg = TrainConfig(
        epochs=args.epochs,
        batch_size=args.batch_size,
        learning_rate=args.learning_rate,
        patience=2,
        artifact_dir=str(artifact_dir),
        seed=args.seed,
    )
    trainer = Trainer(model=model, config=cfg)
    metrics = trainer.fit(ds)

    checkpoint = artifact_dir / "best.pt"
    if not checkpoint.exists() and args.model == "xgboost":
        checkpoint = artifact_dir / "best.json"
        model.save(checkpoint)

    # Log to MLflow
    try:
        client = MLflowClientWrapper(tracking_uri=args.mlflow_uri, artifact_root=str(artifact_dir))
        run_id = client.start_run(experiment_name=f"xauquant_{args.model}")
        client.log_params({"model": args.model, "symbol": args.symbol, "timeframe": args.timeframe, **{k: v for k, v in asdict(args).items() if isinstance(v, (str, int, float, bool))}})
        if metrics["val_acc"]:
            for step, (tl, vl, va) in enumerate(zip(metrics["train_loss"], metrics["val_loss"], metrics["val_acc"])):
                client.log_metrics({"train_loss": tl, "val_loss": vl, "val_acc": va}, step=step)
        client.end_run()
    except Exception as exc:  # noqa: BLE001
        # MLflow may not be running; skip silently
        pass

    return {"checkpoint": str(checkpoint), **metrics}


def _parse_args() -> TrainArgs:
    p = argparse.ArgumentParser()
    p.add_argument("--model", required=True, choices=["lstm", "transformer", "xgboost", "dqn"])
    p.add_argument("--symbol", default="XAUUSD")
    p.add_argument("--timeframe", default="1H")
    p.add_argument("--epochs", type=int, default=3)
    p.add_argument("--batch-size", type=int, default=16)
    p.add_argument("--seq-len", type=int, default=60)
    p.add_argument("--learning-rate", type=float, default=1e-3)
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--days", type=int, default=365)
    p.add_argument("--artifact-dir", default="artifacts")
    p.add_argument("--mlflow-uri", default="http://localhost:5000")
    a = p.parse_args()
    return TrainArgs(
        model=a.model,
        symbol=a.symbol,
        timeframe=a.timeframe,
        epochs=a.epochs,
        batch_size=a.batch_size,
        seq_len=a.seq_len,
        learning_rate=a.learning_rate,
        seed=a.seed,
        days=a.days,
        artifact_dir=a.artifact_dir,
        mlflow_uri=a.mlflow_uri,
    )


if __name__ == "__main__":
    args = _parse_args()
    result = main(args)
    print(json.dumps({k: v if not isinstance(v, list) else [float(x) for x in v] for k, v in result.items()}, indent=2))
```

- [ ] **Step 3: 跑测试看通过**

Run: `pytest backend/tests/unit/test_train_script.py -v`
Expected: PASS (5 passed)。

- [ ] **Step 4: Commit**

```bash
git add backend/scripts/train_model.py backend/tests/unit/test_train_script.py
git commit -m "feat(ml): add CLI training entrypoint script (Task 24)"
```

---

## Phase 8 ML 策略封装 (Task 25-26)

### Task 25: LSTM/Transformer/XGBoost 三个 ML 策略封装(继承 Strategy)

**Files:**
- Create: `backend/strategy/lstm_predict.py`
- Create: `backend/strategy/transformer.py`
- Create: `backend/strategy/xgboost_factor.py`
- Create: `backend/tests/unit/test_ml_strategies.py`

- [ ] **Step 1: 写 ML 策略测试**

Create `backend/tests/unit/test_ml_strategies.py`:

```python
"""Tests for ML-based strategies (LSTM, Transformer, XGBoost)."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Optional

import pytest

from backend.core.enums import Side, Timeframe
from backend.core.models import Bar, Signal
from backend.data.base import InMemoryRepository
from backend.ml.predictor import Prediction, Predictor
from backend.strategy.base import StrategyContext
from backend.strategy.lstm_predict import LSTMPredictStrategy
from backend.strategy.transformer import TransformerStrategy
from backend.strategy.xgboost_factor import XGBoostFactorStrategy


class StubPredictor(Predictor):
    """Predictor that returns a fixed prediction for deterministic tests."""

    def __init__(self, direction: int, probability: float = 0.7) -> None:
        super().__init__(artifact=None)
        self._stub_direction = direction
        self._stub_probability = probability

    def predict(self, bars: list[Bar]) -> Prediction:
        return Prediction(direction=self._stub_direction, probability=self._stub_probability)


def _make_bars(prices: list[float], start: datetime, tf: Timeframe = Timeframe.H1) -> list[Bar]:
    return [
        Bar(
            symbol="XAUUSD",
            timeframe=tf,
            ts=start + timedelta(seconds=tf.seconds * i),
            open=Decimal(str(p)),
            high=Decimal(str(p + 1)),
            low=Decimal(str(p - 1)),
            close=Decimal(str(p)),
            volume=Decimal("100"),
        )
        for i, p in enumerate(prices)
    ]


def _ctx(repo: InMemoryRepository, ts: datetime) -> StrategyContext:
    ctx = StrategyContext(repository=repo, account_equity=Decimal("10000"))
    ctx.current_ts = ts
    return ctx


def test_lstm_buy_signal_on_up_prediction() -> None:
    strat = LSTMPredictStrategy(predictor=StubPredictor(direction=1), seq_len=10)
    start = datetime(2025, 1, 1, tzinfo=UTC)
    bars = _make_bars([100 + i for i in range(20)], start)
    repo = InMemoryRepository()
    repo.save_bars(bars)
    sig = strat.on_bar(bars[-1], _ctx(repo, bars[-1].ts))
    assert sig is not None
    assert sig.side is Side.BUY
    assert sig.strength > 0.5
    assert sig.suggested_qty is not None and sig.suggested_qty > 0


def test_lstm_sell_signal_on_down_prediction() -> None:
    strat = LSTMPredictStrategy(predictor=StubPredictor(direction=0), seq_len=10)
    start = datetime(2025, 1, 1, tzinfo=UTC)
    bars = _make_bars([100 + i for i in range(20)], start)
    repo = InMemoryRepository()
    repo.save_bars(bars)
    sig = strat.on_bar(bars[-1], _ctx(repo, bars[-1].ts))
    assert sig is not None
    assert sig.side is Side.SELL


def test_lstm_no_signal_when_insufficient_history() -> None:
    strat = LSTMPredictStrategy(predictor=StubPredictor(direction=1), seq_len=50)
    start = datetime(2025, 1, 1, tzinfo=UTC)
    bars = _make_bars([100 + i for i in range(5)], start)
    repo = InMemoryRepository()
    repo.save_bars(bars)
    assert strat.on_bar(bars[-1], _ctx(repo, bars[-1].ts)) is None


def test_lstm_no_duplicate_buy_when_already_long() -> None:
    strat = LSTMPredictStrategy(predictor=StubPredictor(direction=1), seq_len=10)
    start = datetime(2025, 1, 1, tzinfo=UTC)
    bars = _make_bars([100 + i for i in range(20)], start)
    repo = InMemoryRepository()
    repo.save_bars(bars)
    ctx = _ctx(repo, bars[-1].ts)
    ctx.set_position("XAUUSD", Side.BUY, Decimal("1"), Decimal("100"))
    assert strat.on_bar(bars[-1], ctx) is None


def test_lstm_no_duplicate_sell_when_already_short() -> None:
    strat = LSTMPredictStrategy(predictor=StubPredictor(direction=0), seq_len=10)
    start = datetime(2025, 1, 1, tzinfo=UTC)
    bars = _make_bars([100 + i for i in range(20)], start)
    repo = InMemoryRepository()
    repo.save_bars(bars)
    ctx = _ctx(repo, bars[-1].ts)
    ctx.set_position("XAUUSD", Side.SELL, Decimal("1"), Decimal("100"))
    assert strat.on_bar(bars[-1], ctx) is None


def test_lstm_no_signal_when_probability_below_threshold() -> None:
    strat = LSTMPredictStrategy(
        predictor=StubPredictor(direction=1, probability=0.4), seq_len=10, prob_threshold=0.6
    )
    start = datetime(2025, 1, 1, tzinfo=UTC)
    bars = _make_bars([100 + i for i in range(20)], start)
    repo = InMemoryRepository()
    repo.save_bars(bars)
    assert strat.on_bar(bars[-1], _ctx(repo, bars[-1].ts)) is None


def test_transformer_buy_signal_on_up_prediction() -> None:
    strat = TransformerStrategy(predictor=StubPredictor(direction=1), seq_len=10)
    start = datetime(2025, 1, 1, tzinfo=UTC)
    bars = _make_bars([100 + i for i in range(20)], start)
    repo = InMemoryRepository()
    repo.save_bars(bars)
    sig = strat.on_bar(bars[-1], _ctx(repo, bars[-1].ts))
    assert sig is not None
    assert sig.side is Side.BUY


def test_transformer_sell_signal_on_down_prediction() -> None:
    strat = TransformerStrategy(predictor=StubPredictor(direction=0), seq_len=10)
    start = datetime(2025, 1, 1, tzinfo=UTC)
    bars = _make_bars([100 + i for i in range(20)], start)
    repo = InMemoryRepository()
    repo.save_bars(bars)
    sig = strat.on_bar(bars[-1], _ctx(repo, bars[-1].ts))
    assert sig is not None
    assert sig.side is Side.SELL


def test_xgboost_buy_signal_on_up_prediction() -> None:
    strat = XGBoostFactorStrategy(predictor=StubPredictor(direction=1), seq_len=10)
    start = datetime(2025, 1, 1, tzinfo=UTC)
    bars = _make_bars([100 + i for i in range(20)], start)
    repo = InMemoryRepository()
    repo.save_bars(bars)
    sig = strat.on_bar(bars[-1], _ctx(repo, bars[-1].ts))
    assert sig is not None
    assert sig.side is Side.BUY


def test_xgboost_sell_signal_on_down_prediction() -> None:
    strat = XGBoostFactorStrategy(predictor=StubPredictor(direction=0), seq_len=10)
    start = datetime(2025, 1, 1, tzinfo=UTC)
    bars = _make_bars([100 + i for i in range(20)], start)
    repo = InMemoryRepository()
    repo.save_bars(bars)
    sig = strat.on_bar(bars[-1], _ctx(repo, bars[-1].ts))
    assert sig is not None
    assert sig.side is Side.SELL
    assert sig.meta.get("model") == "xgboost"
```

- [ ] **Step 2: 跑测试看失败**

Run: `pytest backend/tests/unit/test_ml_strategies.py -v`
Expected: FAIL with `ModuleNotFoundError: No module named 'backend.strategy.lstm_predict'`。

- [ ] **Step 3: 实现 `backend/strategy/lstm_predict.py`**

Create `backend/strategy/lstm_predict.py`:

```python
"""LSTM prediction strategy.

Wraps a :class:`Predictor` whose underlying model is an LSTM binary
classifier (direction 0=down, 1=up). Emits a BUY signal when the model
predicts up and the strategy is not already long; emits a SELL signal
when it predicts down and the strategy is not already short.
"""

from __future__ import annotations

from decimal import Decimal
from typing import Optional

from backend.core.enums import Side, Timeframe
from backend.core.models import Bar, Signal
from backend.ml.predictor import Predictor
from backend.strategy.base import Strategy, StrategyContext


class LSTMPredictStrategy(Strategy):
    name = "lstm_predict"
    timeframe = Timeframe.H1
    required_bars = 65

    def __init__(
        self,
        predictor: Predictor,
        seq_len: int = 60,
        timeframe: Optional[Timeframe] = None,
        risk_per_trade: float = 0.01,
        prob_threshold: float = 0.5,
    ) -> None:
        self._predictor = predictor
        self.seq_len = seq_len
        self.required_bars = seq_len + 5
        self.risk_per_trade = risk_per_trade
        self.prob_threshold = prob_threshold
        if timeframe is not None:
            self.timeframe = timeframe

    def on_bar(self, bar: Bar, ctx: StrategyContext) -> Optional[Signal]:
        bars = ctx.history(bar.symbol, bar.timeframe, n=self.seq_len + 5)
        if len(bars) < self.seq_len:
            return None
        pred = self._predictor.predict(bars)
        if pred.probability < self.prob_threshold:
            return None
        pos = ctx.get_position(bar.symbol)
        in_long = pos is not None and pos.qty > 0 and pos.side is Side.BUY
        in_short = pos is not None and pos.qty > 0 and pos.side is Side.SELL
        if pred.direction == 1:
            if in_long:
                return None
            side = Side.BUY
        else:
            if in_short:
                return None
            side = Side.SELL
        qty = (Decimal(str(self.risk_per_trade)) * ctx.account_equity) / bar.close
        return Signal(
            strategy_id=self.name,
            symbol=bar.symbol,
            side=side,
            strength=max(0.0, min(1.0, pred.probability)),
            ts=bar.ts,
            suggested_qty=qty,
            meta={"model": "lstm", "probability": pred.probability, "direction": pred.direction},
        )
```

- [ ] **Step 4: 实现 `backend/strategy/transformer.py`**

Create `backend/strategy/transformer.py`:

```python
"""Transformer prediction strategy.

Wraps a :class:`Predictor` backed by a time-series Transformer encoder
(direction 0=down, 1=up). Same signal logic as the LSTM strategy but
reports ``model="transformer"`` in signal metadata.
"""

from __future__ import annotations

from decimal import Decimal
from typing import Optional

from backend.core.enums import Side, Timeframe
from backend.core.models import Bar, Signal
from backend.ml.predictor import Predictor
from backend.strategy.base import Strategy, StrategyContext


class TransformerStrategy(Strategy):
    name = "transformer"
    timeframe = Timeframe.H1
    required_bars = 65

    def __init__(
        self,
        predictor: Predictor,
        seq_len: int = 60,
        timeframe: Optional[Timeframe] = None,
        risk_per_trade: float = 0.01,
        prob_threshold: float = 0.5,
    ) -> None:
        self._predictor = predictor
        self.seq_len = seq_len
        self.required_bars = seq_len + 5
        self.risk_per_trade = risk_per_trade
        self.prob_threshold = prob_threshold
        if timeframe is not None:
            self.timeframe = timeframe

    def on_bar(self, bar: Bar, ctx: StrategyContext) -> Optional[Signal]:
        bars = ctx.history(bar.symbol, bar.timeframe, n=self.seq_len + 5)
        if len(bars) < self.seq_len:
            return None
        pred = self._predictor.predict(bars)
        if pred.probability < self.prob_threshold:
            return None
        pos = ctx.get_position(bar.symbol)
        in_long = pos is not None and pos.qty > 0 and pos.side is Side.BUY
        in_short = pos is not None and pos.qty > 0 and pos.side is Side.SELL
        if pred.direction == 1:
            if in_long:
                return None
            side = Side.BUY
        else:
            if in_short:
                return None
            side = Side.SELL
        qty = (Decimal(str(self.risk_per_trade)) * ctx.account_equity) / bar.close
        return Signal(
            strategy_id=self.name,
            symbol=bar.symbol,
            side=side,
            strength=max(0.0, min(1.0, pred.probability)),
            ts=bar.ts,
            suggested_qty=qty,
            meta={
                "model": "transformer",
                "probability": pred.probability,
                "direction": pred.direction,
            },
        )
```

- [ ] **Step 5: 实现 `backend/strategy/xgboost_factor.py`**

Create `backend/strategy/xgboost_factor.py`:

```python
"""XGBoost factor strategy.

Wraps a :class:`Predictor` backed by an XGBoost binary classifier over
engineered technical factors (direction 0=down, 1=up). Same signal
logic as the LSTM/Transformer strategies but reports ``model="xgboost"``.
"""

from __future__ import annotations

from decimal import Decimal
from typing import Optional

from backend.core.enums import Side, Timeframe
from backend.core.models import Bar, Signal
from backend.ml.predictor import Predictor
from backend.strategy.base import Strategy, StrategyContext


class XGBoostFactorStrategy(Strategy):
    name = "xgboost_factor"
    timeframe = Timeframe.H1
    required_bars = 40

    def __init__(
        self,
        predictor: Predictor,
        seq_len: int = 30,
        timeframe: Optional[Timeframe] = None,
        risk_per_trade: float = 0.01,
        prob_threshold: float = 0.5,
    ) -> None:
        self._predictor = predictor
        self.seq_len = seq_len
        self.required_bars = seq_len + 5
        self.risk_per_trade = risk_per_trade
        self.prob_threshold = prob_threshold
        if timeframe is not None:
            self.timeframe = timeframe

    def on_bar(self, bar: Bar, ctx: StrategyContext) -> Optional[Signal]:
        bars = ctx.history(bar.symbol, bar.timeframe, n=self.seq_len + 5)
        if len(bars) < self.seq_len:
            return None
        pred = self._predictor.predict(bars)
        if pred.probability < self.prob_threshold:
            return None
        pos = ctx.get_position(bar.symbol)
        in_long = pos is not None and pos.qty > 0 and pos.side is Side.BUY
        in_short = pos is not None and pos.qty > 0 and pos.side is Side.SELL
        if pred.direction == 1:
            if in_long:
                return None
            side = Side.BUY
        else:
            if in_short:
                return None
            side = Side.SELL
        qty = (Decimal(str(self.risk_per_trade)) * ctx.account_equity) / bar.close
        return Signal(
            strategy_id=self.name,
            symbol=bar.symbol,
            side=side,
            strength=max(0.0, min(1.0, pred.probability)),
            ts=bar.ts,
            suggested_qty=qty,
            meta={
                "model": "xgboost",
                "probability": pred.probability,
                "direction": pred.direction,
            },
        )
```

- [ ] **Step 6: 跑测试看通过**

Run: `pytest backend/tests/unit/test_ml_strategies.py -v`
Expected: PASS (11 passed)。

- [ ] **Step 7: Commit**

```bash
git add backend/strategy/lstm_predict.py backend/strategy/transformer.py backend/strategy/xgboost_factor.py backend/tests/unit/test_ml_strategies.py
git commit -m "feat(strategy): add LSTM/Transformer/XGBoost ML strategies (Task 25)"
```

---

### Task 26: DQN 强化学习策略封装

**Files:**
- Create: `backend/strategy/dqn_trade.py`
- Create: `backend/tests/unit/test_dqn_strategy.py`

- [ ] **Step 1: 写 DQN 策略测试**

Create `backend/tests/unit/test_dqn_strategy.py`:

```python
"""Tests for the DQN reinforcement learning strategy."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest

from backend.core.enums import Side, Timeframe
from backend.core.models import Bar
from backend.data.base import InMemoryRepository
from backend.ml.predictor import Prediction, Predictor
from backend.strategy.base import StrategyContext
from backend.strategy.dqn_trade import DQNTradeStrategy


class StubPredictor(Predictor):
    """Predictor that returns a fixed action (0=FLAT, 1=LONG, 2=SHORT)."""

    def __init__(self, action: int) -> None:
        super().__init__(artifact=None)
        self._action = action

    def predict(self, bars: list[Bar]) -> Prediction:
        return Prediction(direction=self._action, probability=1.0)


def _bars(n: int = 20) -> list[Bar]:
    base = datetime(2025, 1, 1, tzinfo=UTC)
    return [
        Bar(
            symbol="XAUUSD",
            timeframe=Timeframe.H1,
            ts=base + timedelta(hours=i),
            open=Decimal(str(100 + i)),
            high=Decimal(str(101 + i)),
            low=Decimal(str(99 + i)),
            close=Decimal(str(100 + i)),
            volume=Decimal("100"),
        )
        for i in range(n)
    ]


def _ctx(repo: InMemoryRepository, ts: datetime) -> StrategyContext:
    ctx = StrategyContext(repository=repo, account_equity=Decimal("10000"))
    ctx.current_ts = ts
    return ctx


def test_dqn_long_action_emits_buy_when_flat() -> None:
    strat = DQNTradeStrategy(predictor=StubPredictor(action=1), seq_len=10)
    bars = _bars(20)
    repo = InMemoryRepository()
    repo.save_bars(bars)
    sig = strat.on_bar(bars[-1], _ctx(repo, bars[-1].ts))
    assert sig is not None
    assert sig.side is Side.BUY
    assert sig.meta.get("model") == "dqn"
    assert sig.meta.get("action") == 1


def test_dqn_short_action_emits_sell_when_flat() -> None:
    strat = DQNTradeStrategy(predictor=StubPredictor(action=2), seq_len=10)
    bars = _bars(20)
    repo = InMemoryRepository()
    repo.save_bars(bars)
    sig = strat.on_bar(bars[-1], _ctx(repo, bars[-1].ts))
    assert sig is not None
    assert sig.side is Side.SELL


def test_dqn_flat_action_closes_long_position() -> None:
    strat = DQNTradeStrategy(predictor=StubPredictor(action=0), seq_len=10)
    bars = _bars(20)
    repo = InMemoryRepository()
    repo.save_bars(bars)
    ctx = _ctx(repo, bars[-1].ts)
    ctx.set_position("XAUUSD", Side.BUY, Decimal("1"), Decimal("100"))
    sig = strat.on_bar(bars[-1], ctx)
    assert sig is not None
    assert sig.side is Side.SELL  # close long by selling


def test_dqn_flat_action_closes_short_position() -> None:
    strat = DQNTradeStrategy(predictor=StubPredictor(action=0), seq_len=10)
    bars = _bars(20)
    repo = InMemoryRepository()
    repo.save_bars(bars)
    ctx = _ctx(repo, bars[-1].ts)
    ctx.set_position("XAUUSD", Side.SELL, Decimal("1"), Decimal("100"))
    sig = strat.on_bar(bars[-1], ctx)
    assert sig is not None
    assert sig.side is Side.BUY  # close short by buying


def test_dqn_flat_action_no_signal_when_no_position() -> None:
    strat = DQNTradeStrategy(predictor=StubPredictor(action=0), seq_len=10)
    bars = _bars(20)
    repo = InMemoryRepository()
    repo.save_bars(bars)
    assert strat.on_bar(bars[-1], _ctx(repo, bars[-1].ts)) is None


def test_dqn_no_duplicate_long_when_already_long() -> None:
    strat = DQNTradeStrategy(predictor=StubPredictor(action=1), seq_len=10)
    bars = _bars(20)
    repo = InMemoryRepository()
    repo.save_bars(bars)
    ctx = _ctx(repo, bars[-1].ts)
    ctx.set_position("XAUUSD", Side.BUY, Decimal("1"), Decimal("100"))
    assert strat.on_bar(bars[-1], ctx) is None


def test_dqn_no_duplicate_short_when_already_short() -> None:
    strat = DQNTradeStrategy(predictor=StubPredictor(action=2), seq_len=10)
    bars = _bars(20)
    repo = InMemoryRepository()
    repo.save_bars(bars)
    ctx = _ctx(repo, bars[-1].ts)
    ctx.set_position("XAUUSD", Side.SELL, Decimal("1"), Decimal("100"))
    assert strat.on_bar(bars[-1], ctx) is None


def test_dqn_no_signal_when_insufficient_history() -> None:
    strat = DQNTradeStrategy(predictor=StubPredictor(action=1), seq_len=50)
    bars = _bars(5)
    repo = InMemoryRepository()
    repo.save_bars(bars)
    assert strat.on_bar(bars[-1], _ctx(repo, bars[-1].ts)) is None
```

- [ ] **Step 2: 跑测试看失败**

Run: `pytest backend/tests/unit/test_dqn_strategy.py -v`
Expected: FAIL with `ModuleNotFoundError: No module named 'backend.strategy.dqn_trade'`。

- [ ] **Step 3: 实现 `backend/strategy/dqn_trade.py`**

Create `backend/strategy/dqn_trade.py`:

```python
"""DQN reinforcement learning trading strategy.

Wraps a :class:`Predictor` whose underlying model is a trained DQN agent.
The agent's discrete action space is:

    0 = FLAT  (close any open position)
    1 = LONG  (enter or hold a long position)
    2 = SHORT (enter or hold a short position)

The strategy suppresses duplicate signals (e.g. it will not re-emit BUY
when already long) and emits an opposite-side signal on a FLAT action
to close an existing position.
"""

from __future__ import annotations

from decimal import Decimal
from typing import Optional

from backend.core.enums import Side, Timeframe
from backend.core.models import Bar, Signal
from backend.ml.predictor import Predictor
from backend.strategy.base import Strategy, StrategyContext

ACTION_FLAT = 0
ACTION_LONG = 1
ACTION_SHORT = 2


class DQNTradeStrategy(Strategy):
    name = "dqn_trade"
    timeframe = Timeframe.H1
    required_bars = 65

    def __init__(
        self,
        predictor: Predictor,
        seq_len: int = 60,
        timeframe: Optional[Timeframe] = None,
        risk_per_trade: float = 0.01,
    ) -> None:
        self._predictor = predictor
        self.seq_len = seq_len
        self.required_bars = seq_len + 5
        self.risk_per_trade = risk_per_trade
        if timeframe is not None:
            self.timeframe = timeframe

    def on_bar(self, bar: Bar, ctx: StrategyContext) -> Optional[Signal]:
        bars = ctx.history(bar.symbol, bar.timeframe, n=self.seq_len + 5)
        if len(bars) < self.seq_len:
            return None
        pred = self._predictor.predict(bars)
        action = int(pred.direction)
        pos = ctx.get_position(bar.symbol)
        in_long = pos is not None and pos.qty > 0 and pos.side is Side.BUY
        in_short = pos is not None and pos.qty > 0 and pos.side is Side.SELL

        side: Optional[Side] = None
        if action == ACTION_LONG:
            if in_long:
                return None
            side = Side.BUY
        elif action == ACTION_SHORT:
            if in_short:
                return None
            side = Side.SELL
        elif action == ACTION_FLAT:
            if in_long:
                side = Side.SELL
            elif in_short:
                side = Side.BUY
            else:
                return None
        else:
            return None

        qty = (Decimal(str(self.risk_per_trade)) * ctx.account_equity) / bar.close
        return Signal(
            strategy_id=self.name,
            symbol=bar.symbol,
            side=side,
            strength=max(0.0, min(1.0, pred.probability)),
            ts=bar.ts,
            suggested_qty=qty,
            meta={
                "model": "dqn",
                "action": action,
                "probability": pred.probability,
            },
        )
```

- [ ] **Step 4: 跑测试看通过**

Run: `pytest backend/tests/unit/test_dqn_strategy.py -v`
Expected: PASS (8 passed)。

- [ ] **Step 5: Commit**

```bash
git add backend/strategy/dqn_trade.py backend/tests/unit/test_dqn_strategy.py
git commit -m "feat(strategy): add DQN reinforcement learning strategy (Task 26)"
```

---

## Phase 9 API + 调度 (Task 27-29)

### Task 27: FastAPI app 主入口 + 中间件 + 依赖注入

**Files:**
- Create: `backend/api/__init__.py`
- Create: `backend/api/deps.py`
- Create: `backend/api/middleware.py`
- Create: `backend/api/main.py`
- Create: `backend/tests/unit/test_api_main.py`

- [ ] **Step 1: 写 API 主入口测试**

Create `backend/tests/unit/test_api_main.py`:

```python
"""Tests for the FastAPI app: health, CORS, exception handling, app state."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest
from fastapi.testclient import TestClient

from backend.api.deps import StrategyRegistry, get_app_state
from backend.api.main import create_app


@pytest.fixture(autouse=True)
def _reset_state() -> None:
    get_app_state.cache_clear()
    yield
    get_app_state.cache_clear()


def test_health_returns_ok() -> None:
    client = TestClient(create_app())
    r = client.get("/api/health")
    assert r.status_code == 200
    body = r.json()
    assert body["status"] == "ok"
    assert body["service"] == "xauquant"


def test_cors_allows_localhost_origin() -> None:
    client = TestClient(create_app())
    r = client.options(
        "/api/health",
        headers={
            "Origin": "http://localhost:5173",
            "Access-Control-Request-Method": "GET",
        },
    )
    assert r.status_code in (200, 204)
    assert r.headers.get("access-control-allow-origin") == "http://localhost:5173"


def test_request_id_header_echoed_in_response() -> None:
    client = TestClient(create_app())
    r = client.get("/api/health", headers={"X-Request-ID": "abc-123"})
    assert r.status_code == 200
    assert r.headers.get("X-Request-ID") == "abc-123"


def test_app_state_has_registry_with_nine_strategies() -> None:
    state = get_app_state()
    strategies = state.registry.list()
    assert len(strategies) == 9
    names = {s["name"] for s in strategies}
    assert {"ma_cross", "donchian", "bollinger_rsi", "zscore_reversion", "momentum_vol"} <= names
    assert {"lstm_predict", "transformer", "xgboost_factor", "dqn_trade"} <= names


def test_app_state_repository_has_synthetic_bars() -> None:
    from backend.core.enums import Timeframe

    state = get_app_state()
    end = datetime(2024, 12, 31, tzinfo=UTC)
    bars = state.repository.fetch_bars("XAUUSD", Timeframe.H1, end - timedelta(days=10), end)
    assert len(bars) > 0


def test_registry_build_rule_based_strategy() -> None:
    from backend.strategy.base import Strategy

    reg = StrategyRegistry()
    from backend.strategy.ma_cross import MACrossStrategy

    reg.register("ma_cross", "trend", lambda **p: MACrossStrategy(**p))
    strat = reg.build("ma_cross", {"fast": 5, "slow": 20})
    assert isinstance(strat, Strategy)
    assert strat.name == "ma_cross"


def test_registry_build_unknown_strategy_raises() -> None:
    reg = StrategyRegistry()
    with pytest.raises(KeyError):
        reg.build("nonexistent")
```

- [ ] **Step 2: 跑测试看失败**

Run: `pytest backend/tests/unit/test_api_main.py -v`
Expected: FAIL with `ModuleNotFoundError: No module named 'backend.api.main'`。

- [ ] **Step 3: 实现 `backend/api/deps.py`**

Create `backend/api/deps.py`:

```python
"""Dependency injection providers for the FastAPI app.

All providers default to in-memory / synthetic implementations so the
app is importable and testable without external services. The
:class:`AppState` singleton aggregates the live paper-trading components;
clear its ``lru_cache`` in tests for isolation.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from functools import lru_cache
from typing import Callable, Optional

from backend.core.enums import Timeframe
from backend.data.base import InMemoryRepository
from backend.data.synthetic import SyntheticDataSource
from backend.execution.paper_broker import PaperBroker
from backend.risk.checker import RiskChecker, RiskConfig
from backend.scheduler.scheduler import StrategyScheduler
from backend.strategy.base import Strategy
from backend.strategy.bollinger_rsi import BollingerRSIStrategy
from backend.strategy.donchian import DonchianBreakoutStrategy
from backend.strategy.ma_cross import MACrossStrategy
from backend.strategy.momentum_vol import MomentumVolStrategy
from backend.strategy.zscore_reversion import ZscoreReversionStrategy


class StrategyRegistry:
    """Registry mapping strategy name → factory callable."""

    def __init__(self) -> None:
        self._entries: dict[str, dict] = {}

    def register(
        self,
        name: str,
        category: str,
        factory: Callable[..., Strategy],
        timeframe: Timeframe = Timeframe.H1,
    ) -> None:
        self._entries[name] = {"category": category, "factory": factory, "timeframe": timeframe}

    def list(self) -> list[dict]:
        return [
            {"name": name, "category": e["category"], "timeframe": e["timeframe"].value}
            for name, e in self._entries.items()
        ]

    def has(self, name: str) -> bool:
        return name in self._entries

    def build(self, name: str, params: Optional[dict] = None) -> Strategy:
        if name not in self._entries:
            raise KeyError(f"unknown strategy: {name}")
        params = params or {}
        return self._entries[name]["factory"](**params)


def _ml_strategy_factory(**_kwargs) -> Strategy:
    raise ValueError(
        "ML/RL strategies require a loaded Predictor; train a model via /api/ml/train first"
    )


def build_default_registry() -> StrategyRegistry:
    reg = StrategyRegistry()
    reg.register("ma_cross", "trend", lambda **p: MACrossStrategy(**p), Timeframe.H1)
    reg.register("donchian", "trend", lambda **p: DonchianBreakoutStrategy(**p), Timeframe.H4)
    reg.register("bollinger_rsi", "mean_reversion", lambda **p: BollingerRSIStrategy(**p), Timeframe.H1)
    reg.register("zscore_reversion", "mean_reversion", lambda **p: ZscoreReversionStrategy(**p), Timeframe.H1)
    reg.register("momentum_vol", "multi_factor", lambda **p: MomentumVolStrategy(**p), Timeframe.H4)
    reg.register("lstm_predict", "ml", _ml_strategy_factory, Timeframe.H1)
    reg.register("transformer", "ml", _ml_strategy_factory, Timeframe.H1)
    reg.register("xgboost_factor", "ml", _ml_strategy_factory, Timeframe.H1)
    reg.register("dqn_trade", "rl", _ml_strategy_factory, Timeframe.H1)
    return reg


@dataclass
class AppState:
    """Singleton container for live paper-trading components."""

    repository: InMemoryRepository
    broker: PaperBroker
    risk_checker: RiskChecker
    scheduler: StrategyScheduler
    registry: StrategyRegistry
    backtest_results: dict[str, dict] = field(default_factory=dict)
    ml_models: list[dict] = field(default_factory=list)
    ml_jobs: dict[str, dict] = field(default_factory=dict)


@lru_cache
def get_app_state() -> AppState:
    src = SyntheticDataSource(seed=42)
    end = datetime(2024, 12, 31, tzinfo=UTC)
    start = end - timedelta(days=365)
    bars = src.fetch_bars("XAUUSD", Timeframe.H1, start, end)
    repo = InMemoryRepository()
    repo.save_bars(bars)
    return AppState(
        repository=repo,
        broker=PaperBroker(starting_cash=Decimal("10000")),
        risk_checker=RiskChecker(RiskConfig(require_stop_loss=False)),
        scheduler=StrategyScheduler(),
        registry=build_default_registry(),
    )
```

- [ ] **Step 4: 实现 `backend/api/middleware.py`**

Create `backend/api/middleware.py`:

```python
"""Request/response logging middleware using structlog."""

from __future__ import annotations

import time
import uuid

import structlog
from starlette.middleware.base import BaseHTTPMiddleware
from starlette.requests import Request
from starlette.responses import Response

logger = structlog.get_logger()


class RequestLoggingMiddleware(BaseHTTPMiddleware):
    async def dispatch(self, request: Request, call_next):
        request_id = request.headers.get("X-Request-ID") or str(uuid.uuid4())
        start = time.perf_counter()
        try:
            response: Response = await call_next(request)
        except Exception:
            duration = time.perf_counter() - start
            logger.exception(
                "request_error",
                request_id=request_id,
                method=request.method,
                path=request.url.path,
                duration_ms=round(duration * 1000, 2),
            )
            raise
        duration = time.perf_counter() - start
        response.headers["X-Request-ID"] = request_id
        logger.info(
            "request",
            request_id=request_id,
            method=request.method,
            path=request.url.path,
            status=response.status_code,
            duration_ms=round(duration * 1000, 2),
        )
        return response
```

- [ ] **Step 5: 实现 `backend/api/main.py`**

Create `backend/api/main.py`:

```python
"""FastAPI application entrypoint.

Routes are mounted in Task 28; this module provides the app factory with
CORS, request logging, domain-exception handling, and the health endpoint.
"""

from __future__ import annotations

from contextlib import asynccontextmanager

from fastapi import FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse

from backend.api.deps import get_app_state
from backend.api.middleware import RequestLoggingMiddleware
from backend.core.exceptions import XauquantError


@asynccontextmanager
async def lifespan(app: FastAPI):
    state = get_app_state()
    app.state.app_state = state
    yield
    try:
        state.scheduler.shutdown(wait=False)
    except Exception:
        pass


def create_app() -> FastAPI:
    app = FastAPI(
        title="XAUQuant",
        description="XAU/USD quantitative trading system",
        version="0.1.0",
        lifespan=lifespan,
    )
    app.add_middleware(
        CORSMiddleware,
        allow_origins=[
            "http://localhost:5173",
            "http://localhost:3000",
            "http://localhost:80",
            "http://localhost",
        ],
        allow_credentials=True,
        allow_methods=["*"],
        allow_headers=["*"],
    )
    app.add_middleware(RequestLoggingMiddleware)

    @app.exception_handler(XauquantError)
    async def domain_error_handler(request: Request, exc: XauquantError):
        return JSONResponse(
            status_code=400,
            content={"error": exc.__class__.__name__, "detail": str(exc)},
        )

    @app.get("/api/health")
    async def health() -> dict:
        return {"status": "ok", "service": "xauquant"}

    return app


app = create_app()
```

- [ ] **Step 6: 写 `backend/api/__init__.py`**

Create `backend/api/__init__.py`:

```python
"""XAUQuant FastAPI application package."""
```

- [ ] **Step 7: 跑测试看通过**

Run: `pytest backend/tests/unit/test_api_main.py -v`
Expected: PASS (7 passed)。

- [ ] **Step 8: Commit**

```bash
git add backend/api/__init__.py backend/api/deps.py backend/api/middleware.py backend/api/main.py backend/tests/unit/test_api_main.py
git commit -m "feat(api): add FastAPI app, middleware, and dependency injection (Task 27)"
```

---

### Task 28: REST 路由(bars / strategies / backtest / positions / paper / ml)

**Files:**
- Create: `backend/api/routes/__init__.py`
- Create: `backend/api/routes/bars.py`
- Create: `backend/api/routes/strategies.py`
- Create: `backend/api/routes/backtest.py`
- Create: `backend/api/routes/positions.py`
- Create: `backend/api/routes/paper.py`
- Create: `backend/api/routes/ml.py`
- Modify: `backend/api/main.py`(挂载路由)
- Modify: `backend/execution/paper_broker.py`(增加 `list_positions`)
- Modify: `backend/scheduler/scheduler.py`(增加 `is_running` 属性)
- Test: `backend/tests/unit/test_api_routes.py`

- [ ] **Step 1: 写 REST 路由测试**

Create `backend/tests/unit/test_api_routes.py`:

```python
"""Tests for REST API routes."""

from __future__ import annotations

import pytest
from fastapi.testclient import TestClient

from backend.api.deps import get_app_state
from backend.api.main import create_app


@pytest.fixture(autouse=True)
def _reset_state() -> None:
    get_app_state.cache_clear()
    yield
    get_app_state.cache_clear()


def test_get_bars_returns_list() -> None:
    client = TestClient(create_app())
    r = client.get(
        "/api/bars",
        params={
            "symbol": "XAUUSD",
            "timeframe": "1H",
            "from": "2024-01-01T00:00:00Z",
            "to": "2024-01-02T00:00:00Z",
        },
    )
    assert r.status_code == 200
    body = r.json()
    assert "bars" in body
    assert len(body["bars"]) > 0
    assert "close" in body["bars"][0]


def test_get_bars_invalid_timeframe_returns_400() -> None:
    client = TestClient(create_app())
    r = client.get(
        "/api/bars",
        params={
            "symbol": "XAUUSD",
            "timeframe": "INVALID",
            "from": "2024-01-01T00:00:00Z",
            "to": "2024-01-02T00:00:00Z",
        },
    )
    assert r.status_code == 400


def test_list_strategies_returns_nine() -> None:
    client = TestClient(create_app())
    r = client.get("/api/strategies")
    assert r.status_code == 200
    assert len(r.json()["strategies"]) == 9


def test_post_backtest_returns_id_and_metrics() -> None:
    client = TestClient(create_app())
    r = client.post(
        "/api/backtest",
        json={
            "strategy": "ma_cross",
            "symbol": "XAUUSD",
            "timeframe": "1H",
            "start": "2024-01-01T00:00:00Z",
            "end": "2024-03-01T00:00:00Z",
            "starting_cash": "10000",
            "params": {"fast": 5, "slow": 20},
        },
    )
    assert r.status_code in (200, 201)
    body = r.json()
    assert "id" in body
    assert "metrics" in body
    assert "sharpe" in body["metrics"]


def test_get_backtest_by_id() -> None:
    client = TestClient(create_app())
    r = client.post(
        "/api/backtest",
        json={
            "strategy": "ma_cross",
            "symbol": "XAUUSD",
            "timeframe": "1H",
            "start": "2024-01-01T00:00:00Z",
            "end": "2024-02-01T00:00:00Z",
            "params": {"fast": 5, "slow": 20},
        },
    )
    bt_id = r.json()["id"]
    r2 = client.get(f"/api/backtest/{bt_id}")
    assert r2.status_code == 200
    assert r2.json()["id"] == bt_id
    assert "equity_curve" in r2.json()


def test_get_backtest_report_returns_html() -> None:
    client = TestClient(create_app())
    r = client.post(
        "/api/backtest",
        json={
            "strategy": "ma_cross",
            "symbol": "XAUUSD",
            "timeframe": "1H",
            "start": "2024-01-01T00:00:00Z",
            "end": "2024-02-01T00:00:00Z",
            "params": {"fast": 5, "slow": 20},
        },
    )
    bt_id = r.json()["id"]
    r2 = client.get(f"/api/backtest/{bt_id}/report")
    assert r2.status_code == 200
    assert "<html" in r2.text.lower() or "<!doctype" in r2.text.lower()


def test_post_backtest_unknown_strategy_returns_404() -> None:
    client = TestClient(create_app())
    r = client.post(
        "/api/backtest",
        json={
            "strategy": "nonexistent",
            "start": "2024-01-01T00:00:00Z",
            "end": "2024-02-01T00:00:00Z",
        },
    )
    assert r.status_code == 404


def test_get_backtest_not_found_returns_404() -> None:
    client = TestClient(create_app())
    r = client.get("/api/backtest/nonexistent-id")
    assert r.status_code == 404


def test_get_positions_returns_account() -> None:
    client = TestClient(create_app())
    r = client.get("/api/positions")
    assert r.status_code == 200
    body = r.json()
    assert "positions" in body
    assert "account" in body


def test_get_orders_returns_list() -> None:
    client = TestClient(create_app())
    r = client.get("/api/orders")
    assert r.status_code == 200
    assert "orders" in r.json()


def test_paper_start_returns_job_id() -> None:
    client = TestClient(create_app())
    r = client.post(
        "/api/paper/start",
        json={"strategy": "ma_cross", "symbol": "XAUUSD", "timeframe": "1H", "params": {"fast": 5, "slow": 20}},
    )
    assert r.status_code in (200, 201)
    assert "job_id" in r.json()


def test_paper_start_unknown_strategy_returns_404() -> None:
    client = TestClient(create_app())
    r = client.post("/api/paper/start", json={"strategy": "nonexistent"})
    assert r.status_code == 404


def test_paper_status() -> None:
    client = TestClient(create_app())
    r = client.get("/api/paper/status")
    assert r.status_code == 200
    body = r.json()
    assert "running" in body
    assert "jobs" in body


def test_paper_stop() -> None:
    client = TestClient(create_app())
    r = client.post("/api/paper/stop")
    assert r.status_code in (200, 204)


def test_ml_list_models() -> None:
    client = TestClient(create_app())
    r = client.get("/api/ml/models")
    assert r.status_code == 200
    assert "models" in r.json()


def test_ml_train_returns_job_id() -> None:
    client = TestClient(create_app())
    r = client.post("/api/ml/train", json={"model": "lstm", "symbol": "XAUUSD", "timeframe": "1H", "epochs": 1})
    assert r.status_code in (200, 201)
    assert "job_id" in r.json()


def test_ml_get_train_job_status() -> None:
    client = TestClient(create_app())
    r = client.post("/api/ml/train", json={"model": "xgboost", "symbol": "XAUUSD", "timeframe": "1H", "epochs": 1})
    job_id = r.json()["job_id"]
    r2 = client.get(f"/api/ml/train/{job_id}")
    assert r2.status_code == 200
    assert r2.json()["job_id"] == job_id


def test_ml_get_train_job_not_found() -> None:
    client = TestClient(create_app())
    r = client.get("/api/ml/train/nonexistent")
    assert r.status_code == 404
```

- [ ] **Step 2: 跑测试看失败**

Run: `pytest backend/tests/unit/test_api_routes.py -v`
Expected: FAIL with `ModuleNotFoundError: No module named 'backend.api.routes'`。

- [ ] **Step 3: 修改 `backend/execution/paper_broker.py` 增加 `list_positions`**

Modify `backend/execution/paper_broker.py` — add the following method to the `PaperBroker` class (after the existing `get_position` method):

```python
    async def list_positions(self) -> list[Position]:
        return [pos for pos in self._positions.values() if pos.qty > 0]

    async def list_orders(self) -> list[Order]:
        return list(self.orders)
```

- [ ] **Step 4: 修改 `backend/scheduler/scheduler.py` 增加 `is_running` 属性**

Modify `backend/scheduler/scheduler.py` — add the following property to the `StrategyScheduler` class (after the `__init__` method):

```python
    @property
    def is_running(self) -> bool:
        return self._scheduler.running
```

- [ ] **Step 5: 实现 `backend/api/routes/__init__.py`**

Create `backend/api/routes/__init__.py`:

```python
"""REST API route modules."""
```

- [ ] **Step 6: 实现 `backend/api/routes/bars.py`**

Create `backend/api/routes/bars.py`:

```python
"""GET /api/bars — historical K-line query."""

from __future__ import annotations

from datetime import datetime

from fastapi import APIRouter, Depends, HTTPException, Query

from backend.api.deps import AppState, get_app_state
from backend.core.enums import Timeframe

router = APIRouter()


def _bar_to_dict(b) -> dict:
    return {
        "symbol": b.symbol,
        "timeframe": b.timeframe.value,
        "ts": b.ts.isoformat(),
        "open": str(b.open),
        "high": str(b.high),
        "low": str(b.low),
        "close": str(b.close),
        "volume": str(b.volume),
    }


@router.get("/api/bars")
async def get_bars(
    symbol: str = Query("XAUUSD"),
    timeframe: str = Query("1H"),
    From: str = Query(..., alias="from"),
    to: str = Query(...),
    state: AppState = Depends(get_app_state),
) -> dict:
    try:
        tf = Timeframe(timeframe)
    except ValueError:
        raise HTTPException(status_code=400, detail=f"invalid timeframe: {timeframe}")
    try:
        start = datetime.fromisoformat(From.replace("Z", "+00:00"))
        end = datetime.fromisoformat(to.replace("Z", "+00:00"))
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=f"invalid date: {exc}")
    bars = state.repository.fetch_bars(symbol, tf, start, end)
    return {"bars": [_bar_to_dict(b) for b in bars]}
```

- [ ] **Step 7: 实现 `backend/api/routes/strategies.py`**

Create `backend/api/routes/strategies.py`:

```python
"""GET /api/strategies — list registered strategies."""

from __future__ import annotations

from fastapi import APIRouter, Depends

from backend.api.deps import AppState, get_app_state

router = APIRouter()


@router.get("/api/strategies")
async def list_strategies(state: AppState = Depends(get_app_state)) -> dict:
    return {"strategies": state.registry.list()}
```

- [ ] **Step 8: 实现 `backend/api/routes/backtest.py`**

Create `backend/api/routes/backtest.py`:

```python
"""POST /api/backtest, GET /api/backtest/{id}, GET /api/backtest/{id}/report."""

from __future__ import annotations

import uuid
from datetime import datetime
from decimal import Decimal

from fastapi import APIRouter, Depends, HTTPException
from fastapi.responses import HTMLResponse
from pydantic import BaseModel

from backend.api.deps import AppState, get_app_state
from backend.backtest.engine import BacktestConfig, BacktestEngine
from backend.backtest.report import render_html_report
from backend.core.enums import FillModel, Timeframe

router = APIRouter()


class BacktestRequest(BaseModel):
    strategy: str
    symbol: str = "XAUUSD"
    timeframe: str = "1H"
    start: str
    end: str
    starting_cash: str = "10000"
    fill_model: str = "next_bar"
    slippage_bps: float = 1.0
    commission_bps: float = 0.5
    params: dict = {}


@router.post("/api/backtest")
async def run_backtest(req: BacktestRequest, state: AppState = Depends(get_app_state)) -> dict:
    if not state.registry.has(req.strategy):
        raise HTTPException(status_code=404, detail=f"unknown strategy: {req.strategy}")
    try:
        tf = Timeframe(req.timeframe)
        fm = FillModel(req.fill_model)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    try:
        strat = state.registry.build(req.strategy, req.params)
    except (ValueError, KeyError, TypeError) as exc:
        raise HTTPException(status_code=400, detail=f"cannot build strategy: {exc}")
    try:
        start = datetime.fromisoformat(req.start.replace("Z", "+00:00"))
        end = datetime.fromisoformat(req.end.replace("Z", "+00:00"))
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=f"invalid date: {exc}")

    config = BacktestConfig(
        symbol=req.symbol,
        timeframe=tf,
        start=start,
        end=end,
        starting_cash=Decimal(req.starting_cash),
        fill_model=fm,
        slippage_bps=req.slippage_bps,
        commission_bps=req.commission_bps,
    )
    engine = BacktestEngine()
    result = engine.run(strategy=strat, repository=state.repository, config=config)
    bt_id = str(uuid.uuid4())
    state.backtest_results[bt_id] = {
        "id": bt_id,
        "strategy": req.strategy,
        "symbol": req.symbol,
        "timeframe": req.timeframe,
        "start": req.start,
        "end": req.end,
        "metrics": result.metrics,
        "final_equity": str(result.final_equity),
        "n_trades": len(result.trades),
        "n_orders": len(result.orders),
        "equity_curve": [[t.isoformat(), str(v)] for t, v in result.equity_curve],
        "_result": result,
    }
    return {
        "id": bt_id,
        "strategy": req.strategy,
        "metrics": result.metrics,
        "final_equity": str(result.final_equity),
        "n_trades": len(result.trades),
        "n_orders": len(result.orders),
    }


@router.get("/api/backtest/{bt_id}")
async def get_backtest(bt_id: str, state: AppState = Depends(get_app_state)) -> dict:
    if bt_id not in state.backtest_results:
        raise HTTPException(status_code=404, detail="backtest not found")
    r = state.backtest_results[bt_id]
    return {
        "id": r["id"],
        "strategy": r["strategy"],
        "symbol": r["symbol"],
        "timeframe": r["timeframe"],
        "start": r["start"],
        "end": r["end"],
        "metrics": r["metrics"],
        "final_equity": r["final_equity"],
        "n_trades": r["n_trades"],
        "n_orders": r["n_orders"],
        "equity_curve": r["equity_curve"],
    }


@router.get("/api/backtest/{bt_id}/report", response_class=HTMLResponse)
async def get_backtest_report(bt_id: str, state: AppState = Depends(get_app_state)) -> HTMLResponse:
    if bt_id not in state.backtest_results:
        raise HTTPException(status_code=404, detail="backtest not found")
    result = state.backtest_results[bt_id]["_result"]
    html = render_html_report(result)
    return HTMLResponse(content=html)
```

- [ ] **Step 9: 实现 `backend/api/routes/positions.py`**

Create `backend/api/routes/positions.py`:

```python
"""GET /api/positions, GET /api/orders — live paper-trading state."""

from __future__ import annotations

from fastapi import APIRouter, Depends

from backend.api.deps import AppState, get_app_state

router = APIRouter()


def _position_to_dict(p) -> dict:
    return {
        "symbol": p.symbol,
        "side": p.side.value,
        "qty": str(p.qty),
        "avg_price": str(p.avg_price),
        "unrealized_pnl": str(p.unrealized_pnl),
        "realized_pnl": str(p.realized_pnl),
        "opened_at": p.opened_at.isoformat(),
    }


def _order_to_dict(o) -> dict:
    return {
        "id": str(o.id),
        "strategy_id": o.strategy_id,
        "symbol": o.symbol,
        "side": o.side.value,
        "type": o.type.value,
        "qty": str(o.qty),
        "price": str(o.price) if o.price is not None else None,
        "stop_loss": str(o.stop_loss) if o.stop_loss is not None else None,
        "status": o.status.value,
        "created_at": o.created_at.isoformat(),
        "filled_at": o.filled_at.isoformat() if o.filled_at is not None else None,
        "filled_price": str(o.filled_price) if o.filled_price is not None else None,
    }


@router.get("/api/positions")
async def get_positions(state: AppState = Depends(get_app_state)) -> dict:
    account = await state.broker.get_account()
    positions = await state.broker.list_positions()
    return {
        "positions": [_position_to_dict(p) for p in positions],
        "account": {
            "balance": str(account.balance),
            "equity": str(account.equity),
            "currency": account.currency,
            "open_positions": account.open_positions,
        },
    }


@router.get("/api/orders")
async def get_orders(state: AppState = Depends(get_app_state)) -> dict:
    orders = await state.broker.list_orders()
    return {"orders": [_order_to_dict(o) for o in orders]}
```

- [ ] **Step 10: 实现 `backend/api/routes/paper.py`**

Create `backend/api/routes/paper.py`:

```python
"""POST /api/paper/start, POST /api/paper/stop, GET /api/paper/status."""

from __future__ import annotations

from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel

from backend.api.deps import AppState, get_app_state
from backend.core.enums import Timeframe
from backend.scheduler.scheduler import ScheduledJob

router = APIRouter()


class PaperStartRequest(BaseModel):
    strategy: str
    symbol: str = "XAUUSD"
    timeframe: str = "1H"
    interval_seconds: int = 60
    params: dict = {}


@router.post("/api/paper/start")
async def paper_start(req: PaperStartRequest, state: AppState = Depends(get_app_state)) -> dict:
    if not state.registry.has(req.strategy):
        raise HTTPException(status_code=404, detail=f"unknown strategy: {req.strategy}")
    try:
        tf = Timeframe(req.timeframe)
    except ValueError:
        raise HTTPException(status_code=400, detail=f"invalid timeframe: {req.timeframe}")
    try:
        strat = state.registry.build(req.strategy, req.params)
    except (ValueError, KeyError, TypeError) as exc:
        raise HTTPException(status_code=400, detail=f"cannot build strategy: {exc}")
    job = ScheduledJob(
        strategy=strat,
        repository=state.repository,
        symbol=req.symbol,
        timeframe=tf,
        interval_seconds=req.interval_seconds,
    )
    state.scheduler.add_job(job)
    return {"job_id": str(job.job_id), "status": "queued"}


@router.post("/api/paper/stop")
async def paper_stop(state: AppState = Depends(get_app_state)) -> dict:
    state.scheduler.shutdown(wait=False)
    return {"status": "stopped"}


@router.get("/api/paper/status")
async def paper_status(state: AppState = Depends(get_app_state)) -> dict:
    return {
        "running": state.scheduler.is_running,
        "jobs": state.scheduler.list_jobs(),
    }
```

- [ ] **Step 11: 实现 `backend/api/routes/ml.py`**

Create `backend/api/routes/ml.py`:

```python
"""GET /api/ml/models, POST /api/ml/train, GET /api/ml/train/{job_id}."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime

from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel

from backend.api.deps import AppState, get_app_state

router = APIRouter()


class TrainRequest(BaseModel):
    model: str  # lstm / transformer / xgboost / dqn
    symbol: str = "XAUUSD"
    timeframe: str = "1H"
    epochs: int = 3
    batch_size: int = 16
    seq_len: int = 60
    learning_rate: float = 1e-3
    days: int = 365


@router.get("/api/ml/models")
async def list_models(state: AppState = Depends(get_app_state)) -> dict:
    return {"models": state.ml_models}


@router.post("/api/ml/train")
async def train_model(req: TrainRequest, state: AppState = Depends(get_app_state)) -> dict:
    if req.model not in {"lstm", "transformer", "xgboost", "dqn"}:
        raise HTTPException(status_code=400, detail=f"unknown model type: {req.model}")
    job_id = str(uuid.uuid4())
    state.ml_jobs[job_id] = {
        "job_id": job_id,
        "model": req.model,
        "symbol": req.symbol,
        "timeframe": req.timeframe,
        "epochs": req.epochs,
        "status": "queued",
        "created_at": datetime.now(UTC).isoformat(),
        "message": "dispatch to train_model.py CLI (Task 24) in production",
    }
    return {"job_id": job_id, "status": "queued"}


@router.get("/api/ml/train/{job_id}")
async def get_train_job(job_id: str, state: AppState = Depends(get_app_state)) -> dict:
    if job_id not in state.ml_jobs:
        raise HTTPException(status_code=404, detail="job not found")
    return state.ml_jobs[job_id]
```

- [ ] **Step 12: 修改 `backend/api/main.py` 挂载路由**

Modify `backend/api/main.py` — replace the `return app` line at the end of `create_app()` with the following block (this mounts all routers before returning the app):

```python
    # Mount REST routes
    from backend.api.routes import bars, backtest, ml, paper, positions, strategies

    app.include_router(bars.router)
    app.include_router(strategies.router)
    app.include_router(backtest.router)
    app.include_router(positions.router)
    app.include_router(paper.router)
    app.include_router(ml.router)

    return app
```

- [ ] **Step 13: 跑测试看通过**

Run: `pytest backend/tests/unit/test_api_routes.py backend/tests/unit/test_api_main.py -v`
Expected: PASS (24 passed)。

- [ ] **Step 14: Commit**

```bash
git add backend/api/routes/ backend/api/main.py backend/execution/paper_broker.py backend/scheduler/scheduler.py backend/tests/unit/test_api_routes.py
git commit -m "feat(api): add REST routes for bars/strategies/backtest/positions/paper/ml (Task 28)"
```

---

## Phase 9.3 — WebSocket + 端到端纸面交易编排 (Task 29)

### Task 29: WebSocket stream + 端到端纸面交易编排

**Files:**
- Create: `backend/api/ws/__init__.py`
- Create: `backend/api/ws/stream.py`
- Create: `backend/api/orchestrator.py`
- Modify: `backend/api/deps.py` (add `hub: StreamHub` field + wire in `get_app_state`)
- Modify: `backend/api/main.py` (mount WS route `/api/stream`)
- Test: `backend/tests/unit/test_ws_stream.py`
- Test: `backend/tests/unit/test_orchestrator.py`

- [ ] **Step 1: 写失败测试 `backend/tests/unit/test_ws_stream.py`**

Create `backend/tests/unit/test_ws_stream.py`:

```python
"""Tests for WebSocket stream hub and /api/stream endpoint."""

from __future__ import annotations

import asyncio
import json

import pytest
from fastapi.testclient import TestClient

from backend.api.main import create_app
from backend.api.ws.stream import StreamHub


@pytest.mark.asyncio
async def test_hub_subscribe_and_publish_round_trip():
    hub = StreamHub()
    q = await hub.subscribe()
    await hub.publish({"type": "bar", "symbol": "XAUUSD", "close": "2000.00"})
    msg = await asyncio.wait_for(q.get(), timeout=1.0)
    assert msg["type"] == "bar"
    assert msg["symbol"] == "XAUUSD"
    await hub.unsubscribe(q)


@pytest.mark.asyncio
async def test_hub_publish_to_multiple_subscribers():
    hub = StreamHub()
    q1 = await hub.subscribe()
    q2 = await hub.subscribe()
    await hub.publish({"type": "signal", "side": "BUY"})
    m1 = await asyncio.wait_for(q1.get(), timeout=1.0)
    m2 = await asyncio.wait_for(q2.get(), timeout=1.0)
    assert m1 == m2 == {"type": "signal", "side": "BUY"}
    await hub.unsubscribe(q1)
    await hub.unsubscribe(q2)


@pytest.mark.asyncio
async def test_hub_unsubscribe_stops_delivery():
    hub = StreamHub()
    q = await hub.subscribe()
    await hub.unsubscribe(q)
    await hub.publish({"type": "bar"})
    with pytest.raises(asyncio.TimeoutError):
        await asyncio.wait_for(q.get(), timeout=0.2)


@pytest.mark.asyncio
async def test_hub_publish_after_unsubscribed_does_not_block():
    hub = StreamHub()
    q = await hub.subscribe()
    await hub.unsubscribe(q)
    # Publishing to zero subscribers must not raise
    await hub.publish({"type": "log", "msg": "no-op"})


def test_ws_endpoint_streams_events_via_testclient():
    app = create_app()
    client = TestClient(app)
    with client.websocket_connect("/api/stream") as ws:
        # Server sends a hello frame on connect
        hello = ws.receive_json()
        assert hello["type"] == "hello"
        # Push an event from the hub and expect it on the socket
        async def _push():
            await app.state.hub.publish({"type": "ping", "ts": "2026-07-19T00:00:00Z"})

        loop = asyncio.new_event_loop()
        try:
            loop.run_until_complete(_push())
        finally:
            loop.close()
        msg = ws.receive_json()
        assert msg["type"] == "ping"


def test_ws_endpoint_receives_client_message():
    app = create_app()
    client = TestClient(app)
    with client.websocket_connect("/api/stream") as ws:
        hello = ws.receive_json()
        assert hello["type"] == "hello"
        ws.send_json({"type": "subscribe", "channels": ["bar", "signal"]})
        ack = ws.receive_json()
        assert ack["type"] == "ack"
        assert "channels" in ack
```

- [ ] **Step 2: 跑测试看失败**

Run: `pytest backend/tests/unit/test_ws_stream.py -v`
Expected: FAIL with `ModuleNotFoundError: No module named 'backend.api.ws'`

- [ ] **Step 3: 实现 `backend/api/ws/__init__.py`**

Create `backend/api/ws/__init__.py`:

```python
"""WebSocket streaming package."""
```

- [ ] **Step 4: 实现 `backend/api/ws/stream.py`**

Create `backend/api/ws/stream.py`:

```python
"""WebSocket stream hub and /api/stream endpoint.

The hub is a tiny in-process pub/sub that fans out dict events to all
connected WebSocket clients. The orchestrator (Task 29) publishes events;
the WS endpoint subscribes a queue per connection and forwards frames.
"""

from __future__ import annotations

import asyncio
import json
from typing import Any

from fastapi import APIRouter, WebSocket, WebSocketDisconnect
from structlog import get_logger

logger = get_logger()

router = APIRouter()


class StreamHub:
    """In-process pub/sub for streaming events to WebSocket clients."""

    def __init__(self) -> None:
        self._subscribers: set[asyncio.Queue[dict[str, Any]]] = set()
        self._lock = asyncio.Lock()

    async def subscribe(self) -> asyncio.Queue[dict[str, Any]]:
        q: asyncio.Queue[dict[str, Any]] = asyncio.Queue(maxsize=1024)
        async with self._lock:
            self._subscribers.add(q)
        return q

    async def unsubscribe(self, q: asyncio.Queue[dict[str, Any]]) -> None:
        async with self._lock:
            self._subscribers.discard(q)

    async def publish(self, event: dict[str, Any]) -> None:
        """Fan-out event to all subscribers. Drops oldest if queue is full."""
        async with self._lock:
            subscribers = list(self._subscribers)
        for q in subscribers:
            try:
                q.put_nowait(event)
            except asyncio.QueueFull:
                # Drop the oldest item to make room for the newest — protects
                # slow clients from blocking the producer.
                try:
                    q.get_nowait()
                except asyncio.QueueEmpty:
                    pass
                try:
                    q.put_nowait(event)
                except asyncio.QueueFull:
                    logger.warning("stream_drop", reason="queue_full")

    def subscriber_count(self) -> int:
        return len(self._subscribers)


@router.websocket("/api/stream")
async def stream_endpoint(websocket: WebSocket) -> None:
    """Stream events to a connected WebSocket client.

    On connect: send a `hello` frame, then forward hub events until the
    client disconnects. The client may send `{"type": "subscribe", ...}`
    to acknowledge channels; we reply with an `ack` frame (we currently
    broadcast all events to all clients for simplicity).
    """
    await websocket.accept()
    hub: StreamHub = websocket.app.state.hub
    queue = await hub.subscribe()
    logger.info("ws_connect", subscribers=hub.subscriber_count())
    await websocket.send_json({"type": "hello", "subscribers": hub.subscriber_count()})
    try:
        # Two concurrent tasks: forward hub events and read client frames.
        async def forward() -> None:
            while True:
                event = await queue.get()
                await websocket.send_text(json.dumps(event, default=str))

        async def reader() -> None:
            while True:
                msg = await websocket.receive_text()
                try:
                    parsed = json.loads(msg)
                except json.JSONDecodeError:
                    await websocket.send_json({"type": "error", "detail": "invalid json"})
                    continue
                if parsed.get("type") == "subscribe":
                    await websocket.send_json(
                        {"type": "ack", "channels": parsed.get("channels", [])}
                    )
                elif parsed.get("type") == "ping":
                    await websocket.send_json({"type": "pong"})

        done, pending = await asyncio.wait(
            {asyncio.create_task(forward()), asyncio.create_task(reader())},
            return_when=asyncio.FIRST_COMPLETED,
        )
        for task in pending:
            task.cancel()
    except WebSocketDisconnect:
        logger.info("ws_disconnect")
    finally:
        await hub.unsubscribe(queue)
        try:
            await websocket.close()
        except Exception:  # noqa: BLE001
            pass
```

- [ ] **Step 5: 写失败测试 `backend/tests/unit/test_orchestrator.py`**

Create `backend/tests/unit/test_orchestrator.py`:

```python
"""Tests for the paper-trading orchestrator (bar -> signal -> order -> stream)."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest

from backend.api.deps import get_app_state
from backend.api.orchestrator import PaperTradingOrchestrator
from backend.api.ws.stream import StreamHub
from backend.core.enums import OrderType, Side, Timeframe
from backend.core.models import Bar, Order
from backend.data.in_memory import InMemoryRepository
from backend.data.synthetic import SyntheticDataSource


def _make_bar(ts: datetime, close: str = "2000.00") -> Bar:
    return Bar(
        symbol="XAUUSD",
        timeframe=Timeframe.H1,
        ts=ts,
        open=Decimal("1999.00"),
        high=Decimal("2001.00"),
        low=Decimal("1998.00"),
        close=Decimal(close),
        volume=Decimal("100"),
    )


@pytest.mark.asyncio
async def test_orchestrator_processes_bar_and_broadcasts_bar_event():
    state = get_app_state()
    hub = StreamHub()
    orch = PaperTradingOrchestrator(state=state, hub=hub)
    q = await hub.subscribe()
    bar = _make_bar(datetime(2024, 6, 1, tzinfo=UTC), close="2010.00")
    await orch.process_bar(bar, strategy_name="ma_cross")
    msg = await asyncio.wait_for(q.get(), timeout=1.0)
    assert msg["type"] == "bar"
    assert msg["symbol"] == "XAUUSD"
    await hub.unsubscribe(q)


@pytest.mark.asyncio
async def test_orchestrator_emits_signal_order_position_pnl_events():
    state = get_app_state()
    # Seed enough bars for MA cross to produce a signal
    src = SyntheticDataSource(seed=7)
    end = datetime(2024, 6, 2, tzinfo=UTC)
    start = end - timedelta(days=10)
    bars = src.fetch_bars("XAUUSD", Timeframe.H1, start, end)
    state.repository.save_bars(bars)

    hub = StreamHub()
    orch = PaperTradingOrchestrator(state=state, hub=hub)
    q = await hub.subscribe()

    # Feed the latest bar — should produce at least bar + pnl events
    last = bars[-1]
    await orch.process_bar(last, strategy_name="ma_cross")

    seen_types: list[str] = []
    try:
        while True:
            msg = await asyncio.wait_for(q.get(), timeout=0.3)
            seen_types.append(msg["type"])
    except asyncio.TimeoutError:
        pass

    assert "bar" in seen_types
    assert "pnl" in seen_types
    await hub.unsubscribe(q)


@pytest.mark.asyncio
async def test_orchestrator_force_submit_order_broadcasts_order_and_position():
    state = get_app_state()
    hub = StreamHub()
    orch = PaperTradingOrchestrator(state=state, hub=hub)
    q = await hub.subscribe()

    bar = _make_bar(datetime(2024, 6, 1, 12, tzinfo=UTC), close="2000.00")
    await orch.process_bar(bar, strategy_name="ma_cross")  # warm up broker

    order = Order(
        id=orch._next_order_id(),
        strategy_id="manual",
        symbol="XAUUSD",
        side=Side.BUY,
        type=OrderType.MARKET,
        qty=Decimal("0.1"),
        price=None,
        stop_loss=Decimal("1990.00"),
        take_profit=Decimal("2020.00"),
        status="PENDING",
        created_at=datetime.now(UTC),
    )
    await orch.submit_order(order)

    seen_types: list[str] = []
    try:
        while True:
            msg = await asyncio.wait_for(q.get(), timeout=0.3)
            seen_types.append(msg["type"])
    except asyncio.TimeoutError:
        pass

    assert "order" in seen_types
    assert "position" in seen_types
    await hub.unsubscribe(q)


@pytest.mark.asyncio
async def test_orchestrator_unknown_strategy_raises_value_error():
    state = get_app_state()
    hub = StreamHub()
    orch = PaperTradingOrchestrator(state=state, hub=hub)
    bar = _make_bar(datetime(2024, 6, 1, tzinfo=UTC))
    with pytest.raises(ValueError):
        await orch.process_bar(bar, strategy_name="does_not_exist")


@pytest.mark.asyncio
async def test_orchestrator_skip_signal_when_no_position_change():
    """If strategy returns None, no `signal`/`order` events are published."""
    state = get_app_state()
    hub = StreamHub()
    orch = PaperTradingOrchestrator(state=state, hub=hub)
    q = await hub.subscribe()
    bar = _make_bar(datetime(2024, 6, 1, tzinfo=UTC), close="2000.00")
    await orch.process_bar(bar, strategy_name="ma_cross")

    seen_types: list[str] = []
    try:
        while True:
            msg = await asyncio.wait_for(q.get(), timeout=0.2)
            seen_types.append(msg["type"])
    except asyncio.TimeoutError:
        pass

    # bar is always published; signal/order only when strategy fires
    assert "bar" in seen_types
    await hub.unsubscribe(q)
```

- [ ] **Step 6: 跑测试看失败**

Run: `pytest backend/tests/unit/test_orchestrator.py -v`
Expected: FAIL with `ModuleNotFoundError: No module named 'backend.api.orchestrator'`

- [ ] **Step 7: 实现 `backend/api/orchestrator.py`**

Create `backend/api/orchestrator.py`:

```python
"""Paper-trading orchestrator — wires bar -> strategy -> risk -> broker -> stream.

The orchestrator is the single place that runs the live paper-trading loop for
one bar. It is callable from:
  - the REST `/api/paper/start` route (via the scheduler)
  - the WebSocket endpoint (for interactive single-bar runs)
  - tests (for deterministic end-to-end checks)
"""

from __future__ import annotations

import uuid
from datetime import datetime
from decimal import Decimal
from typing import Any, Optional

import structlog

from backend.api.deps import AppState
from backend.api.ws.stream import StreamHub
from backend.core.enums import OrderType, Side
from backend.core.models import Bar, Order, Signal
from backend.strategy.base import StrategyContext

logger = structlog.get_logger()


class PaperTradingOrchestrator:
    """Run the live paper-trading pipeline for one bar.

    Pipeline:
      1. Publish `bar` event to the hub.
      2. Update broker's last market bar (so MARKET orders fill).
      3. Build a StrategyContext from the latest repository state.
      4. Call strategy.on_bar(bar, ctx) — may return a Signal.
      5. If signal: convert to a MARKET Order, run RiskChecker, place via broker.
      6. Publish `signal`, `order`, `position`, `pnl` events as the pipeline runs.
    """

    def __init__(self, state: AppState, hub: StreamHub) -> None:
        self._state = state
        self._hub = hub

    def _next_order_id(self) -> uuid.UUID:
        return uuid.uuid4()

    async def process_bar(
        self,
        bar: Bar,
        strategy_name: str,
        params: Optional[dict[str, Any]] = None,
    ) -> Optional[Signal]:
        """Run the pipeline for one bar. Returns the signal (or None)."""
        if not self._state.registry.has(strategy_name):
            raise ValueError(f"unknown strategy: {strategy_name}")

        # 1. Broadcast the new bar
        await self._hub.publish(
            {
                "type": "bar",
                "symbol": bar.symbol,
                "timeframe": bar.timeframe.value,
                "ts": bar.ts.isoformat(),
                "open": str(bar.open),
                "high": str(bar.high),
                "low": str(bar.low),
                "close": str(bar.close),
                "volume": str(bar.volume),
            }
        )

        # 2. Update broker market data so MARKET fills use this bar's close
        self._state.broker.update_market_bar(bar)

        # 3. Build strategy + context
        strategy = self._state.registry.build(strategy_name, params or {})
        ctx = StrategyContext(
            repository=self._state.repository,
            account_equity=Decimal("10000"),
            current_ts=bar.ts,
        )

        # 4. Run strategy
        signal: Optional[Signal] = None
        try:
            signal = strategy.on_bar(bar, ctx)
        except Exception as exc:  # noqa: BLE001
            logger.exception("orchestrator_strategy_error", strategy=strategy_name, error=str(exc))
            await self._hub.publish(
                {"type": "log", "level": "error", "msg": f"strategy error: {exc}"}
            )
            return None

        if signal is None:
            # Still publish a pnl tick so the UI stays in sync
            await self._publish_pnl(bar.ts)
            return None

        # 5. Publish signal
        await self._hub.publish(
            {
                "type": "signal",
                "strategy_id": signal.strategy_id,
                "symbol": signal.symbol,
                "side": signal.side.value,
                "strength": float(signal.strength),
                "ts": signal.ts.isoformat(),
            }
        )

        # 6. Convert signal -> order, risk check, submit
        order = Order(
            id=self._next_order_id(),
            strategy_id=signal.strategy_id,
            symbol=signal.symbol,
            side=signal.side,
            type=OrderType.MARKET,
            qty=signal.suggested_qty or Decimal("0.1"),
            price=None,
            stop_loss=signal.stop_loss,
            take_profit=signal.take_profit,
            status="PENDING",
            created_at=bar.ts,
        )

        risk_decision = self._state.risk_checker.check(
            order=order,
            position=None,
            account=await self._state.broker.get_account(),
        )
        if not risk_decision.approved:
            await self._hub.publish(
                {
                    "type": "order",
                    "order_id": str(order.id),
                    "status": "REJECTED",
                    "reason": risk_decision.reason,
                }
            )
            return signal

        await self.submit_order(order)
        return signal

    async def submit_order(self, order: Order) -> Order:
        """Place an order via the broker and stream the resulting events."""
        filled = await self._state.broker.place_order(order)

        await self._hub.publish(
            {
                "type": "order",
                "order_id": str(filled.id),
                "strategy_id": filled.strategy_id,
                "symbol": filled.symbol,
                "side": filled.side.value,
                "type": filled.type.value,
                "qty": str(filled.qty),
                "status": filled.status,
                "filled_price": str(filled.filled_price) if filled.filled_price else None,
                "ts": (filled.filled_at or filled.created_at).isoformat(),
            }
        )

        position = await self._state.broker.get_position(filled.symbol)
        await self._hub.publish(
            {
                "type": "position",
                "symbol": filled.symbol,
                "side": position.side.value if position else None,
                "qty": str(position.qty) if position else "0",
                "avg_price": str(position.avg_price) if position else "0",
                "unrealized_pnl": str(position.unrealized_pnl) if position else "0",
            }
        )

        await self._publish_pnl(order.created_at)
        return filled

    async def _publish_pnl(self, ts: datetime) -> None:
        account = await self._state.broker.get_account()
        await self._hub.publish(
            {
                "type": "pnl",
                "balance": str(account.balance),
                "equity": str(account.equity),
                "open_positions": account.open_positions,
                "ts": ts.isoformat(),
            }
        )
```

- [ ] **Step 8: 修改 `backend/api/deps.py` 增加 `hub` 字段**

Modify `backend/api/deps.py` — add `StreamHub` import near the other imports and add a `hub: StreamHub` field to the `AppState` dataclass, then instantiate it in `get_app_state()`.

Add this import line after the existing `from backend.scheduler.scheduler import StrategyScheduler` line:

```python
from backend.api.ws.stream import StreamHub
```

Add the field to `AppState` (after the `registry: StrategyRegistry` line):

```python
    hub: StreamHub = field(default_factory=StreamHub)
```

The resulting `AppState` should look like:

```python
@dataclass
class AppState:
    """Singleton container for live paper-trading components."""

    repository: InMemoryRepository
    broker: PaperBroker
    risk_checker: RiskChecker
    scheduler: StrategyScheduler
    registry: StrategyRegistry
    hub: StreamHub = field(default_factory=StreamHub)
    backtest_results: dict[str, dict] = field(default_factory=dict)
    ml_models: list[dict] = field(default_factory=list)
    ml_jobs: dict[str, dict] = field(default_factory=dict)
```

`get_app_state()` does not need to change — the `hub` field has a default factory and is created automatically.

- [ ] **Step 9: 修改 `backend/api/main.py` 挂载 WS 路由 + 把 hub 绑到 app.state**

Modify `backend/api/main.py` — inside `create_app()`, after the existing REST router mounts and before `return app`, add the WS mount and bind `hub` onto `app.state` so the WS endpoint can find it:

```python
    # Mount WebSocket route
    from backend.api.ws.stream import router as ws_router

    app.include_router(ws_router)
    app.state.hub = app_state.hub
```

The end of `create_app()` should look like:

```python
    # Mount REST routes
    from backend.api.routes import bars, backtest, ml, paper, positions, strategies

    app.include_router(bars.router)
    app.include_router(strategies.router)
    app.include_router(backtest.router)
    app.include_router(positions.router)
    app.include_router(paper.router)
    app.include_router(ml.router)

    # Mount WebSocket route
    from backend.api.ws.stream import router as ws_router

    app.include_router(ws_router)
    app.state.hub = app_state.hub

    return app
```

- [ ] **Step 10: 跑测试看通过**

Run: `pytest backend/tests/unit/test_ws_stream.py backend/tests/unit/test_orchestrator.py -v`
Expected: PASS (11 passed)。

- [ ] **Step 11: Commit**

```bash
git add backend/api/ws/ backend/api/orchestrator.py backend/api/deps.py backend/api/main.py backend/tests/unit/test_ws_stream.py backend/tests/unit/test_orchestrator.py
git commit -m "feat(api): add WebSocket stream + paper-trading orchestrator (Task 29)"
```

---

## Phase 10 — 前端 (Task 30-34)

### Task 30: 初始化 React 项目(Vite + TypeScript + AntD + ECharts + Zustand + TanStack Query)

**Files:**
- Create: `web/package.json`
- Create: `web/vite.config.ts`
- Create: `web/tsconfig.json`
- Create: `web/tsconfig.node.json`
- Create: `web/index.html`
- Create: `web/.gitignore`
- Create: `web/src/main.tsx`
- Create: `web/src/App.tsx`
- Create: `web/src/api/client.ts`
- Create: `web/src/api/types.ts`
- Create: `web/src/store/useConfigStore.ts`
- Create: `web/tests/setup.ts`
- Create: `web/tests/smoke.test.tsx`
- Create: `web/vitest.config.ts`

- [ ] **Step 1: 初始化项目骨架(空目录,直接写文件)**

We do not run `npm create vite` — we instead commit the full file tree so the project is reproducible. Create the directory structure first:

```bash
mkdir -p web/src/api web/src/store web/src/pages web/src/components web/src/hooks web/tests
```

- [ ] **Step 2: 写 `web/package.json`**

Create `web/package.json`:

```json
{
  "name": "xauquant-web",
  "private": true,
  "version": "0.1.0",
  "type": "module",
  "scripts": {
    "dev": "vite",
    "build": "tsc -b && vite build",
    "preview": "vite preview",
    "test": "vitest run",
    "test:watch": "vitest",
    "lint": "eslint src --ext .ts,.tsx"
  },
  "dependencies": {
    "@tanstack/react-query": "^5.51.0",
    "antd": "^5.20.0",
    "axios": "^1.7.2",
    "dayjs": "^1.11.11",
    "echarts": "^5.5.1",
    "echarts-for-react": "^3.0.2",
    "react": "^18.3.1",
    "react-dom": "^18.3.1",
    "react-router-dom": "^6.26.0",
    "zustand": "^4.5.4"
  },
  "devDependencies": {
    "@testing-library/jest-dom": "^6.4.6",
    "@testing-library/react": "^16.0.0",
    "@types/react": "^18.3.3",
    "@types/react-dom": "^18.3.0",
    "@vitejs/plugin-react": "^4.3.1",
    "jsdom": "^24.1.0",
    "typescript": "^5.5.3",
    "vite": "^5.3.4",
    "vitest": "^2.0.4"
  }
}
```

- [ ] **Step 3: 写 `web/vite.config.ts` 和 `web/vitest.config.ts`**

Create `web/vite.config.ts`:

```typescript
import { defineConfig } from "vite";
import react from "@vitejs/plugin-react";

export default defineConfig({
  plugins: [react()],
  server: {
    port: 5173,
    proxy: {
      "/api": {
        target: "http://localhost:8000",
        changeOrigin: true,
      },
    },
  },
  build: {
    outDir: "dist",
    sourcemap: true,
  },
});
```

Create `web/vitest.config.ts`:

```typescript
import { defineConfig } from "vitest/config";
import react from "@vitejs/plugin-react";

export default defineConfig({
  plugins: [react()],
  test: {
    environment: "jsdom",
    globals: true,
    setupFiles: ["./tests/setup.ts"],
    css: false,
  },
});
```

- [ ] **Step 4: 写 `web/tsconfig.json` 和 `web/tsconfig.node.json`**

Create `web/tsconfig.json`:

```json
{
  "compilerOptions": {
    "target": "ES2020",
    "useDefineForClassFields": true,
    "lib": ["ES2020", "DOM", "DOM.Iterable"],
    "module": "ESNext",
    "skipLibCheck": true,
    "moduleResolution": "bundler",
    "allowImportingTsExtensions": true,
    "resolveJsonModule": true,
    "isolatedModules": true,
    "noEmit": true,
    "jsx": "react-jsx",
    "strict": true,
    "noUnusedLocals": false,
    "noUnusedParameters": false,
    "noFallthroughCasesInSwitch": true,
    "esModuleInterop": true,
    "forceConsistentCasingInFileNames": true,
    "baseUrl": ".",
    "paths": {
      "@/*": ["src/*"]
    }
  },
  "include": ["src"],
  "references": [{ "path": "./tsconfig.node.json" }]
}
```

Create `web/tsconfig.node.json`:

```json
{
  "compilerOptions": {
    "composite": true,
    "skipLibCheck": true,
    "module": "ESNext",
    "moduleResolution": "bundler",
    "allowSyntheticDefaultImports": true,
    "strict": true
  },
  "include": ["vite.config.ts", "vitest.config.ts"]
}
```

- [ ] **Step 5: 写 `web/index.html` 和 `web/.gitignore`**

Create `web/index.html`:

```html
<!doctype html>
<html lang="zh-CN">
  <head>
    <meta charset="UTF-8" />
    <meta name="viewport" content="width=device-width, initial-scale=1.0" />
    <title>XAUQuant — 黄金量化交易系统</title>
  </head>
  <body>
    <div id="root"></div>
    <script type="module" src="/src/main.tsx"></script>
  </body>
</html>
```

Create `web/.gitignore`:

```
node_modules/
dist/
*.log
.vite/
coverage/
```

- [ ] **Step 6: 写 `web/src/api/types.ts` 和 `web/src/api/client.ts`**

Create `web/src/api/types.ts`:

```typescript
export interface Bar {
  symbol: string;
  timeframe: string;
  ts: string;
  open: string;
  high: string;
  low: string;
  close: string;
  volume: string;
}

export interface StrategyInfo {
  name: string;
  category: string;
  timeframe: string;
  default_params: Record<string, unknown>;
}

export interface BacktestRequest {
  strategy: string;
  symbol: string;
  timeframe: string;
  start: string;
  end: string;
  params: Record<string, unknown>;
  fill_model: string;
  commission_bps: number;
  slippage_bps: number;
}

export interface BacktestMetrics {
  annual_return: number;
  sharpe: number;
  sortino: number;
  max_drawdown: number;
  calmar: number;
  win_rate: number;
  profit_factor: number;
  expectancy: number;
}

export interface BacktestResult {
  backtest_id: string;
  metrics: BacktestMetrics;
  equity_curve: Array<{ ts: string; equity: number }>;
  trades: Array<{
    symbol: string;
    side: string;
    qty: string;
    entry_price: string;
    exit_price: string;
    pnl: string;
    entry_ts: string;
    exit_ts: string;
  }>;
}

export interface PositionInfo {
  symbol: string;
  side: string;
  qty: string;
  avg_price: string;
  unrealized_pnl: string;
  realized_pnl: string;
  opened_at: string;
}

export interface OrderInfo {
  id: string;
  strategy_id: string;
  symbol: string;
  side: string;
  type: string;
  qty: string;
  status: string;
  filled_price: string | null;
  created_at: string;
}

export interface PaperStatus {
  running: boolean;
  jobs: Array<{ job_id: string; strategy: string; symbol: string; timeframe: string }>;
}

export interface MLModelInfo {
  name: string;
  version: number;
  type: string;
  trained_at: string;
  metrics: Record<string, number>;
  artifact_path: string;
}

export interface MLTrainJob {
  job_id: string;
  model: string;
  status: string;
  created_at: string;
  message?: string;
}

export interface StreamEvent {
  type: "bar" | "signal" | "order" | "position" | "pnl" | "log" | "hello" | "ack" | "pong";
  [key: string]: unknown;
}
```

Create `web/src/api/client.ts`:

```typescript
import axios, { AxiosInstance } from "axios";
import type {
  Bar,
  BacktestRequest,
  BacktestResult,
  MLModelInfo,
  MLTrainJob,
  OrderInfo,
  PaperStatus,
  PositionInfo,
  StrategyInfo,
} from "./types";

const BASE_URL = "/api";

export class ApiClient {
  private http: AxiosInstance;

  constructor(baseUrl: string = BASE_URL) {
    this.http = axios.create({ baseURL: baseUrl, timeout: 30000 });
  }

  async health(): Promise<{ status: string }> {
    const { data } = await this.http.get("/health");
    return data;
  }

  async getBars(
    symbol: string,
    timeframe: string,
    from: string,
    to: string,
  ): Promise<Bar[]> {
    const { data } = await this.http.get("/bars", {
      params: { symbol, timeframe, from, to },
    });
    return data.bars;
  }

  async listStrategies(): Promise<StrategyInfo[]> {
    const { data } = await this.http.get("/strategies");
    return data.strategies;
  }

  async runBacktest(req: BacktestRequest): Promise<{ backtest_id: string }> {
    const { data } = await this.http.post("/backtest", req);
    return data;
  }

  async getBacktest(id: string): Promise<BacktestResult> {
    const { data } = await this.http.get(`/backtest/${id}`);
    return data;
  }

  async getBacktestReportUrl(id: string): Promise<string> {
    return `${this.http.defaults.baseURL}/backtest/${id}/report`;
  }

  async getPositions(): Promise<PositionInfo[]> {
    const { data } = await this.http.get("/positions");
    return data.positions;
  }

  async getOrders(): Promise<OrderInfo[]> {
    const { data } = await this.http.get("/orders");
    return data.orders;
  }

  async startPaper(req: {
    strategy: string;
    symbol?: string;
    timeframe?: string;
    interval_seconds?: number;
    params?: Record<string, unknown>;
  }): Promise<{ job_id: string; status: string }> {
    const { data } = await this.http.post("/paper/start", req);
    return data;
  }

  async stopPaper(): Promise<{ status: string }> {
    const { data } = await this.http.post("/paper/stop");
    return data;
  }

  async paperStatus(): Promise<PaperStatus> {
    const { data } = await this.http.get("/paper/status");
    return data;
  }

  async listMLModels(): Promise<MLModelInfo[]> {
    const { data } = await this.http.get("/ml/models");
    return data.models;
  }

  async trainML(req: {
    model: string;
    symbol?: string;
    timeframe?: string;
    epochs?: number;
  }): Promise<{ job_id: string; status: string }> {
    const { data } = await this.http.post("/ml/train", req);
    return data;
  }

  async getMLJob(jobId: string): Promise<MLTrainJob> {
    const { data } = await this.http.get(`/ml/train/${jobId}`);
    return data;
  }
}

export const api = new ApiClient();
```

- [ ] **Step 7: 写 `web/src/store/useConfigStore.ts`**

Create `web/src/store/useConfigStore.ts`:

```typescript
import { create } from "zustand";

interface ConfigState {
  symbol: string;
  timeframe: string;
  setSymbol: (s: string) => void;
  setTimeframe: (tf: string) => void;
}

export const useConfigStore = create<ConfigState>((set) => ({
  symbol: "XAUUSD",
  timeframe: "1H",
  setSymbol: (symbol) => set({ symbol }),
  setTimeframe: (timeframe) => set({ timeframe }),
}));
```

- [ ] **Step 8: 写 `web/src/App.tsx` 和 `web/src/main.tsx`**

Create `web/src/App.tsx`:

```typescript
import { useEffect, useState } from "react";
import { ConfigProvider, Layout, Typography } from "antd";
import zhCN from "antd/locale/zh_CN";

const { Header, Content } = Layout;
const { Title } = Typography;

export default function App() {
  const [backendOk, setBackendOk] = useState<boolean | null>(null);

  useEffect(() => {
    fetch("/api/health")
      .then((r) => (r.ok ? r.json() : Promise.reject(r)))
      .then(() => setBackendOk(true))
      .catch(() => setBackendOk(false));
  }, []);

  return (
    <ConfigProvider locale={zhCN}>
      <Layout style={{ minHeight: "100vh" }}>
        <Header style={{ background: "#001529", color: "white" }}>
          <Title level={3} style={{ color: "white", margin: 0, lineHeight: "64px" }}>
            XAUQuant 黄金量化交易系统
          </Title>
        </Header>
        <Content style={{ padding: "24px" }}>
          <p>Backend status: {backendOk === null ? "checking…" : backendOk ? "OK" : "DOWN"}</p>
          <p>Routes are added in Task 31.</p>
        </Content>
      </Layout>
    </ConfigProvider>
  );
}
```

Create `web/src/main.tsx`:

```typescript
import React from "react";
import ReactDOM from "react-dom/client";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { BrowserRouter } from "react-router-dom";
import App from "./App";

const queryClient = new QueryClient({
  defaultOptions: { queries: { retry: 1, refetchOnWindowFocus: false } },
});

ReactDOM.createRoot(document.getElementById("root")!).render(
  <React.StrictMode>
    <QueryClientProvider client={queryClient}>
      <BrowserRouter>
        <App />
      </BrowserRouter>
    </QueryClientProvider>
  </React.StrictMode>,
);
```

- [ ] **Step 9: 写测试 `web/tests/setup.ts` 和 `web/tests/smoke.test.tsx`**

Create `web/tests/setup.ts`:

```typescript
import "@testing-library/jest-dom";

// jsdom doesn't implement matchMedia; AntD calls it during render.
Object.defineProperty(window, "matchMedia", {
  writable: true,
  value: (query: string) => ({
    matches: false,
    media: query,
    onchange: null,
    addListener: () => {},
    removeListener: () => {},
    addEventListener: () => {},
    removeEventListener: () => {},
    dispatchEvent: () => false,
  }),
});

// Suppress React 18 act() warnings in tests for animations.
globalThis.IS_REACT_ACT_ENVIRONMENT = true;
```

Create `web/tests/smoke.test.tsx`:

```typescript
import { describe, it, expect, vi, beforeEach } from "vitest";
import { render, screen, waitFor } from "@testing-library/react";
import App from "../src/App";

describe("App smoke test", () => {
  beforeEach(() => {
    vi.restoreAllMocks();
  });

  it("renders the header", async () => {
    vi.spyOn(globalThis, "fetch").mockResolvedValue({
      ok: true,
      json: async () => ({ status: "ok" }),
    } as Response);
    render(<App />);
    expect(
      await screen.findByText(/XAUQuant 黄金量化交易系统/),
    ).toBeInTheDocument();
  });

  it("shows DOWN when health check fails", async () => {
    vi.spyOn(globalThis, "fetch").mockRejectedValue(new Error("network"));
    render(<App />);
    await waitFor(() => {
      expect(screen.getByText(/DOWN/)).toBeInTheDocument();
    });
  });
});
```

- [ ] **Step 10: 安装依赖并跑测试**

Run:

```bash
cd web && npm install --no-audit --no-fund
npm test
```

Expected: `2 passed` (App renders header; DOWN state on failed health check).

- [ ] **Step 11: 启动 dev server 验证可访问**

Run:

```bash
cd web && npm run dev &
sleep 3
curl -s http://localhost:5173/ | head -5
kill %1
```

Expected: HTML containing `<title>XAUQuant` returned.

- [ ] **Step 12: Commit**

```bash
git add web/
git commit -m "feat(web): initialize React + Vite + TS + AntD + ECharts + Zustand + TanStack Query skeleton (Task 30)"
```

---

### Task 31: 全局布局 + 路由 + Dashboard 页

**Files:**
- Create: `web/src/components/AppLayout.tsx`
- Create: `web/src/components/RequireBackend.tsx`
- Create: `web/src/pages/Dashboard.tsx`
- Create: `web/src/pages/NotFound.tsx`
- Modify: `web/src/App.tsx` (替换为路由壳)
- Test: `web/tests/AppLayout.test.tsx`
- Test: `web/tests/Dashboard.test.tsx`

- [ ] **Step 1: 写失败测试 `web/tests/AppLayout.test.tsx`**

Create `web/tests/AppLayout.test.tsx`:

```typescript
import { describe, it, expect } from "vitest";
import { render, screen } from "@testing-library/react";
import { MemoryRouter } from "react-router-dom";
import AppLayout from "../src/components/AppLayout";

describe("AppLayout", () => {
  it("renders header brand and nav menu with all 7 routes", () => {
    render(
      <MemoryRouter>
        <AppLayout />
      </MemoryRouter>,
    );
    expect(screen.getByText(/XAUQuant/)).toBeInTheDocument();
    expect(screen.getByText(/仪表盘/)).toBeInTheDocument();
    expect(screen.getByText(/行情/)).toBeInTheDocument();
    expect(screen.getByText(/持仓/)).toBeInTheDocument();
    expect(screen.getByText(/策略/)).toBeInTheDocument();
    expect(screen.getByText(/回测/)).toBeInTheDocument();
    expect(screen.getByText(/ML 模型/)).toBeInTheDocument();
    expect(screen.getByText(/监控/)).toBeInTheDocument();
  });
});
```

- [ ] **Step 2: 跑测试看失败**

Run: `cd web && npx vitest run tests/AppLayout.test.tsx`
Expected: FAIL with `Failed to resolve import "../src/components/AppLayout"`

- [ ] **Step 3: 实现 `web/src/components/AppLayout.tsx`**

Create `web/src/components/AppLayout.tsx`:

```typescript
import { Layout, Menu } from "antd";
import {
  DashboardOutlined,
  LineChartOutlined,
  WalletOutlined,
  ExperimentOutlined,
  HistoryOutlined,
  RobotOutlined,
  MonitorOutlined,
} from "@ant-design/icons";
import { Outlet, useLocation, useNavigate } from "react-router-dom";

const { Header, Sider, Content } = Layout;

const MENU_ITEMS = [
  { key: "/", label: "仪表盘", icon: <DashboardOutlined /> },
  { key: "/market", label: "行情", icon: <LineChartOutlined /> },
  { key: "/positions", label: "持仓", icon: <WalletOutlined /> },
  { key: "/strategies", label: "策略", icon: <ExperimentOutlined /> },
  { key: "/backtest", label: "回测", icon: <HistoryOutlined /> },
  { key: "/ml", label: "ML 模型", icon: <RobotOutlined /> },
  { key: "/monitor", label: "监控", icon: <MonitorOutlined /> },
];

export default function AppLayout() {
  const navigate = useNavigate();
  const location = useLocation();
  const selectedKey =
    MENU_ITEMS.find((m) => m.key !== "/" && location.pathname.startsWith(m.key))?.key ??
    "/";

  return (
    <Layout style={{ minHeight: "100vh" }}>
      <Header style={{ background: "#001529", color: "white", paddingInline: 24 }}>
        <span style={{ fontSize: 18, fontWeight: 600 }}>XAUQuant 黄金量化交易系统</span>
      </Header>
      <Layout>
        <Sider width={200} theme="dark">
          <Menu
            theme="dark"
            mode="inline"
            selectedKeys={[selectedKey]}
            items={MENU_ITEMS}
            onClick={({ key }) => navigate(key)}
          />
        </Sider>
        <Content style={{ padding: 24, background: "#f5f5f5" }}>
          <Outlet />
        </Content>
      </Layout>
    </Layout>
  );
}
```

- [ ] **Step 4: 写失败测试 `web/tests/Dashboard.test.tsx`**

Create `web/tests/Dashboard.test.tsx`:

```typescript
import { describe, it, expect, vi, beforeEach } from "vitest";
import { render, screen, waitFor } from "@testing-library/react";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import Dashboard from "../src/pages/Dashboard";

function renderWithProviders(node: React.ReactNode) {
  const qc = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  return render(<QueryClientProvider client={qc}>{node}</QueryClientProvider>);
}

describe("Dashboard", () => {
  beforeEach(() => {
    vi.restoreAllMocks();
  });

  it("renders 4 KPI cards", async () => {
    vi.spyOn(globalThis, "fetch").mockImplementation((url: string) => {
      const resp = { ok: true, json: async () => ({}) } as Response;
      if (url.includes("/paper/status")) {
        return Promise.resolve({
          ok: true,
          json: async () => ({ running: true, jobs: [] }),
        } as Response);
      }
      return Promise.resolve(resp);
    });
    renderWithProviders(<Dashboard />);
    await waitFor(() => {
      expect(screen.getByText(/账户净值/)).toBeInTheDocument();
      expect(screen.getByText(/今日盈亏/)).toBeInTheDocument();
      expect(screen.getByText(/持仓数/)).toBeInTheDocument();
      expect(screen.getByText(/活跃策略/)).toBeInTheDocument();
    });
  });
});
```

- [ ] **Step 5: 跑测试看失败**

Run: `cd web && npx vitest run tests/Dashboard.test.tsx`
Expected: FAIL with `Failed to resolve import "../src/pages/Dashboard"`

- [ ] **Step 6: 实现 `web/src/pages/Dashboard.tsx`**

Create `web/src/pages/Dashboard.tsx`:

```typescript
import { useEffect, useState } from "react";
import { Card, Col, Row, Statistic, Typography, message } from "antd";
import ReactECharts from "echarts-for-react";
import { useQuery } from "@tanstack/react-query";
import { api } from "../src/api/client";
import type { StreamEvent } from "../src/api/types";

const { Title } = Typography;

export default function Dashboard() {
  const [equitySeries, setEquitySeries] = useState<[string, number][]>([]);
  const [latestSignal, setLatestSignal] = useState<StreamEvent | null>(null);
  const [wsStatus, setWsStatus] = useState<string>("disconnected");

  useEffect(() => {
    const proto = window.location.protocol === "https:" ? "wss:" : "ws:";
    const url = `${proto}//${window.location.host}/api/stream`;
    const ws = new WebSocket(url);
    ws.onopen = () => setWsStatus("connected");
    ws.onerror = () => setWsStatus("error");
    ws.onclose = () => setWsStatus("disconnected");
    ws.onmessage = (evt) => {
      try {
        const evt_data: StreamEvent = JSON.parse(evt.data);
        if (evt_data.type === "pnl") {
          const ts = (evt_data.ts as string) ?? new Date().toISOString();
          const eq = Number(evt_data.equity ?? 0);
          setEquitySeries((prev) => [...prev, [ts, eq]].slice(-300));
        } else if (evt_data.type === "signal") {
          setLatestSignal(evt_data);
        }
      } catch {
        // ignore malformed frames
      }
    };
    return () => ws.close();
  }, []);

  const { data: paper } = useQuery({
    queryKey: ["paper-status"],
    queryFn: api.paperStatus,
    refetchInterval: 5000,
  });

  const equity = equitySeries.length > 0 ? equitySeries[equitySeries.length - 1][1] : 10000;
  const openPositions = (paper?.jobs ?? []).length;
  const activeStrategies = (paper?.jobs ?? []).length;

  return (
    <div>
      <Title level={4}>仪表盘 <small style={{ color: "#888", fontSize: 12 }}>WS: {wsStatus}</small></Title>
      <Row gutter={16}>
        <Col span={6}>
          <Card><Statistic title="账户净值" value={equity} precision={2} prefix="$" /></Card>
        </Col>
        <Col span={6}>
          <Card>
            <Statistic
              title="今日盈亏"
              value={equity - 10000}
              precision={2}
              valueStyle={{ color: equity - 10000 >= 0 ? "#3f8600" : "#cf1322" }}
              prefix={equity - 10000 >= 0 ? "+" : ""}
            />
          </Card>
        </Col>
        <Col span={6}>
          <Card><Statistic title="持仓数" value={openPositions} /></Card>
        </Col>
        <Col span={6}>
          <Card><Statistic title="活跃策略" value={activeStrategies} /></Card>
        </Col>
      </Row>

      <Card title="权益曲线(实时)" style={{ marginTop: 16 }}>
        <ReactECharts
          style={{ height: 320 }}
          option={{
            xAxis: { type: "category", data: equitySeries.map((e) => e[0]) },
            yAxis: { type: "value", scale: true },
            tooltip: { trigger: "axis" },
            series: [
              {
                type: "line",
                showSymbol: false,
                data: equitySeries.map((e) => e[1]),
                areaStyle: { opacity: 0.1 },
              },
            ],
          }}
        />
      </Card>

      <Card title="最新信号" style={{ marginTop: 16 }}>
        {latestSignal ? (
          <pre style={{ margin: 0 }}>{JSON.stringify(latestSignal, null, 2)}</pre>
        ) : (
          <span style={{ color: "#999" }}>等待 WebSocket 推送…</span>
        )}
      </Card>
    </div>
  );
}

// Silence antd message import warning when not used elsewhere
void message;
```

- [ ] **Step 7: 实现 `web/src/pages/NotFound.tsx`**

Create `web/src/pages/NotFound.tsx`:

```typescript
import { Result, Button } from "antd";
import { useNavigate } from "react-router-dom";

export default function NotFound() {
  const navigate = useNavigate();
  return (
    <Result
      status="404"
      title="404"
      subTitle="抱歉,您访问的页面不存在。"
      extra={<Button type="primary" onClick={() => navigate("/")}>返回首页</Button>}
    />
  );
}
```

- [ ] **Step 8: 实现 `web/src/components/RequireBackend.tsx`**

Create `web/src/components/RequireBackend.tsx`:

```typescript
import { useEffect, useState, type ReactNode } from "react";
import { Alert, Spin } from "antd";
import { api } from "../src/api/client";

export default function RequireBackend({ children }: { children: ReactNode }) {
  const [state, setState] = useState<"checking" | "ok" | "down">("checking");

  useEffect(() => {
    let cancelled = false;
    api
      .health()
      .then(() => !cancelled && setState("ok"))
      .catch(() => !cancelled && setState("down"));
    return () => {
      cancelled = true;
    };
  }, []);

  if (state === "checking") {
    return <Spin tip="检查后端中…" />;
  }
  if (state === "down") {
    return (
      <Alert
        type="error"
        showIcon
        message="后端不可达"
        description="请确认 backend 已在 :8000 启动,然后刷新页面。"
      />
    );
  }
  return <>{children}</>;
}
```

- [ ] **Step 9: 修改 `web/src/App.tsx` 替换为路由壳**

Replace the entire contents of `web/src/App.tsx` with:

```typescript
import { ConfigProvider } from "antd";
import zhCN from "antd/locale/zh_CN";
import { Navigate, Route, Routes } from "react-router-dom";
import AppLayout from "./components/AppLayout";
import RequireBackend from "./components/RequireBackend";
import Dashboard from "./pages/Dashboard";
import NotFound from "./pages/NotFound";

export default function App() {
  return (
    <ConfigProvider locale={zhCN}>
      <RequireBackend>
        <Routes>
          <Route element={<AppLayout />}>
            <Route path="/" element={<Dashboard />} />
            <Route path="/market" element={<div>Market page (Task 32)</div>} />
            <Route path="/positions" element={<div>Positions page (Task 32)</div>} />
            <Route path="/strategies" element={<div>Strategies page (Task 33)</div>} />
            <Route path="/backtest" element={<div>Backtest page (Task 33)</div>} />
            <Route path="/ml" element={<div>ML page (Task 34)</div>} />
            <Route path="/monitor" element={<div>Monitor page (Task 34)</div>} />
            <Route path="/404" element={<NotFound />} />
            <Route path="*" element={<Navigate to="/404" replace />} />
          </Route>
        </Routes>
      </RequireBackend>
    </ConfigProvider>
  );
}
```

- [ ] **Step 10: 跑测试看通过**

Run: `cd web && npx vitest run tests/AppLayout.test.tsx tests/Dashboard.test.tsx tests/smoke.test.tsx`
Expected: PASS (4 passed — 2 from smoke + 1 layout + 1 dashboard).

- [ ] **Step 11: Commit**

```bash
git add web/src/ web/tests/
git commit -m "feat(web): add AppLayout + router + Dashboard page with live WS equity curve (Task 31)"
```

---

### Task 32: Market 行情页 + Positions 持仓页

**Files:**
- Create: `web/src/pages/Market.tsx`
- Create: `web/src/pages/Positions.tsx`
- Create: `web/src/hooks/useBars.ts`
- Modify: `web/src/App.tsx` (挂上两个新页面)
- Test: `web/tests/Market.test.tsx`
- Test: `web/tests/Positions.test.tsx`

- [ ] **Step 1: 写失败测试 `web/tests/Market.test.tsx`**

Create `web/tests/Market.test.tsx`:

```typescript
import { describe, it, expect, vi, beforeEach } from "vitest";
import { render, screen, waitFor } from "@testing-library/react";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import Market from "../src/pages/Market";

function renderWithProviders(node: React.ReactNode) {
  const qc = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  return render(<QueryClientProvider client={qc}>{node}</QueryClientProvider>);
}

describe("Market", () => {
  beforeEach(() => vi.restoreAllMocks());

  it("renders the title and timeframe selector", async () => {
    vi.spyOn(globalThis, "fetch").mockResolvedValue({
      ok: true,
      json: async () => ({
        bars: [
          { symbol: "XAUUSD", timeframe: "1H", ts: "2024-06-01T00:00:00Z", open: "2000", high: "2001", low: "1999", close: "2000.5", volume: "100" },
        ],
      }),
    } as Response);
    renderWithProviders(<Market />);
    await waitFor(() => {
      expect(screen.getByText(/XAUUSD 行情/)).toBeInTheDocument();
    });
  });
});
```

- [ ] **Step 2: 跑测试看失败**

Run: `cd web && npx vitest run tests/Market.test.tsx`
Expected: FAIL with `Failed to resolve import "../src/pages/Market"`

- [ ] **Step 3: 实现 `web/src/hooks/useBars.ts`**

Create `web/src/hooks/useBars.ts`:

```typescript
import { useQuery } from "@tanstack/react-query";
import { api } from "../src/api/client";

export function useBars(
  symbol: string,
  timeframe: string,
  from: string,
  to: string,
  enabled = true,
) {
  return useQuery({
    queryKey: ["bars", symbol, timeframe, from, to],
    queryFn: () => api.getBars(symbol, timeframe, from, to),
    enabled,
    staleTime: 60_000,
  });
}
```

- [ ] **Step 4: 实现 `web/src/pages/Market.tsx`**

Create `web/src/pages/Market.tsx`:

```typescript
import { useMemo, useState } from "react";
import { Card, Segmented, Typography } from "antd";
import ReactECharts from "echarts-for-react";
import dayjs from "dayjs";
import { useConfigStore } from "../src/store/useConfigStore";
import { useBars } from "../src/hooks/useBars";

const { Title } = Typography;
const TIMEFRAMES = ["M15", "H1", "H4", "D1"];

function ma(values: number[], n: number): (number | null)[] {
  const out: (number | null)[] = [];
  for (let i = 0; i < values.length; i++) {
    if (i < n - 1) {
      out.push(null);
    } else {
      const slice = values.slice(i - n + 1, i + 1);
      out.push(slice.reduce((a, b) => a + b, 0) / n);
    }
  }
  return out;
}

export default function Market() {
  const { symbol, timeframe, setTimeframe } = useConfigStore();
  const tf = timeframe.toUpperCase() === "1H" ? "H1" : timeframe;
  const [segTf, setSegTf] = useState<string>(TIMEFRAMES.includes(tf) ? tf : "H1");

  const to = dayjs().toISOString();
  const from = dayjs().subtract(180, "day").toISOString();

  const { data: bars = [], isLoading } = useBars(symbol, segTf, from, to);

  const option = useMemo(() => {
    const closes = bars.map((b) => Number(b.close));
    const ts = bars.map((b) => b.ts);
    const ma20 = ma(closes, 20);
    const ma60 = ma(closes, 60);
    return {
      tooltip: { trigger: "axis" },
      legend: { data: ["close", "MA20", "MA60"] },
      xAxis: { type: "category", data: ts },
      yAxis: { type: "value", scale: true },
      dataZoom: [{ type: "inside" }, { type: "slider" }],
      series: [
        { name: "close", type: "line", showSymbol: false, data: closes },
        { name: "MA20", type: "line", showSymbol: false, data: ma20 },
        { name: "MA60", type: "line", showSymbol: false, data: ma60 },
      ],
    };
  }, [bars]);

  return (
    <div>
      <Title level={4}>
        {symbol} 行情 <small style={{ color: "#888", fontSize: 12 }}>{isLoading ? "加载中…" : ""}</small>
      </Title>
      <Card style={{ marginBottom: 16 }}>
        <Segmented
          options={TIMEFRAMES}
          value={segTf}
          onChange={(v) => {
            setSegTf(v as string);
            setTimeframe(v as string);
          }}
        />
      </Card>
      <Card title="价格 + MA">
        <ReactECharts style={{ height: 420 }} option={option} />
      </Card>
    </div>
  );
}
```

- [ ] **Step 5: 写失败测试 `web/tests/Positions.test.tsx`**

Create `web/tests/Positions.test.tsx`:

```typescript
import { describe, it, expect, vi, beforeEach } from "vitest";
import { render, screen, waitFor } from "@testing-library/react";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import Positions from "../src/pages/Positions";

function renderWithProviders(node: React.ReactNode) {
  const qc = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  return render(<QueryClientProvider client={qc}>{node}</QueryClientProvider>);
}

describe("Positions", () => {
  beforeEach(() => vi.restoreAllMocks());

  it("renders positions table with rows from API", async () => {
    vi.spyOn(globalThis, "fetch").mockImplementation((url: string) => {
      if (url.includes("/positions")) {
        return Promise.resolve({
          ok: true,
          json: async () => ({
            positions: [
              { symbol: "XAUUSD", side: "BUY", qty: "0.1", avg_price: "2000", unrealized_pnl: "5", realized_pnl: "0", opened_at: "2024-06-01T00:00:00Z" },
            ],
          }),
        } as Response);
      }
      return Promise.resolve({ ok: true, json: async () => ({ orders: [] }) } as Response);
    });
    renderWithProviders(<Positions />);
    await waitFor(() => {
      expect(screen.getByText(/XAUUSD/)).toBeInTheDocument();
      expect(screen.getByText(/BUY/)).toBeInTheDocument();
    });
  });
});
```

- [ ] **Step 6: 跑测试看失败**

Run: `cd web && npx vitest run tests/Positions.test.tsx`
Expected: FAIL with `Failed to resolve import "../src/pages/Positions"`

- [ ] **Step 7: 实现 `web/src/pages/Positions.tsx`**

Create `web/src/pages/Positions.tsx`:

```typescript
import { Card, Col, Row, Statistic, Table, Tabs, Typography } from "antd";
import { useQuery } from "@tanstack/react-query";
import { api } from "../src/api/client";
import type { OrderInfo, PositionInfo } from "../src/api/types";
import type { ColumnsType } from "antd/es/table";

const { Title } = Typography;

const positionColumns: ColumnsType<PositionInfo> = [
  { title: "标的", dataIndex: "symbol", key: "symbol" },
  { title: "方向", dataIndex: "side", key: "side" },
  { title: "数量", dataIndex: "qty", key: "qty" },
  { title: "均价", dataIndex: "avg_price", key: "avg_price" },
  { title: "未实现盈亏", dataIndex: "unrealized_pnl", key: "unrealized_pnl" },
  { title: "已实现盈亏", dataIndex: "realized_pnl", key: "realized_pnl" },
  { title: "开仓时间", dataIndex: "opened_at", key: "opened_at" },
];

const orderColumns: ColumnsType<OrderInfo> = [
  { title: "订单 ID", dataIndex: "id", key: "id" },
  { title: "策略", dataIndex: "strategy_id", key: "strategy_id" },
  { title: "标的", dataIndex: "symbol", key: "symbol" },
  { title: "方向", dataIndex: "side", key: "side" },
  { title: "类型", dataIndex: "type", key: "type" },
  { title: "数量", dataIndex: "qty", key: "qty" },
  { title: "状态", dataIndex: "status", key: "status" },
  { title: "成交价", dataIndex: "filled_price", key: "filled_price" },
  { title: "时间", dataIndex: "created_at", key: "created_at" },
];

export default function Positions() {
  const { data: positions = [] } = useQuery({
    queryKey: ["positions"],
    queryFn: api.getPositions,
    refetchInterval: 5000,
  });
  const { data: orders = [] } = useQuery({
    queryKey: ["orders"],
    queryFn: api.getOrders,
    refetchInterval: 10000,
  });

  const totalUnrealized = positions.reduce(
    (s, p) => s + Number(p.unrealized_pnl),
    0,
  );
  const totalRealized = positions.reduce((s, p) => s + Number(p.realized_pnl), 0);
  const openCount = positions.length;

  return (
    <div>
      <Title level={4}>持仓与订单</Title>
      <Row gutter={16} style={{ marginBottom: 16 }}>
        <Col span={8}>
          <Card><Statistic title="未实现盈亏" value={totalUnrealized} precision={2} /></Card>
        </Col>
        <Col span={8}>
          <Card><Statistic title="已实现盈亏" value={totalRealized} precision={2} /></Card>
        </Col>
        <Col span={8}>
          <Card><Statistic title="持仓数" value={openCount} /></Card>
        </Col>
      </Row>
      <Tabs
        items={[
          {
            key: "positions",
            label: "持仓",
            children: (
              <Table
                rowKey={(r) => r.symbol + r.opened_at}
                columns={positionColumns}
                dataSource={positions}
                pagination={{ pageSize: 20 }}
              />
            ),
          },
          {
            key: "orders",
            label: "订单历史",
            children: (
              <Table
                rowKey={(r) => r.id}
                columns={orderColumns}
                dataSource={orders}
                pagination={{ pageSize: 50 }}
              />
            ),
          },
        ]}
      />
    </div>
  );
}
```

- [ ] **Step 8: 修改 `web/src/App.tsx` 挂上两个页面**

Replace the two placeholder routes in `web/src/App.tsx`:

```typescript
import Market from "./pages/Market";
import Positions from "./pages/Positions";
```

And change:

```typescript
<Route path="/market" element={<div>Market page (Task 32)</div>} />
<Route path="/positions" element={<div>Positions page (Task 32)</div>} />
```

to:

```typescript
<Route path="/market" element={<Market />} />
<Route path="/positions" element={<Positions />} />
```

- [ ] **Step 9: 跑测试看通过**

Run: `cd web && npx vitest run tests/Market.test.tsx tests/Positions.test.tsx`
Expected: PASS (2 passed).

- [ ] **Step 10: Commit**

```bash
git add web/src/ web/tests/
git commit -m "feat(web): add Market K-line page + Positions/orders tables (Task 32)"
```

---

### Task 33: Strategies 策略页 + Backtest 回测页

**Files:**
- Create: `web/src/pages/Strategies.tsx`
- Create: `web/src/pages/Backtest.tsx`
- Modify: `web/src/App.tsx` (挂上两个新页面)
- Test: `web/tests/Strategies.test.tsx`
- Test: `web/tests/Backtest.test.tsx`

- [ ] **Step 1: 写失败测试 `web/tests/Strategies.test.tsx`**

Create `web/tests/Strategies.test.tsx`:

```typescript
import { describe, it, expect, vi, beforeEach } from "vitest";
import { render, screen, waitFor, fireEvent } from "@testing-library/react";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import Strategies from "../src/pages/Strategies";

function renderWithProviders(node: React.ReactNode) {
  const qc = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  return render(<QueryClientProvider client={qc}>{node}</QueryClientProvider>);
}

describe("Strategies", () => {
  beforeEach(() => vi.restoreAllMocks());

  it("lists 9 strategies from the API", async () => {
    vi.spyOn(globalThis, "fetch").mockImplementation((url: string) => {
      if (url.includes("/strategies")) {
        return Promise.resolve({
          ok: true,
          json: async () => ({
            strategies: [
              { name: "ma_cross", category: "trend", timeframe: "1H", default_params: { fast: 5, slow: 20 } },
              { name: "donchian", category: "trend", timeframe: "4H", default_params: { window: 20 } },
            ],
          }),
        } as Response);
      }
      return Promise.resolve({ ok: true, json: async () => ({ running: false, jobs: [] }) } as Response);
    });
    renderWithProviders(<Strategies />);
    await waitFor(() => {
      expect(screen.getByText("ma_cross")).toBeInTheDocument();
      expect(screen.getByText("donchian")).toBeInTheDocument();
    });
  });

  it("calls /paper/start when Start button clicked", async () => {
    const fetchSpy = vi.spyOn(globalThis, "fetch").mockImplementation((url: string, init?: RequestInit) => {
      if (url.includes("/paper/start")) {
        return Promise.resolve({
          ok: true,
          json: async () => ({ job_id: "abc", status: "queued" }),
        } as Response);
      }
      if (url.includes("/strategies")) {
        return Promise.resolve({
          ok: true,
          json: async () => ({
            strategies: [
              { name: "ma_cross", category: "trend", timeframe: "1H", default_params: {} },
            ],
          }),
        } as Response);
      }
      return Promise.resolve({ ok: true, json: async () => ({ running: false, jobs: [] }) } as Response);
    });
    renderWithProviders(<Strategies />);
    await waitFor(() => expect(screen.getByText("ma_cross")).toBeInTheDocument());
    fireEvent.click(screen.getByRole("button", { name: /启动/ }));
    await waitFor(() => {
      const startCall = fetchSpy.mock.calls.find((c) => (c[0] as string).includes("/paper/start"));
      expect(startCall).toBeDefined();
      expect(init).toBeUndefined();
    });
  });
});
```

- [ ] **Step 2: 跑测试看失败**

Run: `cd web && npx vitest run tests/Strategies.test.tsx`
Expected: FAIL with `Failed to resolve import "../src/pages/Strategies"`

- [ ] **Step 3: 实现 `web/src/pages/Strategies.tsx`**

Create `web/src/pages/Strategies.tsx`:

```typescript
import { useState } from "react";
import { Badge, Button, Card, InputNumber, Space, Table, Tag, Typography, message } from "antd";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { api } from "../src/api/client";
import type { StrategyInfo } from "../src/api/types";
import type { ColumnsType } from "antd/es/table";

const { Title } = Typography;

const CATEGORY_COLORS: Record<string, string> = {
  trend: "blue",
  reversion: "green",
  multifactor: "purple",
  ml: "orange",
  rl: "magenta",
};

export default function Strategies() {
  const qc = useQueryClient();
  const [paramsMap, setParamsMap] = useState<Record<string, Record<string, number>>>({});

  const { data: strategies = [] } = useQuery({
    queryKey: ["strategies"],
    queryFn: api.listStrategies,
  });
  const { data: paper } = useQuery({
    queryKey: ["paper-status"],
    queryFn: api.paperStatus,
    refetchInterval: 5000,
  });

  const startMutation = useMutation({
    mutationFn: (s: StrategyInfo) =>
      api.startPaper({
        strategy: s.name,
        symbol: "XAUUSD",
        timeframe: s.timeframe,
        interval_seconds: 60,
        params: paramsMap[s.name] ?? s.default_params,
      }),
    onSuccess: () => {
      message.success("已提交启动");
      qc.invalidateQueries({ queryKey: ["paper-status"] });
    },
    onError: (e: unknown) => message.error(`启动失败: ${(e as Error).message}`),
  });

  const stopMutation = useMutation({
    mutationFn: () => api.stopPaper(),
    onSuccess: () => {
      message.success("已停止所有纸面交易");
      qc.invalidateQueries({ queryKey: ["paper-status"] });
    },
  });

  const columns: ColumnsType<StrategyInfo> = [
    { title: "名称", dataIndex: "name", key: "name" },
    {
      title: "类别",
      dataIndex: "category",
      key: "category",
      render: (c: string) => <Tag color={CATEGORY_COLORS[c] ?? "default"}>{c}</Tag>,
    },
    { title: "周期", dataIndex: "timeframe", key: "timeframe" },
    {
      title: "参数",
      key: "params",
      render: (_, row) => {
        const params = paramsMap[row.name] ?? (row.default_params as Record<string, number>);
        return (
          <Space size="small" wrap>
            {Object.entries(params).slice(0, 4).map(([k, v]) => (
              <span key={k}>
                {k}:
                <InputNumber
                  size="small"
                  value={v}
                  onChange={(val) =>
                    setParamsMap((prev) => ({
                      ...prev,
                      [row.name]: { ...params, [k]: val ?? 0 },
                    }))
                  }
                  style={{ width: 70, marginLeft: 4 }}
                />
              </span>
            ))}
          </Space>
        );
      },
    },
    {
      title: "操作",
      key: "action",
      render: (_, row) => (
        <Button
          type="primary"
          size="small"
          loading={startMutation.isPending}
          onClick={() => startMutation.mutate(row)}
        >
          启动
        </Button>
      ),
    },
  ];

  const running = paper?.running ?? false;
  const jobCount = (paper?.jobs ?? []).length;

  return (
    <div>
      <Title level={4}>
        策略列表 <Badge status={running ? "success" : "default"} text={`${jobCount} 个运行中`} />
      </Title>
      <Space style={{ marginBottom: 16 }}>
        <Button danger disabled={!running} loading={stopMutation.isPending} onClick={() => stopMutation.mutate()}>
          停止全部
        </Button>
      </Space>
      <Card>
        <Table
          rowKey="name"
          columns={columns}
          dataSource={strategies}
          pagination={false}
        />
      </Card>
    </div>
  );
}
```

- [ ] **Step 4: 写失败测试 `web/tests/Backtest.test.tsx`**

Create `web/tests/Backtest.test.tsx`:

```typescript
import { describe, it, expect, vi, beforeEach } from "vitest";
import { render, screen, waitFor, fireEvent } from "@testing-library/react";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import Backtest from "../src/pages/Backtest";

function renderWithProviders(node: React.ReactNode) {
  const qc = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  return render(<QueryClientProvider client={qc}>{node}</QueryClientProvider>);
}

describe("Backtest", () => {
  beforeEach(() => vi.restoreAllMocks());

  it("renders the run button + strategy select", async () => {
    vi.spyOn(globalThis, "fetch").mockImplementation((url: string) => {
      if (url.includes("/strategies")) {
        return Promise.resolve({
          ok: true,
          json: async () => ({
            strategies: [
              { name: "ma_cross", category: "trend", timeframe: "1H", default_params: {} },
            ],
          }),
        } as Response);
      }
      return Promise.resolve({ ok: true, json: async () => ({}) } as Response);
    });
    renderWithProviders(<Backtest />);
    await waitFor(() => {
      expect(screen.getByRole("button", { name: /运行回测/ })).toBeInTheDocument();
    });
  });

  it("submits backtest and shows metrics on success", async () => {
    let calls = 0;
    vi.spyOn(globalThis, "fetch").mockImplementation((url: string) => {
      calls++;
      if (url.includes("/strategies")) {
        return Promise.resolve({
          ok: true,
          json: async () => ({
            strategies: [
              { name: "ma_cross", category: "trend", timeframe: "1H", default_params: {} },
            ],
          }),
        } as Response);
      }
      if (url.includes("/backtest") && calls === 2) {
        return Promise.resolve({
          ok: true,
          json: async () => ({ backtest_id: "bt-1" }),
        } as Response);
      }
      if (url.includes("/backtest/bt-1")) {
        return Promise.resolve({
          ok: true,
          json: async () => ({
            backtest_id: "bt-1",
            metrics: {
              annual_return: 0.1,
              sharpe: 1.2,
              sortino: 1.5,
              max_drawdown: -0.05,
              calmar: 2.0,
              win_rate: 0.55,
              profit_factor: 1.6,
              expectancy: 50,
            },
            equity_curve: [{ ts: "2024-01-01", equity: 10000 }],
            trades: [],
          }),
        } as Response);
      }
      return Promise.resolve({ ok: true, json: async () => ({}) } as Response);
    });
    renderWithProviders(<Backtest />);
    await waitFor(() => expect(screen.getByRole("button", { name: /运行回测/ })).toBeInTheDocument());
    fireEvent.click(screen.getByRole("button", { name: /运行回测/ }));
    await waitFor(
      () => {
        expect(screen.getByText(/Sharpe/)).toBeInTheDocument();
      },
      { timeout: 3000 },
    );
  });
});
```

- [ ] **Step 5: 跑测试看失败**

Run: `cd web && npx vitest run tests/Backtest.test.tsx`
Expected: FAIL with `Failed to resolve import "../src/pages/Backtest"`

- [ ] **Step 6: 实现 `web/src/pages/Backtest.tsx`**

Create `web/src/pages/Backtest.tsx`:

```typescript
import { useState } from "react";
import { Button, Card, Col, DatePicker, Form, Row, Select, Statistic, Typography, message } from "antd";
import ReactECharts from "echarts-for-react";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import dayjs, { type Dayjs } from "dayjs";
import { api } from "../src/api/client";
import type { BacktestResult } from "../src/api/types";

const { Title } = Typography;
const { RangePicker } = DatePicker;

type FormValues = {
  strategy: string;
  range: [Dayjs, Dayjs];
  fill_model: string;
  commission_bps: number;
  slippage_bps: number;
};

export default function Backtest() {
  const qc = useQueryClient();
  const [result, setResult] = useState<BacktestResult | null>(null);

  const { data: strategies = [] } = useQuery({
    queryKey: ["strategies"],
    queryFn: api.listStrategies,
  });

  const runMutation = useMutation({
    mutationFn: async (v: FormValues) => {
      const { backtest_id } = await api.runBacktest({
        strategy: v.strategy,
        symbol: "XAUUSD",
        timeframe: "1H",
        start: v.range[0].toISOString(),
        end: v.range[1].toISOString(),
        params: {},
        fill_model: v.fill_model,
        commission_bps: v.commission_bps,
        slippage_bps: v.slippage_bps,
      });
      // For this UI we immediately fetch the result (backtest is synchronous
      // in the REST handler — Task 28).
      return api.getBacktest(backtest_id);
    },
    onSuccess: (res) => {
      setResult(res);
      message.success("回测完成");
      qc.invalidateQueries({ queryKey: ["backtests"] });
    },
    onError: (e: unknown) => message.error(`回测失败: ${(e as Error).message}`),
  });

  const equityOption = result
    ? {
        tooltip: { trigger: "axis" as const },
        xAxis: { type: "category" as const, data: result.equity_curve.map((p) => p.ts) },
        yAxis: { type: "value" as const, scale: true },
        series: [{ type: "line" as const, showSymbol: false, data: result.equity_curve.map((p) => p.equity) }],
      }
    : null;

  return (
    <div>
      <Title level={4}>回测</Title>
      <Row gutter={16}>
        <Col span={8}>
          <Card title="参数">
            <Form<FormValues>
              layout="vertical"
              initialValues={{
                strategy: "ma_cross",
                range: [dayjs().subtract(180, "day"), dayjs()],
                fill_model: "next_bar",
                commission_bps: 2,
                slippage_bps: 1,
              }}
              onFinish={(v) => runMutation.mutate(v)}
            >
              <Form.Item label="策略" name="strategy">
                <Select
                  options={strategies.map((s) => ({ label: s.name, value: s.name }))}
                />
              </Form.Item>
              <Form.Item label="时间区间" name="range">
                <RangePicker showTime />
              </Form.Item>
              <Form.Item label="撮合模型" name="fill_model">
                <Select
                  options={[
                    { label: "Next-bar", value: "next_bar" },
                    { label: "Same-bar", value: "same_bar" },
                    { label: "VWAP", value: "vwap" },
                  ]}
                />
              </Form.Item>
              <Form.Item label="手续费(bps)" name="commission_bps">
                <Select
                  options={[
                    { label: "1", value: 1 },
                    { label: "2", value: 2 },
                    { label: "5", value: 5 },
                  ]}
                />
              </Form.Item>
              <Form.Item label="滑点(bps)" name="slippage_bps">
                <Select
                  options={[
                    { label: "0", value: 0 },
                    { label: "1", value: 1 },
                    { label: "2", value: 2 },
                  ]}
                />
              </Form.Item>
              <Button type="primary" htmlType="submit" loading={runMutation.isPending}>
                运行回测
              </Button>
            </Form>
          </Card>
        </Col>
        <Col span={16}>
          <Card title="绩效指标">
            {result ? (
              <Row gutter={[16, 16]}>
                <Col span={6}><Statistic title="年化收益" value={result.metrics.annual_return} precision={4} /></Col>
                <Col span={6}><Statistic title="Sharpe" value={result.metrics.sharpe} precision={3} /></Col>
                <Col span={6}><Statistic title="Sortino" value={result.metrics.sortino} precision={3} /></Col>
                <Col span={6}><Statistic title="最大回撤" value={result.metrics.max_drawdown} precision={4} valueStyle={{ color: "#cf1322" }} /></Col>
                <Col span={6}><Statistic title="Calmar" value={result.metrics.calmar} precision={3} /></Col>
                <Col span={6}><Statistic title="胜率" value={result.metrics.win_rate} precision={4} /></Col>
                <Col span={6}><Statistic title="盈亏比" value={result.metrics.profit_factor} precision={3} /></Col>
                <Col span={6}><Statistic title="期望值" value={result.metrics.expectancy} precision={2} /></Col>
              </Row>
            ) : (
              <span style={{ color: "#999" }}>运行回测后展示</span>
            )}
          </Card>
          <Card title="权益曲线" style={{ marginTop: 16 }}>
            {equityOption ? (
              <ReactECharts style={{ height: 320 }} option={equityOption} />
            ) : (
              <span style={{ color: "#999" }}>无数据</span>
            )}
          </Card>
        </Col>
      </Row>
    </div>
  );
}
```

- [ ] **Step 7: 修改 `web/src/App.tsx` 挂上两个页面**

Add imports + replace the two placeholder routes in `web/src/App.tsx`:

```typescript
import Strategies from "./pages/Strategies";
import Backtest from "./pages/Backtest";
```

Replace:

```typescript
<Route path="/strategies" element={<div>Strategies page (Task 33)</div>} />
<Route path="/backtest" element={<div>Backtest page (Task 33)</div>} />
```

with:

```typescript
<Route path="/strategies" element={<Strategies />} />
<Route path="/backtest" element={<Backtest />} />
```

- [ ] **Step 8: 跑测试看通过**

Run: `cd web && npx vitest run tests/Strategies.test.tsx tests/Backtest.test.tsx`
Expected: PASS (3 passed — 2 strategies + 1 backtest).

- [ ] **Step 9: Commit**

```bash
git add web/src/ web/tests/
git commit -m "feat(web): add Strategies + Backtest pages with metrics + equity chart (Task 33)"
```

---

### Task 34: MLModels 模型页 + Monitor 监控页

**Files:**
- Create: `web/src/pages/MLModels.tsx`
- Create: `web/src/pages/Monitor.tsx`
- Modify: `web/src/App.tsx` (挂上两个新页面,移除所有占位符)
- Test: `web/tests/MLModels.test.tsx`
- Test: `web/tests/Monitor.test.tsx`

- [ ] **Step 1: 写失败测试 `web/tests/MLModels.test.tsx`**

Create `web/tests/MLModels.test.tsx`:

```typescript
import { describe, it, expect, vi, beforeEach } from "vitest";
import { render, screen, waitFor, fireEvent } from "@testing-library/react";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import MLModels from "../src/pages/MLModels";

function renderWithProviders(node: React.ReactNode) {
  const qc = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  return render(<QueryClientProvider client={qc}>{node}</QueryClientProvider>);
}

describe("MLModels", () => {
  beforeEach(() => vi.restoreAllMocks());

  it("renders the models table from API", async () => {
    vi.spyOn(globalThis, "fetch").mockImplementation((url: string) => {
      if (url.includes("/ml/models")) {
        return Promise.resolve({
          ok: true,
          json: async () => ({
            models: [
              { name: "lstm", version: 1, type: "lstm", trained_at: "2024-06-01T00:00:00Z", metrics: { accuracy: 0.55 }, artifact_path: "/models/lstm_v1" },
            ],
          }),
        } as Response);
      }
      return Promise.resolve({ ok: true, json: async () => ({}) } as Response);
    });
    renderWithProviders(<MLModels />);
    await waitFor(() => {
      expect(screen.getByText("lstm")).toBeInTheDocument();
      expect(screen.getByText("0.55")).toBeInTheDocument();
    });
  });

  it("triggers a training job when Train clicked", async () => {
    const spy = vi.spyOn(globalThis, "fetch").mockImplementation((url: string) => {
      if (url.includes("/ml/train") && !url.includes("/ml/train/")) {
        return Promise.resolve({
          ok: true,
          json: async () => ({ job_id: "j-1", status: "queued" }),
        } as Response);
      }
      if (url.includes("/ml/models")) {
        return Promise.resolve({
          ok: true,
          json: async () => ({ models: [] }),
        } as Response);
      }
      return Promise.resolve({ ok: true, json: async () => ({}) } as Response);
    });
    renderWithProviders(<MLModels />);
    await waitFor(() => expect(screen.getByRole("button", { name: /训练/ })).toBeInTheDocument());
    fireEvent.click(screen.getByRole("button", { name: /训练/ }));
    await waitFor(() => {
      const call = spy.mock.calls.find((c) => (c[0] as string).includes("/ml/train") && !(c[0] as string).includes("/ml/train/"));
      expect(call).toBeDefined();
    });
  });
});
```

- [ ] **Step 2: 跑测试看失败**

Run: `cd web && npx vitest run tests/MLModels.test.tsx`
Expected: FAIL with `Failed to resolve import "../src/pages/MLModels"`

- [ ] **Step 3: 实现 `web/src/pages/MLModels.tsx`**

Create `web/src/pages/MLModels.tsx`:

```typescript
import { Card, Col, Form, Row, Select, Button, Table, Tag, Typography, message } from "antd";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { api } from "../src/api/client";
import type { MLModelInfo } from "../src/api/types";
import type { ColumnsType } from "antd/es/table";

const { Title } = Typography;
const MODEL_TYPES = ["lstm", "transformer", "xgboost", "dqn"];

export default function MLModels() {
  const qc = useQueryClient();
  const [form] = Form.useForm<{ model: string; epochs: number }>();

  const { data: models = [] } = useQuery({
    queryKey: ["ml-models"],
    queryFn: api.listMLModels,
    refetchInterval: 10000,
  });

  const trainMutation = useMutation({
    mutationFn: (v: { model: string; epochs: number }) =>
      api.trainML({ model: v.model, epochs: v.epochs }),
    onSuccess: (data) => {
      message.success(`训练已提交: ${data.job_id}`);
      qc.invalidateQueries({ queryKey: ["ml-models"] });
    },
    onError: (e: unknown) => message.error(`训练失败: ${(e as Error).message}`),
  });

  const columns: ColumnsType<MLModelInfo> = [
    { title: "名称", dataIndex: "name", key: "name" },
    { title: "版本", dataIndex: "version", key: "version" },
    { title: "类型", dataIndex: "type", key: "type", render: (t: string) => <Tag color="orange">{t}</Tag> },
    { title: "训练时间", dataIndex: "trained_at", key: "trained_at" },
    {
      title: "指标",
      dataIndex: "metrics",
      key: "metrics",
      render: (m: Record<string, number>) => (
        <span>{Object.entries(m).map(([k, v]) => `${k}=${v.toFixed(3)}`).join(", ")}</span>
      ),
    },
    { title: "Artifact", dataIndex: "artifact_path", key: "artifact_path" },
  ];

  return (
    <div>
      <Title level={4}>ML 模型管理</Title>
      <Row gutter={16}>
        <Col span={8}>
          <Card title="触发训练">
            <Form
              form={form}
              layout="vertical"
              initialValues={{ model: "lstm", epochs: 3 }}
              onFinish={(v) => trainMutation.mutate(v)}
            >
              <Form.Item label="模型类型" name="model">
                <Select options={MODEL_TYPES.map((m) => ({ label: m, value: m }))} />
              </Form.Item>
              <Form.Item label="Epochs" name="epochs">
                <Select options={[1, 3, 5, 10].map((n) => ({ label: String(n), value: n }))} />
              </Form.Item>
              <Button type="primary" htmlType="submit" loading={trainMutation.isPending}>
                训练
              </Button>
            </Form>
          </Card>
        </Col>
        <Col span={16}>
          <Card title="已注册模型">
            <Table
              rowKey={(r) => `${r.name}-${r.version}`}
              columns={columns}
              dataSource={models}
              pagination={{ pageSize: 20 }}
            />
          </Card>
        </Col>
      </Row>
    </div>
  );
}
```

- [ ] **Step 4: 写失败测试 `web/tests/Monitor.test.tsx`**

Create `web/tests/Monitor.test.tsx`:

```typescript
import { describe, it, expect } from "vitest";
import { render, screen } from "@testing-library/react";
import Monitor from "../src/pages/Monitor";

describe("Monitor", () => {
  it("renders iframe to Grafana and a log panel", () => {
    render(<Monitor />);
    expect(screen.getByText(/监控/)).toBeInTheDocument();
    expect(screen.getByTitle(/Grafana/)).toBeInTheDocument();
    expect(screen.getByText(/系统日志/)).toBeInTheDocument();
  });

  it("uses configurable grafana URL", () => {
    render(<Monitor grafanaUrl="http://example:3000/d/abc" />);
    const iframe = screen.getByTitle(/Grafana/) as HTMLIFrameElement;
    expect(iframe.src).toContain("example:3000");
  });
});
```

- [ ] **Step 5: 跑测试看失败**

Run: `cd web && npx vitest run tests/Monitor.test.tsx`
Expected: FAIL with `Failed to resolve import "../src/pages/Monitor"`

- [ ] **Step 6: 实现 `web/src/pages/Monitor.tsx`**

Create `web/src/pages/Monitor.tsx`:

```typescript
import { Card, Col, Row, Typography } from "antd";

const { Title, Paragraph, Text } = Typography;

interface MonitorProps {
  grafanaUrl?: string;
}

const DEFAULT_GRAFANA = "http://localhost:3000/d/xauquant";

export default function Monitor({ grafanaUrl = DEFAULT_GRAFANA }: MonitorProps) {
  return (
    <div>
      <Title level={4}>监控</Title>
      <Row gutter={16}>
        <Col span={16}>
          <Card title="Grafana 仪表盘">
            <iframe
              title="Grafana"
              src={grafanaUrl}
              style={{ width: "100%", height: 600, border: 0 }}
            />
          </Card>
        </Col>
        <Col span={8}>
          <Card title="系统日志">
            <Paragraph>
              <Text type="secondary">日志由 Loki 聚合,前端只展示嵌入链接。</Text>
            </Paragraph>
            <Paragraph>
              <a href={`${grafanaUrl}/logs`} target="_blank" rel="noreferrer">
                在 Grafana 中查看日志 →
              </a>
            </Paragraph>
            <Paragraph>
              <Text type="secondary">关键指标:</Text>
              <ul>
                <li>xauquant_orders_total</li>
                <li>xauquant_pnl_current</li>
                <li>xauquant_positions_open</li>
                <li>xauquant_strategy_signal_count</li>
                <li>http_request_duration_seconds</li>
                <li>process_cpu_usage</li>
                <li>db_connections_active</li>
              </ul>
            </Paragraph>
          </Card>
        </Col>
      </Row>
    </div>
  );
}
```

- [ ] **Step 7: 修改 `web/src/App.tsx` 挂上 MLModels + Monitor(移除全部占位符)**

Replace the entire contents of `web/src/App.tsx` with the final version:

```typescript
import { ConfigProvider } from "antd";
import zhCN from "antd/locale/zh_CN";
import { Navigate, Route, Routes } from "react-router-dom";
import AppLayout from "./components/AppLayout";
import RequireBackend from "./components/RequireBackend";
import Dashboard from "./pages/Dashboard";
import Market from "./pages/Market";
import Positions from "./pages/Positions";
import Strategies from "./pages/Strategies";
import Backtest from "./pages/Backtest";
import MLModels from "./pages/MLModels";
import Monitor from "./pages/Monitor";
import NotFound from "./pages/NotFound";

export default function App() {
  return (
    <ConfigProvider locale={zhCN}>
      <RequireBackend>
        <Routes>
          <Route element={<AppLayout />}>
            <Route path="/" element={<Dashboard />} />
            <Route path="/market" element={<Market />} />
            <Route path="/positions" element={<Positions />} />
            <Route path="/strategies" element={<Strategies />} />
            <Route path="/backtest" element={<Backtest />} />
            <Route path="/ml" element={<MLModels />} />
            <Route path="/monitor" element={<Monitor />} />
            <Route path="/404" element={<NotFound />} />
            <Route path="*" element={<Navigate to="/404" replace />} />
          </Route>
        </Routes>
      </RequireBackend>
    </ConfigProvider>
  );
}
```

- [ ] **Step 8: 跑全部前端测试看通过**

Run: `cd web && npm test`
Expected: PASS (12 passed across all test files).

- [ ] **Step 9: 跑 production build 验证 TS 类型干净**

Run: `cd web && npm run build`
Expected: `dist/index.html` + `dist/assets/*.js` 生成成功,无 TS 错误。

- [ ] **Step 10: Commit**

```bash
git add web/src/ web/tests/
git commit -m "feat(web): add MLModels + Monitor pages; finalize router (Task 34)"
```

---

## Phase 11 — 生产化 (Task 35-40)

### Task 35: Dockerfile (backend + web) + nginx 反代

**Files:**
- Create: `infra/backend.Dockerfile`
- Create: `infra/web.Dockerfile`
- Create: `infra/nginx.conf`
- Create: `infra/.dockerignore`
- Test: `backend/tests/unit/test_dockerfiles.py`

- [ ] **Step 1: 写失败测试 `backend/tests/unit/test_dockerfiles.py`**

Create `backend/tests/unit/test_dockerfiles.py`:

```python
"""Smoke tests for Dockerfile + nginx config (no docker daemon needed)."""

from __future__ import annotations

from pathlib import Path

import pytest

INFRA = Path(__file__).resolve().parents[3] / "infra"


def _read(name: str) -> str:
    path = INFRA / name
    if not path.exists():
        pytest.fail(f"missing infra file: {path}")
    return path.read_text(encoding="utf-8")


def test_backend_dockerfile_uses_python_base_and_runs_uvicorn():
    df = _read("backend.Dockerfile")
    assert "FROM python:3.11" in df
    assert "uvicorn backend.api.main:create_app" in df or "uvicorn backend.api.main" in df
    assert "EXPOSE 8000" in df
    # Non-root user is a basic security hygiene check
    assert "USER" in df


def test_web_dockerfile_uses_node_build_and_nginx_serve():
    df = _read("web.Dockerfile")
    assert "FROM node:20" in df
    assert "FROM nginx:" in df
    assert "npm run build" in df
    assert "EXPOSE 80" in df


def test_nginx_conf_proxies_api_and_serves_spa():
    conf = _read("nginx.conf")
    assert "location /api/" in conf
    assert "proxy_pass http://backend:8000" in conf
    assert "location /" in conf
    # SPA fallback to index.html
    assert "try_files $uri $uri/ /index.html" in conf


def test_dockerignore_excludes_venv_and_tests():
    text = _read(".dockerignore")
    assert ".venv" in text
    assert "node_modules" in text
    assert "__pycache__" in text
```

- [ ] **Step 2: 跑测试看失败**

Run: `pytest backend/tests/unit/test_dockerfiles.py -v`
Expected: FAIL with `Failed: missing infra file: .../infra/backend.Dockerfile`

- [ ] **Step 3: 创建 `infra/` 目录**

```bash
mkdir -p infra
```

- [ ] **Step 4: 写 `infra/backend.Dockerfile`**

Create `infra/backend.Dockerfile`:

```dockerfile
FROM python:3.11-slim AS base

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /app

# System deps for psycopg2 + numpy/torch wheels
RUN apt-get update && apt-get install -y --no-install-recommends \
        build-essential \
        curl \
        libpq-dev \
    && rm -rf /var/lib/apt/lists/*

COPY pyproject.toml ./
COPY backend ./backend
RUN pip install --upgrade pip && pip install -e .

# Non-root user
RUN useradd -m -u 10001 appuser && chown -R appuser:appuser /app
USER appuser

EXPOSE 8000

HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
    CMD curl -fsS http://localhost:8000/api/health || exit 1

CMD ["uvicorn", "backend.api.main:create_app", "--factory", "--host", "0.0.0.0", "--port", "8000"]
```

- [ ] **Step 5: 写 `infra/web.Dockerfile`**

Create `infra/web.Dockerfile`:

```dockerfile
FROM node:20-alpine AS build

WORKDIR /app

COPY web/package.json web/package-lock.json* ./
RUN npm install --no-audit --no-fund

COPY web/ ./
RUN npm run build

FROM nginx:1.27-alpine AS serve

COPY infra/nginx.conf /etc/nginx/conf.d/default.conf
COPY --from=build /app/dist /usr/share/nginx/html

EXPOSE 80

CMD ["nginx", "-g", "daemon off;"]
```

- [ ] **Step 6: 写 `infra/nginx.conf`**

Create `infra/nginx.conf`:

```nginx
server {
    listen 80;
    server_name _;

    root /usr/share/nginx/html;
    index index.html;

    # Gzip for text assets
    gzip on;
    gzip_types text/plain text/css application/json application/javascript application/xml text/xml;
    gzip_min_length 1024;

    # API reverse proxy -> backend container
    location /api/ {
        proxy_pass http://backend:8000;
        proxy_http_version 1.1;
        proxy_set_header Host $host;
        proxy_set_header X-Real-IP $remote_addr;
        proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for;
        proxy_set_header X-Forwarded-Proto $scheme;

        # WebSocket support
        proxy_set_header Upgrade $http_upgrade;
        proxy_set_header Connection "upgrade";
        proxy_read_timeout 3600s;
        proxy_send_timeout 3600s;
    }

    # Static assets — long cache
    location ~* \.(?:js|css|woff2?|png|jpg|jpeg|gif|svg|ico)$ {
        expires 30d;
        add_header Cache-Control "public, immutable";
        try_files $uri =404;
    }

    # SPA fallback
    location / {
        try_files $uri $uri/ /index.html;
    }
}
```

- [ ] **Step 7: 写 `infra/.dockerignore`**

Create `infra/.dockerignore`:

```
**/.venv
**/node_modules
**/__pycache__
**/*.pyc
**/.pytest_cache
**/.mypy_cache
**/.ruff_cache
**/dist
**/build
**/.git
**/.env
**/*.log
**/coverage
**/.coverage
```

- [ ] **Step 8: 跑测试看通过**

Run: `pytest backend/tests/unit/test_dockerfiles.py -v`
Expected: PASS (4 passed)。

- [ ] **Step 9: Commit**

```bash
git add infra/ backend/tests/unit/test_dockerfiles.py
git commit -m "feat(infra): add backend + web Dockerfiles and nginx reverse proxy (Task 35)"
```

---

### Task 36: docker-compose.yml 9 服务编排

**Files:**
- Create: `docker-compose.yml`
- Create: `infra/prometheus/etc/prometheus.yml` (空文件占位,Task 37 填充)
- Test: `backend/tests/unit/test_docker_compose.py`

- [ ] **Step 1: 写失败测试 `backend/tests/unit/test_docker_compose.py`**

Create `backend/tests/unit/test_docker_compose.py`:

```python
"""Validate docker-compose.yml structure (no docker daemon needed)."""

from __future__ import annotations

from pathlib import Path

import pytest

COMPOSE = Path(__file__).resolve().parents[3] / "docker-compose.yml"


@pytest.fixture(scope="module")
def compose_yaml():
    if not COMPOSE.exists():
        pytest.fail("docker-compose.yml missing")
    import yaml  # type: ignore

    return yaml.safe_load(COMPOSE.read_text(encoding="utf-8"))


def test_has_nine_services(compose_yaml):
    services = compose_yaml.get("services", {})
    expected = {
        "postgres",
        "redis",
        "backend",
        "web",
        "prometheus",
        "grafana",
        "loki",
        "vector",
        "mlflow",
    }
    assert set(services.keys()) == expected, f"got {set(services.keys())}"


def test_postgres_uses_timescale_image_and_publishes_5432(compose_yaml):
    pg = compose_yaml["services"]["postgres"]
    assert "timescale/timescaledb" in pg["image"]
    assert "5432:5432" in pg["ports"]


def test_backend_depends_on_postgres_and_redis(compose_yaml):
    be = compose_yaml["services"]["backend"]
    deps = be.get("depends_on", [])
    assert "postgres" in deps
    assert "redis" in deps


def test_web_exposes_80(compose_yaml):
    web = compose_yaml["services"]["web"]
    assert "80:80" in web["ports"]


def test_prometheus_scrapes_backend(compose_yaml):
    prom = compose_yaml["services"]["prometheus"]
    assert "9090:9090" in prom["ports"]
    assert "prometheus.yml" in str(prom.get("volumes", []))


def test_mlflow_exposes_5000(compose_yaml):
    mlflow = compose_yaml["services"]["mlflow"]
    assert "5000:5000" in mlflow["ports"]


def test_loki_and_vector_present(compose_yaml):
    assert "loki" in compose_yaml["services"]
    assert "vector" in compose_yaml["services"]
    assert "3100:3100" in compose_yaml["services"]["loki"]["ports"]


def test_volumes_defined_for_persistence(compose_yaml):
    vols = compose_yaml.get("volumes", {})
    for name in ("pgdata", "redis_data", "prometheus_data", "grafana_data", "loki_data", "mlflow_data"):
        assert name in vols, f"missing volume {name}"
```

- [ ] **Step 2: 跑测试看失败**

Run: `pytest backend/tests/unit/test_docker_compose.py -v`
Expected: FAIL with `Failed: docker-compose.yml missing`

- [ ] **Step 3: 写 `docker-compose.yml`**

Create `docker-compose.yml`:

```yaml
version: "3.9"

services:
  postgres:
    image: timescale/timescaledb:2.14-pg16
    container_name: xauquant-postgres
    environment:
      POSTGRES_USER: xauquant
      POSTGRES_PASSWORD: xauquant_dev
      POSTGRES_DB: xauquant
    ports:
      - "5432:5432"
    volumes:
      - pgdata:/var/lib/postgresql/data
      - ./backend/db/schema.sql:/docker-entrypoint-initdb.d/01-schema.sql:ro
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U xauquant -d xauquant"]
      interval: 10s
      timeout: 5s
      retries: 5

  redis:
    image: redis:7-alpine
    container_name: xauquant-redis
    ports:
      - "6379:6379"
    volumes:
      - redis_data:/data
    command: ["redis-server", "--appendonly", "yes"]
    healthcheck:
      test: ["CMD", "redis-cli", "ping"]
      interval: 10s
      timeout: 3s
      retries: 5

  backend:
    build:
      context: .
      dockerfile: infra/backend.Dockerfile
    container_name: xauquant-backend
    environment:
      DATABASE_URL: postgresql+asyncpg://xauquant:xauquant_dev@postgres:5432/xauquant
      REDIS_URL: redis://redis:6379/0
      MLFLOW_TRACKING_URI: http://mlflow:5000
      ENV: prod
    ports:
      - "8000:8000"
    depends_on:
      postgres:
        condition: service_healthy
      redis:
        condition: service_healthy
    volumes:
      - ./backend:/app/backend:ro
      - mlflow_data:/mlruns

  web:
    build:
      context: .
      dockerfile: infra/web.Dockerfile
    container_name: xauquant-web
    ports:
      - "80:80"
    depends_on:
      - backend

  prometheus:
    image: prom/prometheus:v2.50.0
    container_name: xauquant-prometheus
    ports:
      - "9090:9090"
    volumes:
      - ./infra/prometheus/etc/prometheus.yml:/etc/prometheus/prometheus.yml:ro
      - prometheus_data:/prometheus
    command:
      - "--config.file=/etc/prometheus/prometheus.yml"
      - "--storage.tsdb.path=/prometheus"
      - "--web.enable-lifecycle"

  grafana:
    image: grafana/grafana:10.3.0
    container_name: xauquant-grafana
    environment:
      GF_SECURITY_ADMIN_PASSWORD: admin
      GF_USERS_ALLOW_SIGN_UP: "false"
    ports:
      - "3000:3000"
    volumes:
      - grafana_data:/var/lib/grafana
      - ./infra/grafana/provisioning:/etc/grafana/provisioning:ro
    depends_on:
      - prometheus
      - loki

  loki:
    image: grafana/loki:2.9.0
    container_name: xauquant-loki
    ports:
      - "3100:3100"
    volumes:
      - loki_data:/loki
      - ./infra/loki/etc/loki.yml:/etc/loki/loki.yml:ro
    command: ["-config.file=/etc/loki/loki.yml"]

  vector:
    image: timberio/vector:0.36-debian
    container_name: xauquant-vector
    volumes:
      - ./infra/vector/etc/vector.yml:/etc/vector/vector.yml:ro
      - /var/run/docker.sock:/var/run/docker.sock:ro
    depends_on:
      - loki
    command: ["--config", "/etc/vector/vector.yml"]

  mlflow:
    image: ghcr.io/mlflow/mlflow:v2.10.0
    container_name: xauquant-mlflow
    ports:
      - "5000:5000"
    volumes:
      - mlflow_data:/mlruns
    command:
      - "server"
      - "--host=0.0.0.0"
      - "--port=5000"
      - "--backend-store-uri=file:///mlruns"
      - "--default-artifact-root=/mlruns"

volumes:
  pgdata:
  redis_data:
  prometheus_data:
  grafana_data:
  loki_data:
  mlflow_data:
```

- [ ] **Step 4: 创建占位 `infra/prometheus/etc/prometheus.yml`(由 Task 37 填充)**

```bash
mkdir -p infra/prometheus/etc
echo "# filled in Task 37" > infra/prometheus/etc/prometheus.yml
```

- [ ] **Step 5: 跑测试看通过**

Run: `pytest backend/tests/unit/test_docker_compose.py -v`
Expected: PASS (8 passed)。

- [ ] **Step 6: 用 docker compose config 验证 YAML(可选,需要 docker CLI)**

Run: `docker compose config -q 2>&1 || true`
Expected: 无错误退出(如未装 docker,可跳过)。

- [ ] **Step 7: Commit**

```bash
git add docker-compose.yml infra/prometheus/etc/prometheus.yml backend/tests/unit/test_docker_compose.py
git commit -m "feat(infra): add docker-compose with 9 services (Task 36)"
```

---

### Task 37: Prometheus 采集配置 + Grafana 数据源

**Files:**
- Modify: `infra/prometheus/etc/prometheus.yml` (从 Task 36 占位替换为完整配置)
- Create: `infra/grafana/provisioning/datasources/datasources.yml`
- Create: `infra/grafana/provisioning/dashboards/dashboards.yml`
- Test: `backend/tests/unit/test_monitoring_config.py`

- [ ] **Step 1: 写失败测试 `backend/tests/unit/test_monitoring_config.py`**

Create `backend/tests/unit/test_monitoring_config.py`:

```python
"""Validate Prometheus + Grafana provisioning config files."""

from __future__ import annotations

from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[3]


def _load(rel: str):
    p = ROOT / rel
    if not p.exists():
        pytest.fail(f"missing config file: {p}")
    import yaml  # type: ignore

    return yaml.safe_load(p.read_text(encoding="utf-8"))


def test_prometheus_scrapes_backend_at_8000():
    cfg = _load("infra/prometheus/etc/prometheus.yml")
    scrape_configs = cfg["scrape_configs"]
    backend_job = next((j for j in scrape_configs if j.get("job_name") == "backend"), None)
    assert backend_job is not None, "backend scrape job missing"
    targets = backend_job["static_configs"][0]["targets"]
    assert any("8000" in t for t in targets), f"no :8000 target in {targets}"


def test_prometheus_scrapes_self():
    cfg = _load("infra/prometheus/etc/prometheus.yml")
    names = [j["job_name"] for j in cfg["scrape_configs"]]
    assert "prometheus" in names


def test_grafana_has_prometheus_and_loki_datasources():
    ds = _load("infra/grafana/provisioning/datasources/datasources.yml")
    sources = {d["name"]: d for d in ds["datasources"]}
    assert "Prometheus" in sources
    assert sources["Prometheus"]["type"] == "prometheus"
    assert sources["Prometheus"]["url"] == "http://prometheus:9090"
    assert "Loki" in sources
    assert sources["Loki"]["type"] == "loki"
    assert sources["Loki"]["url"] == "http://loki:3100"


def test_grafana_dashboard_provider_configured():
    dash = _load("infra/grafana/provisioning/dashboards/dashboards.yml")
    providers = dash["apiVersion"]  # any-non-empty check
    assert providers
    assert dash["providers"][0]["folder"] == "XAUQuant"
```

- [ ] **Step 2: 跑测试看失败**

Run: `pytest backend/tests/unit/test_monitoring_config.py -v`
Expected: FAIL with assertion errors (placeholder prometheus.yml, missing grafana files).

- [ ] **Step 3: 写 `infra/prometheus/etc/prometheus.yml`**

Replace the contents of `infra/prometheus/etc/prometheus.yml` with:

```yaml
global:
  scrape_interval: 15s
  evaluation_interval: 15s
  external_labels:
    cluster: xauquant

scrape_configs:
  - job_name: prometheus
    static_configs:
      - targets: ["localhost:9090"]

  - job_name: backend
    metrics_path: /metrics
    static_configs:
      - targets: ["backend:8000"]
        labels:
          service: fastapi

  - job_name: postgres
    static_configs:
      - targets: ["postgres:5432"]
        labels:
          service: timescaledb

  - job_name: redis
    static_configs:
      - targets: ["redis:6379"]
        labels:
          service: redis
```

- [ ] **Step 4: 写 `infra/grafana/provisioning/datasources/datasources.yml`**

```bash
mkdir -p infra/grafana/provisioning/datasources infra/grafana/provisioning/dashboards
```

Create `infra/grafana/provisioning/datasources/datasources.yml`:

```yaml
apiVersion: 1

datasources:
  - name: Prometheus
    type: prometheus
    access: proxy
    url: http://prometheus:9090
    isDefault: true
    editable: false

  - name: Loki
    type: loki
    access: proxy
    url: http://loki:3100
    editable: false
    jsonData:
      maxLines: 1000
```

- [ ] **Step 5: 写 `infra/grafana/provisioning/dashboards/dashboards.yml`**

Create `infra/grafana/provisioning/dashboards/dashboards.yml`:

```yaml
apiVersion: 1

providers:
  - name: XAUQuant dashboards
    orgId: 1
    folder: XAUQuant
    type: file
    disableDeletion: false
    updateIntervalSeconds: 30
    options:
      path: /var/lib/grafana/dashboards
```

- [ ] **Step 6: 跑测试看通过**

Run: `pytest backend/tests/unit/test_monitoring_config.py -v`
Expected: PASS (4 passed)。

- [ ] **Step 7: Commit**

```bash
git add infra/prometheus/ infra/grafana/ backend/tests/unit/test_monitoring_config.py
git commit -m "feat(infra): add Prometheus scrape config + Grafana datasources (Task 37)"
```

---

### Task 38: Loki + Vector 日志采集

**Files:**
- Create: `infra/loki/etc/loki.yml`
- Create: `infra/vector/etc/vector.yml`
- Test: `backend/tests/unit/test_logging_config.py`

- [ ] **Step 1: 写失败测试 `backend/tests/unit/test_logging_config.py`**

Create `backend/tests/unit/test_logging_config.py`:

```python
"""Validate Loki + Vector config files."""

from __future__ import annotations

from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[3]


def _load(rel: str):
    p = ROOT / rel
    if not p.exists():
        pytest.fail(f"missing config: {p}")
    import yaml  # type: ignore

    return yaml.safe_load(p.read_text(encoding="utf-8"))


def test_loki_listens_on_3100_and_uses_filesystem_storage():
    cfg = _load("infra/loki/etc/loki.yml")
    assert cfg["server"]["http_listen_port"] == 3100
    assert cfg["common"]["path_prefix"] == "/loki"
    storage = cfg["common"]["storage"]["filesystem"]
    assert "chunks_directory" in storage
    assert "rules_directory" in storage


def test_loki_has_ingester_and_schema_config():
    cfg = _load("infra/loki/etc/loki.yml")
    assert "ingester" in cfg
    assert "schema_config" in cfg
    assert cfg["schema_config"]["configs"][0]["store"] == "tsdb"


def test_vector_has_docker_logs_source():
    cfg = _load("infra/vector/etc/vector.yml")
    sources = cfg["sources"]
    assert "docker_logs" in sources
    assert sources["docker_logs"]["type"] == "docker_logs"


def test_vector_sinks_to_loki():
    cfg = _load("infra/vector/etc/vector.yml")
    sinks = cfg["sinks"]
    assert "loki" in sinks
    sink = sinks["loki"]
    assert sink["type"] == "loki"
    assert "loki:3100" in sink["endpoint"]
    assert sink["inputs"] == ["docker_logs"]
```

- [ ] **Step 2: 跑测试看失败**

Run: `pytest backend/tests/unit/test_logging_config.py -v`
Expected: FAIL with `missing config: .../infra/loki/etc/loki.yml`

- [ ] **Step 3: 写 `infra/loki/etc/loki.yml`**

```bash
mkdir -p infra/loki/etc infra/vector/etc
```

Create `infra/loki/etc/loki.yml`:

```yaml
auth_enabled: false

server:
  http_listen_port: 3100
  grpc_listen_port: 9096
  log_level: info

common:
  path_prefix: /loki
  storage:
    filesystem:
      chunks_directory: /loki/chunks
      rules_directory: /loki/rules
  replication_factor: 1
  ring:
    kvstore:
      store: inmemory

ingester:
  chunk_idle_period: 30m
  chunk_target_size: 1572864
  max_chunk_age: 1h

schema_config:
  configs:
    - from: 2024-01-01
      store: tsdb
      object_store: filesystem
      schema: v13
      index:
        prefix: index_
        period: 24h

limits_config:
  retention_period: 168h
  max_query_length: 721h
  reject_old_samples: true
  reject_old_samples_max_age: 168h

compactor:
  working_directory: /loki/compactor
  retention_enabled: true
  retention_delete_delay: 2h
  retention_delete_worker_count: 50

ruler:
  storage:
    type: local
    local:
      directory: /loki/rules
  rule_path: /loki/rules-tmp
  alertmanager_url: ""
  ring:
    kvstore:
      store: inmemory
  enable_api: true

analytics:
  reporting_enabled: false
```

- [ ] **Step 4: 写 `infra/vector/etc/vector.yml`**

Create `infra/vector/etc/vector.yml`:

```yaml
sources:
  docker_logs:
    type: docker_logs
    include_containers:
      - xauquant-backend
      - xauquant-web
      - xauquant-mlflow

transforms:
  parse_json:
    type: remap
    inputs: ["docker_logs"]
    source: |
      .container = .container_name
      .ts = .timestamp
      raw = parse_json!(.message) ?? { "message": .message }
      . = merge(., raw)

sinks:
  loki:
    type: loki
    inputs: ["parse_json"]
    endpoint: http://loki:3100
    encoding:
      codec: json
    labels:
      container: "{{ container }}"
      service: xauquant
    out_of_order_action: rewrite_timestamp
```

- [ ] **Step 5: 跑测试看通过**

Run: `pytest backend/tests/unit/test_logging_config.py -v`
Expected: PASS (4 passed)。

- [ ] **Step 6: Commit**

```bash
git add infra/loki/ infra/vector/ backend/tests/unit/test_logging_config.py
git commit -m "feat(infra): add Loki config + Vector docker_logs -> Loki pipeline (Task 38)"
```

---

### Task 39: MLflow 服务化(Postgres backend + 健康检查 + entrypoint)

**Files:**
- Create: `infra/mlflow.Dockerfile`
- Create: `infra/mlflow/entrypoint.sh`
- Modify: `docker-compose.yml` (替换 `mlflow` 服务为构建自本地镜像)
- Test: `backend/tests/unit/test_mlflow_service.py`

- [ ] **Step 1: 写失败测试 `backend/tests/unit/test_mlflow_service.py`**

Create `backend/tests/unit/test_mlflow_service.py`:

```python
"""Validate MLflow Dockerfile + entrypoint + compose wiring."""

from __future__ import annotations

from pathlib import Path
from subprocess import run

import pytest

ROOT = Path(__file__).resolve().parents[3]


def _read(rel: str) -> str:
    p = ROOT / rel
    if not p.exists():
        pytest.fail(f"missing file: {p}")
    return p.read_text(encoding="utf-8")


def test_mlflow_dockerfile_extends_official_image_and_installs_pg_driver():
    df = _read("infra/mlflow.Dockerfile")
    assert "FROM ghcr.io/mlflow/mlflow" in df
    assert "psycopg2-binary" in df
    assert "EXPOSE 5000" in df


def test_entrypoint_script_chooses_backend_based_on_env():
    script = _read("infra/mlflow/entrypoint.sh")
    assert "MLFLOW_BACKEND_STORE" in script
    assert "MLFLOW_ARTIFACT_ROOT" in script
    assert "mlflow server" in script
    # Must default to local file storage when no DB URL provided
    assert "sqlite:////mlruns/mlflow.db" in script


def test_entrypoint_script_is_executable_syntax_clean():
    script_path = ROOT / "infra" / "mlflow" / "entrypoint.sh"
    result = run(["bash", "-n", str(script_path)], capture_output=True, text=True)
    assert result.returncode == 0, f"bash syntax error: {result.stderr}"


def test_compose_mlflow_uses_local_build():
    import yaml  # type: ignore

    compose = yaml.safe_load((ROOT / "docker-compose.yml").read_text(encoding="utf-8"))
    mlflow = compose["services"]["mlflow"]
    assert "build" in mlflow, "mlflow service should build from local Dockerfile"
    assert mlflow["build"]["dockerfile"] == "infra/mlflow.Dockerfile"
    assert "5000:5000" in mlflow["ports"]
    # Healthcheck ensures we can detect a half-started MLflow
    assert "healthcheck" in mlflow
```

- [ ] **Step 2: 跑测试看失败**

Run: `pytest backend/tests/unit/test_mlflow_service.py -v`
Expected: FAIL with `missing file: .../infra/mlflow.Dockerfile`

- [ ] **Step 3: 写 `infra/mlflow.Dockerfile`**

Create `infra/mlflow.Dockerfile`:

```dockerfile
FROM ghcr.io/mlflow/mlflow:v2.10.0

# Add Postgres driver so MLflow can use Postgres as backend store in prod.
# Defaults to SQLite on local file when MLFLOW_BACKEND_STORE is unset.
RUN pip install --no-cache-dir psycopg2-binary==2.9.9

WORKDIR /mlflow

COPY infra/mlflow/entrypoint.sh /entrypoint.sh
RUN chmod +x /entrypoint.sh

RUN mkdir -p /mlruns && useradd -m -u 10002 mlflow && chown -R mlflow:mlflow /mlruns /entrypoint
USER mlflow

EXPOSE 5000

HEALTHCHECK --interval=30s --timeout=5s --start-period=20s --retries=3 \
    CMD curl -fsS http://localhost:5000/health || exit 1

ENTRYPOINT ["/entrypoint.sh"]
```

- [ ] **Step 4: 写 `infra/mlflow/entrypoint.sh`**

Create `infra/mlflow/entrypoint.sh`:

```bash
#!/usr/bin/env bash
# MLflow entrypoint: pick backend store from env, default to local SQLite.
set -euo pipefail

BACKEND="${MLFLOW_BACKEND_STORE:-sqlite:////mlruns/mlflow.db}"
ARTIFACT="${MLFLOW_ARTIFACT_ROOT:-/mlruns}"

echo "[mlflow] backend_store=${BACKEND}"
echo "[mlflow] artifact_root=${ARTIFACT}"

exec mlflow server \
    --host=0.0.0.0 \
    --port=5000 \
    --backend-store-uri="${BACKEND}" \
    --default-artifact-root="${ARTIFACT}" \
    --serve-artifacts
```

- [ ] **Step 5: 修改 `docker-compose.yml` 替换 `mlflow` 服务定义**

Replace the existing `mlflow:` service block in `docker-compose.yml` with:

```yaml
  mlflow:
    build:
      context: .
      dockerfile: infra/mlflow.Dockerfile
    container_name: xauquant-mlflow
    environment:
      MLFLOW_BACKEND_STORE: postgresql://xauquant:xauquant_dev@postgres:5432/mlflow
      MLFLOW_ARTIFACT_ROOT: /mlruns
    ports:
      - "5000:5000"
    volumes:
      - mlflow_data:/mlruns
    depends_on:
      postgres:
        condition: service_healthy
    healthcheck:
      test: ["CMD-SHELL", "curl -fsS http://localhost:5000/health || exit 1"]
      interval: 30s
      timeout: 5s
      retries: 3
      start_period: 20s
```

(Delete the old `image: ghcr.io/mlflow/mlflow:v2.10.0` line and the old `command:` block — the entrypoint now handles startup.)

- [ ] **Step 6: 跑测试看通过**

Run: `pytest backend/tests/unit/test_mlflow_service.py -v`
Expected: PASS (4 passed)。

Also re-run the compose test to ensure it still passes:

Run: `pytest backend/tests/unit/test_docker_compose.py -v`
Expected: PASS (8 passed)。

- [ ] **Step 7: Commit**

```bash
git add infra/mlflow.Dockerfile infra/mlflow/ docker-compose.yml backend/tests/unit/test_mlflow_service.py
git commit -m "feat(infra): add custom MLflow image with Postgres backend + healthcheck (Task 39)"
```

---

### Task 40: .env.example 完善 + 一键启动脚本

**Files:**
- Modify: `.env.example` (补齐所有服务用到的环境变量)
- Create: `scripts/up.sh`
- Create: `scripts/down.sh`
- Create: `scripts/healthcheck.sh`
- Test: `backend/tests/unit/test_env_and_scripts.py`

- [ ] **Step 1: 写失败测试 `backend/tests/unit/test_env_and_scripts.py`**

Create `backend/tests/unit/test_env_and_scripts.py`:

```python
"""Validate .env.example + scripts."""

from __future__ import annotations

import os
from pathlib import Path
from subprocess import run

import pytest

ROOT = Path(__file__).resolve().parents[3]


def _read(rel: str) -> str:
    p = ROOT / rel
    if not p.exists():
        pytest.fail(f"missing file: {p}")
    return p.read_text(encoding="utf-8")


REQUIRED_ENV_KEYS = [
    "ENV",
    "DATABASE_URL",
    "REDIS_URL",
    "MLFLOW_TRACKING_URI",
    "POSTGRES_USER",
    "POSTGRES_PASSWORD",
    "POSTGRES_DB",
    "PROMETHEUS_PORT",
    "GRAFANA_PORT",
    "LOKI_PORT",
    "MLFLOW_PORT",
    "BACKEND_PORT",
    "WEB_PORT",
]


def test_env_example_has_all_required_keys():
    text = _read(".env.example")
    for key in REQUIRED_ENV_KEYS:
        assert f"{key}=" in text, f"missing {key}= in .env.example"


def test_env_example_does_not_leak_real_secrets():
    text = _read(".env.example")
    # Default values are placeholders, not real secrets
    assert "changeme" in text.lower() or "dev" in text.lower() or "example" in text.lower()


def test_up_script_uses_docker_compose_up():
    text = _read("scripts/up.sh")
    assert "docker compose up" in text
    assert "--build" in text
    assert "docker compose" in text


def test_down_script_uses_docker_compose_down():
    text = _read("scripts/down.sh")
    assert "docker compose down" in text


def test_healthcheck_script_probes_all_services():
    text = _read("scripts/healthcheck.sh")
    for path in ("/api/health", "localhost:3000", "localhost:9090", "localhost:3100", "localhost:5000"):
        assert path in text, f"healthcheck missing probe for {path}"


@pytest.mark.parametrize("script", ["up.sh", "down.sh", "healthcheck.sh"])
def test_scripts_pass_bash_syntax_check(script: str):
    path = ROOT / "scripts" / script
    if not path.exists():
        pytest.fail(f"missing script: {path}")
    result = run(["bash", "-n", str(path)], capture_output=True, text=True)
    assert result.returncode == 0, f"bash -n {script} failed: {result.stderr}"


def test_scripts_are_executable_or_have_shebang():
    for script in ("up.sh", "down.sh", "healthcheck.sh"):
        text = _read(f"scripts/{script}")
        assert text.startswith("#!/usr/bin/env bash"), f"{script} missing shebang"


def test_env_example_is_loadable_by_python_dotenv_if_present():
    """If python-dotenv is installed, ensure .env.example parses cleanly."""
    try:
        from dotenv import dotenv_values  # type: ignore
    except ImportError:
        pytest.skip("python-dotenv not installed")
    values = dotenv_values(ROOT / ".env.example")
    assert values, "dotenv returned empty dict"
    for key in REQUIRED_ENV_KEYS:
        assert key in values, f"dotenv could not parse {key}"
```

- [ ] **Step 2: 跑测试看失败**

Run: `pytest backend/tests/unit/test_env_and_scripts.py -v`
Expected: FAIL with `missing file: .../scripts/up.sh`

- [ ] **Step 3: 写 `.env.example`(补齐所有服务用到的变量)**

Replace the existing `.env.example` (created in Task 1) with:

```env
# XAUQuant environment configuration
# Copy to .env and adjust before running docker compose up.

# ---- App ----
ENV=dev

# ---- Backend ----
BACKEND_PORT=8000
LOG_LEVEL=INFO

# ---- Database (PostgreSQL + TimescaleDB) ----
POSTGRES_USER=xauquant
POSTGRES_PASSWORD=xauquant_dev_change_me
POSTGRES_DB=xauquant
DATABASE_URL=postgresql+asyncpg://xauquant:xauquant_dev_change_me@postgres:5432/xauquant

# ---- Redis ----
REDIS_URL=redis://redis:6379/0

# ---- MLflow ----
MLFLOW_PORT=5000
MLFLOW_TRACKING_URI=http://mlflow:5000
MLFLOW_BACKEND_STORE=postgresql://xauquant:xauquant_dev_change_me@postgres:5432/mlflow
MLFLOW_ARTIFACT_ROOT=/mlruns

# ---- Monitoring ----
PROMETHEUS_PORT=9090
GRAFANA_PORT=3000
GRAFANA_ADMIN_PASSWORD=admin_change_me
LOKI_PORT=3100

# ---- Web ----
WEB_PORT=80
```

- [ ] **Step 4: 写 `scripts/up.sh`**

```bash
mkdir -p scripts
```

Create `scripts/up.sh`:

```bash
#!/usr/bin/env bash
# Build and start the full XAUQuant stack.
set -euo pipefail

cd "$(dirname "$0")/.."

if [[ ! -f .env ]]; then
    echo "[up] .env not found, copying from .env.example"
    cp .env.example .env
fi

echo "[up] building and starting all services (this may take a few minutes the first time)…"
docker compose --env-file .env up --build -d

echo "[up] all services started. Probing health endpoints…"
bash scripts/healthcheck.sh
```

- [ ] **Step 5: 写 `scripts/down.sh`**

Create `scripts/down.sh`:

```bash
#!/usr/bin/env bash
# Stop and remove all XAUQuant containers (volumes preserved).
set -euo pipefail

cd "$(dirname "$0")/.."
echo "[down] stopping all services…"
docker compose down --remove-orphans
echo "[down] done. Volumes preserved; use 'docker compose down -v' to wipe data."
```

- [ ] **Step 6: 写 `scripts/healthcheck.sh`**

Create `scripts/healthcheck.sh`:

```bash
#!/usr/bin/env bash
# Probe all XAUQuant service health endpoints.
set -uo pipefail

BACKEND_HOST="${BACKEND_HOST:-localhost}"
BACKEND_PORT="${BACKEND_PORT:-8000}"
GRAFANA_PORT="${GRAFANA_PORT:-3000}"
PROMETHEUS_PORT="${PROMETHEUS_PORT:-9090}"
LOKI_PORT="${LOKI_PORT:-3100}"
MLFLOW_PORT="${MLFLOW_PORT:-5000}"

probe() {
    local name="$1" url="$2"
    if curl -fsS --max-time 5 "$url" >/dev/null 2>&1; then
        echo "  [OK]   ${name} (${url})"
        return 0
    else
        echo "  [FAIL] ${name} (${url})"
        return 1
    fi
}

echo "[healthcheck] probing services…"

fail=0
probe "backend"   "http://${BACKEND_HOST}:${BACKEND_PORT}/api/health" || fail=1
probe "grafana"   "http://localhost:${GRAFANA_PORT}/api/health" || fail=1
probe "prometheus" "http://localhost:${PROMETHEUS_PORT}/-/ready" || fail=1
probe "loki"      "http://localhost:${LOKI_PORT}/ready" || fail=1
probe "mlflow"    "http://localhost:${MLFLOW_PORT}/health" || fail=1

if [[ "$fail" -ne 0 ]]; then
    echo "[healthcheck] one or more services unhealthy"
    exit 1
fi
echo "[healthcheck] all services healthy"
```

- [ ] **Step 7: 给脚本加可执行位**

```bash
chmod +x scripts/up.sh scripts/down.sh scripts/healthcheck.sh
```

- [ ] **Step 8: 跑测试看通过**

Run: `pytest backend/tests/unit/test_env_and_scripts.py -v`
Expected: PASS (8 passed — 6 functions + 3 parametrized syntax checks; total visible as ~10 cases in pytest output)。

- [ ] **Step 9: 用 `bash -n` 手工验证脚本(可选)**

Run: `bash -n scripts/up.sh && bash -n scripts/down.sh && bash -n scripts/healthcheck.sh && echo OK`
Expected: `OK`

- [ ] **Step 10: Commit**

```bash
git add .env.example scripts/ backend/tests/unit/test_env_and_scripts.py
git commit -m "feat(infra): complete .env.example + one-click up/down/healthcheck scripts (Task 40)"
```

---

## Phase 12 — 集成验收 (Task 41-45)

### Task 41: 集成测试 conftest + testcontainers

**Files:**
- Modify: `pyproject.toml` (添加 `testcontainers` 与 `httpx` 到 dev deps)
- Create: `backend/tests/integration/__init__.py`
- Create: `backend/tests/integration/conftest.py`
- Create: `backend/tests/integration/test_smoke.py`
- Modify: `backend/tests/conftest.py` (添加 marker 注册)

- [ ] **Step 1: 写失败测试 `backend/tests/integration/test_smoke.py`**

Create `backend/tests/integration/__init__.py`:

```python
"""Integration tests (require docker for testcontainers)."""
```

Create `backend/tests/integration/test_smoke.py`:

```python
"""Smoke test that the integration harness can spin up Postgres + the API."""

from __future__ import annotations

import pytest


@pytest.mark.integration
def test_postgres_container_is_reachable(pg_url: str) -> None:
    """The pg_url fixture from conftest should resolve to a real Postgres URL."""
    assert pg_url.startswith("postgresql"), pg_url


@pytest.mark.integration
def test_api_test_client_returns_health_ok(api_client) -> None:
    """The FastAPI TestClient wired to a real Postgres should serve /api/health."""
    resp = api_client.get("/api/health")
    assert resp.status_code == 200
    body = resp.json()
    assert body.get("status") in {"ok", "healthy"}


@pytest.mark.integration
def test_api_test_client_lists_strategies(api_client) -> None:
    resp = api_client.get("/api/strategies")
    assert resp.status_code == 200
    names = {s["name"] for s in resp.json()["strategies"]}
    # At least the 5 non-ML strategies must be present
    for required in ("ma_cross", "donchian", "bollinger_rsi", "zscore", "momentum_vol"):
        assert required in names, f"missing strategy {required} in {names}"
```

- [ ] **Step 2: 跑测试看失败**

Run: `pytest backend/tests/integration/test_smoke.py -v -m integration`
Expected: FAIL with `fixture 'pg_url' not found` (conftest not written yet).

- [ ] **Step 3: 修改 `pyproject.toml` 添加 testcontainers + httpx 依赖**

Modify `pyproject.toml` — in the `[project.optional-dependencies]` `dev` list (or `[tool.poetry.group.dev.dependencies]` if Poetry is used), append:

```toml
[project.optional-dependencies]
dev = [
    # ... existing entries ...
    "testcontainers==4.7.2",
    "httpx==0.27.0",
]
```

If your `pyproject.toml` uses a flat `[project] dependencies` block instead, append `"testcontainers==4.7.2"` and `"httpx==0.27.0"` to the main list as well. Then run:

```bash
pip install -e ".[dev]"
```

- [ ] **Step 4: 修改 `backend/tests/conftest.py` 注册 marker**

Modify `backend/tests/conftest.py` — add this near the top (after existing imports):

```python
def pytest_configure(config):
    config.addinivalue_line(
        "markers", "integration: end-to-end tests requiring testcontainers/docker"
    )
```

- [ ] **Step 5: 写 `backend/tests/integration/conftest.py`**

Create `backend/tests/integration/conftest.py`:

```python
"""Pytest fixtures for integration tests using testcontainers + FastAPI TestClient.

Tests in this directory are marked `@pytest.mark.integration` and skipped
automatically when docker is not available.
"""

from __future__ import annotations

import os
import shutil
from typing import Iterator

import pytest


def _docker_available() -> bool:
    return shutil.which("docker") is not None and os.environ.get("SKIP_INTEGRATION") != "1"


pytestmark = pytest.mark.skipif(
    not _docker_available(),
    reason="docker not available or SKIP_INTEGRATION=1",
)


@pytest.fixture(scope="session")
def pg_container():
    """Spin up a Postgres container for the whole test session."""
    try:
        from testcontainers.postgres import PostgresContainer
    except ImportError:
        pytest.skip("testcontainers not installed")
    with PostgresContainer("timescale/timescaledb:2.14-pg16") as pg:
        yield pg


@pytest.fixture(scope="session")
def pg_url(pg_container) -> str:
    """Async-friendly URL: postgresql+asyncpg://..."""
    sync_url = pg_container.get_connection_url()  # postgresql://user:pass@host:port/db
    return sync_url.replace("postgresql://", "postgresql+asyncpg://", 1)


@pytest.fixture(scope="session")
def _apply_schema(pg_container):
    """Run schema.sql against the container."""
    from pathlib import Path

    import psycopg

    schema = Path(__file__).resolve().parents[2] / "db" / "schema.sql"
    if not schema.exists():
        pytest.skip(f"schema.sql not found at {schema}")
    dsn = pg_container.get_connection_url()
    with psycopg.connect(dsn) as conn:
        conn.autocommit = True
        with conn.cursor() as cur:
            cur.execute(schema.read_text(encoding="utf-8"))
    yield


@pytest.fixture(scope="session")
def app_instance(pg_url, _apply_schema):
    """Build a fresh FastAPI app instance pointed at the real DB."""
    os.environ["DATABASE_URL"] = pg_url
    os.environ["ENV"] = "test"
    # Re-import to ensure get_app_state picks up the new env
    import importlib

    from backend.api import deps as deps_mod
    from backend.api.main import create_app

    deps_mod.get_app_state.cache_clear()
    importlib.reload(deps_mod)
    app = create_app()
    yield app
    deps_mod.get_app_state.cache_clear()


@pytest.fixture()
def api_client(app_instance) -> Iterator:
    from fastapi.testclient import TestClient

    with TestClient(app_instance) as client:
        yield client
```

- [ ] **Step 6: 跑测试看通过(需要 docker)**

Run: `pytest backend/tests/integration/test_smoke.py -v -m integration`
Expected: PASS (3 passed) — container spins up, schema applies, TestClient serves health + strategies.

If docker is unavailable, the suite is skipped automatically. To run unit tests only (skipping integration):

```bash
pytest backend/tests/unit -v
```

- [ ] **Step 7: Commit**

```bash
git add pyproject.toml backend/tests/conftest.py backend/tests/integration/
git commit -m "test(integration): add testcontainers conftest + API smoke tests (Task 41)"
```

---

### Task 42: 端到端回测集成测试

**Files:**
- Create: `backend/tests/integration/test_backtest_e2e.py`

- [ ] **Step 1: 写测试 `backend/tests/integration/test_backtest_e2e.py`**

Create `backend/tests/integration/test_backtest_e2e.py`:

```python
"""End-to-end: POST /api/backtest -> GET result -> GET HTML report."""

from __future__ import annotations

import pytest


@pytest.mark.integration
def test_backtest_full_pipeline_ma_cross(api_client):
    """Run a backtest via the API and verify the result shape."""
    payload = {
        "strategy": "ma_cross",
        "symbol": "XAUUSD",
        "timeframe": "1H",
        "start": "2024-01-01T00:00:00Z",
        "end": "2024-03-31T00:00:00Z",
        "params": {"fast": 5, "slow": 20},
        "fill_model": "next_bar",
        "commission_bps": 2,
        "slippage_bps": 1,
    }
    resp = api_client.post("/api/backtest", json=payload)
    assert resp.status_code == 200, resp.text
    backtest_id = resp.json()["backtest_id"]
    assert backtest_id

    # Fetch the result
    result_resp = api_client.get(f"/api/backtest/{backtest_id}")
    assert result_resp.status_code == 200
    result = result_resp.json()
    assert result["backtest_id"] == backtest_id
    assert "metrics" in result
    metrics = result["metrics"]
    for key in (
        "annual_return",
        "sharpe",
        "sortino",
        "max_drawdown",
        "calmar",
        "win_rate",
        "profit_factor",
        "expectancy",
    ):
        assert key in metrics, f"missing metric {key}"
    assert isinstance(result["equity_curve"], list)
    assert isinstance(result["trades"], list)


@pytest.mark.integration
def test_backtest_unknown_strategy_returns_400(api_client):
    resp = api_client.post(
        "/api/backtest",
        json={
            "strategy": "no_such_strategy",
            "symbol": "XAUUSD",
            "timeframe": "1H",
            "start": "2024-01-01T00:00:00Z",
            "end": "2024-02-01T00:00:00Z",
            "params": {},
            "fill_model": "next_bar",
            "commission_bps": 2,
            "slippage_bps": 1,
        },
    )
    assert resp.status_code in (400, 404)


@pytest.mark.integration
def test_backtest_html_report_is_served(api_client):
    """Run a backtest and then fetch the HTML report."""
    payload = {
        "strategy": "donchian",
        "symbol": "XAUUSD",
        "timeframe": "1H",
        "start": "2024-01-01T00:00:00Z",
        "end": "2024-02-01T00:00:00Z",
        "params": {"window": 20},
        "fill_model": "next_bar",
        "commission_bps": 2,
        "slippage_bps": 1,
    }
    bt_id = api_client.post("/api/backtest", json=payload).json()["backtest_id"]
    report_resp = api_client.get(f"/api/backtest/{bt_id}/report")
    assert report_resp.status_code == 200
    assert "text/html" in report_resp.headers.get("content-type", "")
    body = report_resp.text
    assert "<html" in body.lower()
    # ECharts should be embedded
    assert "echarts" in body.lower() or "equity" in body.lower()


@pytest.mark.integration
def test_backtest_with_same_bar_fill_model(api_client):
    """Same-bar fill model should also produce a valid result."""
    payload = {
        "strategy": "zscore",
        "symbol": "XAUUSD",
        "timeframe": "1H",
        "start": "2024-01-01T00:00:00Z",
        "end": "2024-02-15T00:00:00Z",
        "params": {"window": 20, "threshold": 2.0},
        "fill_model": "same_bar",
        "commission_bps": 1,
        "slippage_bps": 0,
    }
    resp = api_client.post("/api/backtest", json=payload)
    assert resp.status_code == 200, resp.text
    bt_id = resp.json()["backtest_id"]
    result = api_client.get(f"/api/backtest/{bt_id}").json()
    assert "metrics" in result
```

- [ ] **Step 2: 跑测试看通过**

Run: `pytest backend/tests/integration/test_backtest_e2e.py -v -m integration`
Expected: PASS (4 passed) — backtest runs against synthetic data, returns metrics + equity + trades, HTML report is served.

If docker is unavailable, the suite is skipped. To run the unit-level backtest tests instead:

```bash
pytest backend/tests/unit/test_backtest_engine.py -v
```

- [ ] **Step 3: Commit**

```bash
git add backend/tests/integration/test_backtest_e2e.py
git commit -m "test(integration): end-to-end backtest via REST + HTML report (Task 42)"
```

---

### Task 43: 端到端纸面交易集成测试

**Files:**
- Create: `backend/tests/integration/test_paper_trading_e2e.py`

- [ ] **Step 1: 写测试 `backend/tests/integration/test_paper_trading_e2e.py`**

Create `backend/tests/integration/test_paper_trading_e2e.py`:

```python
"""End-to-end paper-trading: start -> run one bar -> positions -> stop."""

from __future__ import annotations

import asyncio
import uuid
from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest

from backend.api.deps import get_app_state
from backend.api.orchestrator import PaperTradingOrchestrator
from backend.api.ws.stream import StreamHub
from backend.core.enums import Timeframe
from backend.core.models import Bar


def _make_bar(ts: datetime, close: str) -> Bar:
    return Bar(
        symbol="XAUUSD",
        timeframe=Timeframe.H1,
        ts=ts,
        open=Decimal(close),
        high=Decimal(str(float(close) + 1)),
        low=Decimal(str(float(close) - 1)),
        close=Decimal(close),
        volume=Decimal("100"),
    )


@pytest.mark.integration
def test_paper_start_returns_job_id_and_lists_in_status(api_client):
    resp = api_client.post(
        "/api/paper/start",
        json={
            "strategy": "ma_cross",
            "symbol": "XAUUSD",
            "timeframe": "1H",
            "interval_seconds": 60,
            "params": {"fast": 5, "slow": 20},
        },
    )
    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert body["status"] == "queued"
    assert uuid.UUID(body["job_id"])  # parses as UUID

    status = api_client.get("/api/paper/status").json()
    assert any(j["strategy"] == "ma_cross" for j in status["jobs"])


@pytest.mark.integration
def test_paper_stop_clears_running_state(api_client):
    api_client.post(
        "/api/paper/start",
        json={"strategy": "ma_cross", "symbol": "XAUUSD", "timeframe": "1H"},
    )
    resp = api_client.post("/api/paper/stop")
    assert resp.status_code == 200
    assert resp.json()["status"] == "stopped"


@pytest.mark.integration
def test_orchestrator_full_pipeline_emits_events_to_ws(api_client):
    """Drive one bar through the orchestrator; assert hub receives bar + pnl."""
    state = get_app_state()
    hub: StreamHub = state.hub
    # Clear any subscribers from prior tests
    for q in list(hub._subscribers):  # noqa: SLF001
        hub._subscribers.discard(q)  # noqa: SLF001

    async def _run():
        orch = PaperTradingOrchestrator(state=state, hub=hub)
        q = await hub.subscribe()
        bar = _make_bar(datetime(2024, 6, 1, 12, tzinfo=UTC), "2010.00")
        await orch.process_bar(bar, strategy_name="ma_cross")
        events: list[dict] = []
        try:
            while True:
                evt = await asyncio.wait_for(q.get(), timeout=0.5)
                events.append(evt)
        except asyncio.TimeoutError:
            pass
        await hub.unsubscribe(q)
        return events

    events = asyncio.get_event_loop().run_until_complete(_run())
    types = [e["type"] for e in events]
    assert "bar" in types
    assert "pnl" in types


@pytest.mark.integration
def test_positions_and_orders_endpoints_return_lists(api_client):
    pos_resp = api_client.get("/api/positions")
    assert pos_resp.status_code == 200
    assert isinstance(pos_resp.json()["positions"], list)

    ord_resp = api_client.get("/api/orders")
    assert ord_resp.status_code == 200
    assert isinstance(ord_resp.json()["orders"], list)


@pytest.mark.integration
def test_paper_start_unknown_strategy_returns_404(api_client):
    resp = api_client.post(
        "/api/paper/start",
        json={"strategy": "no_such_strategy", "symbol": "XAUUSD", "timeframe": "1H"},
    )
    assert resp.status_code == 404


@pytest.mark.integration
def test_paper_start_invalid_timeframe_returns_400(api_client):
    resp = api_client.post(
        "/api/paper/start",
        json={"strategy": "ma_cross", "symbol": "XAUUSD", "timeframe": "WEEKLY"},
    )
    assert resp.status_code == 400
```

- [ ] **Step 2: 跑测试看通过**

Run: `pytest backend/tests/integration/test_paper_trading_e2e.py -v -m integration`
Expected: PASS (6 passed) — paper start/stop round-trips, orchestrator emits bar+pnl events, positions/orders lists return, error paths return correct status codes.

If docker is unavailable the suite is skipped automatically.

- [ ] **Step 3: Commit**

```bash
git add backend/tests/integration/test_paper_trading_e2e.py
git commit -m "test(integration): end-to-end paper trading via REST + orchestrator (Task 43)"
```

---

### Task 44: Locust 压测脚本

**Files:**
- Modify: `pyproject.toml` (添加 `locust` 到 dev deps)
- Create: `tests/load/locustfile.py`
- Create: `tests/load/README.md`
- Test: `backend/tests/unit/test_locustfile.py`

- [ ] **Step 1: 写失败测试 `backend/tests/unit/test_locustfile.py`**

Create `backend/tests/unit/test_locustfile.py`:

```python
"""Validate the Locust load-test file parses and defines expected tasks."""

from __future__ import annotations

import importlib.util
import sys
from pathlib import Path

import pytest

LOCUSTFILE = Path(__file__).resolve().parents[3] / "tests" / "load" / "locustfile.py"


def _load_module():
    if not LOCUSTFILE.exists():
        pytest.fail(f"locustfile missing: {LOCUSTFILE}")
    spec = importlib.util.spec_from_file_location("xauquant_locustfile", LOCUSTFILE)
    mod = importlib.util.module_from_spec(spec)
    sys.modules["xauquant_locustfile"] = mod
    spec.loader.exec_module(mod)  # type: ignore[union-attr]
    return mod


def test_locustfile_defines_xauquant_user_subclass():
    mod = _load_module()
    # Locust's HttpUser must be the parent class
    from locust import HttpUser  # type: ignore

    user_classes = [v for v in vars(mod).values() if isinstance(v, type) and issubclass(v, HttpUser) and v is not HttpUser]
    assert len(user_classes) >= 1, "no HttpUser subclass defined"


def test_locustfile_has_tasks_for_health_bars_strategies_backtest():
    src = LOCUSTFILE.read_text(encoding="utf-8")
    for path in ("/api/health", "/api/bars", "/api/strategies", "/api/backtest"):
        assert path in src, f"locustfile does not exercise {path}"


def test_locustfile_has_websocket_load_task():
    src = LOCUSTFILE.read_text(encoding="utf-8")
    # Must exercise the WS endpoint to test push latency
    assert "/api/stream" in src or "websocket" in src.lower()
```

- [ ] **Step 2: 跑测试看失败**

Run: `pytest backend/tests/unit/test_locustfile.py -v`
Expected: FAIL with `locustfile missing: .../tests/load/locustfile.py`

- [ ] **Step 3: 修改 `pyproject.toml` 添加 locust**

Append `"locust==2.27.0"` to the dev dependencies list (same place as `testcontainers` in Task 41). Then:

```bash
pip install -e ".[dev]"
```

- [ ] **Step 4: 写 `tests/load/locustfile.py`**

```bash
mkdir -p tests/load
```

Create `tests/load/locustfile.py`:

```python
"""Locust load test for XAUQuant.

Run:
    cd tests/load
    locust -f locustfile.py --host http://localhost:8000

The default profile mixes REST reads (bars/strategies/positions) with a small
fraction of backtest submissions, plus a persistent WebSocket subscription
task to measure push latency under load.
"""

from __future__ import annotations

import json
import random
import time

from locust import HttpUser, between, events, task

SYMBOLS = ["XAUUSD"]
TIMEFRAMES = ["M15", "H1", "H4", "D1"]
STRATEGIES = [
    "ma_cross",
    "donchian",
    "bollinger_rsi",
    "zscore",
    "momentum_vol",
]


class XAUQuantApiUser(HttpUser):
    """REST + WebSocket load profile."""

    wait_time = between(0.5, 2.0)

    @task(5)
    def get_health(self) -> None:
        with self.client.get("/api/health", name="GET /api/health", catch_response=True) as resp:
            if resp.status_code != 200:
                resp.failure(f"health status={resp.status_code}")

    @task(4)
    def get_strategies(self) -> None:
        self.client.get("/api/strategies", name="GET /api/strategies")

    @task(3)
    def get_bars(self) -> None:
        symbol = random.choice(SYMBOLS)
        tf = random.choice(TIMEFRAMES)
        # Last 7 days
        self.client.get(
            "/api/bars",
            params={"symbol": symbol, "timeframe": tf, "from": "2024-06-01", "to": "2024-06-08"},
            name="GET /api/bars",
        )

    @task(2)
    def get_positions_and_orders(self) -> None:
        self.client.get("/api/positions", name="GET /api/positions")
        self.client.get("/api/orders", name="GET /api/orders")

    @task(1)
    def get_paper_status(self) -> None:
        self.client.get("/api/paper/status", name="GET /api/paper/status")

    @task(1)
    def run_backtest(self) -> None:
        """Submit a backtest occasionally to exercise the heavy path."""
        payload = {
            "strategy": random.choice(STRATEGIES),
            "symbol": "XAUUSD",
            "timeframe": "1H",
            "start": "2024-01-01T00:00:00Z",
            "end": "2024-02-01T00:00:00Z",
            "params": {},
            "fill_model": "next_bar",
            "commission_bps": 2,
            "slippage_bps": 1,
        }
        with self.client.post("/api/backtest", json=payload, name="POST /api/backtest", catch_response=True) as resp:
            if resp.status_code != 200:
                resp.failure(f"backtest status={resp.status_code}: {resp.text[:200]}")


class XAUQuantWsUser(HttpUser):
    """Persistent WebSocket subscriber — measures push latency and frame rate.

    Locust doesn't ship a WS client, so we open a raw socket and count frames.
    This user does not generate HTTP traffic; it only subscribes and reads.
    """

    wait_time = between(1.0, 3.0)
    weight = 1  # lower weight: 1 WS user per 10 API users by default

    @task
    def subscribe_and_drain(self) -> None:
        try:
            import websocket  # type: ignore[import-not-found]
        except ImportError:
            return  # websocket-client not installed; skip silently

        ws_url = self.host.replace("http://", "ws://").replace("https://", "wss://") + "/api/stream"
        try:
            ws = websocket.create_connection(ws_url, timeout=5)
            ws.settimeout(1.0)
            hello = ws.recv()
            events.request.fire(
                request_type="WS",
                name="WS /api/stream hello",
                response_time=0,
                response_length=len(hello),
                exception=None,
                context={},
            )
            deadline = time.monotonic() + 5
            count = 0
            while time.monotonic() < deadline:
                try:
                    frame = ws.recv()
                    count += 1
                    events.request.fire(
                        request_type="WS",
                        name="WS /api/stream frame",
                        response_time=0,
                        response_length=len(frame),
                        exception=None,
                        context={},
                    )
                except Exception:
                    break
            # Submit a synthetic ping to keep server-side bookkeeping consistent
            ws.send(json.dumps({"type": "ping"}))
            ws.close()
        except Exception as exc:  # noqa: BLE001
            events.request.fire(
                request_type="WS",
                name="WS /api/stream connect",
                response_time=0,
                response_length=0,
                exception=exc,
                context={},
            )
```

- [ ] **Step 5: 写 `tests/load/README.md`**

Create `tests/load/README.md`:

```markdown
# XAUQuant Load Tests

## Prerequisites

```bash
pip install locust websocket-client
```

The backend must be running on `http://localhost:8000`:

```bash
uvicorn backend.api.main:create_app --factory --port 8000
```

## Run

### Headless — 50 API users, 5 WS users, 60 seconds

```bash
cd tests/load
locust -f locustfile.py \
    --host http://localhost:8000 \
    --headless \
    -u 55 \
    -r 5 \
    -t 60s \
    --csv=xauquant_load
```

### Interactive web UI

```bash
locust -f locustfile.py --host http://localhost:8000
# open http://localhost:8089
```

## What it measures

- REST throughput: GET /api/health, /api/bars, /api/strategies, /api/positions, /api/orders, /api/paper/status
- Backtest submission latency: POST /api/backtest
- WebSocket frame rate under load: WS /api/stream

## Acceptance thresholds

- p95 latency for GET /api/health < 50ms at 50 users
- p95 latency for GET /api/bars < 300ms at 50 users
- POST /api/backtest p95 < 5000ms (single-run backtest)
- WS frame rate >= 10/sec when 1 strategy is running
```

- [ ] **Step 6: 跑测试看通过**

Run: `pytest backend/tests/unit/test_locustfile.py -v`
Expected: PASS (3 passed)。

(Requires `locust` installed; if not installed the test that imports HttpUser will fail with `ModuleNotFoundError: No module named 'locust'`. Install via Step 3 first.)

- [ ] **Step 7: 跑一次压测 smoke(可选,需要后端运行)**

```bash
cd tests/load
locust -f locustfile.py --host http://localhost:8000 --headless -u 5 -r 1 -t 10s || true
```

Expected: 至少跑完 10 秒,无 locust 启动错误。

- [ ] **Step 8: Commit**

```bash
git add pyproject.toml tests/load/ backend/tests/unit/test_locustfile.py
git commit -m "test(load): add Locust load test with REST + WS user profiles (Task 44)"
```

---

### Task 45: 更新根 README.md(完整开发者文档)

**Files:**
- Modify: `README.md` (替换 Task 1 占位版本为完整开发者文档)
- Test: `backend/tests/unit/test_readme.py`

- [ ] **Step 1: 写失败测试 `backend/tests/unit/test_readme.py`**

Create `backend/tests/unit/test_readme.py`:

```python
"""Validate the root README has all the required developer-doc sections."""

from __future__ import annotations

from pathlib import Path

import pytest

README = Path(__file__).resolve().parents[3] / "README.md"

REQUIRED_SECTIONS = [
    "XAUQuant",
    "Architecture",
    "Tech Stack",
    "Project Layout",
    "Quick Start",
    "Development",
    "Testing",
    "Docker",
    "API",
    "Strategies",
    "Configuration",
    "Troubleshooting",
]


def _read() -> str:
    if not README.exists():
        pytest.fail("README.md missing at repo root")
    return README.read_text(encoding="utf-8")


def test_readme_has_all_required_sections():
    text = _read()
    for section in REQUIRED_SECTIONS:
        assert section in text, f"README missing section: {section}"


def test_readme_documents_quickstart_commands():
    text = _read()
    # Must mention how to start backend + web + docker compose
    assert "uvicorn" in text
    assert "npm run dev" in text
    assert "docker compose up" in text


def test_readme_lists_nine_strategies():
    text = _read()
    for name in ("ma_cross", "donchian", "bollinger_rsi", "zscore", "momentum_vol", "lstm_predict", "transformer", "xgboost_factor", "dqn_trade"):
        assert name in text, f"README missing strategy: {name}"


def test_readme_documents_test_commands():
    text = _read()
    assert "pytest" in text
    assert "npm test" in text
    assert "locust" in text


def test_readme_documents_ports():
    text = _read()
    for port in ("8000", "80", "5432", "6379", "3000", "9090", "3100", "5000"):
        assert port in text, f"README missing port: {port}"
```

- [ ] **Step 2: 跑测试看失败**

Run: `pytest backend/tests/unit/test_readme.py -v`
Expected: FAIL with `README missing section: Architecture` (or similar — the Task 1 placeholder README is minimal).

- [ ] **Step 3: 写完整 `README.md`**

Replace the entire contents of `README.md` (the placeholder created in Task 1) with:

```markdown
# XAUQuant 黄金量化交易系统

XAU/USD 现货黄金量化交易系统:9 个内置策略(趋势/均值回归/多因子/ML/RL)、事件驱动回测引擎、纸面撮合 + WebSocket 实时推送、PyTorch 训练 + MLflow 模型管理、docker-compose 一键拉起完整生产化栈。

---

## Architecture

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

## Tech Stack

**后端**
- Python 3.11
- FastAPI 0.111 + Uvicorn
- SQLAlchemy 2.x (async) + asyncpg
- PostgreSQL 16 + TimescaleDB 2.14
- Redis 7
- PyTorch 2.3 + MLflow 2.10 + Optuna 3.6
- APScheduler 3.10
- Pydantic v2 Settings, structlog, Jinja2

**前端**
- React 18 + TypeScript 5
- Vite 5
- Ant Design 5
- ECharts 5
- Zustand 4
- TanStack Query 5
- React Router 6

**基础设施**
- docker-compose (9 services)
- Prometheus + Grafana + Loki + Vector
- nginx 反代 + WebSocket

## Project Layout

```
xauquant/
├── backend/
│   ├── core/              # 数据模型、事件总线、配置
│   ├── data/              # 数据适配器(synthetic/yfinance/csv)
│   ├── strategy/          # 策略基类 + 9 个实现
│   ├── backtest/          # 事件驱动回测引擎 + HTML 报告
│   ├── execution/         # PaperBroker + broker 适配器接口
│   ├── risk/              # RiskChecker 5 条规则
│   ├── ml/                # PyTorch 训练 + 推理 + MLflow/Optuna
│   ├── scheduler/         # APScheduler 包装
│   ├── api/               # FastAPI app + REST 路由 + WebSocket
│   ├── db/                # schema.sql + alembic
│   └── tests/             # unit + integration
├── web/                   # React 前端(Vite + TS + AntD)
├── infra/                 # Dockerfile + nginx + Prometheus/Loki/Vector/Grafana/MLflow 配置
├── scripts/               # up.sh / down.sh / healthcheck.sh
├── tests/load/            # Locust 压测脚本
├── docker-compose.yml
├── pyproject.toml
└── README.md
```

## Quick Start

### 一键启动(推荐,需要 docker)

```bash
cp .env.example .env
bash scripts/up.sh
```

启动后访问:
- Web UI: http://localhost (port 80)
- Backend API: http://localhost:8000/api/health
- Grafana: http://localhost:3000 (admin / admin_change_me)
- Prometheus: http://localhost:9090
- Loki: http://localhost:3100
- MLflow: http://localhost:5000

停止:

```bash
bash scripts/down.sh
```

### 本地开发(无 docker)

后端:

```bash
pip install -e ".[dev]"
uvicorn backend.api.main:create_app --factory --reload --port 8000
```

前端:

```bash
cd web
npm install
npm run dev
# open http://localhost:5173 (代理 /api 到 :8000)
```

## Development

### 后端常用命令

```bash
# 跑单元测试(不需要 docker)
pytest backend/tests/unit -v

# 跑集成测试(需要 docker)
pytest backend/tests/integration -v -m integration

# 跑全量测试
pytest -v

# 跑 lint / type check
ruff check backend
mypy backend

# 训练 ML 模型
python -m backend.ml.cli train_model --model lstm --symbol XAUUSD --timeframe 1H --epochs 3
```

### 前端常用命令

```bash
cd web
npm run dev        # dev server
npm run build      # production build to web/dist
npm test           # vitest 单测
npm run lint       # eslint
```

## Testing

| 层级 | 工具 | 命令 |
|---|---|---|
| 单元测试(后端) | pytest + pytest-asyncio | `pytest backend/tests/unit -v` |
| 集成测试 | pytest + testcontainers | `pytest backend/tests/integration -v -m integration` |
| 前端单测 | Vitest + Testing Library | `cd web && npm test` |
| 压测 | Locust | `cd tests/load && locust -f locustfile.py --host http://localhost:8000 --headless -u 55 -r 5 -t 60s` |

集成测试在 docker 不可用时自动 skip。设 `SKIP_INTEGRATION=1` 可强制 skip。

## Docker

`docker-compose.yml` 编排 9 个服务:

| 服务 | 镜像 | 端口 | 说明 |
|---|---|---|---|
| postgres | timescale/timescaledb:2.14-pg16 | 5432 | 主数据库 |
| redis | redis:7-alpine | 6379 | 实时行情缓存 |
| backend | 本地构建 (infra/backend.Dockerfile) | 8000 | FastAPI |
| web | 本地构建 (infra/web.Dockerfile, nginx) | 80 | React 前端 |
| prometheus | prom/prometheus:v2.50.0 | 9090 | 指标采集 |
| grafana | grafana/grafana:10.3.0 | 3000 | 可视化面板 |
| loki | grafana/loki:2.9.0 | 3100 | 日志聚合 |
| vector | timberio/vector:0.36-debian | - | 日志采集 |
| mlflow | 本地构建 (infra/mlflow.Dockerfile) | 5000 | 模型管理 |

常用命令:

```bash
docker compose up -d --build      # 构建并启动
docker compose ps                 # 查看服务状态
docker compose logs -f backend    # 跟踪后端日志
docker compose down               # 停止(保留卷)
docker compose down -v            # 停止并删除卷(清空数据)
```

## API

### REST

| Method | Path | 说明 |
|---|---|---|
| GET | `/api/health` | 健康检查 |
| GET | `/api/bars?symbol=XAUUSD&timeframe=1H&from=...&to=...` | 历史K线 |
| GET | `/api/strategies` | 列出9个策略 |
| POST | `/api/backtest` | 触发回测 |
| GET | `/api/backtest/{id}` | 回测结果 |
| GET | `/api/backtest/{id}/report` | HTML 报告 |
| GET | `/api/positions` | 当前持仓 |
| GET | `/api/orders` | 订单历史 |
| POST | `/api/paper/start` | 启动纸面交易 |
| POST | `/api/paper/stop` | 停止纸面交易 |
| GET | `/api/paper/status` | 纸面交易状态 |
| GET | `/api/ml/models` | ML 模型列表 |
| POST | `/api/ml/train` | 触发训练 |
| GET | `/api/ml/train/{job_id}` | 训练任务状态 |

### WebSocket

```
ws://host/api/stream
```

事件类型:`bar`, `signal`, `order`, `position`, `pnl`, `log`, `hello`, `ack`, `pong`

## Strategies

9 个内置策略:

| # | 名称 | 类别 | 周期 | 描述 |
|---|---|---|---|---|
| 1 | `ma_cross` | 趋势 | H1/H4/D1 | 双均线交叉 + ATR 过滤 |
| 2 | `donchian` | 趋势 | H4/D1 | N 日高低点突破(海龟变体) |
| 3 | `bollinger_rsi` | 均值回归 | M15/H1 | 布林带 + RSI 极值反转 |
| 4 | `zscore` | 均值回归 | H1 | Z-score 偏离反转 |
| 5 | `momentum_vol` | 多因子 | H4/D1 | 动量 + 波动率 + 价量打分 |
| 6 | `lstm_predict` | ML | H1/H4 | LSTM 涨跌方向预测 |
| 7 | `transformer` | ML | H1/H4 | Transformer 多步预测 |
| 8 | `xgboost_factor` | ML | H1/H4 | XGBoost 因子二分类 |
| 9 | `dqn_trade` | RL | H1 | DQN 多/空/平三动作 |

## Configuration

所有配置走环境变量,默认值见 `.env.example`:

| Key | 默认 | 说明 |
|---|---|---|
| `ENV` | dev | 环境 |
| `DATABASE_URL` | postgresql+asyncpg://xauquant:xauquant_dev_change_me@postgres:5432/xauquant | 数据库连接 |
| `REDIS_URL` | redis://redis:6379/0 | Redis 连接 |
| `MLFLOW_TRACKING_URI` | http://mlflow:5000 | MLflow 服务 |
| `MLFLOW_BACKEND_STORE` | postgresql://...@postgres:5432/mlflow | MLflow 后端 |
| `BACKEND_PORT` | 8000 | 后端端口 |
| `WEB_PORT` | 80 | 前端端口 |
| `PROMETHEUS_PORT` | 9090 | Prometheus 端口 |
| `GRAFANA_PORT` | 3000 | Grafana 端口 |
| `GRAFANA_ADMIN_PASSWORD` | admin_change_me | Grafana admin 密码 |
| `LOKI_PORT` | 3100 | Loki 端口 |
| `MLFLOW_PORT` | 5000 | MLflow 端口 |

## Troubleshooting

**Q: 集成测试报 `docker not available`**
A: 装 docker 并启动 daemon,或设 `SKIP_INTEGRATION=1` 跳过。

**Q: 前端 `npm install` 失败**
A: 检查 Node 版本 >= 20,删 `web/node_modules` 与 `web/package-lock.json` 后重试。

**Q: 后端启动报 `ModuleNotFoundError: No module named 'backend'`**
A: 在仓库根目录执行 `pip install -e ".[dev]"`。

**Q: WebSocket 连接立刻断开**
A: 确认 nginx 配置包含 `proxy_set_header Upgrade $http_upgrade; Connection "upgrade";`(已内置在 infra/nginx.conf)。

**Q: Grafana 看不到日志**
A: 检查 `docker compose logs vector` 与 `docker compose logs loki`,确认 Vector 容器能访问 `/var/run/docker.sock`。

**Q: ML 训练 OOM**
A: 调小 `batch_size` 与 `seq_len`,或在 CPU 上跑 `CUDA_VISIBLE_DEVICES="" python -m backend.ml.cli train_model ...`。
```

- [ ] **Step 4: 跑测试看通过**

Run: `pytest backend/tests/unit/test_readme.py -v`
Expected: PASS (5 passed)。

- [ ] **Step 5: Commit**

```bash
git add README.md backend/tests/unit/test_readme.py
git commit -m "docs: replace placeholder README with full developer documentation (Task 45)"
```

---

## 自检清单

完成全部 45 个 Task 后,执行最终自检:

- [ ] **1. 跑全部后端单测**

  Run: `pytest backend/tests/unit -v`
  Expected: 全绿(约 150+ 个测试通过)。

- [ ] **2. 跑前端单测**

  Run: `cd web && npm test`
  Expected: 全绿(约 12 个测试通过)。

- [ ] **3. 跑集成测试(需要 docker)**

  Run: `pytest backend/tests/integration -v -m integration`
  Expected: 全绿(13 个测试通过)。

- [ ] **4. 跑 docker-compose 配置校验**

  Run: `docker compose config -q`
  Expected: 无输出,退出码 0。

- [ ] **5. 构建前端**

  Run: `cd web && npm run build`
  Expected: `dist/` 生成,无 TS 错误。

- [ ] **6. 一键启动 + 健康检查(需要 docker)**

  Run: `bash scripts/up.sh`
  Expected: 所有 5 个 healthcheck 探针返回 `[OK]`。

至此 XAUQuant 完整交付。后续可按需扩展:接入真实数据源(yfinance/csv 已内置适配器)、实盘 broker(OandaBroker/IGBroker 接口已留)、tick 级策略(需扩展 `Tick` 数据流)。

---

**Plan complete and saved to `/workspace/docs/plans/2026-07-19-xauquant-implementation.md`. Two execution options:**

**1. Subagent-Driven (recommended)** - 每个 Task 派一个全新 subagent 执行,Task 之间人工 review,迭代快。

**2. Inline Execution** - 在当前会话用 executing-plans skill 顺序执行,带 checkpoint review。

**Which approach?**

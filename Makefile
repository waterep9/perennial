PY ?= python
VENV ?= .venv
BIN := $(VENV)/bin
ifeq ($(OS),Windows_NT)
BIN := $(VENV)/Scripts
endif

.PHONY: help venv install lint test demo serve seed worker scenarios bench docker-up docker-down clean

help:
	@echo "make install     创建 venv 并安装（含 dev 依赖）"
	@echo "make test        运行 pytest"
	@echo "make lint        pyflakes 静态检查"
	@echo "make demo        一键演示：seed + 内置 worker + 巡检"
	@echo "make serve       启动控制台 (127.0.0.1:8080)"
	@echo "make seed        写入演示数据并打印令牌"
	@echo "make worker      启动内置 worker"
	@echo "make scenarios   端到端故障/并发演练"
	@echo "make bench       基础压测"
	@echo "make docker-up   docker compose 起服务 + worker"

venv:
	$(PY) -m venv $(VENV)

install: venv
	$(BIN)/python -m pip install -U pip
	$(BIN)/python -m pip install -e ".[dev]"

lint:
	$(BIN)/python -m pyflakes src tests scripts

test:
	$(BIN)/python -m pytest -q

demo:
	$(BIN)/python -m perennial.cli demo

serve:
	$(BIN)/python -m perennial.cli serve --port 8080

seed:
	$(BIN)/python -m perennial.cli seed

worker:
	$(BIN)/python -m perennial.cli worker --worker-id w1

scenarios:
	$(BIN)/python scripts/scenarios.py

bench:
	$(BIN)/python scripts/bench.py

docker-up:
	docker compose up --build -d

docker-down:
	docker compose down

clean:
	rm -rf $(VENV) build dist *.egg-info .pytest_cache
	find . -name __pycache__ -type d -prune -exec rm -rf {} +

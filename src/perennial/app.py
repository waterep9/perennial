"""应用装配：依赖组装、生命周期、异常映射、静态控制台。

装配顺序刻意保持显式（不搞依赖注入框架）：一个 Store → 一个 Registry →
一个 Engine → 一个 Guard，测试里可以逐层替换任意一层。
"""

from __future__ import annotations

import os
import threading
import time
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse
from fastapi.staticfiles import StaticFiles

from .api import ApiContext, build_router
from .config import Config
from .engine import Engine
from .errors import PerennialError
from .metrics import Metrics
from .registry import Registry
from .security import Guard, TokenBucket
from .store import Store


def _describe(metrics: Metrics) -> None:
    pairs = {
        "perennial_workflows_started_total": "启动的实例数",
        "perennial_workflows_completed_total": "完成的实例数",
        "perennial_workflows_failed_total": "失败的实例数",
        "perennial_workflows_canceled_total": "取消的实例数",
        "perennial_workflows_failed_after_compensation_total": "补偿后仍失败的实例数",
        "perennial_workflows_failed_no_compensation_total": "无补偿直接失败的实例数",
        "perennial_activities_scheduled_total": "调度的活动任务数（含重试）",
        "perennial_activity_retries_total": "活动重试次数",
        "perennial_activities_completed_total": "上报成功的活动数",
        "perennial_activities_failed_total": "上报失败的活动数",
        "perennial_activity_timeouts_total": "活动超时次数",
        "perennial_signals_received_total": "收到的信号数",
        "perennial_signals_consumed_total": "被步骤消费的信号数",
        "perennial_signal_timeouts_total": "信号等待超时次数",
        "perennial_steps_skipped_total": "因 on_error=continue 跳过的步骤数",
        "perennial_compensations_started_total": "进入补偿流程的次数",
        "perennial_compensation_tasks_total": "补偿任务调度数",
        "perennial_compensations_completed_total": "补偿成功数",
        "perennial_compensations_failed_total": "补偿失败数",
        "perennial_tasks_leased_total": "任务被领取次数",
        "perennial_task_leases_expired_total": "租约过期回收次数",
        "perennial_decide_conflicts_total": "乐观并发冲突次数",
        "perennial_start_idempotent_hits_total": "幂等启动命中次数",
        "perennial_rate_limited_total": "被限流的请求数",
        "perennial_timers_fired_total": "定时器触发次数",
    }
    for name, text in pairs.items():
        metrics.describe(name, text)


def create_app(config: Config | None = None, store: Store | None = None) -> FastAPI:
    cfg = config or Config.from_env()
    st = store or Store(cfg.db_path)
    registry = Registry(st)
    metrics = Metrics()
    _describe(metrics)
    engine = Engine(st, registry, metrics)
    limiter = TokenBucket(cfg.rate_burst, cfg.rate_limit_per_sec) if cfg.rate_limit_per_sec > 0 else None
    guard = Guard(registry, limiter)
    guard.metrics = metrics
    ctx = ApiContext(engine, registry, guard, metrics, cfg)

    stop_event = threading.Event()
    state = {"sweeper": None}

    def _sweeper() -> None:
        while not stop_event.wait(cfg.sweep_interval):
            try:
                engine.sweep()
            except Exception:  # noqa: BLE001 - 巡检线程不应因单次失败退出
                continue

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        if cfg.sweep_enabled:
            t = threading.Thread(target=_sweeper, name="perennial-sweeper", daemon=True)
            t.start()
            state["sweeper"] = t
        yield
        stop_event.set()
        t = state["sweeper"]
        if t is not None:
            t.join(timeout=2.0)

    app = FastAPI(
        title="Perennial 持久化工作流编排引擎",
        version="0.1.0",
        description="基于事件溯源 + 确定性重放的工作流编排：活动租约、指数退避重试、"
                    "补偿事务、信号与定时器、版本固定、审计哈希链。",
        lifespan=lifespan,
    )
    app.state.config = cfg
    app.state.store = st
    app.state.registry = registry
    app.state.engine = engine
    app.state.metrics = metrics
    app.state.guard = guard

    @app.exception_handler(PerennialError)
    async def _handle(_request: Request, exc: PerennialError):
        return JSONResponse(status_code=exc.status_code, content=exc.to_dict())

    @app.middleware("http")
    async def _timing(request: Request, call_next):
        started = time.perf_counter()
        response = await call_next(request)
        elapsed = time.perf_counter() - started
        response.headers["X-Perennial-Took-Ms"] = f"{elapsed * 1000:.2f}"
        path = request.url.path
        if path.startswith("/api/"):
            bucket = "/api/" + path.split("/")[2] if len(path.split("/")) > 2 else path
            metrics.inc("perennial_http_requests_total", bucket=bucket, status=response.status_code)
        metrics.observe("perennial_http_latency_seconds", elapsed)
        return response

    app.include_router(build_router(ctx))

    static_dir = cfg.static_dir or os.path.join(os.path.dirname(os.path.abspath(__file__)), "static")
    if os.path.isdir(static_dir):
        app.mount("/", StaticFiles(directory=static_dir, html=True), name="console")
    else:  # pragma: no cover - 仅在裁剪安装时出现
        @app.get("/", include_in_schema=False)
        def _root():
            return JSONResponse({"service": "perennial", "docs": "/docs"})

    return app


def create_app_with_seed(config: Config | None = None) -> FastAPI:
    from .demo import seed_demo

    app = create_app(config)
    seed_demo(app.state.engine, app.state.registry, app.state.config)
    return app

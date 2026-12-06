"""HTTP 接口层。

路由按资源分组：定义 / 实例 / 活动任务 / 运维。所有写接口都要求
对应作用域，且把调用方 ID 记进审计链。
"""

from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Request
from fastapi.responses import PlainTextResponse
from pydantic import BaseModel, Field

from .engine import Engine
from .metrics import Metrics
from .registry import Registry
from .security import Guard


class DefinitionIn(BaseModel):
    name: str = Field(..., description="工作流名称，启动实例时引用")
    spec: dict = Field(..., description="工作流 DSL（steps 数组）")


class InstanceIn(BaseModel):
    workflow: str
    version: int | None = Field(None, description="不传则用当前已发布的最新版本")
    input: dict = Field(default_factory=dict)
    tags: list[str] = Field(default_factory=list)
    idempotency_key: str | None = Field(None, description="同一 key 重复提交只会创建一个实例")


class SignalIn(BaseModel):
    name: str
    payload: Any = None


class PollIn(BaseModel):
    worker_id: str
    lease_ms: int = 15000
    activities: list[str] | None = Field(None, description="只领取这些活动名，不传则不限")


class HeartbeatIn(BaseModel):
    worker_id: str
    lease_ms: int = 15000


class ReportIn(BaseModel):
    worker_id: str
    result: Any = None
    error: str | None = None


class KeyIn(BaseModel):
    name: str
    scopes: list[str]


class ApiContext:
    def __init__(self, engine: Engine, registry: Registry, guard: Guard,
                 metrics: Metrics, config):
        self.engine = engine
        self.registry = registry
        self.guard = guard
        self.metrics = metrics
        self.config = config


def build_router(ctx: ApiContext) -> APIRouter:
    router = APIRouter()
    engine, registry, guard = ctx.engine, ctx.registry, ctx.guard

    # ---------------- 定义 ----------------

    @router.post("/api/definitions", summary="创建/更新草稿定义（内容不变则幂等）")
    def save_definition(body: DefinitionIn, request: Request):
        principal = guard.principal(request)
        guard.require(principal, "defs:write")
        return {"definition": registry.save_draft(body.name, body.spec, actor=principal["name"])}

    @router.get("/api/definitions", summary="列出所有工作流及其版本概况")
    def list_definitions(request: Request):
        principal = guard.principal(request)
        guard.require(principal, "defs:write", "defs:publish", "instances:read")
        return {"items": registry.list_definitions()}

    @router.get("/api/definitions/{name}", summary="取某个定义（默认取已发布最新版）")
    def get_definition(name: str, request: Request, version: int | None = None):
        principal = guard.principal(request)
        guard.require(principal, "defs:write", "defs:publish", "instances:read")
        return {"definition": registry.get(name, version)}

    @router.get("/api/definitions/{name}/versions", summary="定义版本历史")
    def list_versions(name: str, request: Request):
        principal = guard.principal(request)
        guard.require(principal, "defs:write", "defs:publish", "instances:read")
        return {"name": name, "versions": registry.versions(name)}

    @router.post("/api/definitions/{name}/publish", summary="发布草稿（发布后不可变）")
    def publish(name: str, request: Request, version: int | None = None):
        principal = guard.principal(request)
        guard.require(principal, "defs:publish")
        return {"definition": registry.publish(name, version, actor=principal["name"])}

    # ---------------- 实例 ----------------

    @router.post("/api/instances", status_code=201, summary="启动工作流实例")
    def start_instance(body: InstanceIn, request: Request):
        principal = guard.principal(request)
        guard.require(principal, "instances:write")
        inst = engine.start_instance(
            body.workflow, body.version, body.input, body.idempotency_key,
            body.tags, actor=principal["name"],
        )
        if not inst.get("idempotent_replay"):
            registry.audit(principal["name"], "instance.start", inst["id"],
                           {"workflow": body.workflow, "version": inst["version"]})
        return {"instance": inst}

    @router.get("/api/instances", summary="实例列表")
    def list_instances(request: Request, status: str | None = None,
                       workflow: str | None = None, limit: int = 50):
        principal = guard.principal(request)
        guard.require(principal, "instances:read")
        return {"items": engine.list_instances(status, workflow, limit)}

    @router.get("/api/instances/{iid}", summary="实例详情（含重放出的步骤相位与任务）")
    def get_instance(iid: str, request: Request):
        principal = guard.principal(request)
        guard.require(principal, "instances:read")
        return {"instance": engine.get_instance(iid)}

    @router.get("/api/instances/{iid}/history", summary="事件历史（since 用于增量拉取）")
    def get_history(iid: str, request: Request, since: int = 0):
        principal = guard.principal(request)
        guard.require(principal, "instances:read")
        return engine.history(iid, since)

    @router.get("/api/instances/{iid}/state", summary="重放出的状态（可用于校验确定性）")
    def get_state(iid: str, request: Request):
        principal = guard.principal(request)
        guard.require(principal, "instances:read")
        _inst, state = engine.state_of(iid)
        return {"state": state.summary(), "output": state.output}

    @router.post("/api/instances/{iid}/signals", summary="投递信号（人工审批 / 外部回调）")
    def deliver_signal(iid: str, body: SignalIn, request: Request):
        principal = guard.principal(request)
        guard.require(principal, "instances:write")
        return {"instance": engine.deliver_signal(iid, body.name, body.payload)}

    @router.post("/api/instances/{iid}/cancel", summary="取消实例")
    def cancel(iid: str, request: Request, reason: str = "canceled by user"):
        principal = guard.principal(request)
        guard.require(principal, "instances:write")
        inst = engine.cancel(iid, reason, actor=principal["name"])
        registry.audit(principal["name"], "instance.cancel", iid, {"reason": reason})
        return {"instance": inst}

    # ---------------- 活动任务 ----------------

    @router.post("/api/worker/poll", summary="worker 领取活动任务")
    def poll(body: PollIn, request: Request):
        principal = guard.principal(request)
        guard.require(principal, "worker")
        return {"task": engine.poll_task(body.worker_id, body.lease_ms, body.activities)}

    @router.post("/api/tasks/{tid}/heartbeat", summary="续租（慢任务防误判超时）")
    def heartbeat(tid: str, body: HeartbeatIn, request: Request):
        principal = guard.principal(request)
        guard.require(principal, "worker")
        return engine.heartbeat(tid, body.worker_id, body.lease_ms)

    @router.post("/api/tasks/{tid}/complete", summary="上报活动成功")
    def complete(tid: str, body: ReportIn, request: Request):
        principal = guard.principal(request)
        guard.require(principal, "worker")
        return engine.report_task(tid, body.worker_id, True, body.result, None)

    @router.post("/api/tasks/{tid}/fail", summary="上报活动失败（引擎按重试策略决定是否重排）")
    def fail(tid: str, body: ReportIn, request: Request):
        principal = guard.principal(request)
        guard.require(principal, "worker")
        return engine.report_task(tid, body.worker_id, False, None, body.error)

    @router.get("/api/tasks", summary="任务列表（排查用）")
    def list_tasks(request: Request, status: str | None = None, limit: int = 50):
        principal = guard.principal(request)
        guard.require(principal, "instances:read", "worker")
        return {"items": engine.list_tasks(status, limit)}

    # ---------------- 运维 ----------------

    @router.get("/api/overview", summary="总览指标")
    def overview(request: Request):
        principal = guard.principal(request)
        guard.require(principal, "instances:read")
        return engine.overview()

    @router.get("/api/audit", summary="审计链（倒序）")
    def audit(request: Request, limit: int = 50):
        principal = guard.principal(request)
        guard.require(principal, "admin")
        return {"items": registry.list_audit(limit)}

    @router.get("/api/audit/verify", summary="校验审计哈希链完整性")
    def audit_verify(request: Request):
        principal = guard.principal(request)
        guard.require(principal, "admin")
        return registry.verify_audit()

    @router.get("/api/keys", summary="API Key 列表（不含明文）")
    def list_keys(request: Request):
        principal = guard.principal(request)
        guard.require(principal, "admin")
        return {"items": registry.list_keys()}

    @router.post("/api/keys", status_code=201, summary="创建 API Key（明文只返回一次）")
    def create_key(body: KeyIn, request: Request):
        principal = guard.principal(request)
        guard.require(principal, "admin")
        return {"key": registry.create_key(body.name, body.scopes)}

    @router.delete("/api/keys/{kid}", summary="吊销 API Key")
    def revoke_key(kid: str, request: Request):
        principal = guard.principal(request)
        guard.require(principal, "admin")
        registry.revoke_key(kid, actor=principal["name"])
        return {"revoked": kid}

    @router.post("/api/admin/sweep", summary="手动触发巡检（定时器/超时/租约回收）")
    def sweep(request: Request):
        principal = guard.principal(request)
        guard.require(principal, "admin")
        return engine.sweep()

    @router.get("/metrics", response_class=PlainTextResponse, summary="Prometheus 指标")
    def metrics(request: Request, token: str | None = None):
        key = token or guard.extract_key(request)
        principal = guard.principal_from_key(key)
        guard.require(principal, "instances:read", "admin")
        engine.overview()
        return ctx.metrics.render()

    @router.get("/healthz", summary="存活探针")
    def healthz():
        return {"ok": True}

    return router

"""确定性重放内核（纯函数，无 IO）。

这是整个引擎的正确性核心：给定「定义 + 事件历史」，必须能重建出
与事件产生时完全一致的执行状态。因此本模块不允许读时钟、读库、
用随机数或依赖字典以外的可变全局状态。
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from .dsl import WorkflowSpec

# 实例状态
RUNNING = "running"
COMPLETED = "completed"
FAILED = "failed"
CANCELED = "canceled"

# 步骤相位
P_PENDING = "pending"
P_ACTIVITY_SCHEDULED = "activity_scheduled"
P_ACTIVITY_DONE = "activity_done"
P_ACTIVITY_FAILED = "activity_failed"
P_TIMER_SCHEDULED = "timer_scheduled"
P_TIMER_FIRED = "timer_fired"
P_WAITING_SIGNAL = "waiting_signal"
P_SIGNAL_DONE = "signal_done"
P_SKIPPED = "skipped"
P_FAILED = "failed"
P_COMPENSATING = "compensating"
P_COMPENSATED = "compensated"
P_COMPENSATION_FAILED = "compensation_failed"

# 让游标前进（即"这一步彻底结束且不需要补偿"）的相位
ADVANCING_PHASES = frozenset({P_ACTIVITY_DONE, P_TIMER_FIRED, P_SIGNAL_DONE, P_SKIPPED})
# 等待外部事件、需要被 sweeper 唤醒的相位
WAITING_PHASES = frozenset({P_ACTIVITY_SCHEDULED, P_TIMER_SCHEDULED, P_WAITING_SIGNAL})


@dataclass
class StepRuntime:
    index: int
    step_id: str
    phase: str = P_PENDING
    attempts: int = 0
    comp_attempts: int = 0
    last_error: str | None = None
    result: Any = None
    deadline_at: float | None = None
    fire_at: float | None = None
    visible_at: float | None = None

    def terminal(self) -> bool:
        return self.phase in ADVANCING_PHASES


@dataclass
class InstanceState:
    instance_id: str
    workflow: str
    version: int
    spec: WorkflowSpec
    input: dict = field(default_factory=dict)
    status: str = RUNNING
    steps: list[StepRuntime] = field(default_factory=list)
    signals: list[dict] = field(default_factory=list)  # {seq, name, payload, consumed}
    compensating: bool = False
    error: str | None = None
    failed_step: str | None = None
    failed_cursor: int | None = None
    output: Any = None
    started_at: float | None = None
    seq: int = 0

    def __post_init__(self) -> None:
        if not self.steps:
            self.steps = [StepRuntime(index=i, step_id=s.id) for i, s in enumerate(self.spec.steps)]

    @property
    def cursor(self) -> int:
        """第一个尚未终结的步骤下标（派生值，不落库）。"""
        for st in self.steps:
            if not st.terminal():
                return st.index
        return len(self.steps)

    def step(self, step_id: str) -> StepRuntime:
        for st in self.steps:
            if st.step_id == step_id:
                return st
        raise KeyError(step_id)

    def available_signal(self, name: str) -> dict | None:
        for sig in self.signals:
            if not sig["consumed"] and sig["name"] == name:
                return sig
        return None

    def next_due_at(self) -> float | None:
        """下一次需要引擎主动介入的时间点（超时 / 定时器到期 / 信号超时）。"""
        if self.status != RUNNING:
            return None
        candidates: list[float] = []
        for st in self.steps:
            if st.phase in (P_ACTIVITY_SCHEDULED, P_WAITING_SIGNAL) and st.deadline_at is not None:
                candidates.append(st.deadline_at)
            elif st.phase == P_TIMER_SCHEDULED and st.fire_at is not None:
                candidates.append(st.fire_at)
        return min(candidates) if candidates else None

    def results(self) -> dict:
        return {st.step_id: st.result for st in self.steps if st.terminal()}

    def build_output(self) -> Any:
        if self.spec.output_from:
            return self.step(self.spec.output_from).result
        return {"result": self.steps[self.cursor - 1].result if self.cursor else None,
                "steps": self.results()}

    def summary(self) -> dict:
        return {
            "instance_id": self.instance_id,
            "workflow": self.workflow,
            "version": self.version,
            "status": self.status,
            "cursor": self.cursor,
            "compensating": self.compensating,
            "error": self.error,
            "failed_step": self.failed_step,
            "steps": [
                {
                    "step_id": st.step_id,
                    "phase": st.phase,
                    "attempts": st.attempts,
                    "comp_attempts": st.comp_attempts,
                    "error": st.last_error,
                    "deadline_at": st.deadline_at,
                    "fire_at": st.fire_at,
                }
                for st in self.steps
            ],
        }


def _payload(ev: dict) -> dict:
    return ev.get("payload") or {}


def apply_event(state: InstanceState, ev: dict) -> None:
    """把单条事件折叠进状态。未知事件类型忽略（向前兼容）。"""
    seq = ev.get("seq")
    if seq:
        state.seq = max(state.seq, int(seq))
    etype = ev.get("type")
    p = _payload(ev)

    if etype == "WorkflowStarted":
        state.status = RUNNING
        state.started_at = ev.get("ts")
    elif etype == "ActivityScheduled":
        st = state.step(p["step_id"])
        st.phase = P_ACTIVITY_SCHEDULED
        st.attempts = int(p["attempt"])
        st.deadline_at = p.get("deadline_at")
        st.visible_at = p.get("visible_at")
        st.last_error = None
    elif etype == "ActivityCompleted":
        st = state.step(p["step_id"])
        st.phase = P_ACTIVITY_DONE
        st.result = p.get("result")
        st.last_error = None
    elif etype == "ActivityFailed":
        st = state.step(p["step_id"])
        st.phase = P_ACTIVITY_FAILED
        st.last_error = p.get("error") or "activity failed"
    elif etype == "ActivityTimedOut":
        st = state.step(p["step_id"])
        st.phase = P_ACTIVITY_FAILED
        st.last_error = p.get("error") or "activity timeout"
    elif etype == "StepTimedOut":
        st = state.step(p["step_id"])
        st.phase = P_FAILED
        st.last_error = p.get("error") or "step timeout"
    elif etype == "TimerStarted":
        st = state.step(p["step_id"])
        st.phase = P_TIMER_SCHEDULED
        st.fire_at = p.get("fire_at")
    elif etype == "TimerFired":
        st = state.step(p["step_id"])
        st.phase = P_TIMER_FIRED
        st.result = {"fired_at": p.get("fired_at")}
        st.fire_at = None
    elif etype == "SignalWaitStarted":
        st = state.step(p["step_id"])
        st.phase = P_WAITING_SIGNAL
        st.deadline_at = p.get("deadline_at")
    elif etype == "SignalReceived":
        state.signals.append({
            "seq": ev.get("seq"),
            "name": p.get("name"),
            "payload": p.get("payload"),
            "consumed": False,
        })
    elif etype == "SignalConsumed":
        st = state.step(p["step_id"])
        st.phase = P_SIGNAL_DONE
        st.result = p.get("payload")
        st.deadline_at = None
        seq = p.get("signal_seq")
        for sig in state.signals:
            if sig["seq"] == seq:
                sig["consumed"] = True
                break
    elif etype == "StepSkipped":
        st = state.step(p["step_id"])
        st.phase = P_SKIPPED
        st.last_error = p.get("error")
    elif etype == "StepFailed":
        st = state.step(p["step_id"])
        st.phase = P_FAILED
        st.last_error = p.get("error")
    elif etype == "CompensationStarted":
        state.compensating = True
        state.error = p.get("error")
        state.failed_step = p.get("step_id")
        state.failed_cursor = p.get("cursor")
    elif etype == "CompensationScheduled":
        st = state.step(p["step_id"])
        st.phase = P_COMPENSATING
        st.comp_attempts = int(p["attempt"])
        st.visible_at = p.get("visible_at")
    elif etype == "CompensationCompleted":
        st = state.step(p["step_id"])
        st.phase = P_COMPENSATED
    elif etype == "CompensationFailed":
        st = state.step(p["step_id"])
        st.phase = P_COMPENSATION_FAILED
        st.comp_attempts = max(st.comp_attempts, int(p.get("attempt") or 0))
        st.last_error = p.get("error") or "compensation failed"
    elif etype == "WorkflowCompleted":
        state.status = COMPLETED
        state.output = p.get("output")
    elif etype == "WorkflowFailed":
        state.status = FAILED
        state.error = p.get("error")
        if p.get("step_id"):
            state.failed_step = p.get("step_id")
    elif etype == "WorkflowCanceled":
        state.status = CANCELED
        state.error = p.get("reason")


def replay(state: InstanceState, events: list[dict]) -> InstanceState:
    """就地重放（调用方每次传入新 state，避免跨次污染）。"""
    for ev in events:
        apply_event(state, ev)
    return state


def replay_definition(spec: WorkflowSpec, events: list[dict], instance_id: str = "",
                      workflow: str = "", version: int = 0) -> InstanceState:
    state = InstanceState(instance_id=instance_id, workflow=workflow, version=version, spec=spec)
    for ev in events:
        if ev.get("type") == "WorkflowStarted":
            p = _payload(ev)
            state.input = p.get("input") or {}
            state.workflow = p.get("workflow") or workflow
            state.version = int(p.get("version") or version)
    return replay(state, events)

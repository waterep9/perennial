"""编排引擎：决策（decide）与落盘（apply）。

分层
----
- ``decide`` 是纯函数：输入「重放出来的状态 + 时钟」，输出一组命令。
  它不写库、不产事件，因此可以单独对它写穷举式单测。
- ``Engine._apply`` 把命令翻译成事件 + 副作用（活动任务行）。
- ``Engine._advance_locked`` 在**一个写事务内**循环 decide→apply，
  直到没有可推进的命令为止。这样"活动完成 → 下一步调度 → 定时器登记"
  这类连锁推进要么全成、要么全不成，不会留下半截状态。

幂等与并发
----------
- 决策的幂等由「事件追加」保证：每个决策都对应一条事件，重放时不会
  重复决策；任务表 ``UNIQUE(instance_id, step_id, kind, attempt)``
  是最后一道防线。
- 并发由 ``instances.seq``（= 事件条数）做乐观守卫，配合 BEGIN IMMEDIATE。
"""

from __future__ import annotations

import time
import uuid
from typing import Any

from .dsl import Step, WorkflowSpec, render
from .errors import Conflict, LeaseExpired, NotFound, SpecError
from .metrics import Metrics, NullMetrics
from .registry import Registry
from .replay import (
    CANCELED, COMPLETED, FAILED, RUNNING,
    P_ACTIVITY_DONE, P_ACTIVITY_FAILED, P_ACTIVITY_SCHEDULED,
    P_COMPENSATING, P_COMPENSATION_FAILED, P_FAILED, P_PENDING,
    P_TIMER_SCHEDULED, P_WAITING_SIGNAL,
    InstanceState, apply_event, replay_definition,
)
from .store import Store, dumps, loads

MAX_INPUT_BYTES = 64 * 1024
MAX_DECISIONS_PER_TXN = 128


def _ctx(state: InstanceState) -> dict:
    return {
        "input": state.input,
        "steps": {st.step_id: {"result": st.result} for st in state.steps},
    }


def _schedule_command(state: InstanceState, step: Step, attempt: int, now: float) -> dict:
    visible_at = now if attempt <= 1 else now + step.retry.delay_seconds(attempt)
    deadline_at = visible_at + step.timeout_ms / 1000.0 if step.timeout_ms else None
    return {
        "type": "schedule_activity",
        "step_id": step.id,
        "activity": step.activity,
        "attempt": attempt,
        "input": render(step.input, _ctx(state)),
        "visible_at": visible_at,
        "deadline_at": deadline_at,
    }


def _safe_schedule(state: InstanceState, step: Step, attempt: int, now: float) -> list[dict]:
    """渲染失败不能变成 500/422 把已成功的活动回滚掉。

    模板写错属于"定义缺陷"，应该像业务失败一样进事件历史，
    走 on_error 策略（fail / continue / 补偿），保证历史与外部事实一致。
    """
    try:
        return [_schedule_command(state, step, attempt, now)]
    except SpecError as exc:
        return [{"type": "step_error", "step_id": step.id,
                 "error": f"输入渲染失败：{exc.message}"}]


def _route_error(state: InstanceState, spec: WorkflowSpec, step: Step, st) -> list[dict]:
    error = st.last_error or "step failed"
    if step.on_error == "continue":
        return [{"type": "skip_step", "step_id": step.id, "error": error}]
    compensable = [
        s for s in state.steps[: state.cursor]
        if s.phase == P_ACTIVITY_DONE and spec.steps[s.index].compensate
    ]
    if compensable:
        return [{
            "type": "begin_compensation",
            "step_id": step.id,
            "error": error,
            "cursor": state.cursor,
        }]
    return [{"type": "fail", "step_id": step.id, "error": error, "compensated": False}]


def _compensation_command(state: InstanceState, spec: WorkflowSpec, st, attempt: int,
                          now: float) -> dict:
    step = spec.steps[st.index]
    try:
        payload = {
            "input": render(step.input, _ctx(state)),
            "result": st.result,
            "error": state.error,
        }
    except SpecError as exc:
        # 渲染失败直接判定补偿终态，避免在同一处反复重试
        return {"type": "compensation_error", "step_id": st.step_id,
                "attempt": step.retry.max_attempts,
                "error": f"补偿输入渲染失败：{exc.message}"}
    return {
        "type": "schedule_compensation",
        "step_id": st.step_id,
        "activity": step.compensate,
        "attempt": attempt,
        "input": payload,
        "visible_at": now if attempt <= 1 else now + step.retry.delay_seconds(attempt),
    }


def _decide_compensation(state: InstanceState, spec: WorkflowSpec, now: float) -> list[dict]:
    for idx in range(len(state.steps) - 1, -1, -1):
        st = state.steps[idx]
        if st.phase == P_COMPENSATING:
            return []  # 有在途补偿，等它回来
        if st.phase == P_COMPENSATION_FAILED:
            if st.comp_attempts < spec.steps[idx].retry.max_attempts:
                return [_compensation_command(state, spec, st, st.comp_attempts + 1, now)]
            continue
        if st.phase == P_ACTIVITY_DONE and spec.steps[idx].compensate:
            return [_compensation_command(state, spec, st, 1, now)]
    return [{"type": "fail", "step_id": state.failed_step, "error": state.error, "compensated": True}]


def decide(state: InstanceState, spec: WorkflowSpec, now: float) -> list[dict]:
    """由状态推导出下一批命令（纯函数）。"""
    if state.status != RUNNING:
        return []
    if state.compensating:
        return _decide_compensation(state, spec, now)

    cursor = state.cursor
    if cursor >= len(spec.steps):
        return [{"type": "complete"}]

    st = state.steps[cursor]
    step = spec.steps[cursor]

    if st.phase == P_PENDING:
        if step.type == "activity":
            return _safe_schedule(state, step, 1, now)
        if step.type == "timer":
            return [{"type": "start_timer", "step_id": step.id,
                     "fire_at": now + (step.duration_ms or 0) / 1000.0}]
        # signal
        return [{"type": "wait_signal", "step_id": step.id,
                 "name": step.signal_name,
                 "deadline_at": (now + step.signal_timeout_ms / 1000.0)
                 if step.signal_timeout_ms else None}]

    if st.phase == P_ACTIVITY_SCHEDULED:
        if st.deadline_at is not None and now >= st.deadline_at:
            return [{"type": "activity_timeout", "step_id": st.step_id, "attempt": st.attempts}]
        return []

    if st.phase == P_ACTIVITY_FAILED:
        if st.attempts < step.retry.max_attempts:
            return _safe_schedule(state, step, st.attempts + 1, now)
        return _route_error(state, spec, step, st)

    if st.phase == P_FAILED:
        return _route_error(state, spec, step, st)

    if st.phase == P_TIMER_SCHEDULED:
        if st.fire_at is not None and now >= st.fire_at:
            return [{"type": "fire_timer", "step_id": st.step_id, "fired_at": now}]
        return []

    if st.phase == P_WAITING_SIGNAL:
        sig = state.available_signal(step.signal_name or step.id)
        if sig is not None:
            return [{"type": "consume_signal", "step_id": st.step_id,
                     "signal_seq": sig["seq"], "name": sig["name"], "payload": sig["payload"]}]
        if st.deadline_at is not None and now >= st.deadline_at:
            return [{"type": "signal_timeout", "step_id": st.step_id,
                     "error": f"signal '{step.signal_name}' timeout"}]
        return []

    raise Conflict(f"步骤 {st.step_id} 处于意外相位 {st.phase}")


class Engine:
    def __init__(self, store: Store, registry: Registry, metrics: Metrics | None = None):
        self.store = store
        self.registry = registry
        self.metrics = metrics or NullMetrics()
        self._spec_cache: dict[tuple[str, int], WorkflowSpec] = {}

    # ---------------- 定义/规格 ----------------

    def spec_for(self, name: str, version: int) -> WorkflowSpec:
        key = (name, version)
        cached = self._spec_cache.get(key)
        if cached is not None:
            return cached
        _row, spec = self.registry.get_published(name, version)
        self._spec_cache[key] = spec
        return spec

    # ---------------- 读取 ----------------

    @staticmethod
    def _row_dict(row) -> dict:
        return {
            "id": row["id"],
            "workflow": row["workflow"],
            "version": row["version"],
            "status": row["status"],
            "input": loads(row["input"], {}),
            "output": loads(row["output"], None),
            "error": row["error"],
            "tags": loads(row["tags"], []),
            "seq": row["seq"],
            "idempotency_key": row["idempotency_key"],
            "created_at": row["created_at"],
            "updated_at": row["updated_at"],
            "finished_at": row["finished_at"],
            "next_due_at": row["next_due_at"],
        }

    def _row(self, c, iid: str):
        row = c.execute("SELECT * FROM instances WHERE id=?", (iid,)).fetchone()
        if row is None:
            raise NotFound(f"实例 {iid} 不存在")
        return row

    def _events(self, c, iid: str, since: int = 0) -> list[dict]:
        rows = c.execute(
            "SELECT seq, type, payload, ts FROM events WHERE instance_id=? AND seq>? ORDER BY seq",
            (iid, since),
        ).fetchall()
        return [{"seq": r["seq"], "type": r["type"], "payload": loads(r["payload"], {}),
                 "ts": r["ts"]} for r in rows]

    def state_of(self, iid: str) -> tuple[dict, InstanceState]:
        row = self._row(self.store.conn(), iid)
        spec = self.spec_for(row["workflow"], row["version"])
        events = self._events(self.store.conn(), iid)
        state = replay_definition(spec, events, iid, row["workflow"], row["version"])
        return self._row_dict(row), state

    def get_instance(self, iid: str, include_tasks: bool = True) -> dict:
        inst, state = self.state_of(iid)
        out = dict(inst)
        out["state"] = state.summary()
        out["signals"] = [{"seq": s["seq"], "name": s["name"], "payload": s["payload"],
                           "consumed": s["consumed"]} for s in state.signals]
        if include_tasks:
            rows = self.store.all(
                "SELECT id, step_id, kind, activity, attempt, status, visible_at, deadline_at,"
                " lease_owner, lease_expires_at, error FROM activity_tasks"
                " WHERE instance_id=? ORDER BY created_at DESC LIMIT 50", (iid,))
            out["tasks"] = [dict(r) for r in rows]
        return out

    def list_instances(self, status: str | None = None, workflow: str | None = None,
                       limit: int = 50) -> list[dict]:
        limit = min(max(limit, 1), 200)
        sql = ("SELECT id, workflow, version, status, error, tags, seq, created_at, updated_at,"
               " finished_at FROM instances WHERE 1=1")
        params: list[Any] = []
        if status:
            sql += " AND status=?"
            params.append(status)
        if workflow:
            sql += " AND workflow=?"
            params.append(workflow)
        sql += " ORDER BY created_at DESC LIMIT ?"
        params.append(limit)
        return [{
            "id": r["id"], "workflow": r["workflow"], "version": r["version"],
            "status": r["status"], "error": r["error"], "tags": loads(r["tags"], []),
            "seq": r["seq"], "created_at": r["created_at"], "updated_at": r["updated_at"],
            "finished_at": r["finished_at"],
        } for r in self.store.all(sql, tuple(params))]

    def history(self, iid: str, since: int = 0) -> dict:
        inst, _state = self.state_of(iid)
        rows = self.store.all(
            "SELECT seq, type, payload, ts FROM events WHERE instance_id=? AND seq>? ORDER BY seq",
            (iid, since))
        return {
            "instance_id": iid,
            "workflow": inst["workflow"],
            "version": inst["version"],
            "status": inst["status"],
            "events": [{"seq": r["seq"], "type": r["type"], "payload": loads(r["payload"], {}),
                        "ts": r["ts"]} for r in rows],
        }

    # ---------------- 事件落盘 ----------------

    def _append_events(self, c, iid: str, events: list[dict], now: float, start_seq: int) -> None:
        seq = start_seq
        for ev in events:
            seq += 1
            ev["seq"] = seq
            ev["ts"] = now
            c.execute(
                "INSERT INTO events(instance_id, seq, type, payload, ts) VALUES(?,?,?,?,?)",
                (iid, seq, ev["type"], dumps(ev["payload"]), now),
            )

    def _apply(self, c, inst_row, state: InstanceState, spec: WorkflowSpec,
               cmd: dict, now: float) -> list[dict]:
        """把一条命令翻译为事件（并产生任务行等副作用）。"""
        kind = cmd["type"]
        iid = inst_row["id"]

        if kind == "schedule_activity":
            self._insert_task(c, iid, cmd, "activity", now)
            self.metrics.inc("perennial_activities_scheduled_total")
            if cmd["attempt"] > 1:
                self.metrics.inc("perennial_activity_retries_total")
            return [{"type": "ActivityScheduled", "payload": {
                "step_id": cmd["step_id"], "activity": cmd["activity"],
                "attempt": cmd["attempt"], "input": cmd["input"],
                "visible_at": cmd["visible_at"], "deadline_at": cmd.get("deadline_at"),
            }}]

        if kind == "activity_timeout":
            c.execute(
                "UPDATE activity_tasks SET status='timedout', lease_owner=NULL, lease_expires_at=NULL,"
                " updated_at=? WHERE instance_id=? AND step_id=? AND kind='activity'"
                " AND status IN ('pending','leased')",
                (now, iid, cmd["step_id"]))
            self.metrics.inc("perennial_activity_timeouts_total")
            return [{"type": "ActivityTimedOut", "payload": {
                "step_id": cmd["step_id"], "attempt": cmd["attempt"],
                "error": "activity timeout"}}]

        if kind == "start_timer":
            return [{"type": "TimerStarted", "payload": {
                "step_id": cmd["step_id"], "fire_at": cmd["fire_at"]}}]

        if kind == "fire_timer":
            self.metrics.inc("perennial_timers_fired_total")
            return [{"type": "TimerFired", "payload": {
                "step_id": cmd["step_id"], "fired_at": cmd.get("fired_at", now)}}]

        if kind == "wait_signal":
            return [{"type": "SignalWaitStarted", "payload": {
                "step_id": cmd["step_id"], "name": cmd["name"],
                "deadline_at": cmd.get("deadline_at")}}]

        if kind == "consume_signal":
            self.metrics.inc("perennial_signals_consumed_total")
            return [{"type": "SignalConsumed", "payload": {
                "step_id": cmd["step_id"], "signal_seq": cmd["signal_seq"],
                "name": cmd["name"], "payload": cmd["payload"]}}]

        if kind == "signal_timeout":
            self.metrics.inc("perennial_signal_timeouts_total")
            return [{"type": "StepTimedOut", "payload": {
                "step_id": cmd["step_id"], "error": cmd["error"]}}]

        if kind == "skip_step":
            self.metrics.inc("perennial_steps_skipped_total")
            return [{"type": "StepSkipped", "payload": {
                "step_id": cmd["step_id"], "error": cmd["error"]}}]

        if kind == "begin_compensation":
            self.metrics.inc("perennial_compensations_started_total")
            return [
                {"type": "StepFailed", "payload": {"step_id": cmd["step_id"], "error": cmd["error"]}},
                {"type": "CompensationStarted", "payload": {
                    "step_id": cmd["step_id"], "error": cmd["error"], "cursor": cmd["cursor"]}},
            ]

        if kind == "schedule_compensation":
            self._insert_task(c, iid, cmd, "compensation", now)
            self.metrics.inc("perennial_compensation_tasks_total")
            return [{"type": "CompensationScheduled", "payload": {
                "step_id": cmd["step_id"], "activity": cmd["activity"],
                "attempt": cmd["attempt"], "visible_at": cmd["visible_at"]}}]

        if kind == "compensation_error":
            self.metrics.inc("perennial_compensations_failed_total")
            return [{"type": "CompensationFailed", "payload": {
                "step_id": cmd["step_id"], "attempt": cmd["attempt"], "error": cmd["error"]}}]

        if kind == "step_error":
            self.metrics.inc("perennial_steps_failed_total")
            return [{"type": "StepFailed", "payload": {
                "step_id": cmd["step_id"], "error": cmd["error"]}}]

        if kind == "complete":
            output = state.build_output()
            self.metrics.inc("perennial_workflows_completed_total")
            return [{"type": "WorkflowCompleted", "payload": {"output": output}}]

        if kind == "fail":
            self.metrics.inc("perennial_workflows_failed_total")
            if cmd.get("compensated"):
                self.metrics.inc("perennial_workflows_failed_after_compensation_total")
            else:
                self.metrics.inc("perennial_workflows_failed_no_compensation_total")
            return [{"type": "WorkflowFailed", "payload": {
                "step_id": cmd.get("step_id"), "error": cmd["error"],
                "compensated": bool(cmd.get("compensated"))}}]

        raise Conflict(f"未知命令 {kind}")

    def _insert_task(self, c, iid: str, cmd: dict, kind: str, now: float) -> None:
        tid = "task_" + uuid.uuid4().hex[:20]
        c.execute(
            "INSERT OR IGNORE INTO activity_tasks(id, instance_id, step_id, kind, activity, attempt,"
            " input, status, visible_at, deadline_at, created_at, updated_at)"
            " VALUES(?,?,?,?,?,?,?,'pending',?,?,?,?)",
            (tid, iid, cmd["step_id"], kind, cmd["activity"], cmd["attempt"],
             dumps(cmd["input"]), cmd["visible_at"], cmd.get("deadline_at"), now, now),
        )

    # ---------------- 推进 ----------------

    def _sync_instance(self, c, inst_row, state: InstanceState, now: float, old_seq: int) -> None:
        status = state.status
        finished_at = now if status in (COMPLETED, FAILED, CANCELED) else None
        cur = c.execute(
            "UPDATE instances SET status=?, output=?, error=?, tags=tags, seq=?, updated_at=?,"
            " finished_at=COALESCE(?, finished_at), next_due_at=? WHERE id=? AND seq=?",
            (status,
             dumps(state.output) if state.output is not None else None,
             state.error,
             state.seq if state.seq else old_seq,
             now, finished_at,
             state.next_due_at() if status == RUNNING else None,
             inst_row["id"], old_seq),
        )
        if cur.rowcount != 1:
            self.metrics.inc("perennial_decide_conflicts_total")
            raise Conflict("实例状态已被其他决策推进（seq 守卫失败）")

    def _advance_locked(self, c, inst_row, now: float) -> tuple[InstanceState, int]:
        """在已持有写事务的前提下把实例推进到稳定点。"""
        iid = inst_row["id"]
        spec = self.spec_for(inst_row["workflow"], inst_row["version"])
        state = replay_definition(spec, self._events(c, iid), iid,
                                  inst_row["workflow"], inst_row["version"])
        old_seq = inst_row["seq"]

        added = 0
        for _ in range(MAX_DECISIONS_PER_TXN):
            cmds = decide(state, spec, now)
            if not cmds:
                break
            new_events: list[dict] = []
            for cmd in cmds:
                new_events.extend(self._apply(c, inst_row, state, spec, cmd, now))
            if not new_events:
                break
            self._append_events(c, iid, new_events, now, state.seq)
            added += len(new_events)
            for ev in new_events:
                apply_event(state, ev)
        else:
            raise Conflict("决策循环未收敛")

        self._sync_instance(c, inst_row, state, now, old_seq)
        return state, added

    # ---------------- 实例生命周期 ----------------

    def start_instance(self, workflow: str, version: int | None = None, input_data: dict | None = None,
                       idempotency_key: str | None = None, tags: list[str] | None = None,
                       actor: str = "system") -> dict:
        input_data = input_data or {}
        if not isinstance(input_data, dict):
            raise SpecError("input 必须是对象")
        if len(dumps(input_data).encode("utf-8")) > MAX_INPUT_BYTES:
            raise SpecError(f"input 超过 {MAX_INPUT_BYTES} 字节上限")
        tags = tags or []
        if not isinstance(tags, list) or not all(isinstance(t, str) for t in tags):
            raise SpecError("tags 必须是字符串数组")

        row, _spec = self.registry.get_published(workflow, version)
        now = time.time()
        iid = "wf_" + uuid.uuid4().hex[:20]

        try:
            with self.store.write() as c:
                if idempotency_key:
                    dup = c.execute("SELECT id FROM instances WHERE idempotency_key=?",
                                    (idempotency_key,)).fetchone()
                    if dup is not None:
                        self.metrics.inc("perennial_start_idempotent_hits_total")
                        return {**self.get_instance(dup["id"]), "idempotent_replay": True}
                c.execute(
                    "INSERT INTO instances(id, workflow, version, status, input, output, error, tags,"
                    " seq, idempotency_key, created_at, updated_at, finished_at, next_due_at)"
                    " VALUES(?,?,?,'running',?,NULL,NULL,?,0,?,?,?,NULL,NULL)",
                    (iid, row["name"], row["version"], dumps(input_data), dumps(tags),
                     idempotency_key, now, now))
                self._append_events(c, iid, [{"type": "WorkflowStarted", "payload": {
                    "workflow": row["name"], "version": row["version"], "input": input_data,
                    "tags": tags}}], now, 0)
                self._advance_locked(c, self._row(c, iid), now)
                self.metrics.inc("perennial_workflows_started_total")
        except Exception as exc:  # noqa: BLE001 - 唯一键竞争退化为幂等读取
            if idempotency_key and "UNIQUE" in str(exc):
                dup = self.store.one("SELECT id FROM instances WHERE idempotency_key=?",
                                     (idempotency_key,))
                if dup is not None:
                    return {**self.get_instance(dup["id"]), "idempotent_replay": True}
            raise
        return self.get_instance(iid)

    def deliver_signal(self, iid: str, name: str, payload: Any = None) -> dict:
        if not isinstance(name, str) or not name:
            raise SpecError("signal 名称必填")
        now = time.time()
        with self.store.write() as c:
            inst_row = self._row(c, iid)
            if inst_row["status"] != RUNNING:
                raise Conflict(f"实例已处于 {inst_row['status']} 状态，无法接收信号")
            seq = c.execute("SELECT COALESCE(MAX(seq),0) FROM events WHERE instance_id=?",
                            (iid,)).fetchone()[0]
            self._append_events(c, iid, [{"type": "SignalReceived", "payload": {
                "name": name, "payload": payload}}], now, seq)
            inst_row = self._row(c, iid)
            self.metrics.inc("perennial_signals_received_total")
            self._advance_locked(c, inst_row, now)
        return self.get_instance(iid)

    def cancel(self, iid: str, reason: str = "canceled by user", actor: str = "system") -> dict:
        now = time.time()
        with self.store.write() as c:
            inst_row = self._row(c, iid)
            if inst_row["status"] == CANCELED:
                return self.get_instance(iid)
            if inst_row["status"] != RUNNING:
                raise Conflict(f"实例已处于 {inst_row['status']} 状态，无法取消")
            seq = c.execute("SELECT COALESCE(MAX(seq),0) FROM events WHERE instance_id=?",
                            (iid,)).fetchone()[0]
            self._append_events(c, iid, [{"type": "WorkflowCanceled", "payload": {
                "reason": reason, "actor": actor}}], now, seq)
            c.execute(
                "UPDATE activity_tasks SET status='canceled', lease_owner=NULL, lease_expires_at=NULL,"
                " updated_at=? WHERE instance_id=? AND status IN ('pending','leased')",
                (now, iid))
            self.metrics.inc("perennial_workflows_canceled_total")
            c.execute("UPDATE instances SET status='canceled', error=?, updated_at=?,"
                      " finished_at=?, next_due_at=NULL WHERE id=?",
                      (reason, now, now, iid))
        return self.get_instance(iid)

    # ---------------- 活动任务 ----------------

    def _requeue_expired(self, c, now: float, instance_id: str | None = None) -> int:
        sql = ("UPDATE activity_tasks SET status='pending', lease_owner=NULL, lease_expires_at=NULL,"
               " visible_at=?, updated_at=? WHERE status='leased' AND lease_expires_at IS NOT NULL"
               " AND lease_expires_at < ?")
        params: list[Any] = [now, now, now]
        if instance_id:
            sql += " AND instance_id=?"
            params.append(instance_id)
        cur = c.execute(sql, tuple(params))
        if cur.rowcount:
            self.metrics.inc("perennial_task_leases_expired_total", cur.rowcount)
        return cur.rowcount

    def poll_task(self, worker_id: str, lease_ms: int = 15000,
                  activities: list[str] | None = None, now: float | None = None) -> dict | None:
        """领取一个可见的活动任务。

        ``now`` 仅用于模拟时钟（测试 / 演练脚本），HTTP 层不会传入。
        """
        if not worker_id:
            raise SpecError("worker_id 必填")
        lease_ms = max(1000, min(int(lease_ms), 300000))
        now = now if now is not None else time.time()
        with self.store.write() as c:
            self._requeue_expired(c, now)
            sql = ("SELECT * FROM activity_tasks WHERE status='pending' AND visible_at<=?")
            params: list[Any] = [now]
            if activities:
                sql += " AND activity IN (%s)" % ",".join("?" * len(activities))
                params.extend(activities)
            sql += " ORDER BY visible_at ASC, created_at ASC LIMIT 1"
            row = c.execute(sql, tuple(params)).fetchone()
            if row is None:
                return None
            c.execute("UPDATE activity_tasks SET status='leased', lease_owner=?, lease_expires_at=?,"
                      " updated_at=? WHERE id=? AND status='pending'",
                      (worker_id, now + lease_ms / 1000.0, now, row["id"]))
        self.metrics.inc("perennial_tasks_leased_total")
        task = dict(row)
        task["input"] = loads(row["input"], {})
        task["status"] = "leased"
        task["lease_owner"] = worker_id
        task["lease_expires_at"] = now + lease_ms / 1000.0
        return task

    def heartbeat(self, task_id: str, worker_id: str, lease_ms: int = 15000) -> dict:
        now = time.time()
        lease_ms = max(1000, min(int(lease_ms), 300000))
        with self.store.write() as c:
            row = c.execute("SELECT * FROM activity_tasks WHERE id=?", (task_id,)).fetchone()
            if row is None:
                raise NotFound(f"任务 {task_id} 不存在")
            if row["status"] != "leased" or row["lease_owner"] != worker_id:
                raise LeaseExpired("任务租约已失效或已被其他 worker 持有")
            expires = now + lease_ms / 1000.0
            c.execute("UPDATE activity_tasks SET lease_expires_at=?, updated_at=? WHERE id=?",
                      (expires, now, task_id))
        return {"id": task_id, "lease_expires_at": expires}

    def report_task(self, task_id: str, worker_id: str, ok: bool,
                    result: Any = None, error: str | None = None) -> dict:
        now = time.time()
        with self.store.write() as c:
            row = c.execute("SELECT * FROM activity_tasks WHERE id=?", (task_id,)).fetchone()
            if row is None:
                raise NotFound(f"任务 {task_id} 不存在")
            if row["status"] in ("completed", "failed"):
                raise Conflict("任务已结束（重复上报）")
            if row["status"] == "timedout":
                raise Conflict("任务已超时，结果被丢弃")
            if row["status"] == "canceled":
                raise Conflict("实例已取消，任务作废")
            if row["status"] != "leased":
                raise Conflict(f"任务当前状态为 {row['status']}，不能上报")
            if row["lease_owner"] != worker_id:
                raise Conflict(f"租约由 {row['lease_owner']} 持有")
            if row["lease_expires_at"] is not None and row["lease_expires_at"] < now:
                self._requeue_expired(c, now, row["instance_id"])
                raise LeaseExpired("租约已过期，任务已被重新排队")

            inst_row = self._row(c, row["instance_id"])
            if inst_row["status"] != RUNNING:
                c.execute("UPDATE activity_tasks SET status='canceled', updated_at=? WHERE id=?",
                          (now, task_id))
                raise Conflict("实例已结束，任务作废")

            kind = row["kind"]
            if ok:
                c.execute("UPDATE activity_tasks SET status='completed', result=?, lease_owner=NULL,"
                          " lease_expires_at=NULL, updated_at=? WHERE id=?",
                          (dumps(result), now, task_id))
                etype = "ActivityCompleted" if kind == "activity" else "CompensationCompleted"
                payload = {"step_id": row["step_id"], "attempt": row["attempt"], "result": result}
                self.metrics.inc("perennial_activities_completed_total"
                                 if kind == "activity" else "perennial_compensations_completed_total")
            else:
                c.execute("UPDATE activity_tasks SET status='failed', error=?, lease_owner=NULL,"
                          " lease_expires_at=NULL, updated_at=? WHERE id=?",
                          ((error or "activity failed")[:500], now, task_id))
                etype = "ActivityFailed" if kind == "activity" else "CompensationFailed"
                payload = {"step_id": row["step_id"], "attempt": row["attempt"],
                           "error": error or "activity failed"}
                self.metrics.inc("perennial_activities_failed_total"
                                 if kind == "activity" else "perennial_compensations_failed_total")

            seq = c.execute("SELECT COALESCE(MAX(seq),0) FROM events WHERE instance_id=?",
                            (row["instance_id"],)).fetchone()[0]
            self._append_events(c, row["instance_id"], [{"type": etype, "payload": payload}], now, seq)
            inst_row = self._row(c, row["instance_id"])
            self._advance_locked(c, inst_row, now)
        return {"task_id": task_id, "instance_id": row["instance_id"],
                "instance": self.get_instance(row["instance_id"], include_tasks=False)}

    def list_tasks(self, status: str | None = None, limit: int = 50) -> list[dict]:
        sql = ("SELECT id, instance_id, step_id, kind, activity, attempt, status, visible_at,"
               " deadline_at, lease_owner, lease_expires_at, error, created_at FROM activity_tasks")
        params: list[Any] = []
        if status:
            sql += " WHERE status=?"
            params.append(status)
        sql += " ORDER BY created_at DESC LIMIT ?"
        params.append(min(max(limit, 1), 200))
        return [dict(r) for r in self.store.all(sql, tuple(params))]

    # ---------------- 巡检 ----------------

    def sweep(self, now: float | None = None, limit: int = 200) -> dict:
        now = now or time.time()
        stats = {"due_instances": 0, "events_added": 0, "leases_requeued": 0}
        due = self.store.all(
            "SELECT id FROM instances WHERE status='running' AND next_due_at IS NOT NULL"
            " AND next_due_at<=? ORDER BY next_due_at ASC LIMIT ?", (now, limit))
        for r in due:
            try:
                with self.store.write() as c:
                    inst_row = self._row(c, r["id"])
                    if inst_row["status"] != RUNNING:
                        continue
                    _state, added = self._advance_locked(c, inst_row, now)
                stats["due_instances"] += 1
                stats["events_added"] += added
            except Conflict:
                continue
        with self.store.write() as c:
            stats["leases_requeued"] = self._requeue_expired(c, now)
        return stats

    # ---------------- 概览 ----------------

    def overview(self) -> dict:
        by_status = {r["status"]: r["c"] for r in self.store.all(
            "SELECT status, COUNT(*) AS c FROM instances GROUP BY status")}
        tasks = {r["status"]: r["c"] for r in self.store.all(
            "SELECT status, COUNT(*) AS c FROM activity_tasks GROUP BY status")}
        definitions = self.store.scalar("SELECT COUNT(DISTINCT name) FROM definitions", (), 0)
        total_events = self.store.scalar("SELECT COUNT(*) FROM events", (), 0)
        running = by_status.get("running", 0)
        self.metrics.gauge("perennial_instances", running, status="running")
        self.metrics.gauge("perennial_tasks", tasks.get("pending", 0), status="pending")
        self.metrics.gauge("perennial_tasks", tasks.get("leased", 0), status="leased")
        return {
            "instances": {
                "total": sum(by_status.values()),
                "running": running,
                "completed": by_status.get("completed", 0),
                "failed": by_status.get("failed", 0),
                "canceled": by_status.get("canceled", 0),
            },
            "tasks": {
                "pending": tasks.get("pending", 0),
                "leased": tasks.get("leased", 0),
                "completed": tasks.get("completed", 0),
                "failed": tasks.get("failed", 0),
                "timedout": tasks.get("timedout", 0),
            },
            "definitions": definitions,
            "events": total_events,
            "audit": {"valid": self.registry.verify_audit()["valid"]},
        }

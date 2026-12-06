"""引擎行为测试：正常推进、重试、补偿、信号、定时器、取消。

这里用真实的 SQLite 文件库跑完整链路（不 mock 存储层），
因为大部分缺陷恰恰藏在"事件写入 + 状态投影"的交界处。
"""

from __future__ import annotations

import time

import pytest

from helpers import TWO_STEP, drain, phase_of, types_of
from perennial.errors import Conflict, NotFound


def test_happy_path_two_activities(env):
    env.publish("two", TWO_STEP)
    inst = env.start("two", {"x": 1})
    assert inst["status"] == "running"
    assert phase_of(inst, "a") == "activity_scheduled"

    task = env.engine.poll_task("w1")
    assert task["activity"] == "do_a"
    assert task["input"] == {"x": 1}

    env.engine.report_task(task["id"], "w1", True, {"y": 7})
    detail = env.engine.get_instance(inst["id"])
    assert phase_of(detail, "a") == "activity_done"
    assert phase_of(detail, "b") == "activity_scheduled"

    task2 = env.engine.poll_task("w1")
    assert task2["input"] == {"y": 7}
    out = env.engine.report_task(task2["id"], "w1", True, {"z": 2})
    assert out["instance"]["status"] == "completed"
    assert out["instance"]["output"]["result"] == {"z": 2}
    assert out["instance"]["output"]["steps"] == {"a": {"y": 7}, "b": {"z": 2}}


def test_history_is_append_only_and_monotonic(env):
    env.publish("two", TWO_STEP)
    inst = env.start("two", {"x": 1})
    drain(env.engine)
    hist = env.engine.history(inst["id"])
    seqs = [e["seq"] for e in hist["events"]]
    assert seqs == list(range(1, len(seqs) + 1))
    assert hist["events"][0]["type"] == "WorkflowStarted"
    assert hist["events"][-1]["type"] == "WorkflowCompleted"

    partial = env.engine.history(inst["id"], since=3)
    assert partial["events"][0]["seq"] == 4


def test_replay_is_deterministic(env):
    env.publish("two", TWO_STEP)
    inst = env.start("two", {"x": 5})
    drain(env.engine)
    first = env.engine.get_instance(inst["id"])["state"]
    second = env.engine.state_of(inst["id"])[1].summary()
    assert first == second


def test_retry_with_backoff_then_success(env):
    spec = {"steps": [{"id": "a", "activity": "do_a",
                       "retry": {"max_attempts": 3, "initial_backoff_ms": 50,
                                 "max_backoff_ms": 200}}]}
    env.publish("retry", spec)
    inst = env.start("retry")

    task = env.engine.poll_task("w1")
    env.engine.report_task(task["id"], "w1", False, None, "boom-1")
    detail = env.engine.get_instance(inst["id"])
    assert detail["status"] == "running"
    # 失败后同一事务里就把下一次尝试排上了（phase 直接回到 activity_scheduled）
    assert phase_of(detail, "a") == "activity_scheduled"
    assert detail["state"]["steps"][0]["attempts"] == 2

    # 退避窗口内不应被领取
    assert env.engine.poll_task("w1") is None
    time.sleep(0.08)

    task2 = env.engine.poll_task("w1")
    assert task2["attempt"] == 2
    env.engine.report_task(task2["id"], "w1", False, None, "boom-2")
    time.sleep(0.15)

    task3 = env.engine.poll_task("w1")
    assert task3["attempt"] == 3
    out = env.engine.report_task(task3["id"], "w1", True, {"ok": True})
    assert out["instance"]["status"] == "completed"

    types = types_of(env.engine, inst["id"])
    assert types.count("ActivityFailed") == 2
    assert types.count("ActivityScheduled") == 3


def test_retry_exhausted_runs_compensation(env):
    spec = {"steps": [
        {"id": "a", "activity": "do_a", "compensate": "undo_a"},
        {"id": "b", "activity": "do_b", "retry": {"max_attempts": 2, "initial_backoff_ms": 1}},
        {"id": "c", "activity": "do_c"},
    ]}
    env.publish("saga", spec)
    inst = env.start("saga")

    t = env.engine.poll_task("w1")
    env.engine.report_task(t["id"], "w1", True, {"step": "a"})

    for _attempt in (1, 2):
        t = env.engine.poll_task("w1")
        assert t["activity"] == "do_b"
        env.engine.report_task(t["id"], "w1", False, None, "payment declined")
        time.sleep(0.01)

    detail = env.engine.get_instance(inst["id"])
    assert detail["status"] == "running"
    assert detail["state"]["compensating"] is True
    assert phase_of(detail, "b") == "failed"

    comp = env.engine.poll_task("w1")
    assert comp["activity"] == "undo_a"
    assert comp["kind"] == "compensation"
    assert comp["input"]["result"] == {"step": "a"}
    assert comp["input"]["error"] == "payment declined"

    out = env.engine.report_task(comp["id"], "w1", True, {"released": True})
    assert out["instance"]["status"] == "failed"
    assert "payment declined" in out["instance"]["error"]
    assert phase_of(out["instance"], "a") == "compensated"

    types = types_of(env.engine, inst["id"])
    assert "CompensationStarted" in types
    assert types[-1] == "WorkflowFailed"


def test_compensation_runs_in_reverse_order(env):
    spec = {"steps": [
        {"id": "a", "activity": "do_a", "compensate": "undo_a"},
        {"id": "b", "activity": "do_b", "compensate": "undo_b"},
        {"id": "c", "activity": "do_c"},
    ]}
    env.publish("saga2", spec)
    env.start("saga2")
    for step in ("a", "b"):
        t = env.engine.poll_task("w1")
        env.engine.report_task(t["id"], "w1", True, {"step": step})

    t = env.engine.poll_task("w1")
    env.engine.report_task(t["id"], "w1", False, None, "c failed")

    first = env.engine.poll_task("w1")
    assert first["activity"] == "undo_b"
    env.engine.report_task(first["id"], "w1", False, None, "refund provider down")
    second = env.engine.poll_task("w1")
    assert second["activity"] == "undo_a"
    out = env.engine.report_task(second["id"], "w1", True, {})

    detail = out["instance"]
    assert detail["status"] == "failed"
    assert phase_of(detail, "b") == "compensation_failed"
    assert phase_of(detail, "a") == "compensated"


def test_on_error_continue_skips_step(env):
    spec = {"steps": [
        {"id": "a", "activity": "do_a", "on_error": "continue", "retry": {"max_attempts": 1}},
        {"id": "b", "activity": "do_b"},
    ]}
    env.publish("skip", spec)
    inst = env.start("skip")

    t = env.engine.poll_task("w1")
    env.engine.report_task(t["id"], "w1", False, None, "optional call failed")
    detail = env.engine.get_instance(inst["id"])
    assert phase_of(detail, "a") == "skipped"
    assert detail["status"] == "running"

    t2 = env.engine.poll_task("w1")
    assert t2["activity"] == "do_b"
    out = env.engine.report_task(t2["id"], "w1", True, {"ok": 1})
    assert out["instance"]["status"] == "completed"
    assert "StepSkipped" in types_of(env.engine, inst["id"])


def test_activity_timeout_triggers_retry(env):
    spec = {"steps": [{"id": "a", "activity": "do_a", "timeout_ms": 500,
                       "retry": {"max_attempts": 2, "initial_backoff_ms": 1}}]}
    env.publish("timeout", spec)
    inst = env.start("timeout")
    env.engine.poll_task("w1")  # 领取但不上报（模拟 worker 卡死）

    future = time.time() + 1.0
    stats = env.engine.sweep(now=future)
    assert stats["due_instances"] == 1

    detail = env.engine.get_instance(inst["id"])
    assert detail["state"]["steps"][0]["attempts"] == 2
    assert "ActivityTimedOut" in types_of(env.engine, inst["id"])
    task = env.engine.poll_task("w2", now=future + 0.01)
    assert task is not None and task["attempt"] == 2


def test_timer_step_waits_until_due(env):
    spec = {"steps": [{"id": "t", "type": "timer", "duration_ms": 100},
                      {"id": "a", "activity": "do_a"}]}
    env.publish("timer", spec)
    inst = env.start("timer")
    assert phase_of(inst, "t") == "timer_scheduled"
    assert env.engine.poll_task("w1") is None  # 定时器未到期，没有活动任务

    env.engine.sweep(now=time.time() - 1)
    assert env.engine.get_instance(inst["id"])["status"] == "running"

    future = time.time() + 1
    env.engine.sweep(now=future)
    detail = env.engine.get_instance(inst["id"])
    assert phase_of(detail, "t") == "timer_fired"
    assert detail["state"]["steps"][1]["phase"] == "activity_scheduled"
    assert env.engine.poll_task("w1", now=future)["activity"] == "do_a"


def test_signal_unblocks_instance(env):
    spec = {"steps": [
        {"id": "a", "activity": "do_a"},
        {"id": "approve", "type": "signal", "signal_name": "risk_approval",
         "signal_timeout_ms": 30000},
        {"id": "b", "activity": "do_b", "input": {"approved": "${steps.approve.result.approved}"}},
    ]}
    env.publish("approval", spec)
    inst = env.start("approval")
    t = env.engine.poll_task("w1")
    env.engine.report_task(t["id"], "w1", True, {"ok": 1})

    detail = env.engine.get_instance(inst["id"])
    assert phase_of(detail, "approve") == "waiting_signal"

    env.engine.deliver_signal(inst["id"], "risk_approval", {"approved": True})
    detail = env.engine.get_instance(inst["id"])
    assert phase_of(detail, "approve") == "signal_done"
    task = env.engine.poll_task("w1")
    assert task["activity"] == "do_b"
    assert task["input"] == {"approved": True}


def test_signal_is_buffered_before_step_is_active(env):
    spec = {"steps": [
        {"id": "a", "activity": "do_a"},
        {"id": "s", "type": "signal", "signal_name": "early", "signal_timeout_ms": 30000},
    ]}
    env.publish("early", spec)
    inst = env.start("early")

    # 步骤还没轮到就已经收到信号，必须缓存下来而不是丢弃
    env.engine.deliver_signal(inst["id"], "early", {"v": 1})
    assert phase_of(env.engine.get_instance(inst["id"]), "s") == "pending"

    t = env.engine.poll_task("w1")
    env.engine.report_task(t["id"], "w1", True, {})
    detail = env.engine.get_instance(inst["id"])
    assert phase_of(detail, "s") == "signal_done"
    assert detail["status"] == "completed"
    assert detail["output"]["result"] == {"v": 1}
    assert detail["signals"][0]["consumed"] is True


def test_signal_timeout_falls_through_with_on_error_continue(env):
    spec = {"steps": [
        {"id": "s", "type": "signal", "signal_name": "never", "signal_timeout_ms": 1000,
         "on_error": "continue"},
        {"id": "b", "activity": "do_b"},
    ]}
    env.publish("stimeout", spec)
    inst = env.start("stimeout")
    assert phase_of(inst, "s") == "waiting_signal"

    future = time.time() + 2
    env.engine.sweep(now=future)
    detail = env.engine.get_instance(inst["id"])
    assert phase_of(detail, "s") == "skipped"
    assert detail["status"] == "running"
    assert env.engine.poll_task("w1", now=future)["activity"] == "do_b"


def test_signal_timeout_without_continue_fails_workflow(env):
    spec = {"steps": [
        {"id": "s", "type": "signal", "signal_name": "never", "signal_timeout_ms": 500},
    ]}
    env.publish("sfail", spec)
    inst = env.start("sfail")
    env.engine.sweep(now=time.time() + 1)
    detail = env.engine.get_instance(inst["id"])
    assert detail["status"] == "failed"
    assert "timeout" in detail["error"]


def test_cancel_stops_instance_and_voids_tasks(env):
    env.publish("two", TWO_STEP)
    inst = env.start("two", {"x": 1})
    task = env.engine.poll_task("w1")
    env.engine.cancel(inst["id"], "用户取消")

    detail = env.engine.get_instance(inst["id"])
    assert detail["status"] == "canceled"
    assert detail["error"] == "用户取消"
    with pytest.raises(Conflict):
        env.engine.report_task(task["id"], "w1", True, {"late": True})
    with pytest.raises(Conflict):
        env.engine.deliver_signal(inst["id"], "x", {})


def test_cancel_is_idempotent(env):
    env.publish("two", TWO_STEP)
    inst = env.start("two", {"x": 1})
    first = env.engine.cancel(inst["id"])
    second = env.engine.cancel(inst["id"])
    assert first["status"] == second["status"] == "canceled"
    assert types_of(env.engine, inst["id"]).count("WorkflowCanceled") == 1


def test_output_from_selects_single_step_result(env):
    spec = {"output_from": "b", "steps": [
        {"id": "a", "activity": "do_a"},
        {"id": "b", "activity": "do_b"},
    ]}
    env.publish("out", spec)
    inst = env.start("out")
    drain(env.engine)
    assert env.engine.get_instance(inst["id"])["output"]["ok"] == "do_b"


def test_unknown_instance_raises_not_found(env):
    with pytest.raises(NotFound):
        env.engine.get_instance("wf_missing")
    with pytest.raises(NotFound):
        env.engine.history("wf_missing")


def test_start_uses_latest_published_version(env):
    env.publish("two", TWO_STEP)
    first = env.start("two", {"x": 1})
    env.registry.save_draft("two", {
        "steps": [{"id": "a", "activity": "do_a"},
                  {"id": "b", "activity": "do_b"},
                  {"id": "c", "activity": "do_c"}]})
    env.registry.publish("two")
    second = env.start("two", {"x": 1})
    assert first["version"] == 1
    assert second["version"] == 2
    # 在途实例仍按 v1 的步骤数执行
    assert len(env.engine.get_instance(first["id"])["state"]["steps"]) == 2
    assert len(env.engine.get_instance(second["id"])["state"]["steps"]) == 3

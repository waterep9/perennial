"""测试用的小工具（独立模块，避免直接 import conftest）。"""

from __future__ import annotations

import json

TWO_STEP = {
    "steps": [
        {"id": "a", "type": "activity", "activity": "do_a", "input": {"x": "${input.x}"}},
        {"id": "b", "type": "activity", "activity": "do_b", "input": {"y": "${steps.a.result.y}"}},
    ]
}


def drain(engine, worker="w1", limit=20, now=None):
    """把当前可领取的任务全部执行完（成功上报）。

    返回值里同时给出 ``ok`` 与 ``y``，让 TWO_STEP 里
    ``${steps.a.result.y}`` 这类占位符有东西可解析。
    """
    seen = []
    for _ in range(limit):
        task = engine.poll_task(worker, lease_ms=30000, now=now)
        if task is None:
            break
        seen.append(task)
        engine.report_task(task["id"], worker, True,
                           {"ok": task["activity"], "y": len(seen)}, None)
    return seen


def events_of(engine, iid):
    return engine.history(iid)["events"]


def types_of(engine, iid):
    return [e["type"] for e in events_of(engine, iid)]


def phase_of(instance, step_id):
    for s in instance["state"]["steps"]:
        if s["step_id"] == step_id:
            return s["phase"]
    raise KeyError(step_id)


def jdump(value) -> str:
    return json.dumps(value, ensure_ascii=False)

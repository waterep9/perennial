"""演示脚本与内置 worker 的集成测试。

这部分保证"README 里的 5 分钟上手路径"真的能跑通——
演示脚本是项目最容易被忽略、也最容易腐烂的地方。
"""

from __future__ import annotations

import os
import time

from perennial.demo import demo_worker_loop, run_activity, seed_demo


def drain_until_quiet(env, rounds=120):
    for _ in range(rounds):
        env.engine.sweep()
        stats = demo_worker_loop(env.engine, "demo-w1", once=True)
        if stats["idle"]:
            pending = env.store.scalar(
                "SELECT COUNT(*) FROM activity_tasks WHERE status IN ('pending','leased')")
            # 仍有卡在定时器/信号上的实例时，pending 为 0 也算跑完
            if pending == 0:
                time.sleep(0.35)  # 让 300ms 的 settle 定时器到期
                env.engine.sweep()
                if env.store.scalar(
                        "SELECT COUNT(*) FROM activity_tasks WHERE status IN ('pending','leased')") == 0:
                    return
            else:
                time.sleep(0.15)
    raise AssertionError("演示在预期轮次内没有跑完")


def test_seed_creates_definitions_instances_and_token(env):
    info = seed_demo(env.engine, env.registry, env.config)
    assert info["definitions"] == ["order_fulfillment@1", "statement_reconcile@1"]
    assert len(info["instances"]) == 5
    assert os.path.exists(env.config.token_file)
    token = open(env.config.token_file, encoding="utf-8").read().strip()
    assert env.registry.lookup_key(token) is not None


def test_seed_is_idempotent(env):
    first = seed_demo(env.engine, env.registry, env.config)
    second = seed_demo(env.engine, env.registry, env.config)
    # 幂等键命中时引擎返回既有实例，所以拿到的仍是同一批 ID，但不会新建
    assert sorted(second["instances"]) == sorted(first["instances"])
    assert env.store.scalar("SELECT COUNT(*) FROM instances") == len(first["instances"])
    # 定义内容未变，也不会产生新版本
    assert env.registry.head_version("order_fulfillment") == 1


def test_demo_worker_runs_full_lifecycle(env):
    seed_demo(env.engine, env.registry, env.config)
    drain_until_quiet(env)

    by_status: dict[str, int] = {}
    for inst in env.engine.list_instances(limit=20):
        by_status[inst["status"]] = by_status.get(inst["status"], 0) + 1

    assert by_status.get("completed", 0) == 2      # 正常订单 + 对账
    assert by_status.get("failed", 0) == 2         # 库存不足 / 发货被拦截
    assert by_status.get("running", 0) == 1        # 等人审批

    events = []
    for inst in env.engine.list_instances(status="failed"):
        events.extend(e["type"] for e in env.engine.history(inst["id"])["events"])
    assert "CompensationStarted" in events
    assert "CompensationCompleted" in events
    assert "WorkflowFailed" in events


def test_run_activity_rejects_unknown_activity():
    import pytest

    from perennial.demo import ActivityError
    with pytest.raises(ActivityError):
        run_activity("nope", {})


def test_run_activity_strips_compensation_envelope():
    # 补偿任务的入参是 {input, result, error}，业务函数只接受自己的参数
    assert run_activity("refund_card", {"input": {}, "result": {"txn": "T1"}, "error": "x"}) == \
        {"refunded": "unknown"}
    assert run_activity("release_stock", {"result": {"reservation": "R1"}}) == {"released": "unknown"}


def test_validate_order_rejects_bad_payload():
    import pytest

    from perennial.demo import ActivityError
    with pytest.raises(ActivityError):
        run_activity("validate_order", {"order": {"id": "x"}})

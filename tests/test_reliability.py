"""可靠性测试：租约回收、重复上报、并发决策、幂等启动、审计链防篡改。"""

from __future__ import annotations

import hashlib
import threading
import time

import pytest

from helpers import TWO_STEP, phase_of
from perennial.errors import Conflict, LeaseExpired, PerennialError, SpecError
from perennial.registry import Registry
from perennial.security import TokenBucket
from perennial.store import Store


def test_expired_lease_is_reclaimed_and_late_report_rejected(env):
    env.publish("two", TWO_STEP)
    inst = env.start("two", {"x": 1})
    task = env.engine.poll_task("w1", lease_ms=1000)

    # 直接把租约时间改到过去，模拟 worker 卡死
    with env.store.write() as c:
        c.execute("UPDATE activity_tasks SET lease_expires_at=? WHERE id=?",
                  (time.time() - 5, task["id"]))

    stats = env.engine.sweep()
    assert stats["leases_requeued"] == 1

    with pytest.raises(Conflict):
        env.engine.report_task(task["id"], "w1", True, {"late": True})

    # 任务回到 pending，可被其他 worker 领取（attempt 不变，避免无限放大）
    again = env.engine.poll_task("w2")
    assert again["id"] == task["id"]
    assert again["attempt"] == 1
    assert again["lease_owner"] == "w2"
    out = env.engine.report_task(again["id"], "w2", True, {"ok": True, "y": 1})
    assert out["instance"]["status"] == "running"
    assert out["instance_id"] == inst["id"]

    tail = env.engine.poll_task("w2")
    final = env.engine.report_task(tail["id"], "w2", True, {"ok": "b"})
    assert final["instance"]["status"] == "completed"


def test_report_after_lease_expired_without_sweep_is_lease_error(env):
    env.publish("two", TWO_STEP)
    env.start("two", {"x": 1})
    task = env.engine.poll_task("w1", lease_ms=1000)
    with env.store.write() as c:
        c.execute("UPDATE activity_tasks SET lease_expires_at=? WHERE id=?",
                  (time.time() - 5, task["id"]))
    with pytest.raises(LeaseExpired):
        env.engine.report_task(task["id"], "w1", True, {"late": True})


def test_heartbeat_extends_lease(env):
    env.publish("two", TWO_STEP)
    env.start("two", {"x": 1})
    task = env.engine.poll_task("w1", lease_ms=1000)
    assert task is not None
    first = env.engine.heartbeat(task["id"], "w1", lease_ms=60000)
    assert first["lease_expires_at"] > time.time() + 30
    with pytest.raises(LeaseExpired):
        env.engine.heartbeat(task["id"], "w2")


def test_concurrent_complete_only_one_wins(env):
    env.publish("two", TWO_STEP)
    env.start("two", {"x": 1})
    task = env.engine.poll_task("w1", lease_ms=30000)

    results: list[str] = []
    lock = threading.Lock()
    barrier = threading.Barrier(2)

    def worker():
        barrier.wait()
        try:
            env.engine.report_task(task["id"], "w1", True, {"ok": True, "y": 1})
            with lock:
                results.append("ok")
        except PerennialError as exc:
            with lock:
                results.append(type(exc).__name__)

    threads = [threading.Thread(target=worker) for _ in range(2)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=10)

    assert results.count("ok") == 1
    assert results.count("Conflict") == 1


def test_concurrent_start_with_same_key_creates_one_instance(env):
    env.publish("two", TWO_STEP)

    created: list[str] = []
    lock = threading.Lock()
    barrier = threading.Barrier(4)

    def starter():
        barrier.wait()
        inst = env.engine.start_instance("two", None, {"x": 1}, idempotency_key="race-1")
        with lock:
            created.append(inst["id"])

    threads = [threading.Thread(target=starter) for _ in range(4)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=15)

    assert len(set(created)) == 1
    assert env.store.scalar("SELECT COUNT(*) FROM instances") == 1
    # 只有一个工作流启动事件，说明没有重复启动
    assert env.store.scalar("SELECT COUNT(*) FROM events WHERE type='WorkflowStarted'") == 1


def test_decision_conflict_guard_detects_stale_seq(env):
    env.publish("two", TWO_STEP)
    inst = env.start("two", {"x": 1})
    row = env.store.one("SELECT * FROM instances WHERE id=?", (inst["id"],))
    stale = dict(row)
    stale["seq"] = row["seq"] + 10  # 伪造一个"别人已经推进过"的版本号

    state = env.engine.state_of(inst["id"])[1]
    with env.store.write() as c:
        with pytest.raises(Conflict):
            env.engine._sync_instance(c, stale, state, time.time(), stale["seq"])


def test_input_size_guard(env):
    env.publish("two", TWO_STEP)
    with pytest.raises(SpecError):
        env.engine.start_instance("two", None, {"blob": "x" * (70 * 1024)})


def test_input_must_be_object(env):
    env.publish("two", TWO_STEP)
    with pytest.raises(SpecError):
        env.engine.start_instance("two", None, ["not", "a", "dict"])


def test_token_bucket_refills():
    bucket = TokenBucket(capacity=2, refill_per_sec=1.0)
    assert bucket.allow("k")[0] is True
    assert bucket.allow("k")[0] is True
    ok, retry_after = bucket.allow("k")
    assert ok is False
    assert retry_after > 0
    # 另一个 key 有自己的桶
    assert bucket.allow("other")[0] is True
    # 时间推进后恢复
    assert bucket.allow("k", now=time.time() + 2.0)[0] is True


def test_disabled_limiter_allows_everything():
    bucket = TokenBucket(capacity=1, refill_per_sec=0)
    for _ in range(10):
        assert bucket.allow("k")[0] is True


def test_audit_chain_detects_tampering(env):
    registry = env.registry
    registry.save_draft("two", TWO_STEP)
    registry.publish("two")
    assert registry.verify_audit()["valid"] is True

    with env.store.write() as c:
        c.execute("UPDATE audit SET detail=replace(detail, 'two', 'hacked') WHERE action='definition.publish'")

    result = registry.verify_audit()
    assert result["valid"] is False
    assert result["broken_at"] >= 1


def test_audit_chain_links_by_prev_hash(env):
    registry = env.registry
    registry.save_draft("two", TWO_STEP)
    registry.publish("two")
    rows = env.store.all("SELECT prev_hash, hash FROM audit ORDER BY id ASC")
    assert len(rows) >= 2
    assert rows[0]["prev_hash"] == "genesis"
    for prev, cur in zip(rows, rows[1:]):
        assert cur["prev_hash"] == prev["hash"]


def test_published_definition_is_immutable(env):
    env.publish("two", TWO_STEP)
    v1 = env.registry.get("two", 1)
    env.registry.save_draft("two", {"steps": [{"id": "only", "activity": "x"}]})
    assert env.registry.get("two", 1)["spec"] == v1["spec"]
    env.registry.publish("two")
    # 已发布的历史版本不能再发布
    with pytest.raises(Conflict):
        env.registry.publish("two", 1)
    assert env.registry.head_version("two") == 2


def test_saving_identical_draft_is_idempotent(env):
    env.registry.save_draft("two", TWO_STEP)
    env.registry.save_draft("two", TWO_STEP)
    assert env.registry.versions("two")[0]["version"] == 1


def test_key_is_stored_hashed(env):
    created = env.registry.create_key("svc", ["instances:read"])
    raw = env.store.one("SELECT digest FROM api_keys WHERE id=?", (created["id"],))["digest"]
    assert raw == hashlib.sha256(created["key"].encode()).hexdigest()
    assert created["key"] not in raw
    assert env.registry.lookup_key(created["key"])["id"] == created["id"]
    env.registry.revoke_key(created["id"])
    assert env.registry.lookup_key(created["key"]) is None


def test_registry_rejects_unknown_scope(env):
    with pytest.raises(SpecError):
        env.registry.create_key("bad", ["root"])


def test_store_schema_is_created_once(tmp_path):
    path = str(tmp_path / "x.db")
    Store(path)
    store = Store(path)
    assert store.scalar("SELECT value FROM meta WHERE key='schema_version'") == "1"


def test_phase_transitions_after_retry(env):
    spec = {"steps": [{"id": "a", "activity": "do_a",
                       "retry": {"max_attempts": 2, "initial_backoff_ms": 1}}]}
    env.publish("r", spec)
    registry = Registry(env.store)
    assert registry.get("r")["status"] == "published"
    env.start("r")
    task = env.engine.poll_task("w1")
    env.engine.report_task(task["id"], "w1", False, None, "x")
    time.sleep(0.02)
    task2 = env.engine.poll_task("w1")
    out = env.engine.report_task(task2["id"], "w1", True, {"done": 1})
    assert phase_of(out["instance"], "a") == "activity_done"
    assert out["instance"]["status"] == "completed"

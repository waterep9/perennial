"""HTTP 层测试：鉴权、作用域、参数校验、端到端 worker 链路。"""

from __future__ import annotations

from fastapi.testclient import TestClient

from helpers import TWO_STEP
from perennial.app import create_app
from perennial.config import Config
from perennial.registry import ALL_SCOPES


def test_health_without_auth(api):
    assert api.get("/healthz").json() == {"ok": True}


def test_missing_key_is_401(api):
    resp = api.get("/api/instances", headers={"Authorization": ""})
    assert resp.status_code == 401
    assert resp.json()["error"]["code"] == "unauthorized"


def test_invalid_key_is_401(api):
    resp = api.get("/api/instances", headers={"Authorization": "Bearer pk_nope"})
    assert resp.status_code == 401


def test_scope_is_enforced(api, env):
    read_only = env.registry.create_key("reader", ["instances:read"])["key"]
    headers = {"Authorization": f"Bearer {read_only}"}

    assert api.get("/api/instances", headers=headers).status_code == 200
    denied = api.post("/api/definitions", json={"name": "x", "spec": TWO_STEP}, headers=headers)
    assert denied.status_code == 403
    assert "defs:write" in denied.json()["error"]["message"]


def test_definition_lifecycle(api):
    created = api.post("/api/definitions", json={"name": "flow", "spec": TWO_STEP})
    assert created.status_code == 200
    assert created.json()["definition"]["status"] == "draft"

    published = api.post("/api/definitions/flow/publish")
    assert published.status_code == 200
    assert published.json()["definition"]["version"] == 1
    assert published.json()["definition"]["status"] == "published"

    # 幂等发布
    again = api.post("/api/definitions/flow/publish?version=1")
    assert again.status_code == 200
    assert again.json()["definition"]["version"] == 1

    listed = api.get("/api/definitions").json()["items"]
    assert listed[0]["name"] == "flow"
    assert listed[0]["head_version"] == 1

    versions = api.get("/api/definitions/flow/versions").json()["versions"]
    assert [v["version"] for v in versions] == [1]


def test_invalid_spec_returns_422(api):
    resp = api.post("/api/definitions", json={"name": "bad", "spec": {"steps": []}})
    assert resp.status_code == 422
    assert resp.json()["error"]["code"] == "spec_invalid"


def test_invalid_definition_name(api):
    resp = api.post("/api/definitions", json={"name": "有 空格", "spec": TWO_STEP})
    assert resp.status_code == 422


def test_start_instance_requires_published(api):
    api.post("/api/definitions", json={"name": "draft_only", "spec": TWO_STEP})
    resp = api.post("/api/instances", json={"workflow": "draft_only"})
    assert resp.status_code == 409
    assert "尚未发布" in resp.json()["error"]["message"]


def test_full_worker_flow_over_http(api):
    api.post("/api/definitions", json={"name": "flow", "spec": TWO_STEP})
    api.post("/api/definitions/flow/publish")

    started = api.post("/api/instances", json={"workflow": "flow", "input": {"x": 3}})
    assert started.status_code == 201
    iid = started.json()["instance"]["id"]

    task = api.post("/api/worker/poll", json={"worker_id": "w1"}).json()["task"]
    assert task["activity"] == "do_a"
    assert "input" in task

    done = api.post(f"/api/tasks/{task['id']}/complete",
                    json={"worker_id": "w1", "result": {"y": 9}})
    assert done.status_code == 200
    assert done.json()["instance"]["state"]["steps"][0]["phase"] == "activity_done"

    task2 = api.post("/api/worker/poll", json={"worker_id": "w1"}).json()["task"]
    assert task2["input"] == {"y": 9}
    api.post(f"/api/tasks/{task2['id']}/complete",
             json={"worker_id": "w1", "result": {"z": 1}})

    detail = api.get(f"/api/instances/{iid}").json()["instance"]
    assert detail["status"] == "completed"
    assert detail["output"]["result"] == {"z": 1}

    hist = api.get(f"/api/instances/{iid}/history").json()
    assert hist["events"][-1]["type"] == "WorkflowCompleted"

    state = api.get(f"/api/instances/{iid}/state").json()
    assert state["state"]["status"] == "completed"


def test_poll_returns_null_when_queue_empty(api):
    assert api.post("/api/worker/poll", json={"worker_id": "idle"}).json()["task"] is None


def test_duplicate_complete_is_409(api):
    api.post("/api/definitions", json={"name": "flow", "spec": TWO_STEP})
    api.post("/api/definitions/flow/publish")
    api.post("/api/instances", json={"workflow": "flow", "input": {"x": 1}})
    task = api.post("/api/worker/poll", json={"worker_id": "w1"}).json()["task"]
    body = {"worker_id": "w1", "result": {"y": 1}}
    first = api.post(f"/api/tasks/{task['id']}/complete", json=body)
    assert first.status_code == 200
    second = api.post(f"/api/tasks/{task['id']}/complete", json=body)
    assert second.status_code == 409


def test_wrong_worker_cannot_report(api):
    api.post("/api/definitions", json={"name": "flow", "spec": TWO_STEP})
    api.post("/api/definitions/flow/publish")
    api.post("/api/instances", json={"workflow": "flow", "input": {"x": 1}})
    task = api.post("/api/worker/poll", json={"worker_id": "w1"}).json()["task"]
    resp = api.post(f"/api/tasks/{task['id']}/complete", json={"worker_id": "w2", "result": 1})
    assert resp.status_code == 409
    assert "租约" in resp.json()["error"]["message"]


def test_idempotent_start_returns_same_instance(api):
    api.post("/api/definitions", json={"name": "flow", "spec": TWO_STEP})
    api.post("/api/definitions/flow/publish")
    body = {"workflow": "flow", "input": {"x": 1}, "idempotency_key": "k-1"}
    first = api.post("/api/instances", json=body).json()["instance"]
    second = api.post("/api/instances", json=body)
    # 幂等命中时不会重复创建（仓库语义上是 201 + 同一实例）
    assert second.json()["instance"]["id"] == first["id"]
    assert second.json()["instance"]["idempotent_replay"] is True
    assert len(api.get("/api/instances").json()["items"]) == 1


def test_signal_and_cancel_endpoints(api):
    spec = {"steps": [
        {"id": "s", "type": "signal", "signal_name": "go", "signal_timeout_ms": 60000},
    ]}
    api.post("/api/definitions", json={"name": "sig", "spec": spec})
    api.post("/api/definitions/sig/publish")
    iid = api.post("/api/instances", json={"workflow": "sig"}).json()["instance"]["id"]

    delivered = api.post(f"/api/instances/{iid}/signals",
                         json={"name": "go", "payload": {"ok": True}})
    assert delivered.status_code == 200
    assert delivered.json()["instance"]["status"] == "completed"

    iid2 = api.post("/api/instances", json={"workflow": "sig"}).json()["instance"]["id"]
    canceled = api.post(f"/api/instances/{iid2}/cancel?reason=stop")
    assert canceled.status_code == 200
    assert canceled.json()["instance"]["status"] == "canceled"


def test_list_instances_filters(api):
    api.post("/api/definitions", json={"name": "flow", "spec": TWO_STEP})
    api.post("/api/definitions/flow/publish")
    for _ in range(3):
        api.post("/api/instances", json={"workflow": "flow", "input": {"x": 1}})
    assert len(api.get("/api/instances").json()["items"]) == 3
    assert len(api.get("/api/instances?status=running").json()["items"]) == 3
    assert api.get("/api/instances?workflow=nope").json()["items"] == []


def test_overview_and_metrics(api):
    api.post("/api/definitions", json={"name": "flow", "spec": TWO_STEP})
    api.post("/api/definitions/flow/publish")
    api.post("/api/instances", json={"workflow": "flow", "input": {"x": 1}})

    overview = api.get("/api/overview").json()
    assert overview["instances"]["total"] == 1
    assert overview["instances"]["running"] == 1
    assert overview["tasks"]["pending"] == 1

    metrics = api.get("/metrics")
    assert metrics.status_code == 200
    body = metrics.text
    assert "perennial_workflows_started_total" in body
    assert "perennial_instances" in body


def test_metrics_accepts_query_token(api, env):
    key = env.registry.create_key("scraper", ["instances:read"])["key"]
    resp = api.get(f"/metrics?token={key}", headers={"Authorization": ""})
    assert resp.status_code == 200


def test_unknown_instance_is_404(api):
    resp = api.get("/api/instances/wf_nope")
    assert resp.status_code == 404
    assert resp.json()["error"]["code"] == "not_found"


def test_audit_and_key_management(api, env):
    api.post("/api/definitions", json={"name": "flow", "spec": TWO_STEP})
    api.post("/api/definitions/flow/publish")

    audit = api.get("/api/audit").json()["items"]
    actions = [a["action"] for a in audit]
    assert "definition.publish" in actions

    verdict = api.get("/api/audit/verify").json()
    assert verdict["valid"] is True

    created = api.post("/api/keys", json={"name": "ops", "scopes": ["instances:read"]})
    assert created.status_code == 201
    kid = created.json()["key"]["id"]
    assert any(k["id"] == kid for k in api.get("/api/keys").json()["items"])

    assert api.delete(f"/api/keys/{kid}").status_code == 200
    revoked_key = created.json()["key"]["key"]
    resp = api.get("/api/instances", headers={"Authorization": f"Bearer {revoked_key}"})
    assert resp.status_code == 401


def test_admin_sweep_endpoint(api):
    resp = api.post("/api/admin/sweep")
    assert resp.status_code == 200
    assert "leases_requeued" in resp.json()


def test_rate_limit(env):
    cfg = Config(data_dir=env.config.data_dir, db_path=env.config.db_path,
                 token_file=env.config.token_file, rate_limit_per_sec=0.1, rate_burst=2,
                 sweep_enabled=False)
    app = create_app(cfg, store=env.store)
    client = TestClient(app)
    key = env.registry.create_key("burst", ALL_SCOPES)["key"]
    headers = {"Authorization": f"Bearer {key}"}
    codes = [client.get("/api/overview", headers=headers).status_code for _ in range(4)]
    assert codes[:2] == [200, 200]
    assert 429 in codes[2:]
    limited = client.get("/api/overview", headers=headers)
    assert limited.json()["error"]["code"] == "rate_limited"


def test_openapi_document_is_served(api):
    schema = api.get("/openapi.json").json()
    assert "/api/instances" in schema["paths"]
    assert "/api/worker/poll" in schema["paths"]


def test_console_page_served(api):
    resp = api.get("/")
    assert resp.status_code == 200
    assert "Perennial" in resp.text

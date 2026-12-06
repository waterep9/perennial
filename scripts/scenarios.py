"""端到端故障/并发演练（真实 HTTP，不 mock）。

用法：
    python scripts/scenarios.py            # 自动拉起临时服务，跑完自动关停
    python scripts/scenarios.py --keep     # 保留数据目录便于排查

每个场景都是"外部观察者视角"：只通过 HTTP 接口驱动，不直接碰数据库，
因此能同时覆盖 API 契约、引擎行为和错误码。

注意：任务队列是全局共享的，所以每个场景都使用**唯一的活动名**并在领取时
按活动名过滤。第一版没这么做，结果领到了别的场景遗留的任务，
出现了"看起来通过"的假阳性。
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "src"))


# --------------------------------------------------------------------------
# 极简 HTTP 客户端（只用标准库，避免给演练再加依赖）
# --------------------------------------------------------------------------

class Http:
    def __init__(self, base: str, token: str):
        self.base = base.rstrip("/")
        self.token = token

    def __call__(self, method: str, path: str, body=None, token=None):
        url = self.base + path
        data = json.dumps(body).encode() if body is not None else None
        req = urllib.request.Request(url, data=data, method=method)
        req.add_header("Content-Type", "application/json")
        key = token if token is not None else self.token
        if key:
            req.add_header("Authorization", "Bearer " + key)
        try:
            with urllib.request.urlopen(req, timeout=15) as resp:
                raw = resp.read().decode()
                status = resp.status
        except urllib.error.HTTPError as exc:
            raw = exc.read().decode()
            status = exc.code
        try:
            payload = json.loads(raw) if raw else None
        except ValueError:
            payload = raw
        return status, payload

    def get(self, path, token=None):
        return self(method="GET", path=path, token=token)

    def post(self, path, body=None, token=None):
        return self(method="POST", path=path, body=body if body is not None else {}, token=token)


class Runner:
    def __init__(self):
        self.passed = 0
        self.failed: list[str] = []
        self.current = ""

    def case(self, name: str):
        self.current = name
        print(f"\n[{name}]")

    def check(self, label: str, cond: bool, detail: str = ""):
        if cond:
            self.passed += 1
            print(f"  ok   {label}")
        else:
            self.failed.append(f"{self.current} / {label} {detail}")
            print(f"  FAIL {label} {detail}")

    def eq(self, label: str, got, want):
        self.check(label, got == want, f"(got={got!r} want={want!r})")


# --------------------------------------------------------------------------
# 服务进程
# --------------------------------------------------------------------------

def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def wait_health(base: str, timeout: float = 30.0) -> None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            with urllib.request.urlopen(base + "/healthz", timeout=2) as resp:
                if resp.status == 200:
                    return
        except Exception:  # noqa: BLE001
            time.sleep(0.15)
    raise RuntimeError("服务未在预期时间内就绪")


class Server:
    def __init__(self, data_dir: str):
        self.data_dir = data_dir
        self.port = free_port()
        self.base = f"http://127.0.0.1:{self.port}"
        self.proc = None
        self.log = open(os.path.join(data_dir, "server.log"), "w", encoding="utf-8")

    def start(self):
        env = dict(os.environ)
        env["PYTHONPATH"] = os.path.join(ROOT, "src")
        env["PERENNIAL_DATA_DIR"] = self.data_dir
        env["PERENNIAL_DB"] = os.path.join(self.data_dir, "perennial.db")
        env["PERENNIAL_RATE_LIMIT"] = "0"
        env["PERENNIAL_SWEEP_INTERVAL"] = "0.2"
        for key in ("HTTP_PROXY", "HTTPS_PROXY", "http_proxy", "https_proxy",
                    "ALL_PROXY", "all_proxy"):
            env.pop(key, None)
        self.proc = subprocess.Popen(
            [sys.executable, "-m", "uvicorn", "perennial.app:create_app", "--factory",
             "--host", "127.0.0.1", "--port", str(self.port), "--log-level", "warning"],
            cwd=ROOT, env=env, stdout=self.log, stderr=subprocess.STDOUT,
        )
        wait_health(self.base)

    def stop(self):
        if self.proc is not None and self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=8)
            except subprocess.TimeoutExpired:
                self.proc.kill()
        self.log.close()


def make_admin_key(data_dir: str) -> str:
    from perennial.registry import ALL_SCOPES, Registry
    from perennial.store import Store

    registry = Registry(Store(os.path.join(data_dir, "perennial.db")))
    return registry.create_key("scenario", list(ALL_SCOPES))["key"]


# --------------------------------------------------------------------------
# 通用工具
# --------------------------------------------------------------------------

def publish(http: Http, name: str, spec: dict) -> int:
    status, body = http.post("/api/definitions", {"name": name, "spec": spec})
    assert status == 200, f"保存定义失败 {status} {body}"
    status, body = http.post(f"/api/definitions/{name}/publish")
    assert status == 200, f"发布失败 {status} {body}"
    return body["definition"]["version"]


def start(http: Http, workflow: str, payload=None, **extra) -> dict:
    body = {"workflow": workflow, "input": payload or {"x": 1}}
    body.update(extra)
    status, data = http.post("/api/instances", body)
    assert status == 201, f"启动失败 {status} {data}"
    return data["instance"]


def poll(http: Http, activity=None, worker: str = "w1"):
    body = {"worker_id": worker, "lease_ms": 30000}
    if activity:
        body["activities"] = [activity] if isinstance(activity, str) else list(activity)
    _status, data = http.post("/api/worker/poll", body)
    return data.get("task")


def complete(http: Http, task, result, worker: str = "w1"):
    return http.post(f"/api/tasks/{task['id']}/complete",
                     {"worker_id": worker, "result": result})


def fail(http: Http, task, error, worker: str = "w1"):
    return http.post(f"/api/tasks/{task['id']}/fail", {"worker_id": worker, "error": error})


def wait_until(fn, timeout: float = 8.0, interval: float = 0.1):
    deadline = time.time() + timeout
    while time.time() < deadline:
        value = fn()
        if value:
            return value
        time.sleep(interval)
    return None


def instance(http: Http, iid: str) -> dict:
    _s, data = http.get(f"/api/instances/{iid}")
    return data["instance"]


def phase(inst: dict, step_id: str) -> str:
    for s in inst["state"]["steps"]:
        if s["step_id"] == step_id:
            return s["phase"]
    return "?"


def act(step_id: str, activity: str, **kw) -> dict:
    node = {"id": step_id, "activity": activity}
    node.update(kw)
    return node


def flow(*steps) -> dict:
    return {"steps": list(steps)}


# --------------------------------------------------------------------------
# 场景
# --------------------------------------------------------------------------

def scenario_definition_and_version(r: Runner, http: Http):
    r.case("定义发布与不可变版本")
    v1 = publish(http, "ver_flow", flow(act("a", "ver_a"), act("b", "ver_b")))
    r.eq("首次发布版本号", v1, 1)
    again = http.post("/api/definitions/ver_flow/publish?version=1")
    r.eq("重复发布同版本幂等", again[0], 200)

    publish(http, "ver_flow", flow(act("only", "ver_only")))
    _s, data = http.get("/api/definitions/ver_flow/versions")
    r.eq("版本数递增到 2", len(data["versions"]), 2)
    _s, old = http.get("/api/definitions/ver_flow?version=1")
    r.eq("历史版本内容不变", len(old["definition"]["spec"]["steps"]), 2)


def scenario_happy_path(r: Runner, http: Http):
    r.case("正常推进：两步活动 + 变量传递")
    publish(http, "happy", flow(
        act("a", "happy_a", input={"x": "${input.x}"}),
        act("b", "happy_b", input={"y": "${steps.a.result.v}"}),
    ))
    inst = start(http, "happy", {"x": 7})
    r.eq("初始状态", inst["status"], "running")
    task = poll(http, "happy_a")
    r.eq("第一个活动", task["activity"], "happy_a")
    r.eq("输入渲染", task["input"], {"x": 7})
    complete(http, task, {"v": 42})
    task2 = poll(http, "happy_b")
    r.eq("第二步拿到上一步结果", task2["input"], {"y": 42})
    _s, done = complete(http, task2, {"v": 0})
    r.eq("实例完成", done["instance"]["status"], "completed")
    r.eq("输出取最后一步", done["instance"]["output"]["result"], {"v": 0})
    _s, hist = http.get(f"/api/instances/{inst['id']}/history")
    r.check("事件以 WorkflowCompleted 收尾", hist["events"][-1]["type"] == "WorkflowCompleted")
    r.check("事件序号连续",
            [e["seq"] for e in hist["events"]] == list(range(1, len(hist["events"]) + 1)))


def scenario_retry(r: Runner, http: Http):
    r.case("重试：注入失败后恢复")
    publish(http, "flaky", flow(act("a", "retry_a",
                                    retry={"max_attempts": 3, "initial_backoff_ms": 60})))
    inst = start(http, "flaky")
    task = poll(http, "retry_a")
    fail(http, task, "transient-1")
    r.eq("失败后实例仍在运行", instance(http, inst["id"])["status"], "running")
    r.check("退避窗口内不可领取", poll(http, "retry_a") is None)
    task2 = wait_until(lambda: poll(http, "retry_a"), timeout=3)
    r.check("退避后重新领取", task2 is not None)
    r.eq("尝试次数递增", task2["attempt"], 2)
    _s, out = complete(http, task2, {"ok": 1})
    r.eq("最终成功", out["instance"]["status"], "completed")
    _s, hist = http.get(f"/api/instances/{inst['id']}/history")
    types = [e["type"] for e in hist["events"]]
    r.eq("失败事件数", types.count("ActivityFailed"), 1)
    r.eq("调度事件数", types.count("ActivityScheduled"), 2)


def scenario_compensation(r: Runner, http: Http):
    r.case("补偿：重试耗尽后逆序回滚")
    publish(http, "saga", flow(
        act("reserve", "saga_reserve", compensate="saga_release"),
        act("charge", "saga_charge", compensate="saga_refund"),
        act("ship", "saga_ship", retry={"max_attempts": 2, "initial_backoff_ms": 50}),
    ))
    inst = start(http, "saga")
    complete(http, poll(http, "saga_reserve"), {"reserved": True})
    complete(http, poll(http, "saga_charge"), {"charged": True})
    for _ in range(2):
        t = poll(http, "saga_ship")
        r.eq("发货活动", t["activity"], "saga_ship")
        fail(http, t, "carrier down")
        time.sleep(0.08)
    detail = instance(http, inst["id"])
    r.check("进入补偿模式", detail["state"]["compensating"] is True)
    r.eq("失败步骤相位", phase(detail, "ship"), "failed")

    first = wait_until(lambda: poll(http, "saga_refund"), timeout=3)
    r.check("先补偿最后成功的步骤", first is not None)
    r.eq("补偿携带原始结果", first["input"]["result"], {"charged": True})
    complete(http, first, {"refunded": True})
    second = poll(http, "saga_release")
    r.check("再补偿更早的步骤", second is not None)
    _s, out = complete(http, second, {"released": True})
    r.eq("最终失败", out["instance"]["status"], "failed")
    r.eq("错误信息保留", out["instance"]["error"], "carrier down")
    r.eq("被补偿步骤标记", phase(out["instance"], "reserve"), "compensated")


def scenario_on_error_continue(r: Runner, http: Http):
    r.case("on_error=continue：可选步骤失败不影响主流程")
    publish(http, "optional", flow(
        act("notify", "opt_notify", on_error="continue", retry={"max_attempts": 1}),
        act("core", "opt_core"),
    ))
    inst = start(http, "optional")
    fail(http, poll(http, "opt_notify"), "sms gateway down")
    detail = instance(http, inst["id"])
    r.eq("步骤被跳过", phase(detail, "notify"), "skipped")
    r.eq("实例仍在运行", detail["status"], "running")
    _s, out = complete(http, poll(http, "opt_core"), {"ok": True})
    r.eq("主流程完成", out["instance"]["status"], "completed")


def scenario_signal(r: Runner, http: Http):
    r.case("信号：提前缓存 + 等待 + 消费")
    publish(http, "signal_flow", flow(
        act("a", "sig_a"),
        {"id": "approve", "type": "signal", "signal_name": "human_ok",
         "signal_timeout_ms": 60000},
        act("b", "sig_b", input={"approved": "${steps.approve.result.approved}"}),
    ))
    inst = start(http, "signal_flow")
    # 步骤还没到就投递，验证缓冲而非丢弃
    status, _body = http.post(f"/api/instances/{inst['id']}/signals",
                              {"name": "human_ok", "payload": {"approved": True}})
    r.eq("提前投递被接受", status, 200)
    r.eq("信号尚未消费", phase(instance(http, inst["id"]), "approve"), "pending")

    complete(http, poll(http, "sig_a"), {"v": 1})
    detail = wait_until(
        lambda: (lambda d: d if phase(d, "approve") == "signal_done" else None)(
            instance(http, inst["id"])), timeout=3)
    r.check("步骤激活后立即消费缓存信号", detail is not None)
    task = poll(http, "sig_b")
    r.eq("下游拿到信号载荷", task["input"], {"approved": True})
    r.eq("信号被标记为已消费", instance(http, inst["id"])["signals"][0]["consumed"], True)


def scenario_signal_timeout(r: Runner, http: Http):
    r.case("信号超时：按 on_error 降级")
    publish(http, "signal_timeout", flow(
        {"id": "s", "type": "signal", "signal_name": "never", "signal_timeout_ms": 800,
         "on_error": "continue"},
        act("b", "sigto_b"),
    ))
    inst = start(http, "signal_timeout")
    r.eq("等待信号", phase(inst, "s"), "waiting_signal")
    detail = wait_until(
        lambda: (lambda d: d if phase(d, "s") == "skipped" else None)(
            instance(http, inst["id"])), timeout=6)
    r.check("超时后跳过", detail is not None)
    r.eq("后续步骤继续", poll(http, "sigto_b")["activity"], "sigto_b")


def scenario_timer(r: Runner, http: Http):
    r.case("定时器：到期前不推进，到期后自动触发")
    publish(http, "timer_flow", flow(
        {"id": "wait", "type": "timer", "duration_ms": 600},
        act("b", "timer_b"),
    ))
    inst = start(http, "timer_flow")
    r.eq("定时器登记", phase(inst, "wait"), "timer_scheduled")
    r.check("到期前没有活动任务", poll(http, "timer_b") is None)
    task = wait_until(lambda: poll(http, "timer_b"), timeout=5)
    r.check("到期后自动调度下一步", task is not None and task["activity"] == "timer_b")
    r.eq("定时器相位", phase(instance(http, inst["id"]), "wait"), "timer_fired")


def scenario_cancel(r: Runner, http: Http):
    r.case("取消：在途任务作废，迟到上报被拒")
    publish(http, "cancel_flow", flow(act("a", "cancel_a"), act("b", "cancel_b")))
    inst = start(http, "cancel_flow")
    task = poll(http, "cancel_a")
    status, _body = http.post(f"/api/instances/{inst['id']}/cancel?reason=user%20abort")
    r.eq("取消成功", status, 200)
    r.eq("实例状态", instance(http, inst["id"])["status"], "canceled")
    status, body = complete(http, task, {"late": True})
    r.eq("迟到上报被拒", status, 409)
    r.check("错误码可识别", body["error"]["code"] == "conflict")
    status, _ = http.post(f"/api/instances/{inst['id']}/cancel")
    r.eq("重复取消幂等", status, 200)


def scenario_lease(r: Runner, http: Http):
    r.case("租约：错主上报被拒 + 续租延长租期")
    publish(http, "lease_flow", flow(act("a", "lease_a"), act("b", "lease_b")))
    start(http, "lease_flow")
    task = poll(http, "lease_a", worker="w1")
    status, _ = http.post(f"/api/tasks/{task['id']}/complete",
                          {"worker_id": "w2", "result": {"v": 1}})
    r.eq("非持有者不能上报", status, 409)
    hb = http.post(f"/api/tasks/{task['id']}/heartbeat",
                   {"worker_id": "w1", "lease_ms": 60000})
    r.eq("续租成功", hb[0], 200)
    r.check("续租延长了租期", hb[1]["lease_expires_at"] > time.time() + 30)
    complete(http, task, {"v": 9})


def scenario_idempotency(r: Runner, http: Http):
    r.case("幂等：同一 key 并发启动只创建一个实例")
    publish(http, "idem_flow", flow(act("a", "idem_a")))
    body = {"workflow": "idem_flow", "input": {"x": 1}, "idempotency_key": "same-key"}
    results: list[int] = []
    lock = threading.Lock()

    def fire():
        status, _data = http.post("/api/instances", body)
        with lock:
            results.append(status)

    threads = [threading.Thread(target=fire) for _ in range(6)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=10)
    r.check("全部请求成功", all(s in (200, 201) for s in results), str(results))
    _s, data = http.get("/api/instances?workflow=idem_flow")
    r.eq("只创建一个实例", len(data["items"]), 1)


def scenario_concurrent_complete(r: Runner, http: Http):
    r.case("并发：同一任务同时上报只有一次生效")
    publish(http, "race_flow", flow(act("a", "race_a")))
    start(http, "race_flow")
    task = poll(http, "race_a")
    codes: list[int] = []
    lock = threading.Lock()

    def fire():
        status, _ = http.post(f"/api/tasks/{task['id']}/complete",
                              {"worker_id": "w1", "result": {"v": 1}})
        with lock:
            codes.append(status)

    threads = [threading.Thread(target=fire) for _ in range(4)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=10)
    r.eq("恰好一个 200", codes.count(200), 1)
    r.eq("其余都是 409", codes.count(409), len(codes) - 1)


def scenario_version_pinning(r: Runner, http: Http):
    r.case("版本固定：新版本不影响在途实例")
    publish(http, "pin_flow", flow(act("a", "pin_a"), act("b", "pin_b")))
    inst = start(http, "pin_flow", {"x": 1})
    publish(http, "pin_flow", flow(act("a", "pin_a"), act("b", "pin_b"), act("c", "pin_c")))
    fresh = start(http, "pin_flow", {"x": 1})
    r.eq("在途实例仍是 v1", instance(http, inst["id"])["version"], 1)
    r.eq("新实例是 v2", instance(http, fresh["id"])["version"], 2)
    r.eq("在途实例步骤数不变", len(instance(http, inst["id"])["state"]["steps"]), 2)
    r.eq("新实例步骤数", len(instance(http, fresh["id"])["state"]["steps"]), 3)


def scenario_bad_template(r: Runner, http: Http):
    r.case("坏模板：作为步骤失败进入历史，而不是 500")
    publish(http, "bad_tpl", flow(
        act("a", "tpl_a"),
        act("b", "tpl_b", input={"v": "${steps.a.result.missing}"}),
    ))
    inst = start(http, "bad_tpl")
    status, out = complete(http, poll(http, "tpl_a"), {"no": "missing"})
    r.eq("上报本身成功", status, 200)
    r.eq("实例明确失败", out["instance"]["status"], "failed")
    r.check("错误定位到步骤", "渲染失败" in (out["instance"]["error"] or ""))
    _s, hist = http.get(f"/api/instances/{inst['id']}/history")
    r.check("失败原因入事件历史",
            any(e["type"] == "StepFailed" for e in hist["events"]))


def scenario_auth(r: Runner, http: Http, data_dir: str):
    r.case("鉴权：无 key / 越权 / 只读")
    status, _ = http.get("/api/instances", token="")
    r.eq("无 key 401", status, 401)
    status, _ = http.get("/api/instances", token="pk_forged")
    r.eq("伪 key 401", status, 401)

    from perennial.registry import Registry
    from perennial.store import Store
    registry = Registry(Store(os.path.join(data_dir, "perennial.db")))
    reader = registry.create_key("reader", ["instances:read"])["key"]
    r.eq("只读 key 可读", http.get("/api/instances", token=reader)[0], 200)
    r.eq("只读 key 不能建定义",
         http.post("/api/definitions", {"name": "auth_probe",
                                        "spec": flow(act("a", "auth_a"))},
                   token=reader)[0], 403)


def scenario_metrics(r: Runner, http: Http):
    r.case("可观测性：Prometheus 文本格式 + 审计链")
    req = urllib.request.Request(http.base + "/metrics")
    req.add_header("Authorization", "Bearer " + http.token)
    with urllib.request.urlopen(req, timeout=10) as resp:
        body = resp.read().decode()
    r.check("包含 counter 类型声明", "# TYPE perennial_workflows_started_total counter" in body)
    r.check("包含实例 gauge", "perennial_instances{" in body)
    _s, audit = http.get("/api/audit/verify")
    r.eq("审计链完整", audit["valid"], True)


def scenario_replay(r: Runner, http: Http):
    r.case("确定性重放：两次读取状态完全一致")
    publish(http, "replay_flow", flow(
        act("a", "replay_a"),
        act("b", "replay_b", input={"v": "${steps.a.result.v}"}),
    ))
    inst = start(http, "replay_flow", {"x": 9})
    complete(http, poll(http, "replay_a"), {"v": 3})
    complete(http, poll(http, "replay_b"), {"v": 4})
    _s, first = http.get(f"/api/instances/{inst['id']}/state")
    _s, second = http.get(f"/api/instances/{inst['id']}/state")
    r.eq("状态快照一致", first["state"], second["state"])
    r.eq("输出一致", first["output"], second["output"])
    r.eq("步骤全部完成", [s["phase"] for s in first["state"]["steps"]],
         ["activity_done", "activity_done"])


# --------------------------------------------------------------------------

def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--keep", action="store_true", help="保留临时数据目录")
    parser.add_argument("--data-dir", default=None)
    args = parser.parse_args()

    data_dir = args.data_dir or tempfile.mkdtemp(prefix="perennial-scn-")
    os.makedirs(data_dir, exist_ok=True)
    token = make_admin_key(data_dir)
    server = Server(data_dir)
    r = Runner()
    print(f"== 启动服务 {server.base}  数据目录 {data_dir}")
    server.start()
    http = Http(server.base, token)
    started = time.time()
    try:
        scenario_definition_and_version(r, http)
        scenario_happy_path(r, http)
        scenario_retry(r, http)
        scenario_compensation(r, http)
        scenario_on_error_continue(r, http)
        scenario_signal(r, http)
        scenario_signal_timeout(r, http)
        scenario_timer(r, http)
        scenario_cancel(r, http)
        scenario_lease(r, http)
        scenario_idempotency(r, http)
        scenario_concurrent_complete(r, http)
        scenario_version_pinning(r, http)
        scenario_bad_template(r, http)
        scenario_auth(r, http, data_dir)
        scenario_metrics(r, http)
        scenario_replay(r, http)
    finally:
        server.stop()
        if not args.keep:
            shutil.rmtree(data_dir, ignore_errors=True)

    elapsed = time.time() - started
    print("\n" + "=" * 60)
    print(f"通过 {r.passed} 项，失败 {len(r.failed)} 项，耗时 {elapsed:.1f}s")
    for item in r.failed:
        print("  ✗ " + item)
    return 0 if not r.failed else 1


if __name__ == "__main__":
    sys.exit(main())

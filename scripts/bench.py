"""HTTP 层压测：启动吞吐 / 端到端推进 / 读取延迟。

用法：
    python scripts/bench.py                 # 默认 1/4/8 并发
    python scripts/bench.py --levels 1,8 --rounds 40

结论口径说明：单进程 uvicorn + SQLite 是**有意为之的单机形态**，
这里的数字用于说明"架构开销有多小"，不是用来对标集群性能的。
"""

from __future__ import annotations

import argparse
import http.client
import json
import os
import sys
import threading
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "src"))
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from scenarios import Server, make_admin_key  # noqa: E402

SIMPLE = {"steps": [{"id": "only", "activity": "bench_noop"}]}
CHAIN = {"steps": [
    {"id": "s1", "activity": "bench_s1"},
    {"id": "s2", "activity": "bench_s2"},
    {"id": "s3", "activity": "bench_s3"},
]}


class Conn:
    """每线程一条 keep-alive 连接，避免把 TCP 握手算进吞吐。"""

    def __init__(self, host: str, port: int, token: str):
        self.host = host
        self.port = port
        self.token = token
        self.c = http.client.HTTPConnection(host, port, timeout=60)

    def req(self, method: str, path: str, body=None):
        payload = json.dumps(body) if body is not None else None
        headers = {"Content-Type": "application/json",
                   "Authorization": "Bearer " + self.token}
        self.c.request(method, path, payload, headers)
        resp = self.c.getresponse()
        raw = resp.read()
        return resp.status, (json.loads(raw) if raw else None)

    def close(self):
        self.c.close()


def pct(samples: list[float], p: float) -> float:
    if not samples:
        return 0.0
    ordered = sorted(samples)
    idx = min(len(ordered) - 1, int(round((p / 100.0) * (len(ordered) - 1))))
    return ordered[idx]


def parallel(level: int, fn) -> tuple[float, list[float], int]:
    """level 个线程同时执行 fn(conn)，返回 (总耗时, 每个请求延迟ms, 错误数)。"""
    latencies: list[float] = []
    errors = [0]
    lock = threading.Lock()
    barrier = threading.Barrier(level)
    conns = [Conn(HOST, PORT, TOKEN) for _ in range(level)]

    def run(conn: Conn):
        barrier.wait()
        try:
            fn(conn, latencies, lock)
        except Exception:  # noqa: BLE001
            with lock:
                errors[0] += 1

    threads = [threading.Thread(target=run, args=(c,)) for c in conns]
    started = time.perf_counter()
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    elapsed = time.perf_counter() - started
    for c in conns:
        c.close()
    return elapsed, latencies, errors[0]


def section(title: str):
    print(f"\n{title}")
    print("-" * 64)


def bench_start(levels, rounds):
    section("实例启动（POST /api/instances，单活动工作流）")
    print(f"{'并发':>4} {'请求数':>7} {'吞吐 rps':>10} {'p50':>8} {'p95':>8} {'p99':>8} {'失败':>5}")
    for level in levels:
        def work(conn, lat, lock):
            for _ in range(rounds):
                t0 = time.perf_counter()
                status, _ = conn.req("POST", "/api/instances",
                                     {"workflow": "bench_simple", "input": {"n": 1}})
                dt = (time.perf_counter() - t0) * 1000
                with lock:
                    lat.append(dt)
                    if status != 201:
                        lat.append(-1)

        elapsed, lat, errors = parallel(level, work)
        total = rounds * level
        print(f"{level:>4} {total:>7} {total / elapsed:>10.1f} "
              f"{pct(lat, 50):>7.1f}ms {pct(lat, 95):>7.1f}ms {pct(lat, 99):>7.1f}ms {errors:>5}")


def bench_pipeline(levels, instances):
    section(f"端到端推进（3 步链 × {instances} 实例/轮，poll + complete）")
    print(f"{'并发':>4} {'活动数':>7} {'活动/s':>10} {'p50':>8} {'p95':>8} {'p99':>8} {'失败':>5}")

    for level in levels:
        # 每轮重新铺一批实例，避免"上一轮已经跑空"导致的空转
        conn = Conn(HOST, PORT, TOKEN)
        for _ in range(instances):
            conn.req("POST", "/api/instances", {"workflow": "bench_chain", "input": {"n": 1}})
        conn.close()

        done = [0]

        def work(conn, lat, lock_):
            while True:
                t0 = time.perf_counter()
                # 只领链式工作流的活动，避免把 bench_simple 的待办也算进来
                status, data = conn.req("POST", "/api/worker/poll",
                                        {"worker_id": "bench", "lease_ms": 30000,
                                         "activities": ["bench_s1", "bench_s2", "bench_s3"]})
                task = (data or {}).get("task")
                if status != 200 or task is None:
                    return
                st, _ = conn.req("POST", f"/api/tasks/{task['id']}/complete",
                                 {"worker_id": "bench", "result": {"ok": 1}})
                dt = (time.perf_counter() - t0) * 1000
                with lock_:
                    lat.append(dt)
                    if st == 200:
                        done[0] += 1
                if done[0] >= instances * 3:
                    return

        elapsed, lat, errors = parallel(level, work)
        count = max(1, len(lat))
        print(f"{level:>4} {count:>7} {count / elapsed:>10.1f} "
              f"{pct(lat, 50):>7.1f}ms {pct(lat, 95):>7.1f}ms {pct(lat, 99):>7.1f}ms {errors:>5}")


def bench_read(levels, rounds):
    section("读取（GET /api/instances/{id}，含事件重放）")
    conn = Conn(HOST, PORT, TOKEN)
    status, data = conn.req("GET", "/api/instances?limit=1")
    if not data or not data.get("items"):
        print("  跳过：没有可用于读取的实例")
        conn.close()
        return
    iid = data["items"][0]["id"]
    conn.close()

    print(f"{'并发':>4} {'请求数':>7} {'吞吐 rps':>10} {'p50':>8} {'p95':>8} {'p99':>8}")
    for level in levels:
        def work(conn, lat, lock):
            for _ in range(rounds):
                t0 = time.perf_counter()
                conn.req("GET", f"/api/instances/{iid}")
                dt = (time.perf_counter() - t0) * 1000
                with lock:
                    lat.append(dt)

        elapsed, lat, _errors = parallel(level, work)
        total = rounds * level
        print(f"{level:>4} {total:>7} {total / elapsed:>10.1f} "
              f"{pct(lat, 50):>7.1f}ms {pct(lat, 95):>7.1f}ms {pct(lat, 99):>7.1f}ms")


def main() -> int:
    global HOST, PORT, TOKEN
    parser = argparse.ArgumentParser()
    parser.add_argument("--levels", default="1,4,8")
    parser.add_argument("--rounds", type=int, default=30)
    parser.add_argument("--instances", type=int, default=40)
    parser.add_argument("--keep", action="store_true")
    args = parser.parse_args()

    import tempfile
    data_dir = tempfile.mkdtemp(prefix="perennial-bench-")
    TOKEN = make_admin_key(data_dir)
    server = Server(data_dir)
    server.start()
    HOST, PORT = "127.0.0.1", server.port
    print(f"== 服务 {server.base}  数据目录 {data_dir}")

    levels = [int(x) for x in args.levels.split(",") if x.strip()]
    conn = Conn(HOST, PORT, TOKEN)
    for name, spec in (("bench_simple", SIMPLE), ("bench_chain", CHAIN)):
        conn.req("POST", "/api/definitions", {"name": name, "spec": spec})
        conn.req("POST", f"/api/definitions/{name}/publish")
    conn.close()

    try:
        bench_start(levels, args.rounds)
        bench_pipeline(levels, args.instances)
        bench_read(levels, args.rounds)
        overview_conn = Conn(HOST, PORT, TOKEN)
        _s, ov = overview_conn.req("GET", "/api/overview")
        overview_conn.close()
        print("\n== 结束时总览")
        print(json.dumps(ov, ensure_ascii=False, indent=2))
    finally:
        server.stop()
        if not args.keep:
            import shutil
            shutil.rmtree(data_dir, ignore_errors=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())

"""Perennial 命令行入口：serve / seed / worker / tick / key。"""

from __future__ import annotations

import argparse
import json
import os
import sys

from .config import Config


def _cfg(args) -> Config:
    cfg = Config.from_env()
    if getattr(args, "data_dir", None):
        cfg.data_dir = args.data_dir
        cfg.db_path = os.path.join(args.data_dir, "perennial.db")
        cfg.token_file = os.path.join(args.data_dir, "perennial.token")
    return cfg


def _build(cfg: Config):
    from .app import create_app

    app = create_app(cfg)
    return app.state.engine, app.state.registry, cfg


def cmd_serve(args) -> int:
    import uvicorn

    from .app import create_app

    cfg = _cfg(args)
    app = create_app(cfg)
    if args.seed:
        from .demo import seed_demo

        info = seed_demo(app.state.engine, app.state.registry, cfg)
        print(f"[seed] 控制台令牌: {info['token']}")
        print(f"[seed] 已创建工作流: {', '.join(info['definitions'])}")
    print(f"[serve] http://{args.host}:{args.port}  数据库: {cfg.db_path}")
    uvicorn.run(app, host=args.host, port=args.port, log_level=args.log_level)
    return 0


def cmd_seed(args) -> int:
    from .demo import seed_demo

    cfg = _cfg(args)
    engine, registry, _ = _build(cfg)
    info = seed_demo(engine, registry, cfg, start_instances=not args.no_instances)
    print(json.dumps(info, ensure_ascii=False, indent=2))
    return 0


def cmd_worker(args) -> int:
    from .demo import demo_worker_loop

    cfg = _cfg(args)
    engine, _registry, _ = _build(cfg)
    stats = demo_worker_loop(engine, args.worker_id, once=args.once,
                             fail_activity=args.fail_activity)
    print(json.dumps(stats, ensure_ascii=False))
    return 0


def cmd_demo(args) -> int:
    """一条命令跑完整演示：worker 线程 + 巡检线程，直到队列安静。"""
    import threading
    import time as _time

    from .demo import demo_worker_loop, seed_demo

    cfg = _cfg(args)
    engine, registry, cfg = _build(cfg)
    info = seed_demo(engine, registry, cfg, start_instances=True)
    print(f"[demo] 控制台令牌: {info['token']}")
    print(f"[demo] 工作流: {', '.join(info['definitions'])}")

    stop = threading.Event()

    def sweeper():
        while not stop.wait(0.2):
            try:
                engine.sweep()
            except Exception:  # noqa: BLE001
                pass

    def worker(idx: int):
        while not stop.is_set():
            try:
                stats = demo_worker_loop(engine, f"demo-w{idx}", once=True)
            except Exception:  # noqa: BLE001
                stats = {"idle": 1}
            if stats.get("idle"):
                _time.sleep(0.15)

    threads = [threading.Thread(target=sweeper, daemon=True)]
    threads += [threading.Thread(target=worker, args=(i,), daemon=True) for i in range(1, 3)]
    for t in threads:
        t.start()

    deadline = _time.time() + args.timeout
    quiet = 0
    while _time.time() < deadline:
        _time.sleep(0.25)
        overview = engine.overview()
        # 只按"活动队列"判断是否跑完：卡在 signal 上的实例本来就该等人来处理
        busy = overview["tasks"]["pending"] + overview["tasks"]["leased"]
        quiet = quiet + 1 if busy == 0 else 0
        if quiet >= 8:
            break

    stop.set()
    for t in threads:
        t.join(timeout=2)

    overview = engine.overview()
    print(json.dumps({
        "instances": overview["instances"],
        "tasks": overview["tasks"],
        "events": overview["events"],
    }, ensure_ascii=False, indent=2))
    for inst in engine.list_instances(limit=10):
        print(f'  {inst["id"]}  {inst["workflow"]:<22} {inst["status"]:<10} {inst["error"] or ""}')
    return 0


def cmd_tick(args) -> int:
    cfg = _cfg(args)
    engine, _registry, _ = _build(cfg)
    print(json.dumps(engine.sweep(), ensure_ascii=False))
    return 0


def cmd_key(args) -> int:
    cfg = _cfg(args)
    _engine, registry, _ = _build(cfg)
    scopes = [s.strip() for s in args.scopes.split(",") if s.strip()]
    created = registry.create_key(args.name, scopes)
    print(json.dumps(created, ensure_ascii=False, indent=2))
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="perennial", description="Perennial 工作流编排引擎")
    sub = parser.add_subparsers(dest="cmd", required=True)

    p = sub.add_parser("serve", help="启动 HTTP 服务与控制台")
    p.add_argument("--host", default="127.0.0.1")
    p.add_argument("--port", type=int, default=8080)
    p.add_argument("--data-dir", default=None)
    p.add_argument("--seed", action="store_true", help="启动前写入演示数据")
    p.add_argument("--log-level", default="info")
    p.set_defaults(func=cmd_serve)

    p = sub.add_parser("seed", help="写入演示定义与实例")
    p.add_argument("--data-dir", default=None)
    p.add_argument("--no-instances", action="store_true")
    p.set_defaults(func=cmd_seed)

    p = sub.add_parser("worker", help="内置演示 worker（执行本地活动）")
    p.add_argument("--worker-id", default="demo-worker-1")
    p.add_argument("--data-dir", default=None)
    p.add_argument("--once", action="store_true", help="只处理一个任务就退出")
    p.add_argument("--fail-activity", default=None, help="对指定活动注入失败，用于演示重试")
    p.set_defaults(func=cmd_worker)

    p = sub.add_parser("demo", help="一键演示：seed + 内置 worker + 巡检，跑完自动退出")
    p.add_argument("--data-dir", default=None)
    p.add_argument("--timeout", type=float, default=60.0)
    p.set_defaults(func=cmd_demo)

    p = sub.add_parser("tick", help="手动执行一次巡检")
    p.add_argument("--data-dir", default=None)
    p.set_defaults(func=cmd_tick)

    p = sub.add_parser("key", help="创建 API Key")
    p.add_argument("--name", required=True)
    p.add_argument("--scopes", default="admin")
    p.add_argument("--data-dir", default=None)
    p.set_defaults(func=cmd_key)

    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    return args.func(args)


if __name__ == "__main__":  # pragma: no cover
    sys.exit(main())

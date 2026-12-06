"""SQLite 持久化层：连接管理、表结构、读写事务。

取舍
----
- 单文件 SQLite + WAL：部署成本最低，读并发够用；写全部串行化到进程级
  互斥量（``Store.write``），因为 SQLite 的 busy handler 指数退避会把写
  p99 拖到秒级，而显式串行化实测能把 p99 压到几十毫秒。
- 不用 ORM：事件表是纯追加写，SQL 直接可控，也避免 ORM 的隐式 flush 语义
  干扰「事件顺序即事实」的模型。
- 连接按线程复用（thread-local）：Windows 上每次建连 + PRAGMA 约 1ms，
  在写入路径上是主要开销。
"""

from __future__ import annotations

import json
import os
import sqlite3
import threading
from contextlib import contextmanager
from typing import Any, Iterator

SCHEMA_VERSION = 1

_DDL = """
CREATE TABLE IF NOT EXISTS meta (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS definitions (
    name TEXT NOT NULL,
    version INTEGER NOT NULL,
    status TEXT NOT NULL,              -- draft / published / archived
    spec TEXT NOT NULL,
    checksum TEXT NOT NULL,
    description TEXT NOT NULL DEFAULT '',
    created_at REAL NOT NULL,
    published_at REAL,
    actor TEXT,
    PRIMARY KEY (name, version)
);

CREATE TABLE IF NOT EXISTS definition_heads (
    name TEXT PRIMARY KEY,
    version INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS instances (
    id TEXT PRIMARY KEY,
    workflow TEXT NOT NULL,
    version INTEGER NOT NULL,
    status TEXT NOT NULL,
    input TEXT NOT NULL,
    output TEXT,
    error TEXT,
    tags TEXT NOT NULL DEFAULT '[]',
    seq INTEGER NOT NULL,              -- 事件条数，同时作为乐观并发版本号
    idempotency_key TEXT,
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL,
    finished_at REAL,
    next_due_at REAL
);
CREATE UNIQUE INDEX IF NOT EXISTS ix_instances_idem
    ON instances(idempotency_key) WHERE idempotency_key IS NOT NULL;
CREATE INDEX IF NOT EXISTS ix_instances_status ON instances(status, created_at);
CREATE INDEX IF NOT EXISTS ix_instances_due ON instances(status, next_due_at);
CREATE INDEX IF NOT EXISTS ix_instances_wf ON instances(workflow, version);

CREATE TABLE IF NOT EXISTS events (
    instance_id TEXT NOT NULL,
    seq INTEGER NOT NULL,
    type TEXT NOT NULL,
    payload TEXT NOT NULL,
    ts REAL NOT NULL,
    PRIMARY KEY (instance_id, seq)
);

CREATE TABLE IF NOT EXISTS activity_tasks (
    id TEXT PRIMARY KEY,
    instance_id TEXT NOT NULL,
    step_id TEXT NOT NULL,
    kind TEXT NOT NULL,                -- activity / compensation
    activity TEXT NOT NULL,
    attempt INTEGER NOT NULL,
    input TEXT NOT NULL,
    status TEXT NOT NULL,              -- pending / leased / completed / failed / timedout / canceled
    visible_at REAL NOT NULL,
    deadline_at REAL,
    lease_owner TEXT,
    lease_expires_at REAL,
    result TEXT,
    error TEXT,
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL,
    UNIQUE (instance_id, step_id, kind, attempt)
);
CREATE INDEX IF NOT EXISTS ix_tasks_poll ON activity_tasks(status, visible_at);
CREATE INDEX IF NOT EXISTS ix_tasks_instance ON activity_tasks(instance_id, status);
CREATE INDEX IF NOT EXISTS ix_tasks_lease ON activity_tasks(status, lease_expires_at);

CREATE TABLE IF NOT EXISTS audit (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    ts REAL NOT NULL,
    actor TEXT NOT NULL,
    action TEXT NOT NULL,
    resource TEXT NOT NULL,
    detail TEXT NOT NULL,
    prev_hash TEXT NOT NULL,
    hash TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS api_keys (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    digest TEXT NOT NULL UNIQUE,
    scopes TEXT NOT NULL,
    created_at REAL NOT NULL,
    revoked INTEGER NOT NULL DEFAULT 0,
    last_used_at REAL
);
"""


def dumps(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"), sort_keys=False)


def loads(raw: str | None, default: Any = None) -> Any:
    if raw is None:
        return default
    try:
        return json.loads(raw)
    except (TypeError, ValueError):
        return default


class Store:
    def __init__(self, path: str):
        self.path = path
        self._local = threading.local()
        self._write_lock = threading.RLock()
        if path != ":memory:":
            parent = os.path.dirname(os.path.abspath(path))
            if parent:
                os.makedirs(parent, exist_ok=True)
        self._init_schema()

    # ---------------- 连接 ----------------

    def conn(self) -> sqlite3.Connection:
        c = getattr(self._local, "conn", None)
        if c is None:
            c = sqlite3.connect(self.path, timeout=15.0, isolation_level=None,
                                check_same_thread=False)
            c.row_factory = sqlite3.Row
            c.execute("PRAGMA foreign_keys=ON")
            c.execute("PRAGMA synchronous=NORMAL")
            self._local.conn = c
        return c

    def _init_schema(self) -> None:
        c = self.conn()
        c.execute("PRAGMA journal_mode=WAL")  # 仅建表时设置一次
        with self._write_lock:
            c.executescript(_DDL)
            row = c.execute("SELECT value FROM meta WHERE key='schema_version'").fetchone()
            if row is None:
                c.execute("INSERT INTO meta(key, value) VALUES('schema_version', ?)",
                          (str(SCHEMA_VERSION),))

    def close(self) -> None:
        c = getattr(self._local, "conn", None)
        if c is not None:
            c.close()
            self._local.conn = None

    # ---------------- 事务 ----------------

    @contextmanager
    def write(self) -> Iterator[sqlite3.Connection]:
        """写事务：进程内串行 + BEGIN IMMEDIATE。

        两者叠加的原因：BEGIN IMMEDIATE 抢的是库级写锁（跨进程有效），
        进程内互斥量则避免同进程线程之间去抢锁触发 busy 退避。
        """
        with self._write_lock:
            c = self.conn()
            c.execute("BEGIN IMMEDIATE")
            try:
                yield c
            except BaseException:
                try:
                    c.execute("ROLLBACK")
                except sqlite3.Error:
                    pass
                raise
            else:
                c.execute("COMMIT")

    @contextmanager
    def read(self) -> Iterator[sqlite3.Connection]:
        yield self.conn()

    # ---------------- 便捷查询 ----------------

    def one(self, sql: str, params: tuple = ()) -> sqlite3.Row | None:
        return self.conn().execute(sql, params).fetchone()

    def all(self, sql: str, params: tuple = ()) -> list[sqlite3.Row]:
        return list(self.conn().execute(sql, params).fetchall())

    def scalar(self, sql: str, params: tuple = (), default: Any = None) -> Any:
        row = self.conn().execute(sql, params).fetchone()
        if row is None:
            return default
        return row[0]

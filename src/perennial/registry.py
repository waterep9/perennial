"""定义注册表、审计哈希链与 API Key 管理。

定义版本模型
------------
``(name, version)`` 唯一。草稿占据「下一个版本号」，发布后即不可变——
实例启动时把 version 固定下来，所以运行中的实例永远不会被后来的定义
修改影响。历史定义也永不覆盖，保证重放语义稳定（同一份事件历史永远
能重放出同样的状态）。
"""

from __future__ import annotations

import hashlib
import json
import secrets
import sqlite3
import time

from .dsl import WorkflowSpec, parse_spec
from .errors import Conflict, NotFound, SpecError
from .store import Store, dumps, loads

DRAFT = "draft"
PUBLISHED = "published"
ARCHIVED = "archived"

SCOPE_DEF_WRITE = "defs:write"
SCOPE_DEF_PUBLISH = "defs:publish"
SCOPE_INSTANCE_WRITE = "instances:write"
SCOPE_INSTANCE_READ = "instances:read"
SCOPE_WORKER = "worker"
SCOPE_ADMIN = "admin"
ALL_SCOPES = (
    SCOPE_DEF_WRITE, SCOPE_DEF_PUBLISH, SCOPE_INSTANCE_WRITE,
    SCOPE_INSTANCE_READ, SCOPE_WORKER, SCOPE_ADMIN,
)


def checksum_of(spec_dict: dict) -> str:
    raw = json.dumps(spec_dict, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:16]


def digest_key(plain: str) -> str:
    return hashlib.sha256(plain.encode("utf-8")).hexdigest()


def new_key() -> str:
    return "pk_" + secrets.token_urlsafe(24)


class Registry:
    def __init__(self, store: Store):
        self.store = store

    # ---------------- 定义 ----------------

    def _row_to_dict(self, row: sqlite3.Row) -> dict:
        return {
            "name": row["name"],
            "version": row["version"],
            "status": row["status"],
            "checksum": row["checksum"],
            "description": row["description"],
            "created_at": row["created_at"],
            "published_at": row["published_at"],
            "spec": loads(row["spec"], {}),
        }

    def save_draft(self, name: str, raw_spec, actor: str = "system") -> dict:
        if not isinstance(name, str) or not (1 <= len(name) <= 64):
            raise SpecError("定义名称长度必须在 1..64 之间")
        if not all(ch.isalnum() or ch in "-_." for ch in name):
            raise SpecError("定义名称只允许字母、数字与 - _ .")
        spec: WorkflowSpec = parse_spec(raw_spec)
        spec_dict = spec.to_dict()
        csum = checksum_of(spec_dict)
        now = time.time()

        with self.store.write() as c:
            row = c.execute(
                "SELECT * FROM definitions WHERE name=? ORDER BY version DESC LIMIT 1", (name,)
            ).fetchone()
            if row is not None and row["status"] == DRAFT:
                if row["checksum"] == csum:
                    return self._row_to_dict(row)  # 幂等：内容未变则不产生新记录
                c.execute(
                    "UPDATE definitions SET spec=?, checksum=?, description=?, created_at=?, actor=? "
                    "WHERE name=? AND version=?",
                    (dumps(spec_dict), csum, spec.description, now, actor, name, row["version"]),
                )
                self._audit(c, actor, "definition.draft.update", f"{name}@{row['version']}",
                            {"checksum": csum})
                version = row["version"]
            else:
                version = (row["version"] + 1) if row is not None else 1
                c.execute(
                    "INSERT INTO definitions(name, version, status, spec, checksum, description, "
                    "created_at, published_at, actor) VALUES(?,?,?,?,?,?,?,NULL,?)",
                    (name, version, DRAFT, dumps(spec_dict), csum, spec.description, now, actor),
                )
                self._audit(c, actor, "definition.draft.create", f"{name}@{version}",
                            {"checksum": csum})
        return self.get(name, version)

    def publish(self, name: str, version: int | None = None, actor: str = "system") -> dict:
        now = time.time()
        with self.store.write() as c:
            if version is None:
                row = c.execute(
                    "SELECT * FROM definitions WHERE name=? AND status=? ORDER BY version DESC LIMIT 1",
                    (name, DRAFT),
                ).fetchone()
                if row is None:
                    raise NotFound(f"定义 {name} 没有待发布的草稿")
            else:
                row = c.execute("SELECT * FROM definitions WHERE name=? AND version=?",
                                (name, version)).fetchone()
                if row is None:
                    raise NotFound(f"定义 {name}@{version} 不存在")
            if row["status"] == PUBLISHED:
                head = c.execute("SELECT version FROM definition_heads WHERE name=?", (name,)).fetchone()
                if head is not None and head["version"] == row["version"]:
                    return self._row_to_dict(row)  # 幂等发布
                raise Conflict(f"定义 {name}@{row['version']} 已是历史版本，不可再次发布")
            if row["status"] == ARCHIVED:
                raise Conflict(f"定义 {name}@{row['version']} 已归档")

            c.execute("UPDATE definitions SET status=?, published_at=? WHERE name=? AND version=?",
                      (PUBLISHED, now, name, row["version"]))
            c.execute(
                "INSERT INTO definition_heads(name, version) VALUES(?,?) "
                "ON CONFLICT(name) DO UPDATE SET version=excluded.version",
                (name, row["version"]),
            )
            self._audit(c, actor, "definition.publish", f"{name}@{row['version']}",
                        {"checksum": row["checksum"]})
        return self.get(name, row["version"])

    def get(self, name: str, version: int | None = None) -> dict:
        if version is None:
            row = self.store.one(
                "SELECT d.* FROM definitions d JOIN definition_heads h "
                "ON d.name=h.name AND d.version=h.version WHERE d.name=?", (name,))
            if row is None:
                # 只有草稿、从未发布：回落到最新版本，交由调用方判断 status
                row = self.store.one(
                    "SELECT * FROM definitions WHERE name=? ORDER BY version DESC LIMIT 1", (name,))
        else:
            row = self.store.one("SELECT * FROM definitions WHERE name=? AND version=?", (name, version))
        if row is None:
            raise NotFound(f"定义 {name}" + (f"@{version}" if version else "") + " 不存在")
        out = self._row_to_dict(row)
        out["is_head"] = self.store.scalar(
            "SELECT version FROM definition_heads WHERE name=?", (name,)) == out["version"]
        return out

    def get_published(self, name: str, version: int | None = None) -> tuple[dict, WorkflowSpec]:
        row = self.get(name, version)
        if row["status"] != PUBLISHED:
            raise Conflict(f"定义 {name}@{row['version']} 尚未发布，不能启动实例")
        return row, parse_spec(row["spec"])

    def head_version(self, name: str) -> int | None:
        return self.store.scalar("SELECT version FROM definition_heads WHERE name=?", (name,))

    def list_definitions(self) -> list[dict]:
        rows = self.store.all(
            "SELECT d.name, d.version, d.status, d.description, d.checksum, d.published_at,"
            " h.version AS head_version"
            " FROM definitions d LEFT JOIN definition_heads h ON h.name=d.name"
            " JOIN (SELECT name, MAX(version) AS v FROM definitions GROUP BY name) m"
            "   ON m.name=d.name AND m.v=d.version"
            " ORDER BY d.name"
        )
        out = []
        for r in rows:
            versions = self.store.scalar("SELECT COUNT(*) FROM definitions WHERE name=?", (r["name"],), 0)
            out.append({
                "name": r["name"],
                "latest_version": r["version"],
                "latest_status": r["status"],
                "description": r["description"],
                "checksum": r["checksum"],
                "head_version": r["head_version"],
                "version_count": versions,
            })
        return out

    def versions(self, name: str) -> list[dict]:
        rows = self.store.all(
            "SELECT version, status, checksum, created_at, published_at FROM definitions "
            "WHERE name=? ORDER BY version DESC", (name,))
        if not rows:
            raise NotFound(f"定义 {name} 不存在")
        return [dict(r) for r in rows]

    # ---------------- 审计 ----------------

    def _audit(self, c: sqlite3.Connection, actor: str, action: str, resource: str, detail: dict) -> None:
        prev = c.execute("SELECT hash FROM audit ORDER BY id DESC LIMIT 1").fetchone()
        prev_hash = prev["hash"] if prev else "genesis"
        ts = time.time()
        body = dumps({"ts": ts, "actor": actor, "action": action,
                      "resource": resource, "detail": detail})
        # 哈希直接串在"落库的规范化字符串"上，避免校验时重新序列化带来的浮点/键序漂移
        h = hashlib.sha256((prev_hash + body).encode("utf-8")).hexdigest()
        c.execute(
            "INSERT INTO audit(ts, actor, action, resource, detail, prev_hash, hash) "
            "VALUES(?,?,?,?,?,?,?)",
            (ts, actor, action, resource, body, prev_hash, h),
        )

    def audit(self, actor: str, action: str, resource: str, detail: dict | None = None) -> None:
        with self.store.write() as c:
            self._audit(c, actor, action, resource, detail or {})

    def list_audit(self, limit: int = 50) -> list[dict]:
        rows = self.store.all(
            "SELECT id, ts, actor, action, resource, detail, hash FROM audit ORDER BY id DESC LIMIT ?",
            (min(max(limit, 1), 500),))
        return [dict(r) for r in rows]

    def verify_audit(self) -> dict:
        rows = self.store.all("SELECT * FROM audit ORDER BY id ASC")
        prev = "genesis"
        for r in rows:
            expect = hashlib.sha256((prev + r["detail"]).encode("utf-8")).hexdigest()
            if expect != r["hash"] or r["prev_hash"] != prev:
                return {"valid": False, "broken_at": r["id"], "checked": len(rows)}
            prev = r["hash"]
        return {"valid": True, "checked": len(rows)}

    # ---------------- API Key ----------------

    def create_key(self, name: str, scopes: list[str]) -> dict:
        bad = [s for s in scopes if s not in ALL_SCOPES]
        if bad:
            raise SpecError(f"未知作用域：{bad}")
        if not scopes:
            raise SpecError("至少需要一个作用域")
        plain = new_key()
        kid = "key_" + secrets.token_hex(6)
        now = time.time()
        with self.store.write() as c:
            c.execute("INSERT INTO api_keys(id, name, digest, scopes, created_at, revoked) "
                      "VALUES(?,?,?,?,?,0)",
                      (kid, name, digest_key(plain), dumps(sorted(set(scopes))), now))
            self._audit(c, "system", "apikey.create", kid, {"name": name, "scopes": sorted(set(scopes))})
        return {"id": kid, "name": name, "key": plain, "scopes": sorted(set(scopes)), "created_at": now}

    def lookup_key(self, plain: str) -> dict | None:
        row = self.store.one("SELECT * FROM api_keys WHERE digest=? AND revoked=0", (digest_key(plain),))
        if row is None:
            return None
        return {"id": row["id"], "name": row["name"], "scopes": loads(row["scopes"], [])}

    def list_keys(self) -> list[dict]:
        rows = self.store.all("SELECT id, name, scopes, created_at, revoked FROM api_keys ORDER BY created_at")
        return [{"id": r["id"], "name": r["name"], "scopes": loads(r["scopes"], []),
                 "created_at": r["created_at"], "revoked": bool(r["revoked"])} for r in rows]

    def revoke_key(self, kid: str, actor: str = "system") -> None:
        with self.store.write() as c:
            row = c.execute("SELECT id FROM api_keys WHERE id=?", (kid,)).fetchone()
            if row is None:
                raise NotFound(f"ApiKey {kid} 不存在")
            c.execute("UPDATE api_keys SET revoked=1 WHERE id=?", (kid,))
            self._audit(c, actor, "apikey.revoke", kid, {})

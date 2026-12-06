"""测试夹具：每个用例一个独立的库文件。

不使用 `sqlite:///:memory:`：多线程/多连接下每个连接会拿到各自的空库，
测试会莫名其妙地"看不到数据"。
"""

from __future__ import annotations

import pytest
from fastapi.testclient import TestClient

from perennial.app import create_app
from perennial.config import Config
from perennial.engine import Engine
from perennial.registry import ALL_SCOPES, Registry
from perennial.store import Store


class Env:
    def __init__(self, tmp_path):
        self.tmp_path = tmp_path
        self.config = Config(
            data_dir=str(tmp_path),
            db_path=str(tmp_path / "test.db"),
            token_file=str(tmp_path / "test.token"),
            rate_limit_per_sec=0,
            rate_burst=0,
            sweep_enabled=False,
        )
        self.store = Store(self.config.db_path)
        self.registry = Registry(self.store)
        self.engine = Engine(self.store, self.registry)

    def publish(self, name: str, spec: dict, version: int | None = None) -> dict:
        self.registry.save_draft(name, spec)
        return self.registry.publish(name, version)

    def start(self, name: str, payload: dict | None = None, **kw) -> dict:
        return self.engine.start_instance(name, None, payload or {}, **kw)


@pytest.fixture
def env(tmp_path) -> Env:
    return Env(tmp_path)


@pytest.fixture
def app(env):
    return create_app(env.config, store=env.store)


@pytest.fixture
def api(app, env):
    client = TestClient(app)
    key = env.registry.create_key("test", list(ALL_SCOPES))["key"]
    client.headers.update({"Authorization": f"Bearer {key}"})
    return client

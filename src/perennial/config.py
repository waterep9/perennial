"""运行配置（全部可由环境变量覆盖，便于容器化）。"""

from __future__ import annotations

import os
from dataclasses import dataclass, field


def _flag(name: str, default: bool) -> bool:
    raw = os.environ.get(name)
    if raw is None:
        return default
    return raw.strip().lower() in ("1", "true", "yes", "on")


def _float(name: str, default: float) -> float:
    raw = os.environ.get(name)
    if raw is None or raw.strip() == "":
        return default
    try:
        return float(raw)
    except ValueError:
        return default


def default_data_dir() -> str:
    return os.environ.get("PERENNIAL_DATA_DIR") or os.path.abspath("data")


@dataclass
class Config:
    data_dir: str = field(default_factory=default_data_dir)
    db_path: str = ""
    rate_limit_per_sec: float = 50.0
    rate_burst: float = 100.0
    sweep_interval: float = 0.5
    sweep_enabled: bool = True
    token_file: str = ""
    static_dir: str = ""

    def __post_init__(self) -> None:
        if not self.db_path:
            self.db_path = os.environ.get("PERENNIAL_DB") or os.path.join(self.data_dir, "perennial.db")
        if not self.token_file:
            self.token_file = os.path.join(self.data_dir, "perennial.token")

    @classmethod
    def from_env(cls) -> "Config":
        data_dir = default_data_dir()
        return cls(
            data_dir=data_dir,
            rate_limit_per_sec=_float("PERENNIAL_RATE_LIMIT", 50.0),
            rate_burst=_float("PERENNIAL_RATE_BURST", 100.0),
            sweep_interval=_float("PERENNIAL_SWEEP_INTERVAL", 0.5),
            sweep_enabled=_flag("PERENNIAL_SWEEP", True),
        )

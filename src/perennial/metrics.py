"""极简 Prometheus 文本指标。

刻意不引入 prometheus_client：本项目要暴露的指标种类有限，
自实现可以把「指标名 + 标签」完全掌握在手里，也避免额外依赖在
Docker 镜像里带来的版本漂移。
"""

from __future__ import annotations

import threading
from collections import defaultdict


def _fmt_labels(labels: dict | None) -> str:
    if not labels:
        return ""
    inner = ",".join(f'{k}="{str(v).replace(chr(34), chr(92) + chr(34))}"'
                     for k, v in sorted(labels.items()))
    return "{" + inner + "}"


class Metrics:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._counters: dict[tuple[str, str], float] = defaultdict(float)
        self._gauges: dict[tuple[str, str], float] = {}
        self._obs: dict[str, dict] = {}
        self._help: dict[str, str] = {}

    def describe(self, name: str, help_text: str) -> None:
        self._help[name] = help_text

    def inc(self, name: str, value: float = 1, **labels) -> None:
        key = (name, _fmt_labels(labels))
        with self._lock:
            self._counters[key] += value

    def gauge(self, name: str, value: float, **labels) -> None:
        key = (name, _fmt_labels(labels))
        with self._lock:
            self._gauges[key] = value

    def observe(self, name: str, value: float) -> None:
        with self._lock:
            slot = self._obs.setdefault(name, {"count": 0, "sum": 0.0, "max": 0.0})
            slot["count"] += 1
            slot["sum"] += value
            slot["max"] = max(slot["max"], value)

    def snapshot(self) -> dict:
        with self._lock:
            return {
                "counters": {f"{k[0]}{k[1]}": v for k, v in self._counters.items()},
                "gauges": {f"{k[0]}{k[1]}": v for k, v in self._gauges.items()},
                "observations": {k: dict(v) for k, v in self._obs.items()},
            }

    def render(self) -> str:
        lines: list[str] = []
        emitted: set[str] = set()
        with self._lock:
            for (name, labels), value in sorted(self._counters.items()):
                if name not in self._help:
                    continue
                if name not in emitted:
                    lines.append(f"# HELP {name} {self._help[name]}")
                    lines.append(f"# TYPE {name} counter")
                    emitted.add(name)
                lines.append(f"{name}{labels} {value:g}")
            for (name, labels), value in sorted(self._gauges.items()):
                if name not in emitted:
                    lines.append(f"# HELP {name} {self._help.get(name, name)}")
                    lines.append(f"# TYPE {name} gauge")
                    emitted.add(name)
                lines.append(f"{name}{labels} {value:g}")
            for name, slot in sorted(self._obs.items()):
                lines.append(f"# HELP {name} 累计耗时（秒）")
                lines.append(f"# TYPE {name} summary")
                lines.append(f'{name}_count {slot["count"]:g}')
                lines.append(f'{name}_sum {slot["sum"]:.6f}')
                lines.append(f'{name}_max {slot["max"]:.6f}')
        return "\n".join(lines) + "\n"


class NullMetrics(Metrics):
    def inc(self, name: str, value: float = 1, **labels) -> None:  # noqa: D102
        pass

    def gauge(self, name: str, value: float, **labels) -> None:  # noqa: D102
        pass

    def observe(self, name: str, value: float) -> None:  # noqa: D102
        pass

    def render(self) -> str:  # noqa: D102
        return ""

"""工作流定义 DSL：解析、校验与输入渲染。

设计取舍
--------
工作流不用"任意 Python 代码"表达（那需要沙箱、版本隔离、幂等不可控），
而用一份受限的声明式 DSL：顺序步骤 + 三类节点（activity / timer / signal）。
好处是可静态校验、可确定性重放、可以跨语言 worker 执行；
代价是表达能力有限（无任意分支），换来的是可运维性——
生产环境里"能重放、能审计、能回滚版本"比"能写任意逻辑"更重要。
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field

from .errors import SpecError

STEP_TYPES = ("activity", "timer", "signal")
ON_ERROR_POLICIES = ("fail", "compensate", "continue")

_PLACEHOLDER = re.compile(r"\$\{([a-zA-Z0-9_.\-\[\]]+)\}")


@dataclass(frozen=True)
class RetryPolicy:
    """指数退避重试策略。max_attempts 含首次尝试。"""

    max_attempts: int = 1
    initial_backoff_ms: int = 200
    max_backoff_ms: int = 5000
    multiplier: float = 2.0

    def delay_seconds(self, next_attempt: int) -> float:
        """第 next_attempt 次尝试（>=2）相对上一次失败的等待时间。"""
        exponent = max(0, next_attempt - 2)
        raw = self.initial_backoff_ms * (self.multiplier ** exponent)
        return min(raw, self.max_backoff_ms) / 1000.0

    def to_dict(self) -> dict:
        return {
            "max_attempts": self.max_attempts,
            "initial_backoff_ms": self.initial_backoff_ms,
            "max_backoff_ms": self.max_backoff_ms,
            "multiplier": self.multiplier,
        }


@dataclass(frozen=True)
class Step:
    id: str
    type: str
    activity: str | None = None
    input: dict = field(default_factory=dict)
    retry: RetryPolicy = field(default_factory=RetryPolicy)
    timeout_ms: int | None = None
    compensate: str | None = None
    on_error: str = "fail"
    duration_ms: int | None = None
    signal_name: str | None = None
    signal_timeout_ms: int | None = None

    def to_dict(self) -> dict:
        out = {
            "id": self.id,
            "type": self.type,
            "input": self.input,
            "retry": self.retry.to_dict(),
            "on_error": self.on_error,
        }
        if self.activity:
            out["activity"] = self.activity
        if self.timeout_ms is not None:
            out["timeout_ms"] = self.timeout_ms
        if self.compensate:
            out["compensate"] = self.compensate
        if self.duration_ms is not None:
            out["duration_ms"] = self.duration_ms
        if self.signal_name:
            out["signal_name"] = self.signal_name
        if self.signal_timeout_ms is not None:
            out["signal_timeout_ms"] = self.signal_timeout_ms
        return out


@dataclass(frozen=True)
class WorkflowSpec:
    steps: tuple[Step, ...]
    description: str = ""
    output_from: str | None = None

    def step(self, step_id: str) -> Step | None:
        for s in self.steps:
            if s.id == step_id:
                return s
        return None

    def step_index(self, step_id: str) -> int:
        for i, s in enumerate(self.steps):
            if s.id == step_id:
                return i
        raise KeyError(step_id)

    def to_dict(self) -> dict:
        out = {"steps": [s.to_dict() for s in self.steps]}
        if self.description:
            out["description"] = self.description
        if self.output_from:
            out["output_from"] = self.output_from
        return out


def _need(cond: bool, msg: str) -> None:
    if not cond:
        raise SpecError(msg)


def _as_int(value, name: str, *, minimum: int | None = None, maximum: int | None = None) -> int:
    _need(isinstance(value, int) and not isinstance(value, bool), f"{name} 必须是整数")
    if minimum is not None:
        _need(value >= minimum, f"{name} 不能小于 {minimum}")
    if maximum is not None:
        _need(value <= maximum, f"{name} 不能大于 {maximum}")
    return value


def _parse_retry(raw) -> RetryPolicy:
    if raw is None:
        return RetryPolicy()
    _need(isinstance(raw, dict), "retry 必须是对象")
    unknown = set(raw) - {"max_attempts", "initial_backoff_ms", "max_backoff_ms", "multiplier"}
    _need(not unknown, f"retry 含未知字段：{sorted(unknown)}")
    max_attempts = _as_int(raw.get("max_attempts", 1), "retry.max_attempts", minimum=1, maximum=20)
    initial = _as_int(raw.get("initial_backoff_ms", 200), "retry.initial_backoff_ms", minimum=0, maximum=600000)
    cap = _as_int(raw.get("max_backoff_ms", 5000), "retry.max_backoff_ms", minimum=0, maximum=3600000)
    multiplier = raw.get("multiplier", 2.0)
    _need(isinstance(multiplier, (int, float)) and not isinstance(multiplier, bool), "retry.multiplier 必须是数字")
    _need(1.0 <= float(multiplier) <= 10.0, "retry.multiplier 必须在 1.0 到 10.0 之间")
    _need(initial <= cap, "retry.initial_backoff_ms 不能大于 retry.max_backoff_ms")
    return RetryPolicy(max_attempts, initial, cap, float(multiplier))


def _parse_step(raw, index: int, seen: set[str]) -> Step:
    _need(isinstance(raw, dict), f"steps[{index}] 必须是对象")
    unknown = set(raw) - {
        "id", "type", "activity", "input", "retry", "timeout_ms", "compensate",
        "on_error", "duration_ms", "signal_name", "signal_timeout_ms",
    }
    _need(not unknown, f"steps[{index}] 含未知字段：{sorted(unknown)}")

    step_id = raw.get("id")
    _need(isinstance(step_id, str) and step_id.strip() != "", f"steps[{index}].id 必须是非空字符串")
    _need(len(step_id) <= 64, f"steps[{index}].id 过长（<=64）")
    _need(step_id not in seen, f"step id 重复：{step_id}")
    seen.add(step_id)

    step_type = raw.get("type", "activity")
    _need(step_type in STEP_TYPES, f"steps[{index}].type 必须是 {list(STEP_TYPES)} 之一")

    input_data = raw.get("input", {}) or {}
    _need(isinstance(input_data, dict), f"steps[{index}].input 必须是对象")

    on_error = raw.get("on_error", "fail")
    _need(on_error in ON_ERROR_POLICIES, f"steps[{index}].on_error 必须是 {list(ON_ERROR_POLICIES)} 之一")

    retry = _parse_retry(raw.get("retry"))

    timeout_ms = raw.get("timeout_ms")
    if timeout_ms is not None:
        timeout_ms = _as_int(timeout_ms, f"steps[{index}].timeout_ms", minimum=1, maximum=3600000)

    compensate = raw.get("compensate")
    if compensate is not None:
        _need(isinstance(compensate, str) and compensate.strip() != "", f"steps[{index}].compensate 必须是非空字符串")
        _need(step_type == "activity", f"steps[{index}]: 只有 activity 步骤可以声明 compensate")

    if step_type == "activity":
        activity = raw.get("activity")
        _need(isinstance(activity, str) and activity.strip() != "", f"steps[{index}].activity 必填")
        _need(len(activity) <= 96, f"steps[{index}].activity 过长（<=96）")
        return Step(
            id=step_id, type=step_type, activity=activity, input=input_data,
            retry=retry, timeout_ms=timeout_ms, compensate=compensate, on_error=on_error,
        )

    if step_type == "timer":
        duration_ms = raw.get("duration_ms")
        _need(duration_ms is not None, f"steps[{index}].duration_ms 必填（timer 步骤）")
        duration_ms = _as_int(duration_ms, f"steps[{index}].duration_ms", minimum=1, maximum=86400000)
        _need(compensate is None, f"steps[{index}]: timer 步骤不支持 compensate")
        return Step(id=step_id, type=step_type, input=input_data, retry=retry,
                    timeout_ms=timeout_ms, on_error=on_error, duration_ms=duration_ms)

    # signal
    signal_name = raw.get("signal_name") or step_id
    _need(isinstance(signal_name, str) and signal_name.strip() != "", f"steps[{index}].signal_name 必须是非空字符串")
    signal_timeout = raw.get("signal_timeout_ms")
    if signal_timeout is not None:
        signal_timeout = _as_int(signal_timeout, f"steps[{index}].signal_timeout_ms", minimum=1, maximum=86400000)
    _need(compensate is None, f"steps[{index}]: signal 步骤不支持 compensate")
    return Step(id=step_id, type=step_type, input=input_data, retry=retry, timeout_ms=timeout_ms,
                on_error=on_error, signal_name=signal_name, signal_timeout_ms=signal_timeout)


def parse_spec(raw) -> WorkflowSpec:
    """把外部 JSON 校验并固化成不可变 Spec。"""
    _need(isinstance(raw, dict), "spec 必须是对象")
    unknown = set(raw) - {"steps", "description", "output_from"}
    _need(not unknown, f"spec 含未知字段：{sorted(unknown)}")
    steps_raw = raw.get("steps")
    _need(isinstance(steps_raw, list) and steps_raw, "spec.steps 必须是非空数组")
    _need(len(steps_raw) <= 200, "spec.steps 最多 200 个步骤")

    seen: set[str] = set()
    steps = tuple(_parse_step(s, i, seen) for i, s in enumerate(steps_raw))

    output_from = raw.get("output_from")
    if output_from is not None:
        _need(isinstance(output_from, str) and output_from in seen, "spec.output_from 必须引用已定义的 step id")

    description = raw.get("description", "")
    _need(isinstance(description, str) and len(description) <= 500, "spec.description 必须是不超过 500 字的字符串")

    # 补偿动作本身必须能被解析为 activity 名，避免运行期才发现配置写错
    for s in steps:
        if s.compensate:
            _need(len(s.compensate) <= 96, f"step {s.id} 的 compensate 名称过长")

    return WorkflowSpec(steps=steps, description=description, output_from=output_from)


def _resolve(path: str, ctx: dict):
    cur = ctx
    for part in path.split("."):
        if part == "":
            raise KeyError(path)
        if isinstance(cur, dict):
            if part not in cur:
                raise KeyError(path)
            cur = cur[part]
        elif isinstance(cur, list):
            if not part.isdigit():
                raise KeyError(path)
            idx = int(part)
            if idx >= len(cur):
                raise KeyError(path)
            cur = cur[idx]
        else:
            raise KeyError(path)
    return cur


def render(value, ctx: dict):
    """递归替换 ``${input.x}`` / ``${steps.a.result.y}`` 形式的占位符。

    整串只有一个占位符时返回原始对象（保留类型），
    否则做字符串插值。缺失路径抛 SpecError，让错误在调度点显式暴露，
    而不是把 "None" 静默塞进下游活动。
    """
    if isinstance(value, str):
        matches = list(_PLACEHOLDER.finditer(value))
        if not matches:
            return value
        if len(matches) == 1 and matches[0].span() == (0, len(value)):
            try:
                return _resolve(matches[0].group(1), ctx)
            except KeyError:
                raise SpecError(f"占位符无法解析：${{{matches[0].group(1)}}}") from None

        def repl(m):
            try:
                resolved = _resolve(m.group(1), ctx)
            except KeyError:
                raise SpecError(f"占位符无法解析：${{{m.group(1)}}}") from None
            return resolved if isinstance(resolved, str) else str(resolved)

        return _PLACEHOLDER.sub(repl, value)
    if isinstance(value, dict):
        return {k: render(v, ctx) for k, v in value.items()}
    if isinstance(value, list):
        return [render(v, ctx) for v in value]
    return value

"""DSL 解析与输入渲染的单元测试。"""

from __future__ import annotations

import pytest

from perennial.dsl import RetryPolicy, parse_spec, render
from perennial.errors import SpecError


def test_parse_minimal_spec():
    spec = parse_spec({"steps": [{"id": "a", "activity": "do_a"}]})
    assert len(spec.steps) == 1
    assert spec.steps[0].type == "activity"
    assert spec.steps[0].retry.max_attempts == 1


def test_parse_full_spec_roundtrip():
    raw = {
        "description": "demo",
        "output_from": "b",
        "steps": [
            {"id": "a", "type": "activity", "activity": "do_a", "input": {"k": 1},
             "retry": {"max_attempts": 3, "initial_backoff_ms": 10, "max_backoff_ms": 100,
                       "multiplier": 2.0},
             "timeout_ms": 5000, "compensate": "undo_a", "on_error": "continue"},
            {"id": "t", "type": "timer", "duration_ms": 100},
            {"id": "s", "type": "signal", "signal_name": "approve", "signal_timeout_ms": 1000},
            {"id": "b", "type": "activity", "activity": "do_b"},
        ],
    }
    spec = parse_spec(raw)
    assert spec.output_from == "b"
    assert spec.step("a").compensate == "undo_a"
    assert spec.step("t").duration_ms == 100
    assert spec.step("s").signal_name == "approve"
    assert spec.to_dict()["steps"][0]["retry"]["max_attempts"] == 3


def test_signal_name_defaults_to_step_id():
    spec = parse_spec({"steps": [{"id": "wait", "type": "signal"}]})
    assert spec.step("wait").signal_name == "wait"


@pytest.mark.parametrize("raw, needle", [
    ({}, "spec.steps"),
    ({"steps": []}, "spec.steps"),
    ({"steps": [{"id": "a", "activity": "x"}, {"id": "a", "activity": "y"}]}, "重复"),
    ({"steps": [{"id": "", "activity": "x"}]}, "非空字符串"),
    ({"steps": [{"id": "a"}]}, "activity 必填"),
    ({"steps": [{"id": "a", "activity": "x", "retry": {"max_attempts": 0}}]}, "max_attempts"),
    ({"steps": [{"id": "a", "activity": "x", "retry": {"initial_backoff_ms": 100,
                                                      "max_backoff_ms": 10}}]}, "不能大于"),
    ({"steps": [{"id": "a", "activity": "x", "retry": {"max_attempts": 3, "jitter": 1}}]}, "未知字段"),
    ({"steps": [{"id": "a", "type": "timer"}]}, "duration_ms"),
    ({"steps": [{"id": "a", "activity": "x", "on_error": "explode"}]}, "on_error"),
    ({"steps": [{"id": "a", "type": "timer", "duration_ms": 10, "compensate": "undo"}]}, "compensate"),
    ({"steps": [{"id": "a", "activity": "x", "bogus": 1}]}, "未知字段"),
    ({"steps": [{"id": "a", "activity": "x"}], "output_from": "zzz"}, "output_from"),
])
def test_spec_validation_errors(raw, needle):
    with pytest.raises(SpecError) as exc:
        parse_spec(raw)
    assert needle in str(exc.value)


def test_retry_backoff_is_capped():
    policy = RetryPolicy(max_attempts=10, initial_backoff_ms=100, max_backoff_ms=500, multiplier=3.0)
    assert policy.delay_seconds(2) == pytest.approx(0.1)
    assert policy.delay_seconds(3) == pytest.approx(0.3)
    assert policy.delay_seconds(4) == pytest.approx(0.5)  # 0.9 被 500ms 截断
    assert policy.delay_seconds(9) == pytest.approx(0.5)


def test_render_preserves_type_for_whole_placeholder():
    ctx = {"input": {"n": 3, "obj": {"k": [1, 2]}}, "steps": {}}
    assert render("${input.n}", ctx) == 3
    assert render("${input.obj}", ctx) == {"k": [1, 2]}
    assert render("n=${input.n}", ctx) == "n=3"
    assert render({"a": ["${input.n}", 5]}, ctx) == {"a": [3, 5]}


def test_render_resolves_step_results():
    ctx = {"input": {}, "steps": {"a": {"result": {"id": "A1", "list": [{"v": 9}]}}}}
    assert render("${steps.a.result.id}", ctx) == "A1"
    assert render("${steps.a.result.list[0].v}".replace("[0]", ".0"), ctx) == 9


def test_render_missing_path_raises():
    with pytest.raises(SpecError) as exc:
        render("${input.nope}", {"input": {}, "steps": {}})
    assert "无法解析" in str(exc.value)


def test_render_leaves_plain_strings():
    assert render("hello", {}) == "hello"
    assert render(42, {}) == 42
    assert render(None, {}) is None

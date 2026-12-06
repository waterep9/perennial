"""演示数据：示例工作流、可执行的本地活动、以及一键 seed。

这部分是"让项目跑起来"的胶水：它既被 CLI 用到，也被 scenarios.py 用于
端到端演练。活动实现故意保持无副作用（不真的扣款/发货），
让引擎行为可以被反复验证而不污染外部系统。
"""

from __future__ import annotations

import hashlib
import inspect
import os
import time
from typing import Any, Callable

from .config import Config
from .dsl import parse_spec
from .engine import Engine
from .errors import Conflict, PerennialError
from .registry import ALL_SCOPES, Registry


class ActivityError(Exception):
    """活动业务失败（会被上报为 ActivityFailed，触发引擎重试策略）。"""


# --------------------------------------------------------------------------
# 示例工作流：订单履约（Saga + 人工风控 + 结算延时）
# --------------------------------------------------------------------------

ORDER_FULFILLMENT = {
    "description": "订单履约：库存预留→支付→人工风控审批→结算→发货，失败按逆序补偿",
    "steps": [
        {
            "id": "validate",
            "type": "activity",
            "activity": "validate_order",
            "input": {"order": "${input.order}"},
            "retry": {"max_attempts": 3, "initial_backoff_ms": 100, "max_backoff_ms": 800},
            "timeout_ms": 30000,
        },
        {
            "id": "reserve",
            "type": "activity",
            "activity": "reserve_stock",
            "compensate": "release_stock",
            "input": {"sku": "${input.order.sku}", "qty": "${input.order.qty}"},
            "retry": {"max_attempts": 2, "initial_backoff_ms": 100},
            "timeout_ms": 30000,
        },
        {
            "id": "charge",
            "type": "activity",
            "activity": "charge_card",
            "compensate": "refund_card",
            "input": {"order_id": "${input.order.id}", "amount": "${input.order.amount}"},
            "retry": {"max_attempts": 3, "initial_backoff_ms": 150, "max_backoff_ms": 1200},
            "timeout_ms": 30000,
        },
        {
            "id": "approve",
            "type": "signal",
            "signal_name": "risk_approval",
            "signal_timeout_ms": 60000,
            "on_error": "continue",
        },
        {
            "id": "settle",
            "type": "timer",
            "duration_ms": 300,
        },
        {
            "id": "ship",
            "type": "activity",
            "activity": "ship_order",
            "compensate": "cancel_shipment",
            "input": {"order_id": "${input.order.id}"},
            "retry": {"max_attempts": 2, "initial_backoff_ms": 200},
            "timeout_ms": 30000,
        },
        {
            "id": "notify",
            "type": "activity",
            "activity": "send_receipt",
            "input": {"order_id": "${input.order.id}", "shipped": "${steps.ship.result.tracking_no}"},
            "retry": {"max_attempts": 2, "initial_backoff_ms": 100},
            "on_error": "continue",
            "timeout_ms": 15000,
        },
    ],
}


# --------------------------------------------------------------------------
# 示例工作流：周期性对账（验证纯顺序 + 单补偿的简单形态）
# --------------------------------------------------------------------------

STATEMENT_RECONCILE = {
    "description": "对账批处理：拉取账单→比对差异→归档，失败时回滚归档",
    "steps": [
        {
            "id": "fetch",
            "type": "activity",
            "activity": "fetch_statement",
            "input": {"period": "${input.period}"},
            "retry": {"max_attempts": 3, "initial_backoff_ms": 200, "max_backoff_ms": 2000},
            "timeout_ms": 30000,
        },
        {
            "id": "diff",
            "type": "activity",
            "activity": "diff_statement",
            "input": {"statement": "${steps.fetch.result.statement_id}"},
            "retry": {"max_attempts": 2},
            "timeout_ms": 30000,
        },
        {
            "id": "archive",
            "type": "activity",
            "activity": "archive_diff",
            "compensate": "unarchive_diff",
            "input": {"statement": "${steps.fetch.result.statement_id}", "mismatch": "${steps.diff.result.mismatch}"},
            "retry": {"max_attempts": 2},
            "timeout_ms": 30000,
        },
    ],
}


# --------------------------------------------------------------------------
# 本地活动实现
# --------------------------------------------------------------------------

def _validate_order(order: dict) -> dict:
    if not isinstance(order, dict):
        raise ActivityError("order 必须是对象")
    for field in ("id", "sku", "qty", "amount"):
        if field not in order:
            raise ActivityError(f"订单缺少字段 {field}")
    if order["qty"] <= 0:
        raise ActivityError("数量必须大于 0")
    if order["amount"] <= 0:
        raise ActivityError("金额必须大于 0")
    return {"order_id": order["id"], "valid": True}


def _reserve_stock(sku: str, qty: int) -> dict:
    if sku == "OOS":
        raise ActivityError(f"库存不足：{sku}")
    return {"sku": sku, "qty": qty, "reservation": f"rsv-{sku}-{qty}"}


def _release_stock(reservation: str | None = None) -> dict:
    return {"released": reservation or "unknown"}


def _charge_card(order_id: str, amount: float) -> dict:
    if amount > 100000:
        raise ActivityError("单笔金额超过风控阈值")
    return {"order_id": order_id, "charged": amount, "txn": f"txn-{order_id}"}


def _refund_card(txn: str | None = None) -> dict:
    return {"refunded": txn or "unknown"}


def _ship_order(order_id: str) -> dict:
    if order_id.startswith("BLOCKED"):
        raise ActivityError("订单被风控拦截，无法发货")
    digest = hashlib.md5(order_id.encode("utf-8")).hexdigest()[:8].upper()
    return {"order_id": order_id, "tracking_no": f"SF{digest}"}


def _cancel_shipment(tracking_no: str | None = None) -> dict:
    return {"canceled": tracking_no or "unknown"}


def _send_receipt(order_id: str, shipped: str | None = None) -> dict:
    return {"order_id": order_id, "tracking_no": shipped, "sent": True}


def _fetch_statement(period: str) -> dict:
    if period == "BAD":
        raise ActivityError("账单源不可用")
    return {"statement_id": f"stmt-{period}", "period": period}


def _diff_statement(statement: str) -> dict:
    return {"statement": statement, "mismatch": 0 if "ok" in statement else 2}


def _archive_diff(statement: str, mismatch: int = 0) -> dict:
    return {"archived": statement, "mismatch": mismatch}


def _unarchive_diff(archived: str | None = None) -> dict:
    return {"restored": archived or "unknown"}


ACTIVITIES: dict[str, Callable[..., Any]] = {
    "validate_order": _validate_order,
    "reserve_stock": _reserve_stock,
    "release_stock": _release_stock,
    "charge_card": _charge_card,
    "refund_card": _refund_card,
    "ship_order": _ship_order,
    "cancel_shipment": _cancel_shipment,
    "send_receipt": _send_receipt,
    "fetch_statement": _fetch_statement,
    "diff_statement": _diff_statement,
    "archive_diff": _archive_diff,
    "unarchive_diff": _unarchive_diff,
}


def run_activity(name: str, payload: dict) -> Any:
    """按活动名调用本地实现。

    补偿任务的入参是 ``{input, result, error}`` 信封，与业务活动的入参形状
    不同；这里按函数签名过滤 kwargs，让同一份活动实现既能被正常调用，
    也能接收补偿信封（多出来的键不会炸掉调用）。
    """
    fn = ACTIVITIES.get(name)
    if fn is None:
        raise ActivityError(f"未知活动：{name}")
    if not isinstance(payload, dict):
        payload = {"value": payload}
    params = inspect.signature(fn).parameters
    if not any(p.kind is inspect.Parameter.VAR_KEYWORD for p in params.values()):
        payload = {k: v for k, v in payload.items() if k in params}
    return fn(**payload)


# --------------------------------------------------------------------------
# seed
# --------------------------------------------------------------------------

def ensure_console_key(registry: Registry, config: Config) -> str:
    os.makedirs(config.data_dir, exist_ok=True)
    if os.path.exists(config.token_file):
        with open(config.token_file, "r", encoding="utf-8") as fh:
            existing = fh.read().strip()
        if existing and registry.lookup_key(existing):
            return existing
    created = registry.create_key("console", list(ALL_SCOPES))
    with open(config.token_file, "w", encoding="utf-8") as fh:
        fh.write(created["key"])
    return created["key"]


def ensure_definition(registry: Registry, name: str, spec: dict) -> dict:
    """按**规范化后**的 DSL 比较，避免默认值补齐导致误判为"内容变了"。"""
    want = parse_spec(spec).to_dict()
    try:
        current = registry.get(name)
        if parse_spec(current["spec"]).to_dict() == want:
            return current
    except PerennialError:
        pass
    registry.save_draft(name, spec, actor="seed")
    return registry.publish(name, None, actor="seed")


def seed_demo(engine: Engine, registry: Registry, config: Config,
              start_instances: bool = True, auto_approve: bool = True) -> dict:
    token = ensure_console_key(registry, config)
    order = ensure_definition(registry, "order_fulfillment", ORDER_FULFILLMENT)
    reconcile = ensure_definition(registry, "statement_reconcile", STATEMENT_RECONCILE)

    created: list[str] = []
    approved: list[str] = []
    if start_instances:
        samples = [
            {"order": {"id": "A-1001", "sku": "SKU-RED", "qty": 2, "amount": 199.0},
             "note": "演示：正常履约，走完全部步骤"},
            {"order": {"id": "A-1002", "sku": "SKU-BLUE", "qty": 1, "amount": 59.9},
             "note": "演示：卡在人工风控审批（signal），留在控制台里等人处理"},
            {"order": {"id": "A-1003", "sku": "OOS", "qty": 1, "amount": 20.0},
             "note": "演示：库存不足，重试耗尽后直接失败（无可补偿步骤）"},
            {"order": {"id": "BLOCKED-1004", "sku": "SKU-GREEN", "qty": 1, "amount": 88.0},
             "note": "演示：发货被拦截，逆序补偿退款与释放库存"},
        ]
        started: list[tuple[str, str]] = []
        for payload in samples:
            try:
                inst = engine.start_instance("order_fulfillment", None, payload,
                                             idempotency_key=f"seed:{payload['order']['id']}",
                                             tags=["demo", payload["order"]["id"]], actor="seed")
                created.append(inst["id"])
                started.append((payload["order"]["id"], inst["id"]))
            except Conflict:
                continue
        # A-1001 / BLOCKED-1004 提前投递审批信号：信号会先被缓存，
        # 等 approve 步骤真正激活时立即消费（也顺带演示了信号缓冲）。
        if auto_approve:
            for order_id, iid in started:
                if order_id in ("A-1001", "BLOCKED-1004"):
                    try:
                        engine.deliver_signal(iid, "risk_approval",
                                              {"approved": True, "by": "auto-demo"})
                        approved.append(iid)
                    except Conflict:
                        pass
        try:
            inst = engine.start_instance("statement_reconcile", None, {"period": "2026-11"},
                                        idempotency_key="seed:stmt-2026-11",
                                        tags=["demo"], actor="seed")
            created.append(inst["id"])
        except Conflict:
            pass

    return {
        "token": token,
        "definitions": [f"order_fulfillment@{order['version']}",
                        f"statement_reconcile@{reconcile['version']}"],
        "instances": created,
        "approved": approved,
    }


def demo_worker_loop(engine: Engine, worker_id: str, *, once: bool = False,
                     fail_activity: str | None = None,
                     poll_interval: float = 0.2) -> dict:
    """内置 worker：领任务 → 执行 → 上报，供本地演示与演练脚本使用。"""
    stats = {"processed": 0, "failed": 0, "idle": 0}
    while True:
        task = engine.poll_task(worker_id, lease_ms=10000)
        if task is None:
            stats["idle"] += 1
            if once:
                return stats
            time.sleep(poll_interval)
            continue
        stats["processed"] += 1
        try:
            if fail_activity and task["activity"] == fail_activity:
                raise ActivityError(f"注入失败：{task['activity']}")
            result = run_activity(task["activity"], task["input"])
        except Exception as exc:  # noqa: BLE001 - 任何异常都按活动失败上报
            stats["failed"] += 1
            try:
                engine.report_task(task["id"], worker_id, False, None, str(exc))
            except Conflict:
                pass
        else:
            try:
                engine.report_task(task["id"], worker_id, True, result, None)
            except Conflict:
                pass
        if once:
            return stats

from datetime import datetime, timezone
from decimal import Decimal, ROUND_HALF_UP
import math
from typing import Any

from config import (
    INVENTORY_REJECTED_TOPIC,
    INVENTORY_RESERVED_TOPIC,
    MAX_PAYMENT_AMOUNT,
    ORDERS_RISK_SCORED_TOPIC,
    PAYMENTS_COMPLETED_TOPIC,
    PAYMENTS_FAILED_TOPIC,
)

CATALOG_ITEMS = {"coffee", "tea", "croissant", "sandwich", "muffin"}
DEFAULT_INVENTORY: dict[str, int] = {
    "coffee": 50,
    "tea": 40,
    "croissant": 20,
    "sandwich": 15,
    "muffin": 10,
}


def _round_money(value: Decimal | int | float) -> float:
    return float(Decimal(str(value)).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP))


def _is_positive_int(value: Any) -> bool:
    return not isinstance(value, bool) and isinstance(value, int) and value > 0


def _is_positive_finite_number(value: Any) -> bool:
    return (
        not isinstance(value, bool)
        and isinstance(value, (int, float))
        and math.isfinite(value)
        and value > 0
    )


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def validate_order(payload: Any) -> tuple[dict[str, Any] | None, list[str]]:
    """Validate and enrich an incoming order event.

    Returns (enriched_order, errors). When errors is non-empty,
    enriched_order is None and the event should be routed to the DLQ.
    """
    if not isinstance(payload, dict):
        return None, [f"Order payload must be a JSON object, got {type(payload).__name__}"]

    if "__decode_error__" in payload:
        return None, [f"Malformed JSON payload: {payload['__decode_error__']}"]

    errors: list[str] = []

    order_id = payload.get("order_id")
    if not isinstance(order_id, str) or not order_id.strip():
        errors.append("order_id must be a non-empty string")

    customer_id = payload.get("customer_id")
    if not isinstance(customer_id, str) or not customer_id.strip():
        errors.append("customer_id must be a non-empty string")

    item = payload.get("item")
    if not isinstance(item, str) or item not in CATALOG_ITEMS:
        errors.append(
            f"item must be one of {sorted(CATALOG_ITEMS)}, got {item!r}"
        )

    quantity = payload.get("quantity")
    if not _is_positive_int(quantity):
        errors.append(f"quantity must be a positive integer, got {quantity!r}")

    unit_price = payload.get("unit_price")
    if not _is_positive_finite_number(unit_price):
        errors.append(f"unit_price must be a positive finite number, got {unit_price!r}")

    if errors:
        return None, errors

    unit_price_decimal = Decimal(str(unit_price)).quantize(
        Decimal("0.01"), rounding=ROUND_HALF_UP
    )
    total_amount = _round_money(unit_price_decimal * quantity)
    enriched = {
        "order_id": order_id.strip(),
        "customer_id": customer_id.strip(),
        "item": item,
        "quantity": quantity,
        "unit_price": float(unit_price_decimal),
        "total_amount": total_amount,
        "created_at": payload.get("created_at") or utc_now_iso(),
        "validated_at": utc_now_iso(),
    }
    return enriched, []


def validate_payment_order(payload: Any) -> list[str]:
    """Validate the fields required by the payment service on `orders.validated`."""
    if not isinstance(payload, dict):
        return [f"Order payload must be a JSON object, got {type(payload).__name__}"]
    if "__decode_error__" in payload:
        return [f"Malformed JSON payload: {payload['__decode_error__']}"]

    errors: list[str] = []
    if not isinstance(payload.get("order_id"), str) or not payload["order_id"].strip():
        errors.append("order_id must be a non-empty string")
    if not isinstance(payload.get("customer_id"), str) or not payload["customer_id"].strip():
        errors.append("customer_id must be a non-empty string")
    if not _is_positive_finite_number(payload.get("total_amount")):
        errors.append(
            f"total_amount must be a positive finite number, got {payload.get('total_amount')!r}"
        )
    return errors


def validate_inventory_order(payload: Any) -> list[str]:
    """Validate the fields required by the inventory service on `orders.validated`."""
    if not isinstance(payload, dict):
        return [f"Order payload must be a JSON object, got {type(payload).__name__}"]
    if "__decode_error__" in payload:
        return [f"Malformed JSON payload: {payload['__decode_error__']}"]

    errors: list[str] = []
    if not isinstance(payload.get("order_id"), str) or not payload["order_id"].strip():
        errors.append("order_id must be a non-empty string")
    if not isinstance(payload.get("customer_id"), str) or not payload["customer_id"].strip():
        errors.append("customer_id must be a non-empty string")
    if not isinstance(payload.get("item"), str) or not payload["item"].strip():
        errors.append(f"item must be a non-empty string, got {payload.get('item')!r}")
    if not _is_positive_int(payload.get("quantity")):
        errors.append(f"quantity must be a positive integer, got {payload.get('quantity')!r}")
    return errors


def validate_risk_order(payload: Any) -> list[str]:
    """Validate the fields required by the ML risk-scoring service on `orders.validated`."""
    errors = validate_inventory_order(payload)
    if isinstance(payload, dict) and "__decode_error__" not in payload:
        if not _is_positive_finite_number(payload.get("unit_price")):
            errors.append(
                f"unit_price must be a positive finite number, got {payload.get('unit_price')!r}"
            )
        if not _is_positive_finite_number(payload.get("total_amount")):
            errors.append(
                f"total_amount must be a positive finite number, got {payload.get('total_amount')!r}"
            )
    return errors


def build_dlq_event(
    original_payload: Any,
    errors: list[str],
    source_topic: str,
    partition: int,
    offset: int,
) -> dict[str, Any]:
    return {
        "source_topic": source_topic,
        "source_partition": partition,
        "source_offset": offset,
        "errors": errors,
        "payload": original_payload,
        "failed_at": utc_now_iso(),
    }


def evaluate_payment(
    order: dict[str, Any],
    max_amount: float = MAX_PAYMENT_AMOUNT,
) -> tuple[str, dict[str, Any]]:
    """Return (target_topic, payment_event) for a validated order."""
    total = float(order["total_amount"])
    base_event = {
        "order_id": order["order_id"],
        "customer_id": order["customer_id"],
        "amount": round(total, 2),
        "processed_at": utc_now_iso(),
    }
    if total > max_amount:
        return (
            PAYMENTS_FAILED_TOPIC,
            {
                **base_event,
                "status": "failed",
                "reason": f"amount ${total:.2f} exceeds limit ${max_amount:.2f}",
            },
        )
    return (
        PAYMENTS_COMPLETED_TOPIC,
        {
            **base_event,
            "status": "completed",
        },
    )


def evaluate_inventory(
    order: dict[str, Any],
    stock: dict[str, int],
) -> tuple[str, dict[str, Any]]:
    """Reserve stock in-place if available and return (target_topic, event)."""
    item = order["item"]
    quantity = int(order["quantity"])
    available = stock.get(item, 0)
    base_event = {
        "order_id": order["order_id"],
        "customer_id": order["customer_id"],
        "item": item,
        "quantity": quantity,
        "processed_at": utc_now_iso(),
    }

    if quantity > available:
        return (
            INVENTORY_REJECTED_TOPIC,
            {
                **base_event,
                "status": "rejected",
                "available": available,
                "reason": f"requested {quantity} {item}, only {available} available",
            },
        )

    stock[item] = available - quantity
    return (
        INVENTORY_RESERVED_TOPIC,
        {
            **base_event,
            "status": "reserved",
            "remaining": stock[item],
        },
    )


def format_notification(topic: str, event: Any) -> str:
    """Format an outcome event from payment or inventory into a readable message."""
    if not isinstance(event, dict):
        return f"[{topic}] {event}"

    order_id = event.get("order_id", "unknown")
    customer_id = event.get("customer_id", "unknown")

    if topic == PAYMENTS_COMPLETED_TOPIC:
        return f"[PAYMENT OK]     order={order_id} customer={customer_id} charged=${event['amount']:.2f}"
    if topic == PAYMENTS_FAILED_TOPIC:
        return (
            f"[PAYMENT FAILED] order={order_id} customer={customer_id} "
            f"reason={event.get('reason', 'unknown')}"
        )
    if topic == INVENTORY_RESERVED_TOPIC:
        return (
            f"[STOCK RESERVED] order={order_id} customer={customer_id} "
            f"{event['quantity']}x {event['item']} (remaining={event.get('remaining')})"
        )
    if topic == INVENTORY_REJECTED_TOPIC:
        return (
            f"[STOCK REJECTED] order={order_id} customer={customer_id} "
            f"reason={event.get('reason', 'unknown')}"
        )
    if topic == ORDERS_RISK_SCORED_TOPIC:
        level = str(event.get("risk_level", "unknown")).upper()
        score = event.get("risk_score", 0.0)
        anomaly = event.get("is_anomaly", False)
        return (
            f"[RISK {level:<6}]    order={order_id} customer={customer_id} "
            f"score={score:.4f} anomaly={anomaly}"
        )
    return f"[{topic}] {event}"

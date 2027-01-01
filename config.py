import json
import os
from typing import Any

from kafka import KafkaConsumer, KafkaProducer

BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")

# Topics
ORDERS_TOPIC = "orders"
VALIDATED_ORDERS_TOPIC = "orders.validated"
ORDERS_DLQ_TOPIC = "orders.dlq"
PAYMENTS_COMPLETED_TOPIC = "payments.completed"
PAYMENTS_FAILED_TOPIC = "payments.failed"
INVENTORY_RESERVED_TOPIC = "inventory.reserved"
INVENTORY_REJECTED_TOPIC = "inventory.rejected"

TOPIC_SPECS: list[tuple[str, int, int]] = [
    (ORDERS_TOPIC, 3, 1),
    (VALIDATED_ORDERS_TOPIC, 3, 1),
    (ORDERS_DLQ_TOPIC, 1, 1),
    (PAYMENTS_COMPLETED_TOPIC, 3, 1),
    (PAYMENTS_FAILED_TOPIC, 1, 1),
    (INVENTORY_RESERVED_TOPIC, 3, 1),
    (INVENTORY_REJECTED_TOPIC, 1, 1),
]

# Consumer groups
VALIDATOR_GROUP = "order-validator"
PAYMENT_GROUP = "payment-service"
INVENTORY_GROUP = "inventory-service"
NOTIFICATION_GROUP = "notification-service"
DLQ_MONITOR_GROUP = "dlq-monitor"


def serialize_json(value: Any) -> bytes:
    return json.dumps(value).encode("utf-8")


def deserialize_json_safe(raw: bytes | None) -> Any:
    """Decode UTF-8 JSON bytes without crashing the consumer on poison pills."""
    if raw is None:
        return None
    try:
        return json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        return {"__decode_error__": str(exc), "__raw__": raw.decode("utf-8", errors="replace")}


def serialize_key(key: str | None) -> bytes | None:
    return key.encode("utf-8") if key is not None else None


def deserialize_key(raw: bytes | None) -> str | None:
    return raw.decode("utf-8", errors="replace") if raw is not None else None


def build_producer() -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        key_serializer=serialize_key,
        value_serializer=serialize_json,
        acks="all",
        retries=5,
    )


def build_consumer(
    *topics: str,
    group_id: str,
    enable_auto_commit: bool = False,
) -> KafkaConsumer:
    return KafkaConsumer(
        *topics,
        bootstrap_servers=BOOTSTRAP_SERVERS,
        group_id=group_id,
        auto_offset_reset="earliest",
        enable_auto_commit=enable_auto_commit,
        key_deserializer=deserialize_key,
        value_deserializer=deserialize_json_safe,
    )

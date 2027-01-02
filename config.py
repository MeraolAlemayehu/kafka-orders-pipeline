import json
import logging
import math
import os
import signal
import threading
from typing import Any

from kafka import KafkaConsumer, KafkaProducer


def _get_positive_float_env(name: str, default: float) -> float:
    raw = os.getenv(name)
    if raw is None or not raw.strip():
        return default
    value = float(raw)
    if not math.isfinite(value) or value <= 0:
        raise ValueError(f"{name} must be a positive finite number, got {raw!r}")
    return value


BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
STATE_DB_PATH = os.getenv("STATE_DB_PATH", "data/pipeline_state.db")
RISK_MODEL_PATH = os.getenv("RISK_MODEL_PATH", "models/order_risk_model.joblib")
MAX_PAYMENT_AMOUNT = _get_positive_float_env("MAX_PAYMENT_AMOUNT", 100.00)
LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO").upper()
DASHBOARD_HOST = os.getenv("DASHBOARD_HOST", "127.0.0.1")
DASHBOARD_PORT = int(os.getenv("DASHBOARD_PORT", "8090"))
DASHBOARD_USER = os.getenv("DASHBOARD_USER", "admin")
DASHBOARD_PASSWORD = os.getenv("DASHBOARD_PASSWORD", "admin123")

# Topics
ORDERS_TOPIC = "orders"
VALIDATED_ORDERS_TOPIC = "orders.validated"
ORDERS_DLQ_TOPIC = "orders.dlq"
PAYMENTS_COMPLETED_TOPIC = "payments.completed"
PAYMENTS_FAILED_TOPIC = "payments.failed"
INVENTORY_RESERVED_TOPIC = "inventory.reserved"
INVENTORY_REJECTED_TOPIC = "inventory.rejected"
ORDERS_RISK_SCORED_TOPIC = "orders.risk_scored"

TOPIC_SPECS: list[tuple[str, int, int]] = [
    (ORDERS_TOPIC, 3, 1),
    (VALIDATED_ORDERS_TOPIC, 3, 1),
    (ORDERS_DLQ_TOPIC, 1, 1),
    (PAYMENTS_COMPLETED_TOPIC, 3, 1),
    (PAYMENTS_FAILED_TOPIC, 1, 1),
    (INVENTORY_RESERVED_TOPIC, 3, 1),
    (INVENTORY_REJECTED_TOPIC, 1, 1),
    (ORDERS_RISK_SCORED_TOPIC, 3, 1),
]

# Consumer groups
VALIDATOR_GROUP = "order-validator"
PAYMENT_GROUP = "payment-service"
INVENTORY_GROUP = "inventory-service"
RISK_GROUP = "risk-service"
NOTIFICATION_GROUP = "notification-service"
DLQ_MONITOR_GROUP = "dlq-monitor"
DASHBOARD_GROUP = "dashboard-ui"


def configure_logging(service_name: str | None = None) -> logging.Logger:
    """Configure consistent structured console logging for pipeline services."""
    level = getattr(logging, LOG_LEVEL, logging.INFO)
    logging.basicConfig(
        level=level,
        format="%(asctime)s %(levelname)-7s [%(name)s] %(message)s",
        datefmt="%Y-%m-%dT%H:%M:%S",
    )
    return logging.getLogger(service_name or __name__)


def install_shutdown_handler() -> threading.Event:
    """Return an Event that is set on SIGINT or SIGTERM for graceful shutdown."""
    stop_event = threading.Event()

    def _handle_signal(_signum: int, _frame: Any) -> None:
        stop_event.set()

    signal.signal(signal.SIGINT, _handle_signal)
    signal.signal(signal.SIGTERM, _handle_signal)
    return stop_event


def serialize_json(value: Any) -> bytes:
    return json.dumps(value, allow_nan=False).encode("utf-8")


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


def build_producer(client_id: str | None = None) -> KafkaProducer:
    kwargs: dict[str, Any] = {
        "bootstrap_servers": BOOTSTRAP_SERVERS,
        "key_serializer": serialize_key,
        "value_serializer": serialize_json,
        "acks": "all",
        "retries": 5,
    }
    if client_id:
        kwargs["client_id"] = client_id
    return KafkaProducer(**kwargs)


def build_consumer(
    *topics: str,
    group_id: str,
    enable_auto_commit: bool = False,
    client_id: str | None = None,
) -> KafkaConsumer:
    return KafkaConsumer(
        *topics,
        bootstrap_servers=BOOTSTRAP_SERVERS,
        group_id=group_id,
        client_id=client_id or group_id,
        auto_offset_reset="earliest",
        enable_auto_commit=enable_auto_commit,
        key_deserializer=deserialize_key,
        value_deserializer=deserialize_json_safe,
    )

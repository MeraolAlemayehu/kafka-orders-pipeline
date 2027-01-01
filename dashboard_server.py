"""Lightweight web dashboard & REST API for testing the Kafka orders pipeline.

Serves static HTML/CSS/JS assets from ``frontend/`` and provides endpoints to
submit single orders or the sample batch, inspect live SQLite inventory, and
stream pipeline outcome events. Automatically publishes to Kafka when a broker
is reachable, and supports an explicit/fallback local simulation mode when
running without a broker.
"""

from collections import deque
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import socket
import threading
import time
from typing import Any
import uuid

from kafka import KafkaProducer
from kafka.errors import KafkaError, NoBrokersAvailable

from config import (
    BOOTSTRAP_SERVERS,
    DASHBOARD_GROUP,
    DASHBOARD_HOST,
    DASHBOARD_PORT,
    INVENTORY_GROUP,
    INVENTORY_REJECTED_TOPIC,
    INVENTORY_RESERVED_TOPIC,
    MAX_PAYMENT_AMOUNT,
    ORDERS_DLQ_TOPIC,
    ORDERS_RISK_SCORED_TOPIC,
    ORDERS_TOPIC,
    PAYMENT_GROUP,
    PAYMENTS_COMPLETED_TOPIC,
    PAYMENTS_FAILED_TOPIC,
    RISK_GROUP,
    RISK_MODEL_PATH,
    STATE_DB_PATH,
    build_consumer,
    build_producer,
    configure_logging,
    deserialize_json_safe,
    install_shutdown_handler,
    serialize_key,
)
from producer import build_sample_orders
from risk_model import load_or_train_risk_model, score_order
from schemas import DEFAULT_INVENTORY, build_dlq_event, utc_now_iso, validate_order
from state_store import StateStore

FRONTEND_DIR = Path(__file__).resolve().parent / "frontend"
OUTCOME_AND_DLQ_TOPICS = (
    PAYMENTS_COMPLETED_TOPIC,
    PAYMENTS_FAILED_TOPIC,
    INVENTORY_RESERVED_TOPIC,
    INVENTORY_REJECTED_TOPIC,
    ORDERS_RISK_SCORED_TOPIC,
    ORDERS_DLQ_TOPIC,
)

STATIC_CONTENT_TYPES: dict[str, str] = {
    "/": "text/html; charset=utf-8",
    "/index.html": "text/html; charset=utf-8",
    "/styles.css": "text/css; charset=utf-8",
    "/app.js": "application/javascript; charset=utf-8",
}


class DashboardBackend:
    """Thread-safe coordinator for Kafka publishing, outcome collection, and local simulation."""

    def __init__(
        self,
        db_path: str = STATE_DB_PATH,
        model_path: str = RISK_MODEL_PATH,
        max_events: int = 150,
    ) -> None:
        self.logger = configure_logging(DASHBOARD_GROUP)
        self.db_path = db_path
        self.model_path = model_path
        self.model, _ = load_or_train_risk_model(model_path)

        with StateStore(self.db_path) as store:
            store.seed_inventory(DEFAULT_INVENTORY)

        self._lock = threading.Lock()
        self._events: deque[dict[str, Any]] = deque(maxlen=max_events)
        self._kafka_connected = False
        self._producer: KafkaProducer | None = None
        self._raw_producer: KafkaProducer | None = None
        self._sim_offset = 0

    def record_event(self, topic: str, payload: Any, source: str = "kafka") -> dict[str, Any]:
        entry = {
            "id": uuid.uuid4().hex[:10],
            "topic": topic,
            "source": source,
            "received_at": utc_now_iso(),
            "payload": payload,
        }
        with self._lock:
            self._events.appendleft(entry)
        return entry

    def set_kafka_connected(self, connected: bool) -> None:
        with self._lock:
            self._kafka_connected = connected

    def is_kafka_connected(self) -> bool:
        with self._lock:
            return self._kafka_connected

    def get_state(self) -> dict[str, Any]:
        with StateStore(self.db_path) as store:
            store.seed_inventory(DEFAULT_INVENTORY)
            inventory = store.get_inventory()

        with self._lock:
            events = list(self._events)
            kafka_connected = self._kafka_connected

        stats = {
            "total_events": len(events),
            "payments_completed": sum(1 for e in events if e["topic"] == PAYMENTS_COMPLETED_TOPIC),
            "payments_failed": sum(1 for e in events if e["topic"] == PAYMENTS_FAILED_TOPIC),
            "inventory_reserved": sum(1 for e in events if e["topic"] == INVENTORY_RESERVED_TOPIC),
            "inventory_rejected": sum(1 for e in events if e["topic"] == INVENTORY_REJECTED_TOPIC),
            "risk_high": sum(
                1
                for e in events
                if e["topic"] == ORDERS_RISK_SCORED_TOPIC
                and isinstance(e["payload"], dict)
                and e["payload"].get("risk_level") == "high"
            ),
            "dlq_count": sum(1 for e in events if e["topic"] == ORDERS_DLQ_TOPIC),
        }

        return {
            "kafka_connected": kafka_connected,
            "bootstrap_servers": BOOTSTRAP_SERVERS,
            "max_payment_amount": MAX_PAYMENT_AMOUNT,
            "model_loaded": self.model is not None,
            "inventory": inventory,
            "default_inventory": DEFAULT_INVENTORY,
            "stats": stats,
            "events": events,
        }

    def _get_or_create_producers(self) -> tuple[KafkaProducer, KafkaProducer]:
        if self._producer is None:
            self._producer = build_producer(client_id=f"{DASHBOARD_GROUP}-producer")
        if self._raw_producer is None:
            self._raw_producer = KafkaProducer(
                bootstrap_servers=BOOTSTRAP_SERVERS,
                client_id=f"{DASHBOARD_GROUP}-raw-producer",
                key_serializer=serialize_key,
                acks="all",
                retries=3,
            )
        return self._producer, self._raw_producer

    def submit_order(
        self,
        order: Any = None,
        *,
        raw_payload: str | None = None,
        mode: str = "auto",
    ) -> dict[str, Any]:
        """Submit an order or raw poison-pill payload via Kafka or local simulation."""
        use_kafka = mode == "kafka" or (mode == "auto" and self.is_kafka_connected())

        if use_kafka:
            try:
                producer, raw_producer = self._get_or_create_producers()
                if raw_payload is not None:
                    meta = raw_producer.send(
                        ORDERS_TOPIC,
                        key=None,
                        value=raw_payload.encode("utf-8"),
                    ).get(timeout=10)
                else:
                    key = order.get("customer_id") if isinstance(order, dict) else None
                    meta = producer.send(
                        ORDERS_TOPIC,
                        key=key,
                        value=order,
                    ).get(timeout=10)
                return {
                    "mode": "kafka",
                    "topic": meta.topic,
                    "partition": meta.partition,
                    "offset": meta.offset,
                }
            except (NoBrokersAvailable, KafkaError) as exc:
                self.set_kafka_connected(False)
                if mode == "kafka":
                    raise RuntimeError(f"Kafka broker unavailable: {exc}") from exc

        return self._simulate_order(order=order, raw_payload=raw_payload)

    def _simulate_order(
        self,
        order: Any = None,
        *,
        raw_payload: str | None = None,
    ) -> dict[str, Any]:
        """Execute the full validation -> payment/inventory/risk pipeline in-process."""
        payload = (
            deserialize_json_safe(raw_payload.encode("utf-8"))
            if raw_payload is not None
            else order
        )
        with self._lock:
            offset = self._sim_offset
            self._sim_offset += 1

        enriched, errors = validate_order(payload)
        if errors or enriched is None:
            dlq_event = build_dlq_event(
                original_payload=payload,
                errors=errors,
                source_topic=ORDERS_TOPIC,
                partition=0,
                offset=offset,
            )
            self.record_event(ORDERS_DLQ_TOPIC, dlq_event, source="local-sim")
            return {"mode": "simulation", "outcomes": [ORDERS_DLQ_TOPIC]}

        outcomes: list[str] = []
        with StateStore(self.db_path) as store:
            store.seed_inventory(DEFAULT_INVENTORY)

            pay_topic, pay_event, pay_dup = store.process_payment(
                enriched, max_amount=MAX_PAYMENT_AMOUNT
            )
            if not pay_dup:
                store.mark_published(PAYMENT_GROUP, enriched["order_id"])
                self.record_event(pay_topic, pay_event, source="local-sim")
                outcomes.append(pay_topic)

            inv_topic, inv_event, inv_dup = store.process_inventory(enriched)
            if not inv_dup:
                store.mark_published(INVENTORY_GROUP, enriched["order_id"])
                self.record_event(inv_topic, inv_event, source="local-sim")
                outcomes.append(inv_topic)

            risk_topic, risk_event, risk_dup = store.process_risk_score(
                enriched,
                lambda ord_data, count: score_order(
                    self.model, ord_data, customer_order_count=count
                ),
            )
            if not risk_dup:
                store.mark_published(RISK_GROUP, enriched["order_id"])
                self.record_event(risk_topic, risk_event, source="local-sim")
                outcomes.append(risk_topic)

        return {"mode": "simulation", "order_id": enriched["order_id"], "outcomes": outcomes}

    def submit_sample_batch(self, mode: str = "auto") -> dict[str, Any]:
        results = [self.submit_order(order, mode=mode) for order in build_sample_orders()]
        return {"submitted": len(results), "results": results}

    def reset(self) -> dict[str, Any]:
        with StateStore(self.db_path) as store:
            store.reset_state(DEFAULT_INVENTORY)
        with self._lock:
            self._events.clear()
        return {"reset": True}

    def close(self) -> None:
        if self._producer is not None:
            self._producer.close()
        if self._raw_producer is not None:
            self._raw_producer.close()


def _is_broker_reachable(bootstrap_servers: str, timeout: float = 1.0) -> bool:
    first_host = bootstrap_servers.split(",", 1)[0].strip()
    if ":" in first_host:
        host, port_str = first_host.rsplit(":", 1)
        port = int(port_str)
    else:
        host, port = first_host, 9092
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True
    except OSError:
        return False


def _kafka_outcome_listener(backend: DashboardBackend, stop_event: threading.Event) -> None:
    """Background daemon that listens to all Kafka outcome topics when broker is online."""
    while not stop_event.is_set():
        if not _is_broker_reachable(BOOTSTRAP_SERVERS):
            backend.set_kafka_connected(False)
            stop_event.wait(3.0)
            continue

        consumer = None
        try:
            consumer = build_consumer(
                *OUTCOME_AND_DLQ_TOPICS,
                group_id=DASHBOARD_GROUP,
                enable_auto_commit=True,
                client_id=f"{DASHBOARD_GROUP}-consumer",
            )
            backend.set_kafka_connected(True)
            backend.logger.info("Connected to Kafka outcome topics at %s", BOOTSTRAP_SERVERS)

            while not stop_event.is_set():
                records_by_partition = consumer.poll(timeout_ms=500)
                for records in records_by_partition.values():
                    for message in records:
                        backend.record_event(message.topic, message.value, source="kafka")
        except (NoBrokersAvailable, KafkaError):
            backend.set_kafka_connected(False)
            stop_event.wait(3.0)
        except Exception as exc:  # pragma: no cover - defensive background guard
            backend.set_kafka_connected(False)
            backend.logger.warning("Kafka listener error: %s", exc)
            stop_event.wait(3.0)
        finally:
            if consumer is not None:
                try:
                    consumer.close()
                except Exception:
                    pass


def make_handler(backend: DashboardBackend) -> type[BaseHTTPRequestHandler]:
    class DashboardHandler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
            backend.logger.debug("HTTP %s - %s", self.address_string(), format % args)

        def _send_json(self, status: HTTPStatus, data: Any) -> None:
            body = json.dumps(data).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(body)

        def _read_json_body(self) -> dict[str, Any]:
            length = int(self.headers.get("Content-Length", "0"))
            if length <= 0:
                return {}
            raw = self.rfile.read(length)
            data = json.loads(raw.decode("utf-8"))
            if not isinstance(data, dict):
                raise ValueError("Request body must be a JSON object")
            return data

        def do_GET(self) -> None:  # noqa: N802
            path = self.path.split("?", 1)[0]
            if path == "/api/state":
                self._send_json(HTTPStatus.OK, backend.get_state())
                return

            if path in STATIC_CONTENT_TYPES:
                rel_name = "index.html" if path == "/" else path.lstrip("/")
                file_path = FRONTEND_DIR / rel_name
                if not file_path.exists():
                    self._send_json(HTTPStatus.NOT_FOUND, {"error": "Asset not found"})
                    return
                content = file_path.read_bytes()
                self.send_response(HTTPStatus.OK)
                self.send_header("Content-Type", STATIC_CONTENT_TYPES[path])
                self.send_header("Content-Length", str(len(content)))
                self.end_headers()
                self.wfile.write(content)
                return

            self._send_json(HTTPStatus.NOT_FOUND, {"error": "Not found"})

        def do_POST(self) -> None:  # noqa: N802
            path = self.path.split("?", 1)[0]
            try:
                body = self._read_json_body()
            except (UnicodeDecodeError, json.JSONDecodeError, ValueError) as exc:
                self._send_json(HTTPStatus.BAD_REQUEST, {"error": str(exc)})
                return

            try:
                if path == "/api/orders":
                    mode = str(body.get("mode", "auto"))
                    raw_payload = body.get("raw_payload")
                    if raw_payload is not None and not isinstance(raw_payload, str):
                        self._send_json(
                            HTTPStatus.BAD_REQUEST,
                            {"error": "raw_payload must be a string"},
                        )
                        return
                    result = backend.submit_order(
                        order=body.get("order"),
                        raw_payload=raw_payload,
                        mode=mode,
                    )
                    self._send_json(HTTPStatus.OK, result)
                    return

                if path == "/api/orders/sample-batch":
                    mode = str(body.get("mode", "auto"))
                    self._send_json(HTTPStatus.OK, backend.submit_sample_batch(mode=mode))
                    return

                if path == "/api/reset":
                    self._send_json(HTTPStatus.OK, backend.reset())
                    return

                self._send_json(HTTPStatus.NOT_FOUND, {"error": "Not found"})
            except RuntimeError as exc:
                self._send_json(HTTPStatus.SERVICE_UNAVAILABLE, {"error": str(exc)})

    return DashboardHandler


def main() -> None:
    stop_event = install_shutdown_handler()
    backend = DashboardBackend()

    listener_thread = threading.Thread(
        target=_kafka_outcome_listener,
        args=(backend, stop_event),
        daemon=True,
    )
    listener_thread.start()

    class ReusableHTTPServer(ThreadingHTTPServer):
        allow_reuse_address = True

    server = ReusableHTTPServer((DASHBOARD_HOST, DASHBOARD_PORT), make_handler(backend))
    server.timeout = 0.5
    backend.logger.info(
        "Dashboard available at http://%s:%d (Kafka=%s)",
        DASHBOARD_HOST,
        DASHBOARD_PORT,
        BOOTSTRAP_SERVERS,
    )
    try:
        while not stop_event.is_set():
            server.handle_request()
    finally:
        backend.logger.info("Shutting down dashboard server")
        server.server_close()
        backend.close()


if __name__ == "__main__":
    main()

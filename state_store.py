"""SQLite-backed state store for inventory stock and consumer idempotency.

Uses stdlib ``sqlite3`` in WAL mode with explicit ``BEGIN IMMEDIATE`` transactions
so multiple service processes (e.g. payment and inventory) can safely share a
single database file while keeping stock updates and processed-order records atomic.
"""

from contextlib import contextmanager
import json
from pathlib import Path
import sqlite3
from typing import Any, Callable, Iterator

from config import (
    INVENTORY_GROUP,
    INVENTORY_RESERVED_TOPIC,
    MAX_PAYMENT_AMOUNT,
    ORDERS_RISK_SCORED_TOPIC,
    PAYMENT_GROUP,
    RISK_GROUP,
    STATE_DB_PATH,
)
from schemas import evaluate_inventory, evaluate_payment, utc_now_iso

_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS inventory (
    item TEXT PRIMARY KEY,
    quantity INTEGER NOT NULL CHECK (quantity >= 0),
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS processed_orders (
    service TEXT NOT NULL,
    order_id TEXT NOT NULL,
    target_topic TEXT NOT NULL,
    event_json TEXT NOT NULL,
    published INTEGER NOT NULL DEFAULT 0 CHECK (published IN (0, 1)),
    processed_at TEXT NOT NULL,
    PRIMARY KEY (service, order_id)
);

CREATE TABLE IF NOT EXISTS customer_stats (
    customer_id TEXT PRIMARY KEY,
    order_count INTEGER NOT NULL DEFAULT 0 CHECK (order_count >= 0),
    updated_at TEXT NOT NULL
);
"""


class StateStore:
    """Durable store for inventory levels and idempotent outcome tracking.

    Each order outcome is persisted with ``published = 0`` inside the same
    transaction as any stock change. After the downstream Kafka publish
    succeeds, the caller marks the record ``published = 1``. On replay after a
    crash between the DB commit and Kafka publish, the exact saved outcome is
    returned without double-charging or double-decrementing stock.
    """

    def __init__(self, db_path: str | Path = STATE_DB_PATH, timeout: float = 5.0) -> None:
        self.db_path = str(db_path)
        self._is_memory = self.db_path == ":memory:"
        if not self._is_memory and not self.db_path.startswith("file:"):
            Path(self.db_path).parent.mkdir(parents=True, exist_ok=True)

        self._conn = sqlite3.connect(
            self.db_path,
            timeout=timeout,
            isolation_level=None,
        )
        self._conn.row_factory = sqlite3.Row
        self._conn.execute(f"PRAGMA busy_timeout = {int(timeout * 1000)}")
        if not self._is_memory:
            self._conn.execute("PRAGMA journal_mode = WAL")
        self._conn.execute("PRAGMA foreign_keys = ON")
        self._init_schema()

    def __enter__(self) -> "StateStore":
        return self

    def __exit__(self, _exc_type: Any, _exc: Any, _tb: Any) -> None:
        self.close()

    def close(self) -> None:
        self._conn.close()

    @contextmanager
    def _transaction(self) -> Iterator[sqlite3.Cursor]:
        cursor = self._conn.cursor()
        cursor.execute("BEGIN IMMEDIATE")
        try:
            yield cursor
            cursor.execute("COMMIT")
        except BaseException:
            cursor.execute("ROLLBACK")
            raise
        finally:
            cursor.close()

    def _init_schema(self) -> None:
        with self._transaction() as cursor:
            for statement in _SCHEMA_SQL.strip().split(";"):
                sql = statement.strip()
                if sql:
                    cursor.execute(sql)

    def seed_inventory(self, initial_stock: dict[str, int]) -> None:
        """Insert missing catalog items without overwriting persisted quantities."""
        now = utc_now_iso()
        with self._transaction() as cursor:
            cursor.executemany(
                """
                INSERT OR IGNORE INTO inventory (item, quantity, updated_at)
                VALUES (?, ?, ?)
                """,
                [(item, int(qty), now) for item, qty in initial_stock.items()],
            )

    def get_inventory(self) -> dict[str, int]:
        """Return current persisted inventory levels sorted by item name."""
        rows = self._conn.execute(
            "SELECT item, quantity FROM inventory ORDER BY item"
        ).fetchall()
        return {row["item"]: int(row["quantity"]) for row in rows}

    def process_payment(
        self,
        order: dict[str, Any],
        max_amount: float = MAX_PAYMENT_AMOUNT,
    ) -> tuple[str, dict[str, Any], bool]:
        """Evaluate and persist a payment outcome idempotently.

        Returns ``(target_topic, event, is_duplicate)``. ``is_duplicate`` is
        ``True`` only when the order was already evaluated *and* marked
        published.
        """
        order_id = order["order_id"]
        with self._transaction() as cursor:
            existing = cursor.execute(
                """
                SELECT target_topic, event_json, published
                FROM processed_orders
                WHERE service = ? AND order_id = ?
                """,
                (PAYMENT_GROUP, order_id),
            ).fetchone()
            if existing is not None:
                return (
                    str(existing["target_topic"]),
                    json.loads(existing["event_json"]),
                    bool(existing["published"]),
                )

            target_topic, event = evaluate_payment(order, max_amount=max_amount)
            cursor.execute(
                """
                INSERT INTO processed_orders
                    (service, order_id, target_topic, event_json, published, processed_at)
                VALUES (?, ?, ?, ?, 0, ?)
                """,
                (
                    PAYMENT_GROUP,
                    order_id,
                    target_topic,
                    json.dumps(event, allow_nan=False),
                    event["processed_at"],
                ),
            )
            return target_topic, event, False

    def process_inventory(
        self,
        order: dict[str, Any],
    ) -> tuple[str, dict[str, Any], bool]:
        """Atomically reserve stock and persist the inventory outcome.

        Returns ``(target_topic, event, is_duplicate)``. ``is_duplicate`` is
        ``True`` only when the order was already evaluated *and* marked
        published.
        """
        order_id = order["order_id"]
        item = order["item"]
        with self._transaction() as cursor:
            existing = cursor.execute(
                """
                SELECT target_topic, event_json, published
                FROM processed_orders
                WHERE service = ? AND order_id = ?
                """,
                (INVENTORY_GROUP, order_id),
            ).fetchone()
            if existing is not None:
                return (
                    str(existing["target_topic"]),
                    json.loads(existing["event_json"]),
                    bool(existing["published"]),
                )

            row = cursor.execute(
                "SELECT quantity FROM inventory WHERE item = ?",
                (item,),
            ).fetchone()
            stock = {item: int(row["quantity"])} if row is not None else {}

            target_topic, event = evaluate_inventory(order, stock)
            if target_topic == INVENTORY_RESERVED_TOPIC:
                cursor.execute(
                    """
                    UPDATE inventory
                    SET quantity = ?, updated_at = ?
                    WHERE item = ?
                    """,
                    (stock[item], event["processed_at"], item),
                )

            cursor.execute(
                """
                INSERT INTO processed_orders
                    (service, order_id, target_topic, event_json, published, processed_at)
                VALUES (?, ?, ?, ?, 0, ?)
                """,
                (
                    INVENTORY_GROUP,
                    order_id,
                    target_topic,
                    json.dumps(event, allow_nan=False),
                    event["processed_at"],
                ),
            )
            return target_topic, event, False

    def process_risk_score(
        self,
        order: dict[str, Any],
        score_fn: Callable[[dict[str, Any], int], dict[str, Any]],
    ) -> tuple[str, dict[str, Any], bool]:
        """Score an order idempotently while tracking per-customer order velocity."""
        order_id = order["order_id"]
        customer_id = order["customer_id"]
        with self._transaction() as cursor:
            existing = cursor.execute(
                """
                SELECT target_topic, event_json, published
                FROM processed_orders
                WHERE service = ? AND order_id = ?
                """,
                (RISK_GROUP, order_id),
            ).fetchone()
            if existing is not None:
                return (
                    str(existing["target_topic"]),
                    json.loads(existing["event_json"]),
                    bool(existing["published"]),
                )

            stats_row = cursor.execute(
                "SELECT order_count FROM customer_stats WHERE customer_id = ?",
                (customer_id,),
            ).fetchone()
            customer_order_count = int(stats_row["order_count"]) if stats_row is not None else 0

            event = score_fn(order, customer_order_count)
            scored_at = str(event.get("scored_at") or utc_now_iso())

            cursor.execute(
                """
                INSERT INTO customer_stats (customer_id, order_count, updated_at)
                VALUES (?, 1, ?)
                ON CONFLICT(customer_id) DO UPDATE SET
                    order_count = customer_stats.order_count + 1,
                    updated_at = excluded.updated_at
                """,
                (customer_id, scored_at),
            )
            cursor.execute(
                """
                INSERT INTO processed_orders
                    (service, order_id, target_topic, event_json, published, processed_at)
                VALUES (?, ?, ?, ?, 0, ?)
                """,
                (
                    RISK_GROUP,
                    order_id,
                    ORDERS_RISK_SCORED_TOPIC,
                    json.dumps(event, allow_nan=False),
                    scored_at,
                ),
            )
            return ORDERS_RISK_SCORED_TOPIC, event, False

    def mark_published(self, service: str, order_id: str) -> None:
        """Mark a persisted outcome event as successfully published to Kafka."""
        with self._transaction() as cursor:
            cursor.execute(
                """
                UPDATE processed_orders
                SET published = 1
                WHERE service = ? AND order_id = ?
                """,
                (service, order_id),
            )

    def get_pending_count(self, service: str) -> int:
        """Return the number of persisted outcomes awaiting publish confirmation."""
        row = self._conn.execute(
            """
            SELECT COUNT(*) AS count
            FROM processed_orders
            WHERE service = ? AND published = 0
            """,
            (service,),
        ).fetchone()
        return int(row["count"])

    def reset_state(self, initial_stock: dict[str, int]) -> None:
        """Reset inventory to initial_stock and clear processed orders and customer stats."""
        now = utc_now_iso()
        with self._transaction() as cursor:
            cursor.execute("DELETE FROM processed_orders")
            cursor.execute("DELETE FROM customer_stats")
            cursor.execute("DELETE FROM inventory")
            cursor.executemany(
                """
                INSERT INTO inventory (item, quantity, updated_at)
                VALUES (?, ?, ?)
                """,
                [(item, int(qty), now) for item, qty in initial_stock.items()],
            )

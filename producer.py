import time
import uuid

from config import ORDERS_TOPIC, build_producer, configure_logging
from schemas import utc_now_iso


def build_sample_orders() -> list[dict]:
    """Return a batch covering happy path, payment decline, out-of-stock, and DLQ."""
    now = utc_now_iso()
    return [
        {
            "order_id": f"ord-{uuid.uuid4().hex[:8]}",
            "customer_id": "customer-001",
            "item": "coffee",
            "quantity": 2,
            "unit_price": 4.50,
            "created_at": now,
        },
        {
            "order_id": f"ord-{uuid.uuid4().hex[:8]}",
            "customer_id": "customer-002",
            "item": "croissant",
            "quantity": 3,
            "unit_price": 3.75,
            "created_at": now,
        },
        {
            "order_id": f"ord-{uuid.uuid4().hex[:8]}",
            "customer_id": "customer-003",
            "item": "sandwich",
            "quantity": 12,
            "unit_price": 9.50,  # total $114.00 -> exceeds payment limit
            "created_at": now,
        },
        {
            "order_id": f"ord-{uuid.uuid4().hex[:8]}",
            "customer_id": "customer-001",
            "item": "muffin",
            "quantity": 15,  # default stock is 10 -> inventory rejected
            "unit_price": 3.25,
            "created_at": now,
        },
        {
            "order_id": f"ord-{uuid.uuid4().hex[:8]}",
            "customer_id": "customer-004",
            "item": "tea",
            "quantity": 1,
            "unit_price": 3.50,
            "created_at": now,
        },
        {
            # Invalid order: unknown item and non-positive quantity -> orders.dlq
            "order_id": f"ord-{uuid.uuid4().hex[:8]}",
            "customer_id": "customer-005",
            "item": "spaceship",
            "quantity": -2,
            "unit_price": 4.00,
            "created_at": now,
        },
        {
            # Invalid order: missing customer_id and zero unit_price -> orders.dlq
            "order_id": f"ord-{uuid.uuid4().hex[:8]}",
            "item": "coffee",
            "quantity": 1,
            "unit_price": 0,
            "created_at": now,
        },
    ]


def main() -> None:
    logger = configure_logging("producer")
    producer = build_producer(client_id="order-producer")
    try:
        for order in build_sample_orders():
            key = order.get("customer_id")
            metadata = producer.send(ORDERS_TOPIC, key=key, value=order).get(timeout=10)
            logger.info(
                "Sent order=%s key=%s item=%s qty=%s -> %s[%d]@%d",
                order["order_id"],
                key,
                order.get("item"),
                order.get("quantity"),
                metadata.topic,
                metadata.partition,
                metadata.offset,
            )
            time.sleep(0.3)
    finally:
        producer.flush()
        producer.close()


if __name__ == "__main__":
    main()

"""Simple raw-topic inspector for the `orders` topic.

For the full multi-stage pipeline, run validator.py, payment_service.py,
inventory_service.py, notification_service.py, and dlq_monitor.py.
"""

from config import ORDERS_TOPIC, build_consumer


def main() -> None:
    consumer = build_consumer(
        ORDERS_TOPIC,
        group_id="orders-practice",
        enable_auto_commit=True,
    )

    print(f"Inspecting raw '{ORDERS_TOPIC}' messages. Press Ctrl+C to stop.")
    try:
        for message in consumer:
            order = message.value
            if isinstance(order, dict) and {"quantity", "unit_price", "item", "order_id"} <= order.keys():
                qty = order["quantity"]
                price = order["unit_price"]
                if isinstance(qty, int) and not isinstance(qty, bool) and isinstance(price, (int, float)):
                    total = qty * price
                    print(
                        f"[{message.partition}@{message.offset}] "
                        f"Order {order['order_id']}: {qty} x {order['item']} = ${total:.2f}"
                    )
                    continue
            print(f"[{message.partition}@{message.offset}] Raw/invalid order: {order}")
    except KeyboardInterrupt:
        print("\nConsumer stopped.")
    finally:
        consumer.close()


if __name__ == "__main__":
    main()

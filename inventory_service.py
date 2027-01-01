from config import (
    INVENTORY_GROUP,
    VALIDATED_ORDERS_TOPIC,
    build_consumer,
    build_producer,
)
from schemas import DEFAULT_INVENTORY, evaluate_inventory


def main() -> None:
    consumer = build_consumer(VALIDATED_ORDERS_TOPIC, group_id=INVENTORY_GROUP)
    producer = build_producer()
    stock = dict(DEFAULT_INVENTORY)
    processed_order_ids: set[str] = set()

    print(
        f"Inventory service listening on '{VALIDATED_ORDERS_TOPIC}' "
        f"(group='{INVENTORY_GROUP}'). Initial stock: {stock}"
    )
    print("Press Ctrl+C to stop.")
    try:
        for message in consumer:
            order = message.value
            order_id = order["order_id"]

            if order_id in processed_order_ids:
                print(f"[SKIP DUPLICATE] order={order_id}")
                consumer.commit()
                continue

            target_topic, event = evaluate_inventory(order, stock)
            producer.send(
                target_topic,
                key=order["customer_id"],
                value=event,
            ).get(timeout=10)
            processed_order_ids.add(order_id)
            consumer.commit()

            print(
                f"[{event['status'].upper()}] order={order_id} "
                f"{event['quantity']}x {event['item']} -> {target_topic}"
            )
    except KeyboardInterrupt:
        print("\nInventory service stopped.")
    finally:
        producer.flush()
        producer.close()
        consumer.close()


if __name__ == "__main__":
    main()

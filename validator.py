from config import (
    ORDERS_DLQ_TOPIC,
    ORDERS_TOPIC,
    VALIDATED_ORDERS_TOPIC,
    VALIDATOR_GROUP,
    build_consumer,
    build_producer,
)
from schemas import build_dlq_event, validate_order


def main() -> None:
    consumer = build_consumer(ORDERS_TOPIC, group_id=VALIDATOR_GROUP)
    producer = build_producer()

    print(
        f"Validator listening on '{ORDERS_TOPIC}' "
        f"(group='{VALIDATOR_GROUP}'). Press Ctrl+C to stop."
    )
    try:
        for message in consumer:
            enriched, errors = validate_order(message.value)
            if errors:
                dlq_event = build_dlq_event(
                    original_payload=message.value,
                    errors=errors,
                    source_topic=message.topic,
                    partition=message.partition,
                    offset=message.offset,
                )
                producer.send(
                    ORDERS_DLQ_TOPIC,
                    key=message.key,
                    value=dlq_event,
                ).get(timeout=10)
                print(
                    f"[INVALID -> DLQ] offset={message.partition}:{message.offset} "
                    f"errors={errors}"
                )
            else:
                producer.send(
                    VALIDATED_ORDERS_TOPIC,
                    key=enriched["customer_id"],
                    value=enriched,
                ).get(timeout=10)
                print(
                    f"[VALID] order={enriched['order_id']} "
                    f"total=${enriched['total_amount']:.2f} "
                    f"-> {VALIDATED_ORDERS_TOPIC}"
                )
            consumer.commit()
    except KeyboardInterrupt:
        print("\nValidator stopped.")
    finally:
        producer.flush()
        producer.close()
        consumer.close()


if __name__ == "__main__":
    main()

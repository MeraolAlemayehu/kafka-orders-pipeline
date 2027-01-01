from config import (
    ORDERS_DLQ_TOPIC,
    ORDERS_TOPIC,
    VALIDATED_ORDERS_TOPIC,
    VALIDATOR_GROUP,
    build_consumer,
    build_producer,
    configure_logging,
    install_shutdown_handler,
)
from schemas import build_dlq_event, validate_order


def main() -> None:
    logger = configure_logging(VALIDATOR_GROUP)
    stop_event = install_shutdown_handler()

    consumer = build_consumer(ORDERS_TOPIC, group_id=VALIDATOR_GROUP)
    producer = build_producer(client_id=VALIDATOR_GROUP)

    logger.info("Listening on '%s' (group='%s')", ORDERS_TOPIC, VALIDATOR_GROUP)
    try:
        while not stop_event.is_set():
            records_by_partition = consumer.poll(timeout_ms=1000)
            for records in records_by_partition.values():
                for message in records:
                    if stop_event.is_set():
                        return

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
                        logger.warning(
                            "Invalid order -> DLQ %s[%d]@%d errors=%s",
                            message.topic,
                            message.partition,
                            message.offset,
                            errors,
                        )
                    else:
                        assert enriched is not None
                        producer.send(
                            VALIDATED_ORDERS_TOPIC,
                            key=enriched["customer_id"],
                            value=enriched,
                        ).get(timeout=10)
                        logger.info(
                            "Valid order=%s total=$%.2f -> %s",
                            enriched["order_id"],
                            enriched["total_amount"],
                            VALIDATED_ORDERS_TOPIC,
                        )
                    consumer.commit()
    finally:
        logger.info("Shutting down validator")
        producer.flush()
        producer.close()
        consumer.close()


if __name__ == "__main__":
    main()

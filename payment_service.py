from config import (
    MAX_PAYMENT_AMOUNT,
    ORDERS_DLQ_TOPIC,
    PAYMENT_GROUP,
    STATE_DB_PATH,
    VALIDATED_ORDERS_TOPIC,
    build_consumer,
    build_producer,
    configure_logging,
    install_shutdown_handler,
)
from schemas import build_dlq_event, validate_payment_order
from state_store import StateStore


def main() -> None:
    logger = configure_logging(PAYMENT_GROUP)
    stop_event = install_shutdown_handler()

    store = StateStore(STATE_DB_PATH)
    consumer = build_consumer(VALIDATED_ORDERS_TOPIC, group_id=PAYMENT_GROUP)
    producer = build_producer(client_id=PAYMENT_GROUP)

    logger.info(
        "Listening on '%s' (group='%s', max_amount=%.2f, db='%s')",
        VALIDATED_ORDERS_TOPIC,
        PAYMENT_GROUP,
        MAX_PAYMENT_AMOUNT,
        STATE_DB_PATH,
    )
    try:
        while not stop_event.is_set():
            records_by_partition = consumer.poll(timeout_ms=1000)
            for records in records_by_partition.values():
                for message in records:
                    if stop_event.is_set():
                        return

                    order = message.value
                    errors = validate_payment_order(order)
                    if errors:
                        dlq_event = build_dlq_event(
                            original_payload=order,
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
                        consumer.commit()
                        logger.warning(
                            "Routed invalid validated-order to DLQ %s[%d]@%d errors=%s",
                            message.topic,
                            message.partition,
                            message.offset,
                            errors,
                        )
                        continue

                    order_id = order["order_id"]
                    target_topic, event, is_duplicate = store.process_payment(
                        order, max_amount=MAX_PAYMENT_AMOUNT
                    )
                    if is_duplicate:
                        logger.info("Skipping duplicate order=%s", order_id)
                        consumer.commit()
                        continue

                    producer.send(
                        target_topic,
                        key=order["customer_id"],
                        value=event,
                    ).get(timeout=10)
                    store.mark_published(PAYMENT_GROUP, order_id)
                    consumer.commit()

                    logger.info(
                        "Payment %s order=%s amount=$%.2f -> %s",
                        event["status"].upper(),
                        order_id,
                        event["amount"],
                        target_topic,
                    )
    finally:
        logger.info("Shutting down payment service")
        producer.flush()
        producer.close()
        consumer.close()
        store.close()


if __name__ == "__main__":
    main()

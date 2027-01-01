from config import (
    ORDERS_DLQ_TOPIC,
    RISK_GROUP,
    RISK_MODEL_PATH,
    STATE_DB_PATH,
    VALIDATED_ORDERS_TOPIC,
    build_consumer,
    build_producer,
    configure_logging,
    install_shutdown_handler,
)
from risk_model import load_or_train_risk_model, score_order
from schemas import build_dlq_event, validate_risk_order
from state_store import StateStore


def main() -> None:
    logger = configure_logging(RISK_GROUP)
    stop_event = install_shutdown_handler()

    model, loaded_from_disk = load_or_train_risk_model(RISK_MODEL_PATH)
    logger.info(
        "%s risk model at '%s'",
        "Loaded" if loaded_from_disk else "Trained and saved",
        RISK_MODEL_PATH,
    )

    store = StateStore(STATE_DB_PATH)
    consumer = build_consumer(VALIDATED_ORDERS_TOPIC, group_id=RISK_GROUP)
    producer = build_producer(client_id=RISK_GROUP)

    logger.info(
        "Listening on '%s' (group='%s', db='%s')",
        VALIDATED_ORDERS_TOPIC,
        RISK_GROUP,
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
                    errors = validate_risk_order(order)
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
                    target_topic, event, is_duplicate = store.process_risk_score(
                        order,
                        lambda ord_payload, count: score_order(
                            model, ord_payload, customer_order_count=count
                        ),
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
                    store.mark_published(RISK_GROUP, order_id)
                    consumer.commit()

                    logger.info(
                        "Risk %s order=%s score=%.4f anomaly=%s -> %s",
                        event["risk_level"].upper(),
                        order_id,
                        event["risk_score"],
                        event["is_anomaly"],
                        target_topic,
                    )
    finally:
        logger.info("Shutting down risk service")
        producer.flush()
        producer.close()
        consumer.close()
        store.close()


if __name__ == "__main__":
    main()

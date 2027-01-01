from config import (
    INVENTORY_REJECTED_TOPIC,
    INVENTORY_RESERVED_TOPIC,
    NOTIFICATION_GROUP,
    ORDERS_RISK_SCORED_TOPIC,
    PAYMENTS_COMPLETED_TOPIC,
    PAYMENTS_FAILED_TOPIC,
    build_consumer,
    configure_logging,
    install_shutdown_handler,
)
from schemas import format_notification

OUTCOME_TOPICS = (
    PAYMENTS_COMPLETED_TOPIC,
    PAYMENTS_FAILED_TOPIC,
    INVENTORY_RESERVED_TOPIC,
    INVENTORY_REJECTED_TOPIC,
    ORDERS_RISK_SCORED_TOPIC,
)


def main() -> None:
    logger = configure_logging(NOTIFICATION_GROUP)
    stop_event = install_shutdown_handler()

    consumer = build_consumer(
        *OUTCOME_TOPICS,
        group_id=NOTIFICATION_GROUP,
        enable_auto_commit=True,
    )

    logger.info(
        "Listening on %s (group='%s')",
        list(OUTCOME_TOPICS),
        NOTIFICATION_GROUP,
    )
    try:
        while not stop_event.is_set():
            records_by_partition = consumer.poll(timeout_ms=1000)
            for records in records_by_partition.values():
                for message in records:
                    logger.info("%s", format_notification(message.topic, message.value))
    finally:
        logger.info("Shutting down notification service")
        consumer.close()


if __name__ == "__main__":
    main()

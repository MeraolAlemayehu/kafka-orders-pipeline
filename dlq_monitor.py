import json

from config import (
    DLQ_MONITOR_GROUP,
    ORDERS_DLQ_TOPIC,
    build_consumer,
    configure_logging,
    install_shutdown_handler,
)


def main() -> None:
    logger = configure_logging(DLQ_MONITOR_GROUP)
    stop_event = install_shutdown_handler()

    consumer = build_consumer(
        ORDERS_DLQ_TOPIC,
        group_id=DLQ_MONITOR_GROUP,
        enable_auto_commit=True,
    )

    logger.info("Listening on '%s' (group='%s')", ORDERS_DLQ_TOPIC, DLQ_MONITOR_GROUP)
    try:
        while not stop_event.is_set():
            records_by_partition = consumer.poll(timeout_ms=1000)
            for records in records_by_partition.values():
                for message in records:
                    event = message.value
                    if not isinstance(event, dict):
                        logger.warning(
                            "Non-object DLQ message %s[%d]@%d payload=%r",
                            message.topic,
                            message.partition,
                            message.offset,
                            event,
                        )
                        continue
                    logger.warning(
                        "DLQ from %s[%s]@%s at %s | errors=%s | payload=%s",
                        event.get("source_topic"),
                        event.get("source_partition"),
                        event.get("source_offset"),
                        event.get("failed_at"),
                        event.get("errors"),
                        json.dumps(event.get("payload")),
                    )
    finally:
        logger.info("Shutting down DLQ monitor")
        consumer.close()


if __name__ == "__main__":
    main()

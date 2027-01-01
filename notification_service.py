from config import (
    INVENTORY_REJECTED_TOPIC,
    INVENTORY_RESERVED_TOPIC,
    NOTIFICATION_GROUP,
    PAYMENTS_COMPLETED_TOPIC,
    PAYMENTS_FAILED_TOPIC,
    build_consumer,
)
from schemas import format_notification

OUTCOME_TOPICS = (
    PAYMENTS_COMPLETED_TOPIC,
    PAYMENTS_FAILED_TOPIC,
    INVENTORY_RESERVED_TOPIC,
    INVENTORY_REJECTED_TOPIC,
)


def main() -> None:
    consumer = build_consumer(
        *OUTCOME_TOPICS,
        group_id=NOTIFICATION_GROUP,
        enable_auto_commit=True,
    )

    print(
        f"Notification service listening on {list(OUTCOME_TOPICS)} "
        f"(group='{NOTIFICATION_GROUP}'). Press Ctrl+C to stop."
    )
    try:
        for message in consumer:
            print(format_notification(message.topic, message.value))
    except KeyboardInterrupt:
        print("\nNotification service stopped.")
    finally:
        consumer.close()


if __name__ == "__main__":
    main()

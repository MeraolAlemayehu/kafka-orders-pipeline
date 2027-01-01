import json

from config import DLQ_MONITOR_GROUP, ORDERS_DLQ_TOPIC, build_consumer


def main() -> None:
    consumer = build_consumer(
        ORDERS_DLQ_TOPIC,
        group_id=DLQ_MONITOR_GROUP,
        enable_auto_commit=True,
    )

    print(
        f"DLQ monitor listening on '{ORDERS_DLQ_TOPIC}' "
        f"(group='{DLQ_MONITOR_GROUP}'). Press Ctrl+C to stop."
    )
    try:
        for message in consumer:
            event = message.value
            print(
                f"\n[DLQ] from {event.get('source_topic')}"
                f"[{event.get('source_partition')}]@{event.get('source_offset')} "
                f"at {event.get('failed_at')}"
            )
            print(f"  Errors : {event.get('errors')}")
            print(f"  Payload: {json.dumps(event.get('payload'))}")
    except KeyboardInterrupt:
        print("\nDLQ monitor stopped.")
    finally:
        consumer.close()


if __name__ == "__main__":
    main()

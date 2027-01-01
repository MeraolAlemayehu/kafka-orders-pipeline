from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError

from config import BOOTSTRAP_SERVERS, TOPIC_SPECS


def main() -> None:
    admin = KafkaAdminClient(bootstrap_servers=BOOTSTRAP_SERVERS)
    try:
        topics = [
            NewTopic(name=name, num_partitions=partitions, replication_factor=replication)
            for name, partitions, replication in TOPIC_SPECS
        ]
        for topic in topics:
            try:
                admin.create_topics([topic])
                print(f"Created topic '{topic.name}' ({topic.num_partitions} partition(s))")
            except TopicAlreadyExistsError:
                print(f"Topic '{topic.name}' already exists")
    finally:
        admin.close()


if __name__ == "__main__":
    main()

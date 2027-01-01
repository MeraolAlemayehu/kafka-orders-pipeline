from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError

from config import BOOTSTRAP_SERVERS, TOPIC_SPECS, configure_logging


def main() -> None:
    logger = configure_logging("setup-topics")
    admin = KafkaAdminClient(bootstrap_servers=BOOTSTRAP_SERVERS)
    try:
        topics = [
            NewTopic(name=name, num_partitions=partitions, replication_factor=replication)
            for name, partitions, replication in TOPIC_SPECS
        ]
        for topic in topics:
            try:
                admin.create_topics([topic])
                logger.info(
                    "Created topic '%s' (%d partition(s))",
                    topic.name,
                    topic.num_partitions,
                )
            except TopicAlreadyExistsError:
                logger.info("Topic '%s' already exists", topic.name)
    finally:
        admin.close()


if __name__ == "__main__":
    main()

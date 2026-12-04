"""Kafka/Redpanda topic topology definitions and idempotent AdminClient provisioning."""

from dataclasses import dataclass

from confluent_kafka import KafkaError, KafkaException
from confluent_kafka.admin import AdminClient, NewTopic

DEFAULT_BOOTSTRAP_SERVERS = "localhost:19092"


@dataclass(frozen=True)
class TopicSpec:
    """Explicit Kafka topic partitioning and retention contract."""

    name: str
    num_partitions: int
    replication_factor: int = 1
    retention_ms: int = 7 * 24 * 60 * 60 * 1000  # 7 days


CANONICAL_DISRUPTIONS_TOPIC = TopicSpec(
    name="aegisflow.disruptions.canonical.v1",
    num_partitions=3,
)
DEAD_LETTER_TOPIC = TopicSpec(
    name="aegisflow.disruptions.dlq.v1",
    num_partitions=1,
    retention_ms=30 * 24 * 60 * 60 * 1000,  # Keep failed payloads 30 days for forensic replay
)
SHIPMENTS_TELEMETRY_TOPIC = TopicSpec(
    name="aegisflow.enterprise.shipments.v1",
    num_partitions=3,
)

ALL_TOPICS: tuple[TopicSpec, ...] = (
    CANONICAL_DISRUPTIONS_TOPIC,
    DEAD_LETTER_TOPIC,
    SHIPMENTS_TELEMETRY_TOPIC,
)


def ensure_topics_exist(
    bootstrap_servers: str = DEFAULT_BOOTSTRAP_SERVERS,
    topics: tuple[TopicSpec, ...] = ALL_TOPICS,
) -> list[str]:
    """Create platform topics idempotently; ignore topics that already exist."""
    admin = AdminClient({"bootstrap.servers": bootstrap_servers})
    new_topics = [
        NewTopic(
            topic=spec.name,
            num_partitions=spec.num_partitions,
            replication_factor=spec.replication_factor,
            config={"retention.ms": str(spec.retention_ms)},
        )
        for spec in topics
    ]
    futures = admin.create_topics(new_topics)
    created: list[str] = []

    for topic_name, future in futures.items():
        try:
            future.result(timeout=10.0)
            created.append(topic_name)
        except KafkaException as exc:
            err = exc.args[0]
            if err.code() == KafkaError.TOPIC_ALREADY_EXISTS:
                continue
            raise
    return created


if __name__ == "__main__":
    newly_created = ensure_topics_exist()
    print(f"Topics verified. Newly created: {newly_created}")

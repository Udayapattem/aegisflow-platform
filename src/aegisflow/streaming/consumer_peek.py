"""Manual-offset-commit Kafka consumer verifying live Redpanda messages and partition state."""

from confluent_kafka import Consumer, KafkaError

from aegisflow.contracts.base import CanonicalDisruptionEvent
from aegisflow.streaming.topics import (
    CANONICAL_DISRUPTIONS_TOPIC,
    DEFAULT_BOOTSTRAP_SERVERS,
)


def peek_canonical_stream(
    *,
    bootstrap_servers: str = DEFAULT_BOOTSTRAP_SERVERS,
    group_id: str = "aegisflow-peek-inspector",
    max_messages: int = 10,
) -> int:
    """Read up to max_messages from Redpanda and commit offsets manually after validation."""
    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap_servers,
            "group.id": group_id,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,  # Never auto-commit before downstream processing succeeds!
        }
    )
    consumer.subscribe([CANONICAL_DISRUPTIONS_TOPIC.name])
    consumed = 0
    empty_polls = 0

    try:
        while consumed < max_messages and empty_polls < 5:
            msg = consumer.poll(timeout=1.0)
            if msg is None:
                empty_polls += 1
                continue
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    empty_polls += 1
                    continue
                raise RuntimeError(f"Kafka consumer error: {msg.error()}")

            event = CanonicalDisruptionEvent.model_validate_json(msg.value().decode("utf-8"))
            print(
                f"  [partition={msg.partition()} offset={msg.offset()}] "
                f"{event.source.value} | sev={event.severity} | {event.title[:60]}"
            )
            # Commit offset synchronously only AFTER deserialization + business logic succeeded
            consumer.commit(message=msg, asynchronous=False)
            consumed += 1
            empty_polls = 0
    finally:
        consumer.close()

    return consumed


if __name__ == "__main__":
    total = peek_canonical_stream(max_messages=10)
    print(f"Committed manual offsets for {total} validated events.")

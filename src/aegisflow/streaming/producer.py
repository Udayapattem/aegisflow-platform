"""Idempotent Redpanda/Kafka producer for canonical disruptions, DLQ, and shipments."""

from collections.abc import Callable
from dataclasses import dataclass
from typing import Any, Protocol

from confluent_kafka import Producer

from aegisflow.contracts.base import CanonicalDisruptionEvent, DeadLetterEvent
from aegisflow.contracts.enterprise import ActiveShipment
from aegisflow.streaming.topics import (
    CANONICAL_DISRUPTIONS_TOPIC,
    DEAD_LETTER_TOPIC,
    DEFAULT_BOOTSTRAP_SERVERS,
    SHIPMENTS_TELEMETRY_TOPIC,
)


class KafkaProducerLike(Protocol):
    """Minimal producer interface enabling offline unit testing without a broker."""

    def produce(
        self,
        topic: str,
        value: bytes,
        key: bytes | None = None,
        on_delivery: Callable[[Any, Any], None] | None = None,
    ) -> None: ...

    def poll(self, timeout: float = 0.0) -> int: ...

    def flush(self, timeout: float = 10.0) -> int: ...


@dataclass(frozen=True)
class PublishReport:
    """Delivery telemetry after flushing a batch to Redpanda."""

    topic: str
    attempted: int
    delivered: int
    failed: int


def build_event_partition_key(event: CanonicalDisruptionEvent) -> str:
    """Keep all revisions of the same source event ordered inside one Kafka partition."""
    return f"{event.source.value}:{event.event_id}"


def create_idempotent_producer(
    bootstrap_servers: str = DEFAULT_BOOTSTRAP_SERVERS,
) -> Producer:
    """Configure a production-grade librdkafka producer with idempotence and LZ4."""
    return Producer(
        {
            "bootstrap.servers": bootstrap_servers,
            "client.id": "aegisflow-ingestion-producer",
            "acks": "all",
            "enable.idempotence": True,
            "compression.type": "lz4",
            "linger.ms": 20,  # Micro-batch up to 20ms for higher throughput
            "retries": 5,
        }
    )


class AegisFlowKafkaProducer:
    """Publishes validated Pydantic contracts to partitioned Redpanda topics."""

    def __init__(
        self,
        bootstrap_servers: str = DEFAULT_BOOTSTRAP_SERVERS,
        *,
        producer: KafkaProducerLike | None = None,
    ) -> None:
        self._producer: KafkaProducerLike = producer or create_idempotent_producer(
            bootstrap_servers
        )

    def _publish_serialized(
        self,
        topic: str,
        records: list[tuple[str, bytes]],
    ) -> PublishReport:
        if not records:
            return PublishReport(topic=topic, attempted=0, delivered=0, failed=0)

        delivered = 0
        failed = 0

        def on_delivery(err: Any, _msg: Any) -> None:
            nonlocal delivered, failed
            if err is not None:
                failed += 1
            else:
                delivered += 1

        for key, value in records:
            self._producer.produce(
                topic=topic,
                key=key.encode("utf-8"),
                value=value,
                on_delivery=on_delivery,
            )
            self._producer.poll(0)

        self._producer.flush(10.0)
        return PublishReport(
            topic=topic,
            attempted=len(records),
            delivered=delivered,
            failed=failed,
        )

    def publish_canonical_events(self, events: list[CanonicalDisruptionEvent]) -> PublishReport:
        """Serialize and publish canonical events keyed by (source, event_id)."""
        records = [
            (build_event_partition_key(ev), ev.model_dump_json().encode("utf-8")) for ev in events
        ]
        return self._publish_serialized(CANONICAL_DISRUPTIONS_TOPIC.name, records)

    def publish_dead_letters(self, dead_letters: list[DeadLetterEvent]) -> PublishReport:
        """Serialize and publish quarantined DLQ records keyed by upstream source."""
        records = [
            (dlq.source.value, dlq.model_dump_json().encode("utf-8")) for dlq in dead_letters
        ]
        return self._publish_serialized(DEAD_LETTER_TOPIC.name, records)

    def publish_shipments(self, shipments: list[ActiveShipment]) -> PublishReport:
        """Serialize and publish live enterprise shipment telemetry keyed by shipment_id."""
        records = [(sh.shipment_id, sh.model_dump_json().encode("utf-8")) for sh in shipments]
        return self._publish_serialized(SHIPMENTS_TELEMETRY_TOPIC.name, records)

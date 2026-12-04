"""Offline unit tests for Kafka partition keys, serialization, and delivery reporting."""

from collections.abc import Callable
from datetime import UTC, datetime
from typing import Any

from aegisflow.contracts.base import (
    CanonicalDisruptionEvent,
    DeadLetterEvent,
    DisruptionCategory,
    EventSource,
)
from aegisflow.ingestion.erp_simulator import generate_enterprise_snapshot
from aegisflow.streaming.producer import (
    AegisFlowKafkaProducer,
    build_event_partition_key,
)
from aegisflow.streaming.topics import (
    CANONICAL_DISRUPTIONS_TOPIC,
    DEAD_LETTER_TOPIC,
    SHIPMENTS_TELEMETRY_TOPIC,
)


class _FakeKafkaProducer:
    """In-memory test double mimicking librdkafka delivery callbacks."""

    def __init__(self, *, fail_on_key_prefix: str | None = None) -> None:
        self.messages: list[tuple[str, bytes | None, bytes]] = []
        self.flushed = False
        self._fail_prefix = fail_on_key_prefix
        self._pending_callbacks: list[Callable[[Any, Any], None]] = []

    def produce(
        self,
        topic: str,
        value: bytes,
        key: bytes | None = None,
        on_delivery: Callable[[Any, Any], None] | None = None,
    ) -> None:
        self.messages.append((topic, key, value))
        if on_delivery is not None:
            key_str = key.decode("utf-8") if key else ""
            err = (
                "BrokerTimeout"
                if self._fail_prefix and key_str.startswith(self._fail_prefix)
                else None
            )
            self._pending_callbacks.append(lambda cb=on_delivery, e=err: cb(e, None))

    def poll(self, timeout: float = 0.0) -> int:
        count = len(self._pending_callbacks)
        while self._pending_callbacks:
            self._pending_callbacks.pop(0)()
        return count

    def flush(self, timeout: float = 10.0) -> int:
        self.poll(0.0)
        self.flushed = True
        return 0


def test_producer_publishes_canonical_events_with_deterministic_keys() -> None:
    """Canonical events must serialize cleanly and key on (source, event_id)."""
    fake = _FakeKafkaProducer()
    producer = AegisFlowKafkaProducer(producer=fake)

    ev = CanonicalDisruptionEvent(
        event_id="us7000kafka",
        idempotency_key=CanonicalDisruptionEvent.build_idempotency_key(
            EventSource.USGS_EARTHQUAKE, "us7000kafka", "1"
        ),
        source=EventSource.USGS_EARTHQUAKE,
        category=DisruptionCategory.SEISMIC,
        severity=4,
        title="Test Quake",
        occurred_at=datetime(2026, 12, 4, 20, 0, tzinfo=UTC),
    )

    assert build_event_partition_key(ev) == "usgs_earthquake:us7000kafka"
    report = producer.publish_canonical_events([ev])

    assert fake.flushed is True
    assert report.topic == CANONICAL_DISRUPTIONS_TOPIC.name
    assert report.delivered == 1
    assert report.failed == 0
    topic, key, payload = fake.messages[0]
    assert topic == CANONICAL_DISRUPTIONS_TOPIC.name
    assert key == b"usgs_earthquake:us7000kafka"
    assert CanonicalDisruptionEvent.model_validate_json(payload.decode("utf-8")) == ev


def test_producer_tracks_delivery_failures_and_routes_dlq_and_shipments() -> None:
    """Verify failed callback tracking, DLQ topic routing, and shipment publishing."""
    fake = _FakeKafkaProducer(fail_on_key_prefix="cisa_kev")
    producer = AegisFlowKafkaProducer(producer=fake)

    dlq = DeadLetterEvent(
        source=EventSource.CISA_KEV,
        error_type="ValidationError",
        error_detail="Invalid CVE",
        raw_payload={"bad": 1},
    )
    dlq_report = producer.publish_dead_letters([dlq])
    assert dlq_report.topic == DEAD_LETTER_TOPIC.name
    assert dlq_report.attempted == 1
    assert dlq_report.failed == 1

    snapshot = generate_enterprise_snapshot(
        reference_time=datetime(2026, 12, 4, 20, 0, tzinfo=UTC),
        shipments_per_supplier=1,
    )
    ship_report = producer.publish_shipments(snapshot.shipments)
    assert ship_report.topic == SHIPMENTS_TELEMETRY_TOPIC.name
    assert ship_report.delivered == len(snapshot.shipments)

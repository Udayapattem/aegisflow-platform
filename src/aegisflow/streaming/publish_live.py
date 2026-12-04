"""Collect live external feeds + ERP telemetry and stream them into Redpanda topics."""

import asyncio

from aegisflow.ingestion.cisa_collector import collect_cisa_kev
from aegisflow.ingestion.erp_simulator import generate_enterprise_snapshot
from aegisflow.ingestion.gdelt_collector import collect_gdelt_news
from aegisflow.ingestion.usgs_collector import IngestionBatchResult, collect_usgs_earthquakes
from aegisflow.ingestion.weather_collector import collect_hub_weather
from aegisflow.streaming.producer import AegisFlowKafkaProducer
from aegisflow.streaming.topics import ensure_topics_exist


async def stream_live_snapshot() -> None:
    """Provision topics, fetch all sources concurrently, and publish to Redpanda."""
    ensure_topics_exist()
    producer = AegisFlowKafkaProducer()

    snapshot = generate_enterprise_snapshot()
    ship_report = producer.publish_shipments(snapshot.shipments)
    print(
        f"Published shipments -> {ship_report.topic} "
        f"(delivered={ship_report.delivered}, failed={ship_report.failed})"
    )

    tasks = [
        collect_usgs_earthquakes(),
        collect_cisa_kev(max_records=50),
        collect_hub_weather(),
        collect_gdelt_news(max_records=15),
    ]
    outcomes = await asyncio.gather(*tasks, return_exceptions=True)

    valid_events = []
    dead_letters = []
    for outcome in outcomes:
        if isinstance(outcome, BaseException):
            print(f"Collector warning (isolated): {type(outcome).__name__}: {outcome}")
            continue
        assert isinstance(outcome, IngestionBatchResult)
        valid_events.extend(outcome.valid_events)
        dead_letters.extend(outcome.dead_letters)

    ev_report = producer.publish_canonical_events(valid_events)
    dlq_report = producer.publish_dead_letters(dead_letters)
    print(
        f"Published canonical -> {ev_report.topic} "
        f"(delivered={ev_report.delivered}, failed={ev_report.failed})"
    )
    print(
        f"Published DLQ       -> {dlq_report.topic} "
        f"(delivered={dlq_report.delivered}, failed={dlq_report.failed})"
    )


if __name__ == "__main__":
    asyncio.run(stream_live_snapshot())

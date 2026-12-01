"""Kafka producer: polls OpenAQ for the latest hourly readings and publishes them as JSON."""
from __future__ import annotations

import json
import time
import uuid
from datetime import datetime, timedelta, timezone

from kafka import KafkaProducer

from .. import config, sources
from ..logging_setup import get_logger
from ..warehouse import db

log = get_logger("producer")


def load_sensors() -> list[tuple[int, str, int]]:
    df = db.fetch_df("SELECT station_id, sensors FROM oltp.stations")
    return [(int(r.station_id), p, int(sid)) for r in df.itertuples() for p, sid in r.sensors.items()]


def main() -> None:
    producer = KafkaProducer(
        bootstrap_servers=config.KAFKA_BOOTSTRAP,
        value_serializer=lambda v: json.dumps(v).encode(),
        key_serializer=lambda k: k.encode(),
        acks="all", retries=5,
    )
    sent: set[tuple[int, str]] = set()
    batch_id = uuid.uuid4().hex[:12]
    while True:
        now = datetime.now(timezone.utc)
        for station_id, parameter, sensor_id in load_sensors():
            try:
                rows = sources.fetch_sensor_hours(station_id, sensor_id, parameter, now - timedelta(hours=3), now)
            except Exception as exc:  # keep the loop alive, the next poll retries
                log.warning("fetch failed sensor=%s error=%s", sensor_id, exc)
                continue
            for row in rows:
                marker = (sensor_id, row["period_start_utc"])
                if marker in sent:
                    continue
                producer.send(config.KAFKA_TOPIC, key=f"{station_id}:{sensor_id}", value={**row, "batch_id": batch_id})
                sent.add(marker)
        producer.flush()
        log.info("poll complete, %d unique readings sent so far", len(sent))
        time.sleep(config.STREAM_POLL_SECONDS)


if __name__ == "__main__":
    main()

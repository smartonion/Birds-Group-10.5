import argparse
import json
import math
import os
import re
import sys
import time
from datetime import datetime
from functools import partial
from pathlib import Path

from confluent_kafka import KafkaException, Producer


TOPIC = "birdcast.observations"


def load_observations(path):
    observations = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(observations, list) or not observations:
        raise ValueError("Expected a nonempty JSON array of observations")

    seen = set()
    for index, row in enumerate(observations, start=1):
        if not isinstance(row, dict) or row.get("event_type") != "interval":
            raise ValueError(f"Row {index}: expected an interval observation")
        region = row.get("region")
        if not isinstance(region, str) or not re.fullmatch(r"US-[A-Z]{2}(?:-\d{3})?", region):
            raise ValueError(f"Row {index}: invalid region identifier")
        try:
            timestamp = datetime.fromisoformat(row["observed_at"])
            if timestamp.tzinfo is None:
                raise ValueError
        except (KeyError, TypeError, ValueError):
            raise ValueError(f"Row {index}: observed_at needs an ISO timestamp with a timezone") from None
        identity = (region, timestamp)
        expected_id = f"{region}|interval|{row['observed_at']}"
        if row.get("source") == "Synthetic BirdCast sample":
            expected_id = "synthetic:" + expected_id
        if identity in seen or row.get("event_id") != expected_id:
            raise ValueError(f"Row {index}: duplicate observation or inconsistent event_id")
        seen.add(identity)

        for field in ("birds_aloft", "ground_speed_mph", "direction_deg", "mean_height_ft_agl"):
            if field not in row:
                raise ValueError(f"Row {index}: missing {field}")
            value = row[field]
            if value is None:
                continue
            if type(value) not in (int, float) or not math.isfinite(value) or value < 0:
                raise ValueError(f"Row {index}: invalid {field}")
            if field == "direction_deg" and value > 360:
                raise ValueError(f"Row {index}: direction exceeds 360 degrees")
        json.dumps(row, allow_nan=False)
    return observations


def publish(observations, servers, delay):
    producer = Producer({
        "bootstrap.servers": servers,
        "enable.idempotence": True,
        "allow.auto.create.topics": False,
        "delivery.timeout.ms": 15000,
    })

    def report_delivery(event_id, error, message):
        if error is not None:
            raise RuntimeError(f"Delivery failed for {event_id}: {error}")
        print(f"Delivered {event_id} -> {TOPIC}[{message.partition()}] offset {message.offset()}", flush=True)

    for index, row in enumerate(observations):
        if index and delay:
            time.sleep(delay)
        producer.produce(TOPIC, key=row["region"], value=json.dumps(row), on_delivery=partial(report_delivery, row["event_id"]))
        if producer.flush(20):
            raise RuntimeError(f"Timed out waiting for delivery of {row['event_id']}")
    print(f"Delivered all {len(observations)} observations.")


def main():
    parser = argparse.ArgumentParser(description="Replay saved BirdCast observations to Kafka.")
    parser.add_argument("--input", type=Path, required=True, help="Path to a JSON array of BirdCast interval observations")
    parser.add_argument("--delay", type=float, default=0, help="Seconds between messages (default: 0)")
    args = parser.parse_args()
    if not math.isfinite(args.delay) or args.delay < 0:
        parser.error("--delay must be a finite, nonnegative number")
    servers = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    try:
        observations = load_observations(args.input)
        publish(observations, servers, args.delay)
    except (OSError, ValueError, RuntimeError, KafkaException) as error:
        sys.exit(f"Producer failed: {error}")


if __name__ == "__main__":
    main()

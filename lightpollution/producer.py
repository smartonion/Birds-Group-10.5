import argparse
import json
import math
import os
import sys
import time
from datetime import datetime, timezone
from functools import partial
from pathlib import Path

from dotenv import load_dotenv
from confluent_kafka import KafkaException, Producer

from lightpollution.client import (
    DEFAULT_BASE,
    load_locations,
    point_query_data,
    query_raster,
)

TOPIC = "lightpollution.points"


def validate_point_reading(row, index=1):
    if not isinstance(row, dict) or row.get("event_type") != "point_reading":
        raise ValueError(f"Row {index}: expected a point_reading event")
    label = row.get("label")
    if not isinstance(label, str) or not label.strip():
        raise ValueError(f"Row {index}: label must be a nonempty string")
    query_layer = row.get("query_layer")
    if not isinstance(query_layer, str) or not query_layer:
        raise ValueError(f"Row {index}: invalid query_layer")
    query_type = row.get("query_type")
    if query_type not in ("point", "area"):
        raise ValueError(f"Row {index}: query_type must be point or area")
    for field in ("longitude", "latitude"):
        value = row.get(field)
        if type(value) not in (int, float) or not math.isfinite(value):
            raise ValueError(f"Row {index}: invalid {field}")
    point_query_data(row["longitude"], row["latitude"])
    try:
        fetched_at = datetime.fromisoformat(row["fetched_at"])
        if fetched_at.tzinfo is None:
            raise ValueError
    except (KeyError, TypeError, ValueError):
        raise ValueError(f"Row {index}: fetched_at needs an ISO timestamp with a timezone") from None

    lon = row["longitude"]
    lat = row["latitude"]
    expected_id = f"{query_layer}|{query_type}|{lon:.6f}|{lat:.6f}"
    if row.get("source") == "Synthetic light pollution sample":
        expected_id = "synthetic:" + expected_id
    if row.get("event_id") != expected_id:
        raise ValueError(f"Row {index}: inconsistent event_id")

    if query_type == "point":
        value = row.get("value")
        if type(value) not in (int, float) or not math.isfinite(value) or value < 0:
            raise ValueError(f"Row {index}: invalid value for point query")
    else:
        for field in ("pixel_count", "sum_value", "mean_value", "std_dev", "min_value", "max_value"):
            if field not in row:
                raise ValueError(f"Row {index}: missing {field}")
            value = row[field]
            if field == "pixel_count":
                if type(value) is not int or value < 0:
                    raise ValueError(f"Row {index}: invalid {field}")
            elif type(value) not in (int, float) or not math.isfinite(value):
                raise ValueError(f"Row {index}: invalid {field}")
    return row["event_id"]


def load_snapshots(path):
    snapshots = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(snapshots, list) or not snapshots:
        raise ValueError("Expected a nonempty JSON array of snapshots")

    seen = set()
    for index, row in enumerate(snapshots, start=1):
        event_id = validate_point_reading(row, index)
        if event_id in seen:
            raise ValueError(f"Row {index}: duplicate snapshot")
        seen.add(event_id)
        json.dumps(row, allow_nan=False)
    return snapshots


def build_live_reading(location_row, query_layer, query_type, api_key, base_url):
    longitude, latitude = location_row["longitude"], location_row["latitude"]
    query_data = point_query_data(longitude, latitude)
    metrics = query_raster(base_url, api_key, query_layer, query_type, query_data)
    fetched_at = datetime.now(timezone.utc).replace(microsecond=0).isoformat()
    reading = {
        "schema_version": 1,
        "event_type": "point_reading",
        "label": location_row["label"],
        "query_layer": query_layer,
        "query_type": query_type,
        "longitude": longitude,
        "latitude": latitude,
        "fetched_at": fetched_at,
        "source": "lightpollutionmap.info",
        "source_url": base_url,
    }
    reading.update(metrics)
    reading["event_id"] = f"{query_layer}|{query_type}|{longitude:.6f}|{latitude:.6f}"
    validate_point_reading(reading)
    return reading


def fetch_readings(locations_path, query_layer, query_type, api_key, base_url):
    readings = []
    for location_row in load_locations(locations_path):
        readings.append(build_live_reading(location_row, query_layer, query_type, api_key, base_url))
    return readings


def publish(snapshots, servers, delay):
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

    for index, row in enumerate(snapshots):
        if index and delay:
            time.sleep(delay)
        kafka_key = f"{row['longitude']:.6f},{row['latitude']:.6f}"
        producer.produce(
            TOPIC,
            key=kafka_key,
            value=json.dumps(row),
            on_delivery=partial(report_delivery, row["event_id"]),
        )
        if producer.flush(20):
            raise RuntimeError(f"Timed out waiting for delivery of {row['event_id']}")
    print(f"Delivered all {len(snapshots)} readings.")


def main():
    data_dir = Path(__file__).parent / "data"
    parser = argparse.ArgumentParser(description="Publish light pollution point readings to Kafka.")
    parser.add_argument("--input", type=Path, help="Snapshot JSON array (offline replay)")
    parser.add_argument(
        "--fetch",
        action="store_true",
        help="Call the Light Pollution Map API for each row in --locations",
    )
    parser.add_argument(
        "--locations",
        type=Path,
        default=data_dir / "locations.json",
        help="Lon/lat targets for --fetch (default: bundled locations.json)",
    )
    parser.add_argument(
        "--layer",
        default=None,
        help="Query layer ql=… (default: LIGHT_POLLUTION_QUERY_LAYER or viirs_2023)",
    )
    parser.add_argument(
        "--query-type",
        default=None,
        choices=("point", "area"),
        help="Query type qt=… (default: LIGHT_POLLUTION_QUERY_TYPE or point)",
    )
    parser.add_argument("--delay", type=float, default=0, help="Seconds between messages (default: 0)")
    args = parser.parse_args()
    if not math.isfinite(args.delay) or args.delay < 0:
        parser.error("--delay must be a finite, nonnegative number")
    if args.fetch and args.input is not None:
        parser.error("Use either --fetch or --input, not both")
    load_dotenv(Path(__file__).resolve().parents[1] / ".env")
    servers = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    query_layer = args.layer or os.environ.get("LIGHT_POLLUTION_QUERY_LAYER", "viirs_2023")
    query_type = args.query_type or os.environ.get("LIGHT_POLLUTION_QUERY_TYPE", "point")
    base_url = os.environ.get("LIGHT_POLLUTION_API_BASE", DEFAULT_BASE)
    try:
        if args.fetch:
            api_key = os.environ.get("LIGHT_POLLUTION_API_KEY", "")
            snapshots = fetch_readings(args.locations, query_layer, query_type, api_key, base_url)
        else:
            input_path = args.input or (data_dir / "sample.synthetic.json")
            snapshots = load_snapshots(input_path)
        publish(snapshots, servers, args.delay)
    except (OSError, ValueError, RuntimeError, KafkaException) as error:
        sys.exit(f"Light producer failed: {error}")


if __name__ == "__main__":
    main()
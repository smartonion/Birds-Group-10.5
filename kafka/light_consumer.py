import argparse
import json
import os
import signal
import sys
from pathlib import Path

import psycopg
from confluent_kafka import Consumer, KafkaException
from dotenv import load_dotenv

from lightpollution.producer import TOPIC, validate_point_reading

UPSERT = """
    INSERT INTO light_pollution (
        snapshot_id, label, query_layer, query_type, longitude, latitude,
        radiance_value, pixel_count, sum_value, mean_value, std_dev, min_value, max_value,
        fetched_at, source
    ) VALUES (
        %(event_id)s, %(label)s, %(query_layer)s, %(query_type)s, %(longitude)s, %(latitude)s,
        %(radiance_value)s, %(pixel_count)s, %(sum_value)s, %(mean_value)s, %(std_dev)s,
        %(min_value)s, %(max_value)s, %(fetched_at)s, %(source)s
    )
    ON CONFLICT (snapshot_id) DO UPDATE SET
        label = EXCLUDED.label,
        radiance_value = EXCLUDED.radiance_value,
        pixel_count = EXCLUDED.pixel_count,
        sum_value = EXCLUDED.sum_value,
        mean_value = EXCLUDED.mean_value,
        std_dev = EXCLUDED.std_dev,
        min_value = EXCLUDED.min_value,
        max_value = EXCLUDED.max_value,
        fetched_at = EXCLUDED.fetched_at,
        source = EXCLUDED.source
    WHERE EXCLUDED.fetched_at >= light_pollution.fetched_at
"""


def snapshot_to_row(snapshot):
    row = {
        "event_id": snapshot["event_id"],
        "label": snapshot["label"],
        "query_layer": snapshot["query_layer"],
        "query_type": snapshot["query_type"],
        "longitude": snapshot["longitude"],
        "latitude": snapshot["latitude"],
        "fetched_at": snapshot["fetched_at"],
        "source": snapshot.get("source", "lightpollutionmap.info"),
        "radiance_value": snapshot.get("value") if snapshot["query_type"] == "point" else None,
        "pixel_count": snapshot.get("pixel_count"),
        "sum_value": snapshot.get("sum_value"),
        "mean_value": snapshot.get("mean_value"),
        "std_dev": snapshot.get("std_dev"),
        "min_value": snapshot.get("min_value"),
        "max_value": snapshot.get("max_value"),
    }
    return row


def store_message(message, database, consumer):
    snapshot = json.loads(message.value())
    validate_point_reading(snapshot)
    row = snapshot_to_row(snapshot)
    with database.transaction():
        database.execute(UPSERT, row)
    offsets = consumer.commit(message=message, asynchronous=False)
    for partition in offsets:
        if partition.error:
            raise KafkaException(partition.error)
    return row["event_id"]


def main():
    parser = argparse.ArgumentParser(description="Store light pollution Kafka readings in PostgreSQL.")
    parser.add_argument("--group", default="lightpollution-postgres", help="Kafka consumer group")
    parser.add_argument("--max-messages", type=int, help="Exit after storing this many messages")
    args = parser.parse_args()
    if args.max_messages is not None and args.max_messages < 1:
        parser.error("--max-messages must be positive")
    load_dotenv(Path(__file__).resolve().parents[1] / ".env")
    stopping = False

    def stop(signum, frame):
        nonlocal stopping
        stopping = True

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    with psycopg.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=os.environ["POSTGRES_PORT"],
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
        dbname=os.environ["POSTGRES_DB"],
        connect_timeout=5,
        autocommit=True,
    ) as database:
        consumer = Consumer({
            "bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
            "group.id": args.group,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
            "enable.auto.offset.store": False,
            "allow.auto.create.topics": False,
        })
        try:
            consumer.subscribe([TOPIC])
            print(f"Listening on {TOPIC} as {args.group}", flush=True)
            count = 0
            while not stopping and count != args.max_messages:
                message = consumer.poll(1)
                if message is None:
                    continue
                if message.error():
                    raise KafkaException(message.error())
                location = f"{TOPIC}[{message.partition()}] offset {message.offset()}"
                try:
                    event_id = store_message(message, database, consumer)
                except (ValueError, TypeError, OverflowError, psycopg.Error, KafkaException) as error:
                    raise RuntimeError(f"{location}: {error}") from error
                print(f"Stored {event_id} from {location}", flush=True)
                count += 1
        finally:
            consumer.close()


if __name__ == "__main__":
    try:
        main()
    except (KeyError, psycopg.Error, KafkaException, RuntimeError) as error:
        sys.exit(f"Light consumer stopped: {error}")

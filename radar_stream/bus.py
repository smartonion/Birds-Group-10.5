import base64
import hashlib
import json
import logging
import signal
import time

from confluent_kafka import (
    Consumer,
    KafkaError,
    KafkaException,
    Producer,
    TopicPartition,
)
from confluent_kafka.admin import AdminClient, NewPartitions, NewTopic

from .common import envelope
from .contracts import require, timestamp

UNKNOWN_TOPICS = (KafkaError.UNKNOWN_TOPIC_OR_PART, KafkaError._UNKNOWN_TOPIC)


class InvalidEvent(ValueError):
    """The same input cannot succeed on retry."""


def missing_topic(cfg, name):
    return RuntimeError(f"Missing Kafka topic {name}. Run: python -m radar_stream --dataset {cfg.dataset} topics")


def topics(cfg, partitions):
    require(partitions > 0, "Partition count must be positive")
    admin = AdminClient({"bootstrap.servers": cfg.brokers})
    existing = admin.list_topics(timeout=15).topics
    requests = [
        NewTopic(name, partitions if role == "jobs" else 1, 1)
        for role, name in cfg.topics.items()
        if name not in existing
    ]
    if requests:
        for task in admin.create_topics(requests, request_timeout=30).values():
            try:
                task.result()
            except KafkaException as exc:
                if exc.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
                    raise
    job_topic = cfg.topics["jobs"]
    if job_topic in existing and 0 < len(existing[job_topic].partitions) < partitions:
        try:
            admin.create_partitions([NewPartitions(job_topic, partitions)], request_timeout=30)[job_topic].result()
        except KafkaException as exc:
            if exc.args[0].code() != KafkaError.INVALID_PARTITIONS:
                raise
    deadline = time.monotonic() + 30
    while True:
        meta = admin.list_topics(timeout=15).topics
        if (all(name in meta and meta[name].partitions for name in cfg.topics.values())
                and len(meta[job_topic].partitions) >= partitions):
            break
        if time.monotonic() >= deadline:
            raise TimeoutError(f"Kafka did not expose the requested partitions for {job_topic}")
        time.sleep(0.25)
    for role, name in cfg.topics.items():
        if meta[name].error:
            raise KafkaException(meta[name].error)
    return {name: len(meta[name].partitions) for name in cfg.topics.values()}


class Publisher:
    def __init__(self, cfg):
        self.cfg = cfg
        self.client = Producer(
            {
                "bootstrap.servers": cfg.brokers,
                "enable.idempotence": True,
                "acks": "all",
                "allow.auto.create.topics": False,
                "delivery.timeout.ms": 20000,
            }
        )

    def send(self, role, key, event):
        delivered = []

        def receipt(error, message):
            delivered.append(error)

        self.client.produce(
            self.cfg.topics[role], key=key, value=json.dumps(event, allow_nan=False), on_delivery=receipt
        )
        pending = self.client.flush(25)
        error = delivered[0] if delivered else None
        if pending or not delivered or (error is not None and error.code() == KafkaError._MSG_TIMED_OUT):
            raise TimeoutError(
                f"Kafka delivery timed out for {self.cfg.topics[role]} at {self.cfg.brokers}. "
                f"Check the broker and run: python -m radar_stream --dataset {self.cfg.dataset} topics"
            )
        if error is not None:
            if error.code() in UNKNOWN_TOPICS:
                raise missing_topic(self.cfg, self.cfg.topics[role])
            raise KafkaException(error)


TYPES = {
    "jobs": {"radar_job"},
    "results": {"radar_result", "historical_summary", "grid_lighting", "wind_profile"},
    "events": {"processing_event"},
}


def unpack(cfg, role, raw):
    try:
        row = json.loads(raw)
        require(isinstance(row, dict) and row["schema_version"] == "1.0", "Unsupported envelope")
        require(row["dataset"] == cfg.dataset and row["synthetic"] is cfg.synthetic, "Dataset mismatch")
        timestamp(row["published_at"])
        if role == "results" and row["event_type"] == "environmental_analysis":
            require(row.get("analysis_id") and row.get("result_id"), "Incomplete retired analysis message")
            return None
        require(row["event_type"] in TYPES[role], "Unexpected event type on topic")
        return row
    except (KeyError, ValueError, TypeError) as exc:
        raise InvalidEvent(str(exc)) from exc


def consume_one(cfg, role, msg, handle, send, client):
    try:
        event = unpack(cfg, role, msg.value())
        if event is None:
            logging.info(
                "Skipped retired analysis at %s[%s] offset %s", msg.topic(), msg.partition(), msg.offset()
            )
        else:
            handle(event)
    except InvalidEvent as exc:
        key = f"{msg.topic()}:{msg.partition()}:{msg.offset()}"
        raw = msg.value() or b""
        send(
            "dead",
            key,
            envelope(
                cfg,
                "dead_letter",
                event_id=key,
                reason=str(exc)[:2000],
                origin_topic=msg.topic(),
                partition=msg.partition(),
                offset=msg.offset(),
                message_sha256=hashlib.sha256(raw).hexdigest(),
                prefix_b64=base64.b64encode(raw[:1024]).decode(),
            ),
        )
    for partition in client.commit(message=msg, asynchronous=False):
        if partition.error:
            raise KafkaException(partition.error)


def consume(cfg, group, roles, handle, send, limit=None, *, after_commit=None):
    by_topic = {cfg.topics[r]: r for r in roles}
    client = Consumer(
        {
            "bootstrap.servers": cfg.brokers,
            "group.id": group,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
            "enable.auto.offset.store": False,
            "allow.auto.create.topics": False,
            "max.poll.interval.ms": (cfg.timeout + 300) * 1000,
        }
    )
    stopped = False

    def stop(signum, frame):
        nonlocal stopped
        stopped = True

    handlers = {s: signal.signal(s, stop) for s in (signal.SIGINT, signal.SIGTERM)}
    count = 0
    try:
        client.subscribe(list(by_topic))
        logging.info("group=%s subscribed=%s", group, ",".join(by_topic))
        while not stopped and (limit is None or count < limit):
            msg = client.poll(1)
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() in UNKNOWN_TOPICS:
                    raise missing_topic(cfg, msg.topic())
                raise KafkaException(msg.error())
            consume_one(cfg, by_topic[msg.topic()], msg, handle, send, client)
            count += 1
            if after_commit is not None:
                after_commit()
    finally:
        client.close()
        for s, handler in handlers.items():
            signal.signal(s, handler)
    return {"handled": count, "group": group}


def lag(cfg):
    rows = []
    for role, topics_for_group in (("worker", ["jobs"]), ("storage", ["results", "events"])):
        group = cfg.group(role)
        client = Consumer(
            {
                "bootstrap.servers": cfg.brokers,
                "group.id": group,
                "enable.auto.commit": False,
                "allow.auto.create.topics": False,
            }
        )
        try:
            inventory = client.list_topics(timeout=15).topics
            for topic in (cfg.topics[t] for t in topics_for_group):
                if topic not in inventory:
                    raise missing_topic(cfg, topic)
                partitions = [TopicPartition(topic, n) for n in inventory[topic].partitions]
                for p in client.committed(partitions, timeout=15):
                    low, high = client.get_watermark_offsets(p, timeout=15)
                    rows.append(
                        dict(
                            group=group,
                            topic=topic,
                            partition=p.partition,
                            low=low,
                            end=high,
                            committed=p.offset if p.offset >= 0 else None,
                            lag=max(0, high - max(p.offset, low)),
                        )
                    )
        finally:
            client.close()
    return rows

import json
from contextlib import contextmanager
from pathlib import Path
from unittest.mock import Mock

import pytest

from kafka.light_consumer import store_message
from lightpollution import producer as light_producer
from lightpollution.client import parse_plaintext_response
from lightpollution.producer import load_snapshots

SAMPLE = Path(__file__).resolve().parents[1] / "lightpollution/data/sample.synthetic.json"


def test_sample_snapshot_contract():
    rows = load_snapshots(SAMPLE)
    assert len(rows) == 1
    assert rows[0]["event_id"].startswith("synthetic:")


def test_producer_uses_sample_by_default(monkeypatch, tmp_path):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr("sys.argv", ["producer.py"])
    publish = Mock()
    monkeypatch.setattr(light_producer, "publish", publish)
    light_producer.main()
    assert publish.call_args.args[0] == load_snapshots(SAMPLE)


@pytest.mark.parametrize("body", ["0.453", "12.875"])
def test_parse_point_response(body):
    assert parse_plaintext_response(body, "point") == {"value": float(body)}


def test_parse_point_rejects_api_error():
    with pytest.raises(ValueError, match="Daily quota exceeded"):
        parse_plaintext_response("Daily quota exceeded.", "point")


@pytest.mark.parametrize("failure", [None, "execute", "commit"])
def test_light_offset_follows_successful_transaction(failure):
    row = load_snapshots(SAMPLE)[0]
    steps = []

    @contextmanager
    def transaction():
        yield
        if failure == "commit":
            raise RuntimeError("commit")
        steps.append("database commit")

    database = Mock()
    database.transaction = transaction
    if failure == "execute":
        database.execute.side_effect = RuntimeError("execute")
    consumer = Mock()
    consumer.commit.side_effect = lambda **kwargs: steps.append("kafka commit") or []
    message = Mock()
    message.value.return_value = json.dumps(row).encode()
    if failure:
        with pytest.raises(RuntimeError, match=failure):
            store_message(message, database, consumer)
        assert steps == []
    else:
        assert store_message(message, database, consumer) == row["event_id"]
        assert steps == ["database commit", "kafka commit"]


@pytest.mark.parametrize("payload", [b"bad json", b"{}", None,
    json.dumps({**load_snapshots(SAMPLE)[0], "value": -1}).encode()])
def test_invalid_light_message_remains_uncommitted(payload):
    database, consumer, message = Mock(), Mock(), Mock()
    message.value.return_value = payload
    with pytest.raises((TypeError, ValueError)):
        store_message(message, database, consumer)
    database.execute.assert_not_called()
    consumer.commit.assert_not_called()
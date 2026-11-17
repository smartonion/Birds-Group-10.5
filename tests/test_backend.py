import json
from contextlib import contextmanager
from pathlib import Path
from unittest.mock import Mock

import pytest

from birdcast import producer
from birdcast.producer import load_observations
from kafka.consumer import store_message


SAMPLE = Path(__file__).resolve().parents[1] / "birdcast/data/sample.synthetic.json"


def test_sample_contract():
    rows = load_observations(SAMPLE)
    assert len({row["event_id"] for row in rows}) == 10
    assert all(row["event_id"].startswith("synthetic:") for row in rows)


def test_producer_uses_sample_by_default(monkeypatch, tmp_path):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr("sys.argv", ["producer.py"])
    publish = Mock()
    monkeypatch.setattr(producer, "publish", publish)
    producer.main()
    assert publish.call_args.args[0] == load_observations(SAMPLE)


@pytest.mark.parametrize("failure", [None, "execute", "commit"])
def test_offset_follows_successful_transaction(failure):
    row = load_observations(SAMPLE)[0]
    row["mean_height_ft_agl"] = None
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
        consumer.commit.assert_called_once_with(message=message, asynchronous=False)


@pytest.mark.parametrize("payload", [b"bad json", b"{}", None,
    json.dumps(json.loads(SAMPLE.read_text())[0] | {"birds_aloft": -1}).encode()])
def test_invalid_message_remains_uncommitted(payload):
    database, consumer, message = Mock(), Mock(), Mock()
    message.value.return_value = payload
    with pytest.raises((TypeError, ValueError)):
        store_message(message, database, consumer)
    database.execute.assert_not_called()
    consumer.commit.assert_not_called()

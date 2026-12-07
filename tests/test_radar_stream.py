import gzip
import hashlib
import json
import os
import shutil
import subprocess
import sys
from datetime import date, datetime, timezone
from pathlib import Path
from unittest.mock import Mock, call

import pytest

from radar_stream import __main__ as cli
from radar_stream import jobs
from radar_stream.bus import InvalidEvent, consume_one, unpack
from radar_stream.common import (
    REPO,
    ArtifactError,
    Artifacts,
    Settings,
    envelope,
    relative,
)
from radar_stream.contracts import validate_bundle
from radar_stream.native import read_table
from radar_stream.replay import replay
from radar_stream.storage import FilePersistence, Storage, verify_native

NOAA = "2025/10/08/KLSX/KLSX20251008_012035_V06"


@pytest.fixture
def cfg(tmp_path, monkeypatch):
    monkeypatch.setenv("RADAR_DATASET", "fixture")
    monkeypatch.setenv("RADAR_ARTIFACT_ROOT", str(tmp_path))
    return Settings()


def kafka_message(event):
    msg = Mock()
    msg.value.return_value = json.dumps(event).encode()
    msg.topic.return_value = "test-topic"
    msg.partition.return_value = 0
    msg.offset.return_value = 17
    return msg


@pytest.mark.parametrize("ready", [False, True])
def test_worker_checks_runtime_before_kafka(cfg, monkeypatch, ready):
    monkeypatch.setenv("RADAR_DATASET", "real")
    steps = []

    def check(settings, request):
        assert request == {"task": "check"}
        steps.append("runtime")
        return {} if ready else {"failure": "missing model"}

    def publisher(settings):
        steps.append("publisher")
        return Mock()

    monkeypatch.setattr(jobs, "scientific_call", check)
    monkeypatch.setattr(cli, "Publisher", publisher)
    monkeypatch.setattr(cli, "consume", lambda *args: steps.append("subscribe"))
    args = cli.parser().parse_args(["worker", "--limit", "1"])
    if ready:
        cli.run(args)
        assert steps == ["runtime", "publisher", "subscribe"]
    else:
        with pytest.raises(RuntimeError, match="missing model"):
            cli.run(args)
        assert steps == ["runtime"]


def test_live_worker_drains_backlog_and_leaves_next_job_on_low_disk(cfg, monkeypatch):
    from radar_stream import diagnostics, live

    publisher = Mock()
    work = Mock()
    storage = Mock()
    # Startup, three consecutive jobs, then a drop below the reserve.
    reserve = diagnostics.WORKER_RESERVE
    free = iter([reserve] * 4 + [reserve - 1] * 3 + [reserve] * 2)
    monkeypatch.setattr(live.shutil, "disk_usage", lambda path: Mock(free=next(free)))
    monkeypatch.setattr(diagnostics, "windows_commit_available", lambda: None)
    monkeypatch.setattr(diagnostics, "linux_memory_available", lambda: None)
    monkeypatch.setattr(live, "check_worker_runtime", Mock())
    monkeypatch.setattr(live, "work", work)
    monkeypatch.setattr(live, "drain", storage)
    committed = []
    state = Mock()
    monkeypatch.setattr(live.time, "sleep", Mock())

    def consume(cfg, group, roles, handle, send, *, after_commit):
        for job in range(len(committed),4):
            handle(job)
            committed.append(job)
            after_commit()

    monkeypatch.setattr(live, "consume", consume)
    live.run_worker(cfg, publisher, state)
    assert call("paused") in state.call_args_list
    assert committed == [0, 1, 2, 3]
    assert work.call_args_list == [call(cfg, publisher, job) for job in committed]
    assert storage.call_args_list == [call(cfg)] * 4


def test_low_windows_commit_pauses_inference(monkeypatch):
    from radar_stream import diagnostics

    monkeypatch.setattr(diagnostics, "linux_memory_available", lambda: None)
    free = diagnostics.WORKER_RESERVE
    monkeypatch.setattr(diagnostics, "windows_commit_available", lambda: 2 * 1024**3)
    assert "Windows commit" in diagnostics.pause_reason(free)
    monkeypatch.setattr(diagnostics, "windows_commit_available", lambda: 3 * 1024**3)
    assert diagnostics.pause_reason(free) is None


def test_async_lighting_waits_for_all_cells(cfg, monkeypatch):
    from radar_stream import live

    monkeypatch.setenv("RADAR_STORAGE_MODE", "persistent")
    db, publisher = Mock(), Mock()
    event = {"sha256":"a"*64}
    bundle = dict(period_kind="daily",period="2025-10-08",product="VNP46A2",collection="002")
    db.execute.return_value.fetchone.return_value = (0,)
    live.publish_lighting(cfg, db, publisher, event, bundle, "october")
    db.execute.return_value.fetchone.return_value = (2916,)
    assert live.pending_lighting(cfg, db, publisher)
    publisher.send.assert_called_once_with("results", "october", event)
    db.execute.return_value.fetchone.return_value = (3645,)
    assert not live.pending_lighting(cfg, db, publisher)
    publisher.send.assert_called_once()


def test_job_survives_an_unavailable_process_sample(monkeypatch):
    from radar_stream import diagnostics

    process = Mock()
    process.children.side_effect = OSError("process table unavailable")
    monkeypatch.setattr(diagnostics.psutil, "Process", lambda pid: process)
    usage = diagnostics.ProcessUsage(123)
    usage.sample()
    assert usage.fields()["peak_tree_rss_bytes"] is None


def test_lighting_rechecks_after_four_hours_on_same_utc_day(cfg, monkeypatch):
    from radar_stream import live

    state = cfg.root / "live" / cfg.namespace
    state.mkdir(parents=True)
    (state / (live.ACTIVE_PRODUCT + ".success")).write_text(datetime.now(timezone.utc).date().isoformat())
    latest = Mock(return_value=date(2026, 11, 29))
    monkeypatch.setattr(live, "latest_day", latest)
    db, publisher = Mock(), Mock()
    db.execute.return_value.fetchall.return_value = []
    db.execute.return_value.fetchone.return_value = (3645,)
    live.poll_lighting(cfg, db, publisher)
    live.poll_lighting(cfg, db, publisher)
    latest.assert_called_once()
    publisher.send.assert_not_called()
    assert (state / (live.ACTIVE_PRODUCT + ".success")).read_text() == "2026-11-29"


def test_fixture_direct_and_kafka_use_same_complete_bundle(cfg):
    a = Artifacts(cfg.root)
    sent = []
    counts = replay(cfg, a, lambda role, key, row: sent.append((role, row)), limit=1)
    assert counts == {"results": 1, "attempts": 1, "historical_summaries": 0}
    first = json.loads((cfg.fixtures / "radar_scans.json").read_bytes())[0]
    persistence = FilePersistence(cfg)
    storage = Storage(cfg, a, persistence)
    for role, row in sent * 2:
        storage(unpack(cfg, role, json.dumps(row)))
    records = dict(persistence.db.execute("SELECT kind,count(*) FROM receipts GROUP BY kind"))
    assert (records["grid"], records["result"], records["operation"]) == (1, 1, 1)
    event = sent[-1][1]
    bundle = a.get("result", event)
    assert bundle["radar_scan"] == first
    assert len(bundle["vertical_profile"]) == 20
    assert [len(bundle[k]) for k in ("radar_cells_3km", "radar_cells_6km")] == [2916, 729]
    with gzip.open(cfg.fixtures / "radar_cells_3km.jsonl.gz") as f:
        assert bundle["radar_cells_3km"][0] == json.loads(next(f))
    with pytest.raises(InvalidEvent, match="notification differs"):
        storage(dict(event, utc="2025-01-01T00:00:00Z"))
    with pytest.raises(InvalidEvent, match="Processing job"):
        storage(dict(event, job_id="different"))
    with pytest.raises(InvalidEvent):
        storage(dict(event, grid=dict(event["grid"], artifact_ref="../different")))
    persistence.db.close()


def test_filtered_replay_preserves_failure_without_result(cfg):
    recorded = []
    counts = replay(
        cfg, Artifacts(cfg.root), lambda role, key, row: recorded.append(row), night=date(2024, 12, 5)
    )
    assert counts["attempts"] > counts["results"] and counts["historical_summaries"] == 0
    assert any(r.get("state") == "terminal_failure" and r["result_id"] is None for r in recorded)
    assert all(r.get("migration_night", "2024-12-05") == "2024-12-05" for r in recorded)


def test_contract_rejects_missing_cells_duplicate_radials_and_mixed_data(cfg):
    example = json.loads((cfg.fixtures / "example_scan.json").read_bytes())
    validate_bundle(example, True)
    with pytest.raises(ValueError, match="Mixed dataset"):
        validate_bundle(example, False)
    one = example["radar_cells_3km"][0]
    assert one["radar_valid"] == 0 and one["VIR"] is None
    one["VIR"] = 0
    with pytest.raises(ValueError, match="validity"):
        validate_bundle(example, True)
    one["VIR"] = None
    example["radial_velocity_cells"].append(example["radial_velocity_cells"][0])
    with pytest.raises(ValueError, match="Duplicate radial"):
        validate_bundle(example, True)
    example["radar_cells_3km"].pop()
    with pytest.raises(ValueError, match="Incomplete"):
        validate_bundle(example, True)


def test_receipt_paths_and_corruption(cfg):
    a = Artifacts(cfg.root)
    receipt = a.put("test", {"ok": True})
    assert a.put("test", {"ok": True}) == receipt
    for ref in ("../test", "C:/private", "/absolute", "a\\b", "a/../../b"):
        with pytest.raises(ValueError):
            relative(a.root, ref)
    p = a.path("test", receipt)
    p.write_bytes(gzip.compress(b"{}"))
    with pytest.raises(ArtifactError, match="checksum"):
        a.get("test", receipt)
    p.unlink()
    with pytest.raises(ArtifactError, match="Cannot read"):
        a.get("test", receipt)


def test_native_artifact_integrity_without_scientific_dependencies(cfg):
    identity = dict(result_id="test-result", scan_id="test-scan", utc="2025-10-08T01:20:35Z", station="KLSX")
    target = cfg.root / "native" / identity["result_id"]
    target.mkdir(parents=True)
    regional = b'{"vir":0}'
    (target / "regional.json").write_bytes(regional)
    artifacts = {"regional.json": {"bytes": len(regional), "sha256": hashlib.sha256(regional).hexdigest()}}
    raw = json.dumps(dict(identity, artifacts=artifacts)).encode()
    checksum = hashlib.sha256(raw).hexdigest()
    (target / "result.json").write_bytes(raw)
    (target / "result.sha256").write_text(checksum)
    scan = dict(identity, native_manifest_ref="native/test-result/result.json", native_manifest_sha256=checksum)
    verify_native(cfg.root, scan)
    (target / "regional.json").write_bytes(b"{}")
    with pytest.raises(ArtifactError, match="Native artifact checksum mismatch"):
        verify_native(cfg.root, scan)


@pytest.mark.parametrize("failure", [None, "database", "artifact", "invalid", "dead-letter"])
def test_commit_is_last_and_failures_do_not_skip_offsets(cfg, failure):
    calls = []
    event = envelope(cfg, "processing_event", station="KLSX", event_id="e", state="started")
    msg = kafka_message(event)
    client = Mock()
    client.commit.side_effect = lambda **kw: calls.append(("commit", kw["asynchronous"])) or []

    def persist(_):
        if failure == "database":
            raise ConnectionError("database offline")
        if failure == "artifact":
            raise ArtifactError("remount required")
        if failure in ("invalid", "dead-letter"):
            raise InvalidEvent("bad input")
        calls.append("durable")

    def publish(role, key, row):
        assert role == "dead" and row["offset"] == 17
        if failure == "dead-letter":
            raise TimeoutError("no delivery confirmation")
        calls.append("delivered")

    if failure in ("database", "artifact", "dead-letter"):
        with pytest.raises((ConnectionError, ArtifactError, TimeoutError)):
            consume_one(cfg, "events", msg, persist, publish, client)
        assert not calls
    else:
        consume_one(cfg, "events", msg, persist, publish, client)
        assert calls == ["durable" if failure is None else "delivered", ("commit", False)]


def test_retired_analysis_allows_the_next_radar_result(cfg):
    retired = envelope(cfg, "environmental_analysis", analysis_id="old-analysis", result_id="scan")
    current = envelope(cfg, "radar_result", result_id="scan")
    previous, following = kafka_message(retired), kafka_message(current)
    following.offset.return_value = 18
    client, persist, publish = Mock(), Mock(), Mock()
    client.commit.return_value = []

    for message in (previous, following):
        consume_one(cfg, "results", message, persist, publish, client)

    persist.assert_called_once_with(current)
    publish.assert_not_called()
    assert client.commit.call_args_list == [
        call(message=previous, asynchronous=False),
        call(message=following, asynchronous=False),
    ]
    with pytest.raises(InvalidEvent, match="Dataset mismatch"):
        unpack(cfg, "results", json.dumps(dict(retired, synthetic=False)))


def test_retries_keep_logical_key_and_stop_at_limit(cfg, monkeypatch):
    monkeypatch.setenv("RADAR_DATASET", "real")
    cfg = Settings()
    job = jobs.make_job(cfg, NOAA)
    assert jobs.make_job(cfg, NOAA)["job_id"] == job["job_id"]
    assert jobs.make_job(cfg, NOAA, wind=True)["job_id"] != job["job_id"]
    monkeypatch.setattr(
        jobs, "scientific_call", lambda *args: dict(failure="temporary", retryable=True, stage="input",
                                                   cpu_time_s=2.5,peak_tree_rss_bytes=100,sampled_processes=3)
    )
    pub = Mock()
    jobs.work(cfg, pub, job)
    failed = next(c.args[2] for c in pub.send.call_args_list if c.args[2].get("state")=="failed_attempt")
    assert (failed["cpu_time_s"],failed["peak_tree_rss_bytes"],failed["sampled_processes"])==(2.5,100,3)
    next_job = pub.send.call_args.args[2]
    assert next_job["job_id"] == job["job_id"] and next_job["attempt"] == 2
    pub.reset_mock()
    jobs.work(cfg, pub, dict(next_job, attempt=cfg.attempts))
    assert [call.args[0] for call in pub.send.call_args_list] == ["events", "events", "events", "dead"]
    assert pub.send.call_args_list[-2].args[2]["state"] == "terminal_failure"
    with pytest.raises(InvalidEvent):
        jobs.check_job(cfg, dict(job, scan_id="unrelated"))


def test_worker_publication_failure_leaves_job_open(cfg, monkeypatch):
    monkeypatch.setenv("RADAR_DATASET", "real")
    cfg = Settings()
    job = jobs.make_job(cfg, NOAA)
    monkeypatch.setattr(
        jobs,
        "scientific_call",
        lambda *args: {"result_id": "completed-result", "operation": {"synthetic": False}},
    )

    def send(role, key, event):
        if role == "results":
            raise TimeoutError("broker unavailable")

    pub = Mock()
    pub.send.side_effect = send
    client = Mock()
    with pytest.raises(TimeoutError):
        consume_one(cfg, "jobs", kafka_message(job), lambda j: jobs.work(cfg, pub, j), send, client)
    client.commit.assert_not_called()
    assert [c.args[0] for c in pub.send.call_args_list] == ["events", "results"]


def test_discovery_resumes_after_an_unconfirmed_publication(cfg, monkeypatch):
    monkeypatch.setenv("RADAR_DATASET", "real")
    cfg = Settings()
    seen = []
    monkeypatch.setattr(jobs, "sampled", lambda *args: {1: NOAA})
    pub = Mock()

    def send(role, key, event):
        seen.append(role)
        if role == "jobs" and seen.count("jobs") == 1:
            raise TimeoutError("delivery unconfirmed")

    pub.send.side_effect = send
    with pytest.raises(TimeoutError):
        jobs.discover(cfg, pub, 15, False, False, once=True)
    jobs.discover(cfg, pub, 15, False, False, once=True)
    jobs.discover(cfg, pub, 15, False, False, once=True)
    assert seen.count("jobs") == 2


def test_sampling_preserves_first_scan_of_each_utc_slot(cfg, monkeypatch):
    scans = [
        (datetime(2025, 10, 8, h, m, tzinfo=timezone.utc), str(i))
        for i, (h, m) in enumerate(((1, 3), (1, 9), (1, 17), (18, 3)))
    ]
    monkeypatch.setattr(jobs.source_modules(cfg), "discover", lambda *args: scans)
    start, end = scans[0][0], scans[-1][0]
    assert list(jobs.sampled(cfg, start, end, 15, False).values()) == ["0", "2", "3"]
    assert list(jobs.sampled(cfg, start, end, 15, True).values()) == ["0", "2"]


def test_live_discovery_checks_open_interval_and_late_scans_once(cfg, monkeypatch):
    monkeypatch.setenv("RADAR_DATASET", "real")
    cfg = Settings()
    current = datetime(2025, 10, 8, 1, 9, 30, tzinfo=timezone.utc)
    class Clock(datetime):
        @classmethod
        def now(cls, zone):
            return current

    monkeypatch.setattr(jobs, "datetime", Clock)
    def scan(minute):
        when = current.replace(minute=minute, second=0)
        return when, when.strftime("%Y/%m/%d/KLSX/KLSX%Y%m%d_%H%M%S_V06")

    listing = Mock(side_effect=[[scan(1), scan(8)], [scan(1), scan(5), scan(8)], [scan(1), scan(5), scan(8)]])
    monkeypatch.setattr(jobs.source_modules(cfg), "discover", listing)
    pub = Mock()
    for expected in (2, 1, 0):
        assert jobs.discover(cfg, pub, None, True, False, once=True) == expected
    assert listing.call_args.args[2] == current
    assert [c.args[2]["source"] for c in pub.send.call_args_list if c.args[0] == "jobs"] == [
        scan(minute)[1] for minute in (8, 1, 5)]


def test_named_csv_preserves_undetect_missing_and_zero(tmp_path):
    source = tmp_path / "profile.csv"
    source.write_text("u,eta,v,height,gap,dbz\n0,NaN,,200,TRUE,0\n0,0,,2600,FALSE,-Inf\n")
    assert list(read_table(source)) == [
        dict(height=200, u=0, eta=None, v=None, gap=True, dbz=0, undetect_fields=["eta"]),
        dict(height=2600, u=0, eta=0, v=None, gap=False, dbz=None, negative_infinity_fields=["dbz"]),
    ]


@pytest.fixture
def archived_scan():
    path = os.getenv("RADAR_TEST_MANIFEST")
    if not path:
        pytest.skip("Set RADAR_TEST_MANIFEST to the original October 8 radar control")
    return Path(path).resolve(strict=True)


def test_real_history_uses_scan_from_inventory(cfg, monkeypatch, archived_scan):
    monkeypatch.setenv("RADAR_DATASET", "real")
    shutil.copytree(archived_scan.parent, cfg.root / "scan")
    inventory = cfg.root / "series.json"
    source = {"scans": [{"manifest": "scan/result.json", "unused": "unrelated/summary.json"}]}
    inventory.write_text(json.dumps(source), encoding="utf-8")
    publisher = Mock()
    monkeypatch.setattr(cli, "Publisher", lambda settings: publisher)
    args = cli.parser().parse_args(["history", str(inventory)])
    assert cli.run(args) == {"published": 1}

    role, key, event = publisher.send.call_args.args
    assert (role, key, event["event_type"]) == ("results", event["analysis_id"], "historical_summary")
    summary = Artifacts(cfg.root).get("history", event)
    assert summary["observations"] == 1 and summary["synthetic"] is False
    assert set(summary["inputs"][0]) == {"result_id", "manifest_sha256"}
    assert summary["config_id"] == "96e92ccb2802ba1e59675ad1293aad3ac28438364c49afa023aeab6df3730e45"
    assert json.loads(inventory.read_bytes()) == source


def test_archived_real_result(tmp_path, archived_scan):
    script = """
import sys
from pathlib import Path
from radar_stream.common import Settings
from radar_stream.contracts import load_grid
from radar_stream.native import normalize
cfg = Settings()
sys.path.insert(0, str(cfg.processor))
manifest = Path(sys.argv[2])
bundle = normalize(manifest, load_grid(cfg.fixtures), Path(sys.argv[1]))
assert set(bundle['radar_scan']['quality']) == {
    'regional_reflectivity', 'spatial_reflectivity', 'regional_velocity', 'spatial_doppler',
    'weather', 'wind', 'target_composition',
}
assert len(bundle['radial_velocity_cells']) == 9378
assert [sum(r['radar_valid'] for r in bundle[k]) for k in ('radar_cells_3km','radar_cells_6km')] == [2053,476]
assert bundle['radar_cells_3km'][0]['VIR'] is None and bundle['radar_cells_3km'][0]['unscreened_VIR'] > 0
assert bundle['radar_scan']['utc'] == '2025-10-08T01:20:35Z' and bundle['synthetic'] is False
"""
    subprocess.run(
        [os.getenv("RADAR_PYTHON", sys.executable), "-c", script, str(tmp_path), str(archived_scan)],
        cwd=REPO,
        check=True,
        timeout=150,
    )

"""PostgreSQL radar adapter against a throwaway schema. Skips when PostgreSQL is not reachable."""

import json
import uuid
from datetime import date

import psycopg
import pytest

from database import radar_store
from radar_stream.common import REPO, Artifacts, Settings
from radar_stream.replay import replay
from radar_stream.storage import Storage

COUNTS = """
    SELECT (SELECT count(*) FROM radar_results), (SELECT count(*) FROM radar_processing_events),
           (SELECT count(*) FROM radar_vertical_profile),
           (SELECT count(*) FROM radar_cells WHERE grid_m = 3000),
           (SELECT count(*) FROM radar_cells WHERE grid_m = 6000),
           (SELECT count(*) FROM radar_wind_profiles WHERE wind_id IS NOT NULL),
           (SELECT count(*) FROM radar_map), (SELECT count(*) FROM radar_timeseries)
"""


@pytest.fixture
def store(tmp_path, monkeypatch):
    monkeypatch.setenv("RADAR_DATASET", "fixture")
    monkeypatch.setenv("RADAR_ARTIFACT_ROOT", str(tmp_path))
    try:
        db = radar_store.connect()
    except (KeyError, psycopg.OperationalError) as exc:
        pytest.skip(f"PostgreSQL unavailable: {exc}")
    schema = f"radar_test_{uuid.uuid4().hex[:12]}"
    db.execute(f"CREATE SCHEMA {schema}")
    db.execute(f"SET search_path TO {schema}")
    db.execute((REPO / "database" / "schema.sql").read_text(encoding="utf-8"))
    monkeypatch.setattr(radar_store, "connect", lambda: db)
    cfg = Settings()
    try:
        yield cfg, radar_store.PostgresPersistence(cfg)
    finally:
        db.execute(f"DROP SCHEMA {schema} CASCADE")
        db.close()


def test_night_replays_idempotently_into_postgres(store):
    cfg, persistence = store
    storage = Storage(cfg, Artifacts(cfg.root), persistence)
    for _ in range(2):
        storage.grids.clear()
        counts = replay(cfg, storage.artifacts, lambda role, key, event: storage(event), night=date(2025, 10, 17))
        assert counts["results"] == 22
    rows = persistence.db.execute(COUNTS).fetchone()
    assert rows == (22, counts["attempts"], 440, 64152, 16038, 22, 80190, 22)
    first = json.loads((cfg.fixtures / "radar_scans.json").read_bytes())
    scan = next(s for s in first if s["migration_night"] == "2025-10-17")
    stored = persistence.db.execute(
        "SELECT vir, status, scan FROM radar_results WHERE result_id = %s", (scan["result_id"],)
    ).fetchone()
    assert stored == (scan["regional"]["vir"], scan["status"], scan)


def test_redelivery_without_wind_keeps_stored_wind(store):
    cfg, persistence = store
    bundle = json.loads((cfg.fixtures / "example_scan.json").read_bytes())
    persistence.persist_radar_result(bundle)
    persistence.persist_radar_result(dict(bundle, wind_profile=None))
    wind, cells = persistence.db.execute(
        "SELECT (SELECT wind_id FROM radar_wind_profiles), (SELECT count(*) FROM radar_cells)"
    ).fetchone()
    assert wind == bundle["wind_profile"]["wind_id"] and cells == 2916 + 729


def test_historical_summary_upserts_and_flattens_metrics(store):
    cfg, persistence = store
    summary = json.loads((cfg.fixtures / "historical_summaries.json").read_bytes())[0]
    persistence.persist_historical_summary(summary)
    persistence.persist_historical_summary(dict(summary, observations=summary["observations"] + 1))
    total, observations = persistence.db.execute(
        "SELECT count(*), max(observations) FROM radar_historical_summaries"
    ).fetchone()
    vir = persistence.db.execute(
        "SELECT value FROM radar_history_metrics WHERE metric = 'regional.vir'"
    ).fetchone()[0]
    assert (total, observations) == (1, summary["observations"] + 1)
    assert vir == summary["metrics"]["regional.vir"]["value"]

"""PostgreSQL radar adapter against a throwaway schema. Skips when PostgreSQL is not reachable."""

import json
import os
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import date
from threading import Barrier

import psycopg
import pytest

from database import radar_store
from kafka.light_consumer import UPSERT, snapshot_to_row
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
        if os.getenv("CI") == "true":
            raise
        pytest.skip(f"PostgreSQL unavailable: {exc}")
    schema = f"radar_test_{uuid.uuid4().hex[:12]}"
    db.execute(f"CREATE SCHEMA {schema}")
    db.execute(f"SET search_path TO {schema}")
    try:
        db.execute((REPO / "database" / "schema.sql").read_text(encoding="utf-8"))
        monkeypatch.setattr(radar_store, "connect", lambda: db)
        cfg = Settings()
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
    for layer in bundle["vertical_profile"] + bundle["wind_profile"]["layers"]:
        layer["center_m_asl"] = float(layer["center_m_asl"])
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


def test_simultaneous_first_delivery(store, monkeypatch):
    cfg, persistence = store
    db = persistence.db
    schema = db.execute("SELECT current_schema()").fetchone()[0]
    bundle = json.loads((cfg.fixtures / "example_scan.json").read_bytes())
    ready = Barrier(2)

    def deliver(adapter, data):
        ready.wait(timeout=10)
        adapter.persist_radar_result(data)

    with psycopg.connect(db.info.dsn, password=os.environ["POSTGRES_PASSWORD"],
                         options=f"-csearch_path={schema}", autocommit=True) as second:
        monkeypatch.setattr(radar_store, "connect", lambda: second)
        with ThreadPoolExecutor(max_workers=2) as pool:
            bare = pool.submit(deliver, persistence, dict(bundle, wind_profile=None))
            enriched = pool.submit(deliver, radar_store.PostgresPersistence(cfg), bundle)
            bare.result(timeout=30)
            enriched.result(timeout=30)
    assert db.execute("SELECT count(*) FROM radar_cells").fetchone() == (3645,)
    assert db.execute("SELECT wind_id FROM radar_wind_profiles").fetchone() == (bundle["wind_profile"]["wind_id"],)


def test_upgrade_existing_keys_and_reapply(store):
    _, persistence = store
    db = persistence.db
    db.execute("ALTER TABLE radar_processing_events DROP CONSTRAINT radar_processing_events_pkey, ADD PRIMARY KEY (event_id)")
    db.execute("ALTER TABLE bird_migration ADD UNIQUE (region, observed_at)")
    db.execute("ALTER TABLE light_pollution ADD COLUMN region text NOT NULL, ALTER COLUMN label DROP NOT NULL")
    db.execute("""INSERT INTO light_pollution(snapshot_id,query_layer,query_type,longitude,latitude,fetched_at,region)
                  VALUES ('legacy','viirs_2023','point',0,0,now(),'US-MO-510')""")
    event = dict(event_id="shared", job_id="job", station="KLSX", state="completed", utc="2025-01-02T03:00Z")
    db.execute("""INSERT INTO radar_processing_events (dataset,event_id,synthetic,state,job_id,station,utc,event)
                  VALUES ('real','shared',false,'completed','job','KLSX','2025-01-02T03:00Z','{}')""")
    for _ in range(2):
        db.execute((REPO / "database" / "schema.sql").read_text(encoding="utf-8"))
        persistence.persist_processing_event(event)
    assert db.execute("SELECT dataset FROM radar_processing_events ORDER BY dataset").fetchall() == [('fixture',), ('real',)]
    assert db.execute("SELECT region,label FROM light_pollution").fetchone() == ('US-MO-510','St. Louis City')


def test_lighting_joins_preserve_unmatched_rows_and_choose_one_point(store):
    cfg, persistence = store
    db = persistence.db
    bundle = json.loads((cfg.fixtures / "example_scan.json").read_bytes())
    grid = json.loads((cfg.fixtures / "grid_cells.json").read_bytes())
    shapes = json.loads((cfg.fixtures / "grid_boundaries.geojson").read_bytes())
    persistence.persist_grid(grid, shapes)
    persistence.persist_radar_result(bundle)
    cell = next(c for c in grid if c["grid_m"] == 3000)
    night = date.fromisoformat(bundle["radar_scan"]["migration_night"])
    snapshot = json.loads((REPO / "lightpollution/data/sample.synthetic.json").read_bytes())[0]
    row = snapshot_to_row(dict(snapshot, query_layer=f"viirs_{night.year}", longitude=cell["longitude"],
                               latitude=cell["latitude"], value=7))
    db.execute("INSERT INTO bird_migration(observation_id,region,observed_at,night) VALUES "
               "('real','US-MO-510',now(),%s),('synthetic:test','US-MO-510',now(),%s)", (night, night))
    db.execute(UPSERT, dict(row, event_id="synthetic:wrong-year", query_layer="viirs_2000"))
    db.execute(UPSERT, dict(row, event_id="real-point", source="lightpollutionmap.info", radiance_value=22))
    get_cells = "SELECT count(*),count(radiance_value),max(radiance_value) FROM radar_light_by_cell"
    assert db.execute(get_cells).fetchone() == (2916, 0, None)
    db.execute(UPSERT, dict(row, event_id="synthetic:point", fetched_at="2025-02-01T00:00Z"))
    db.execute(UPSERT, dict(row, event_id="synthetic:point", fetched_at="2025-01-01T00:00Z", radiance_value=99))
    db.execute(UPSERT, dict(row, event_id="synthetic:another", fetched_at="2025-01-01T00:00Z", radiance_value=88))
    db.execute(UPSERT, dict(row, event_id="synthetic:outside", longitude=0, latitude=0, label="Elsewhere"))
    assert db.execute(get_cells).fetchone() == (2916, 1, 7)
    assert db.execute("SELECT observation_id,radiance_value FROM bird_light_by_night ORDER BY observation_id").fetchall() == [
        ("real", 22), ("synthetic:test", 7)]

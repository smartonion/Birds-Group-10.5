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
from radar_stream.contracts import load_grid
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


def test_observatory_views_on_fixture_replay(store):
    cfg, adapter = store
    artifacts = Artifacts(cfg.root)
    storage = Storage(cfg, artifacts, adapter)
    events = []
    replay(cfg, artifacts, lambda role, key, event: events.append(event), limit=1)
    for event in events:
        storage(event)
    event = events[-1]
    observation = event["observation"]
    bundle = artifacts.get("result", event)
    assert observation == bundle["radar_scan"]["observation"]
    from radar_stream.observatory import extend_bundle
    assert extend_bundle(bundle) == artifacts.get("result", event)
    assert adapter.db.execute("""
        SELECT bird_activity, ground_speed_kmh, travel_direction, radar_coverage_pct FROM bird_activity
    """).fetchone() == tuple(observation[k] for k in (
        "bird_activity", "ground_speed_kmh", "travel_direction", "radar_coverage_pct"))
    for kind in ("daily", "monthly"):
        assert adapter.db.execute("""
            SELECT count(*),count(distinct cell_id),count(radiance),count(high_radiance_high_activity)
            FROM birds_and_lights(%s)
        """, (kind,)).fetchone() == (3645, 3645, 0, 0)
    summary = json.loads((cfg.fixtures / "historical_summaries.json").read_bytes())[0]
    adapter.persist_historical_summary(summary)
    assert adapter.db.execute("""
        SELECT period_start,average_bird_activity,flight_speed_by_altitude_kmh FROM bird_history
    """).fetchone() == (date.fromisoformat(summary["period"]), summary["average_bird_activity"],
                        summary["flight_speed_by_altitude_kmh"])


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


def test_grid_lighting_first_replay_and_dataset_separation(store):
    cfg, adapter = store
    artifacts = Artifacts(cfg.root)
    storage = Storage(cfg, artifacts, adapter)
    grid = load_grid(cfg.fixtures)
    bundle = json.loads((cfg.fixtures / "example_scan.json").read_bytes())
    night = date.fromisoformat(bundle["radar_scan"]["migration_night"])
    from datetime import timedelta
    lighting = dict(station="KLSX", period_kind="daily", migration_night=str(night),
                    period=str(night+timedelta(days=1)), product="VNP46A2", collection="002",
                    synthetic=True, provenance={"source":"test"}, cells=[
                        dict(cell_id=c["cell_id"],grid_id=c["grid_id"],grid_m=c["grid_m"],
                             area_m2=c["grid_m"]**2,valid_area_fraction=1.,radiance=0.)
                        for c in grid["cells"]])
    event = dict(event_type="grid_lighting",dataset="fixture",synthetic=True,grid=artifacts.put("grid",grid),
                 **artifacts.put("lighting",lighting))
    storage(event)
    adapter.persist_radar_result(bundle)
    storage(event)
    assert adapter.db.execute("""SELECT count(*),count(radiance),max(radiance) FROM klsx_paired_lighting('daily')
                               WHERE dataset='fixture'""").fetchone() == (3645,3645,0.)
    assert adapter.db.execute("SELECT count(radiance) FROM klsx_paired_lighting('monthly')").fetchone() == (0,)
    assert adapter.db.execute("SELECT count(*) FROM klsx_lighting_map WHERE dataset='real'").fetchone() == (0,)
    noaa = dict(lighting,product="VJ146A2",provenance={"method":"direct-clear-snowfree-equal-area-v1"})
    adapter.persist_lighting(noaa)
    next_day = dict(noaa,migration_night=noaa["period"],period=str(night+timedelta(days=2)),
                    cells=[dict(r,radiance=2.0) for r in noaa["cells"]])
    next_day["cells"][0]["valid_area_fraction"] = 0.5
    adapter.persist_lighting(next_day)
    adapter.persist_lighting(next_day)
    assert adapter.db.execute("SELECT count(*),count(distinct product) FROM lighting_map").fetchone()==(3*3645,2)
    assert adapter.db.execute("SELECT count(*),min(product) FROM birds_and_lights").fetchone()==(3645,"VJ146A2")
    assert adapter.db.execute("""SELECT count(radiance_change),min(radiance_change),max(radiance_change)
        FROM daily_radiance_change WHERE product='VJ146A2' AND period=%s""",(next_day["period"],)).fetchone()==(3644,2.,2.)


def test_wind_before_radar_and_redelivery(store):
    cfg,adapter = store
    bundle = json.loads((cfg.fixtures/"example_scan.json").read_bytes())
    wind = dict(bundle["wind_profile"],station="KLSX")
    artifacts = Artifacts(cfg.root)
    event = dict(event_type="wind_profile",dataset="fixture",synthetic=True,result_id=wind["result_id"],
                 **artifacts.put("wind",wind))
    storage = Storage(cfg,artifacts,adapter)
    storage(event)
    adapter.persist_radar_result(dict(bundle,wind_profile=None))
    storage(event)
    assert adapter.db.execute("SELECT count(*) FROM radar_wind_layers").fetchone()==(len(wind["layers"]),)
    assert adapter.db.execute("SELECT count(*) FROM radar_results").fetchone()==(1,)
    assert adapter.db.execute("SELECT wind_id FROM radar_wind_profiles").fetchone()==(wind["wind_id"],)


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


def test_diagnostic_samples_rates_and_first_receipt(store):
    cfg, adapter = store
    db = adapter.db
    for age in (90,10):
        db.execute("""INSERT INTO radar_stream_polls VALUES('real','KLSX','demo',
            now()-(%s * interval '1 second'),100,true,'[{"group":"demo.worker","topic":"jobs","partition":0,"lag":2}]')
            ON CONFLICT(dataset,station,namespace) DO UPDATE SET checked_at=excluded.checked_at""",(age,))
    assert db.execute("SELECT count(*) FROM stream_lag_history").fetchone()==(2,)
    assert db.execute("SELECT count(*) FROM stream_lag").fetchone()==(1,)
    for worker, age, status in [('one',70,'processing'),('two',0,'idle')]:
        db.execute("""INSERT INTO radar_worker_samples(dataset,station,namespace,worker_id,host,pid,state,checked_at)
            VALUES ('real','KLSX','demo',%s,'host',1,%s,now()-(%s * interval '1 second'))""",(worker,status,age))
    assert db.execute("SELECT state,online FROM worker_status ORDER BY worker_id").fetchall()==[
        ('offline',False),('idle',True)]

    bundle=json.loads((cfg.fixtures/'example_scan.json').read_bytes())
    rid=bundle['radar_scan']['result_id']
    sent='2025-10-08T01:30:00Z'
    receipt=dict(execution_id='e2',result_id=rid,published_at=sent)
    adapter.persist_radar_delivery(bundle,receipt)
    stored=db.execute('SELECT stored_at FROM radar_delivery_receipts').fetchone()
    adapter.persist_radar_delivery(bundle,receipt)
    assert db.execute('SELECT stored_at FROM radar_delivery_receipts').fetchall()==[stored]
    for i,(state,attempt) in enumerate([('started',1),('failed_attempt',1),('retry_scheduled',1),
                                        ('started',2),('completed',2)]):
        adapter.persist_processing_event(dict(station='KLSX',job_id='job',event_id=str(i),state=state,
            scan_id=bundle['radar_scan']['scan_id'],result_id=rid,utc=sent,published_at=sent,attempt=attempt,
            namespace='demo',execution_id='e'+str(attempt),cached=state=='completed',
            queued_at='2025-10-08T01:29:50Z',started_at='2025-10-08T01:29:52Z',
            submitted_at='2025-10-08T01:29:40Z',processed_at='2025-10-08T01:29:59Z',
            result_published_at=sent,finished_at='2025-10-08T01:30:01Z'))
    assert db.execute("""SELECT queue_wait_s,processing_s,result_publication_s,stored_at
        FROM job_latency WHERE job_status='completed'""").fetchone()==(2,7,1,stored[0])
    rates=db.execute("""SELECT attempts_started,completed_attempts,failed_attempts,retries_scheduled,
        completed_jobs,cached_results,attempt_success_pct,job_success_pct FROM stream_rates(
        '2025-10-08 01:30Z','2025-10-08 01:32Z','1 minute','fixture','demo') ORDER BY bucket_start""").fetchall()
    assert rates==[(2,1,1,1,1,1,50,100),(0,0,0,0,0,0,None,None)]


def test_monitor_keeps_disk_sample_during_broker_outage_and_prunes_history(store, monkeypatch):
    from radar_stream import diagnostics

    cfg, adapter = store
    db = adapter.db
    schema = db.execute("SELECT current_schema()").fetchone()[0]
    db.execute("""INSERT INTO radar_stream_samples(dataset,station,namespace,checked_at,free_bytes,inference_paused)
        VALUES ('fixture','KLSX','old',now()-interval '15 days',10,true)""")
    db.execute("""INSERT INTO radar_worker_samples(dataset,station,namespace,worker_id,host,pid,state,checked_at)
        VALUES ('fixture','KLSX','old','worker','host',1,'idle',now()-interval '15 days')""")
    monkeypatch.setattr(diagnostics, "connect", lambda: psycopg.connect(db.info.dsn,
        password=os.environ["POSTGRES_PASSWORD"],options=f"-csearch_path={schema}",autocommit=True))
    def unavailable(cfg):
        raise TimeoutError("test broker outage")
    def finish(delay):
        raise KeyboardInterrupt
    monkeypatch.setattr(diagnostics, "lag", unavailable)
    monkeypatch.setattr(diagnostics.time, "sleep", finish)
    with pytest.raises(KeyboardInterrupt):
        diagnostics.monitor(cfg)
    assert db.execute("SELECT namespace,free_bytes>=0,lag_error FROM stream_health").fetchall()==[
        (cfg.namespace,True,'TimeoutError')]
    assert db.execute("SELECT count(*) FROM stream_lag_history").fetchone()==(0,)
    assert db.execute("SELECT count(*) FROM worker_history").fetchone()==(0,)

"""PostgreSQL persistence for radar_stream storage.

Select it with RADAR_PERSISTENCE=database.radar_postgres:factory. The Kafka storage consumer
(python -m radar_stream storage) then writes every radar result, processing event and historical
summary here, using the tables in database/schema.sql. Each method commits before returning so
storage only acknowledges Kafka after the rows are durable, and replays overwrite rather than duplicate.
"""

import json
import os
from pathlib import Path

import psycopg
from dotenv import load_dotenv
from psycopg.types.json import Jsonb

from radar_stream.contracts import validate_bundle, validate_grid

SCAN_UPSERT = """
    INSERT INTO radar_scan (
        synthetic, result_id, scan_id, station, utc, migration_night, status,
        vir, rtr, ff, dd, u, v, height_m, retained_fraction, job_id, quality, coverage
    ) VALUES (
        %(synthetic)s, %(result_id)s, %(scan_id)s, %(station)s, %(utc)s, %(migration_night)s, %(status)s,
        %(vir)s, %(rtr)s, %(ff)s, %(dd)s, %(u)s, %(v)s, %(height_m)s, %(retained_fraction)s,
        %(job_id)s, %(quality)s, %(coverage)s
    )
    ON CONFLICT (synthetic, result_id) DO UPDATE SET
        scan_id = EXCLUDED.scan_id, station = EXCLUDED.station, utc = EXCLUDED.utc,
        migration_night = EXCLUDED.migration_night, status = EXCLUDED.status,
        vir = EXCLUDED.vir, rtr = EXCLUDED.rtr, ff = EXCLUDED.ff, dd = EXCLUDED.dd,
        u = EXCLUDED.u, v = EXCLUDED.v, height_m = EXCLUDED.height_m,
        retained_fraction = EXCLUDED.retained_fraction, job_id = EXCLUDED.job_id,
        quality = EXCLUDED.quality, coverage = EXCLUDED.coverage, ingested_at = now()
"""

GRID_UPSERT = """
    INSERT INTO radar_grid_cell (
        cell_id, station, grid_id, grid_m, cell, latitude, longitude, x_m, y_m,
        distance_km, within_range, clutter_candidate, parent_cell_id, boundary
    ) VALUES (
        %(cell_id)s, %(station)s, %(grid_id)s, %(grid_m)s, %(cell)s, %(latitude)s, %(longitude)s,
        %(x_m)s, %(y_m)s, %(distance_km)s, %(within_range)s, %(clutter_candidate)s,
        %(parent_cell_id)s, %(boundary)s
    )
    ON CONFLICT (cell_id) DO UPDATE SET
        latitude = EXCLUDED.latitude, longitude = EXCLUDED.longitude, x_m = EXCLUDED.x_m,
        y_m = EXCLUDED.y_m, distance_km = EXCLUDED.distance_km, within_range = EXCLUDED.within_range,
        clutter_candidate = EXCLUDED.clutter_candidate, parent_cell_id = EXCLUDED.parent_cell_id,
        boundary = EXCLUDED.boundary
"""

EVENT_UPSERT = """
    INSERT INTO radar_processing_event (
        event_id, synthetic, job_id, attempt, state, scan_id, result_id, utc, elapsed_s, error, body
    ) VALUES (
        %(event_id)s, %(synthetic)s, %(job_id)s, %(attempt)s, %(state)s, %(scan_id)s, %(result_id)s,
        %(utc)s, %(elapsed_s)s, %(error)s, %(body)s
    )
    ON CONFLICT (event_id) DO UPDATE SET
        state = EXCLUDED.state, result_id = EXCLUDED.result_id, elapsed_s = EXCLUDED.elapsed_s,
        error = EXCLUDED.error, body = EXCLUDED.body
"""

SUMMARY_UPSERT = """
    INSERT INTO radar_historical_summary (
        synthetic, station, solar_period, period_kind, period, config_id, observations,
        expected_observations, observation_completeness, integrated_hours, body
    ) VALUES (
        %(synthetic)s, %(station)s, %(solar_period)s, %(period_kind)s, %(period)s, %(config_id)s,
        %(observations)s, %(expected_observations)s, %(observation_completeness)s,
        %(integrated_hours)s, %(body)s
    )
    ON CONFLICT (synthetic, station, solar_period, period_kind, period, config_id) DO UPDATE SET
        observations = EXCLUDED.observations, expected_observations = EXCLUDED.expected_observations,
        observation_completeness = EXCLUDED.observation_completeness,
        integrated_hours = EXCLUDED.integrated_hours, body = EXCLUDED.body
"""

CELL_COLUMNS = ("synthetic", "result_id", "cell_id", "utc", "grid_m", "vir", "r", "overlap",
                "support", "distance_km", "radar_valid")
PROFILE_COLUMNS = ("synthetic", "result_id", "utc", "height", "center_m_asl", "eta", "dens", "dbz",
                   "ff", "dd", "u", "v", "w", "gap")
WIND_COLUMNS = ("synthetic", "result_id", "utc", "center_m_asl", "wind_u_ms", "wind_v_ms",
                "groundspeed_ms", "ground_track_deg", "airspeed_ms", "heading_deg")


def _bool(value):
    return None if value is None else bool(value)


def _text(value):
    if value is None or isinstance(value, str):
        return value
    return json.dumps(value, separators=(",", ":"))


def connect():
    load_dotenv(Path(__file__).resolve().parents[1] / ".env")
    missing = [key for key in ("POSTGRES_PORT", "POSTGRES_USER", "POSTGRES_PASSWORD", "POSTGRES_DB")
               if not os.getenv(key)]
    if missing:
        raise RuntimeError(f"Missing {', '.join(missing)}. Copy .env.example to .env or set these variables.")
    return psycopg.connect(host=os.getenv("POSTGRES_HOST", "localhost"), port=os.environ["POSTGRES_PORT"],
                           user=os.environ["POSTGRES_USER"], password=os.environ["POSTGRES_PASSWORD"],
                           dbname=os.environ["POSTGRES_DB"], connect_timeout=5)


class PostgresPersistence:
    def __init__(self, cfg):
        self.synthetic = cfg.synthetic
        self.db = connect()

    def _replace_rows(self, table, columns, key, rows):
        """Swap one result's child rows: delete then COPY, inside the caller's transaction."""
        with self.db.cursor() as cur:
            cur.execute(f"DELETE FROM {table} WHERE synthetic = %s AND result_id = %s", key)
            if rows:
                with cur.copy(f"COPY {table} ({', '.join(columns)}) FROM STDIN") as copy:
                    for row in rows:
                        copy.write_row(row)

    def persist_grid(self, cells, boundaries):
        validate_grid(dict(cells=cells, boundaries=boundaries))
        shapes = {f["id"]: f["geometry"] for f in boundaries["features"]}
        rows = [
            dict(
                cell_id=c["cell_id"], station=c["station"], grid_id=c["grid_id"], grid_m=c["grid_m"],
                cell=c["cell"], latitude=c["latitude"], longitude=c["longitude"], x_m=c.get("x_m"),
                y_m=c.get("y_m"), distance_km=c.get("distance_km"), within_range=_bool(c.get("within_range")),
                clutter_candidate=_bool(c.get("clutter_candidate")), parent_cell_id=c.get("parent_cell_id"),
                boundary=Jsonb(shapes[c["cell_id"]]),
            )
            for c in cells
        ]
        with self.db.transaction(), self.db.cursor() as cur:
            cur.executemany(GRID_UPSERT, rows)

    def persist_radar_result(self, bundle):
        validate_bundle(bundle, self.synthetic)
        scan = bundle["radar_scan"]
        regional = scan["regional"]
        syn, rid, utc = scan["synthetic"], scan["result_id"], scan["utc"]
        key = (syn, rid)
        cells = [
            (syn, rid, c["cell_id"], utc, grid_m, c.get("VIR"), c.get("R"), c.get("overlap"),
             c.get("support"), c.get("distance_km"), bool(c.get("radar_valid")))
            for grid_m, name in ((3000, "radar_cells_3km"), (6000, "radar_cells_6km"))
            for c in bundle.get(name) or []
        ]
        profile = [
            (syn, rid, utc, p["height"], p["center_m_asl"], p.get("eta"), p.get("dens"), p.get("dbz"),
             p.get("ff"), p.get("dd"), p.get("u"), p.get("v"), p.get("w"), _bool(p.get("gap")))
            for p in bundle.get("vertical_profile") or []
        ]
        wind = [
            (syn, rid, utc, w["center_m_asl"], w.get("wind_u_ms"), w.get("wind_v_ms"),
             w.get("groundspeed_ms"), w.get("ground_track_deg"), w.get("airspeed_ms"), w.get("heading_deg"))
            for w in (bundle.get("wind_profile") or {}).get("layers") or []
        ]
        with self.db.transaction():
            self.db.execute(SCAN_UPSERT, dict(
                synthetic=syn, result_id=rid, scan_id=scan["scan_id"], station=scan["station"], utc=utc,
                migration_night=scan.get("migration_night"), status=scan.get("status"),
                vir=regional.get("vir"), rtr=regional.get("rtr"), ff=regional.get("ff"),
                dd=regional.get("dd"), u=regional.get("u"), v=regional.get("v"),
                height_m=regional.get("height"),
                retained_fraction=(scan.get("coverage") or {}).get("retained_fraction"),
                job_id=(bundle.get("processing_job") or {}).get("job_id"),
                quality=Jsonb(scan.get("quality")), coverage=Jsonb(scan.get("coverage")),
            ))
            self._replace_rows("radar_cell", CELL_COLUMNS, key, cells)
            self._replace_rows("radar_vertical_profile", PROFILE_COLUMNS, key, profile)
            self._replace_rows("radar_wind_layer", WIND_COLUMNS, key, wind)

    def persist_processing_event(self, event):
        with self.db.transaction():
            self.db.execute(EVENT_UPSERT, dict(
                event_id=event["event_id"], synthetic=event["synthetic"], job_id=event["job_id"],
                attempt=event.get("attempt"), state=event["state"], scan_id=event.get("scan_id"),
                result_id=event.get("result_id"), utc=event["utc"], elapsed_s=event.get("elapsed_s"),
                error=_text(event.get("error")), body=Jsonb(event),
            ))

    def persist_historical_summary(self, summary):
        with self.db.transaction():
            self.db.execute(SUMMARY_UPSERT, dict(
                synthetic=summary["synthetic"], station=summary["station"],
                solar_period=summary["solar_period"], period_kind=summary["period_kind"],
                period=summary["period"], config_id=summary.get("config_id") or "fixture-v1",
                observations=summary.get("observations"),
                expected_observations=summary.get("expected_observations"),
                observation_completeness=summary.get("observation_completeness"),
                integrated_hours=summary.get("integrated_hours"), body=Jsonb(summary),
            ))


def factory(cfg):
    return PostgresPersistence(cfg)

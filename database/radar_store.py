"""PostgreSQL persistence for the KLSX radar stream.

Select it with RADAR_PERSISTENCE=database.radar_store:PostgresPersistence. Tables and views are in
database/schema.sql. Each method commits before returning, so storage can then acknowledge Kafka.
"""

import os
from pathlib import Path

import psycopg
from dotenv import load_dotenv
from psycopg.types.json import Jsonb

GRID_COLUMNS = (
    "cell_id", "station", "grid_id", "grid_m", "cell", "x_m", "y_m", "longitude", "latitude", "distance_km",
    "within_range", "clutter_candidate", "parent_cell_id", "boundary",
)
CELL_COLUMNS = ("cell_id", "grid_m", "vir", "r", "overlap", "support", "distance_km", "radar_valid")
PROFILE_COLUMNS = (
    "height", "center_m_asl", "eta", "dens", "dbz", "dbzh", "n_dbz", "n_dbz_all", "n", "n_all", "gap",
    "sd_vvp", "reference_valid", "u", "v", "w", "ff", "dd", "direction_below_1ms", "diagnostic_n",
    "paired_n", "sectors_of_8", "horizontal_residual_rms_ms",
)
RADIAL_COLUMNS = (
    "cell_id", "sweep", "base_m_asl", "n", "paired", "nyquist_ms", "observed_radial_ms",
    "phase_concentration", "expected_horizontal_radial_ms", "residual_ms", "residual_rms_ms",
    "residual_mae_ms", "residual_resultant", "abs_residual_gt5_n",
)
WIND_LAYER_COLUMNS = (
    "center_m_asl", "groundspeed_ms", "ground_track_deg", "wind_u_ms", "wind_v_ms", "air_u_ms", "air_v_ms",
    "airspeed_ms", "heading_deg", "near_stationary_ground", "near_stationary_air",
)
EVENT_COLUMNS = (
    "job_id", "attempt", "scan_id", "station", "utc", "result_id", "worker_id", "started_at", "finished_at",
    "elapsed_s", "cached", "stage", "error", "published_at",
)
SUMMARY_COLUMNS = (
    "expected_dates", "observed_dates", "expected_observations", "observations", "observation_completeness",
    "integrated_hours", "dates_with_integrated_intervals", "observed_transport_cm2_per_km",
)


def flag(value):
    """0/1 validity flags arrive as integers; keep None as NULL."""
    return None if value is None else bool(value)


def connect():
    load_dotenv(Path(__file__).resolve().parents[1] / ".env")
    return psycopg.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=os.environ["POSTGRES_PORT"],
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
        dbname=os.environ["POSTGRES_DB"],
        connect_timeout=5,
        autocommit=True,
    )


def copy_rows(cur, table, columns, rows):
    center_index = columns.index("center_m_asl") if "center_m_asl" in columns else None
    with cur.copy(f"COPY {table} ({', '.join(columns)}) FROM STDIN") as copy:
        for row in rows:
            if center_index is not None:
                height = row[center_index]
                if isinstance(height, float) and height.is_integer():
                    row = list(row)
                    row[center_index] = int(height)
            copy.write_row(row)


def upsert(cur, table, key, row):
    columns = list(row)
    updates = [c for c in columns if c not in key] or columns[:1]
    cur.execute(
        f"INSERT INTO {table} ({', '.join(columns)}) VALUES ({', '.join(['%s'] * len(columns))}) "
        f"ON CONFLICT ({', '.join(key)}) DO UPDATE SET "
        + ", ".join(f"{c} = EXCLUDED.{c}" for c in updates),
        [Jsonb(v) if isinstance(v, (dict, list)) else v for v in row.values()],
    )


class PostgresPersistence:
    def __init__(self, cfg, connection=None):
        self.dataset = cfg.dataset
        self.synthetic = cfg.synthetic
        self.db = connection if connection is not None else connect()

    def close(self):
        self.db.close()

    def persist_grid(self, cells, boundaries):
        shapes = {f["id"]: f["geometry"] for f in boundaries["features"]}
        rows = [
            (c["cell_id"], c["station"], c["grid_id"], c["grid_m"], c["cell"], c.get("x_m"), c.get("y_m"),
             c["longitude"], c["latitude"], c.get("distance_km"), c.get("within_range"),
             c.get("clutter_candidate"), c.get("parent_cell_id"), Jsonb(shapes.get(c["cell_id"])))
            for c in cells
        ]
        with self.db.transaction(), self.db.cursor() as cur:
            # Bulk-load through COPY, then upsert all 3,645 cells in one statement.
            cur.execute("CREATE TEMP TABLE grid_load (LIKE radar_grid_cells) ON COMMIT DROP")
            copy_rows(cur, "grid_load", GRID_COLUMNS, rows)
            cur.execute(
                f"INSERT INTO radar_grid_cells SELECT * FROM grid_load ON CONFLICT (cell_id) DO UPDATE SET "
                + ", ".join(f"{c} = EXCLUDED.{c}" for c in GRID_COLUMNS[1:])
            )

    def persist_radar_result(self, bundle):
        scan = bundle["radar_scan"]
        rid = scan["result_id"]
        key = (self.dataset, rid)
        wind = bundle.get("wind_profile")
        with self.db.transaction(), self.db.cursor() as cur:
            cur.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))", (f"{self.dataset}:{rid}",))
            cur.execute("SELECT profile FROM radar_received_wind WHERE (dataset,result_id)=(%s,%s)",key)
            received = cur.fetchone()
            if received:
                wind = received[0]
            cur.execute("SELECT 1 FROM radar_results WHERE dataset = %s AND result_id = %s", key)
            if cur.fetchone():
                if wind and wind.get("wind_id"):
                    self._store_wind(cur, key, wind)
                return
            regional, coverage, quality = scan["regional"], scan["coverage"], scan["quality"]
            job = bundle.get("processing_job") or {}
            weather = quality.get("weather")
            upsert(cur, "radar_results", ("dataset", "result_id"), {
                "dataset": self.dataset, "result_id": rid, "scan_id": scan["scan_id"],
                "station": scan["station"], "utc": scan["utc"], "migration_night": scan.get("migration_night"),
                "solar_period": scan.get("solar_period"), "synthetic": scan["synthetic"],
                "status": scan["status"], "processor_version": scan.get("processor_version"),
                "vir": regional.get("vir"), "rtr": regional.get("rtr"), "ff": regional.get("ff"),
                "dd": regional.get("dd"), "u": regional.get("u"), "v": regional.get("v"),
                "height_m_asl": regional.get("height"),
                "cells_total": coverage.get("total"), "cells_eligible": coverage.get("eligible"),
                "cells_retained": coverage.get("retained"),
                "retained_fraction": coverage.get("retained_fraction"),
                "map_coverage_quality": scan.get("map_coverage_quality"),
                "spatial_reflectivity": quality.get("spatial_reflectivity"),
                "spatial_doppler": quality.get("spatial_doppler"),
                "target_composition": quality.get("target_composition"),
                "wind_quality": quality.get("wind"),
                "weather_fraction": weather.get("fraction") if isinstance(weather, dict) else None,
                "job_id": job.get("job_id"), "attempt": job.get("attempt"), "elapsed_s": job.get("elapsed_s"),
                "scan": scan, "processing_job": job or None,
            })
            prefix = ("dataset", "result_id")
            cells = [
                (*key, r["cell_id"], scale, r.get("VIR"), r.get("R"), r.get("overlap"), r.get("support"),
                 r.get("distance_km"), flag(r.get("radar_valid")))
                for scale, name in ((3000, "radar_cells_3km"), (6000, "radar_cells_6km"))
                for r in bundle.get(name) or ()
            ]
            copy_rows(cur, "radar_cells", prefix + CELL_COLUMNS, cells)
            profile = (
                (*key, *(r.get("DBZH") if c == "dbzh" else r.get(c) for c in PROFILE_COLUMNS))
                for r in bundle.get("vertical_profile") or ()
            )
            copy_rows(cur, "radar_vertical_profile", prefix + PROFILE_COLUMNS, profile)
            radial = ((*key, *(r.get(c) for c in RADIAL_COLUMNS)) for r in bundle.get("radial_velocity_cells") or ())
            copy_rows(cur, "radar_radial_velocity", prefix + RADIAL_COLUMNS, radial)
            if wind:
                self._store_wind(cur, key, wind)

    def _store_wind(self, cur, key, wind):
        prefix = ("dataset", "result_id")
        cur.execute("SELECT 1 FROM radar_wind_profiles WHERE (dataset,result_id)=(%s,%s) AND profile=%s",
                    (*key, Jsonb(wind)))
        if cur.fetchone():
            return
        upsert(cur, "radar_wind_profiles", prefix, {
            "dataset": self.dataset, "result_id": key[1], "wind_id": wind.get("wind_id"),
            "status": wind.get("status"), "wind_regime": wind.get("wind_regime"),
            "cycle_utc": wind.get("cycle_utc"), "forecast_fraction": wind.get("forecast_fraction"),
            "configuration_id": wind.get("configuration_id"), "profile": wind,
        })
        cur.execute("DELETE FROM radar_wind_layers WHERE (dataset,result_id)=(%s,%s)", key)
        layers = ((*key, *(r.get(c) for c in WIND_LAYER_COLUMNS)) for r in wind.get("layers") or ())
        copy_rows(cur, "radar_wind_layers", prefix + WIND_LAYER_COLUMNS, layers)
        cur.execute("UPDATE radar_results SET wind_quality=%s WHERE (dataset,result_id)=(%s,%s)",
                    (wind.get("status"), *key))

    def persist_wind(self, wind):
        key = (self.dataset, wind["result_id"])
        with self.db.transaction(), self.db.cursor() as cur:
            cur.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))", (":".join(key),))
            upsert(cur, "radar_received_wind", ("dataset","result_id"),
                   dict(dataset=self.dataset,result_id=key[1],profile=wind))
            cur.execute("SELECT 1 FROM radar_results WHERE (dataset,result_id)=(%s,%s)",key)
            if cur.fetchone():
                self._store_wind(cur,key,wind)

    def persist_lighting(self, bundle):
        from radar_stream.common import digest
        key = (self.dataset, bundle["station"], bundle["period_kind"], bundle["period"], bundle["product"], bundle["collection"])
        columns = ("dataset","station","period_kind","period","product","collection")
        with self.db.transaction(), self.db.cursor() as cur:
            cur.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))", ("/".join(key),))
            checksum = digest(bundle)
            cur.execute("SELECT sha256 FROM radar_lighting_products WHERE (dataset,station,period_kind,period,product,collection)=(%s,%s,%s,%s,%s,%s)", key)
            if cur.fetchone() == (checksum,):
                return
            upsert(cur, "radar_lighting_products", columns, dict(zip(columns,key), sha256=checksum,
                   product=bundle["product"], collection=bundle["collection"], migration_night=bundle["migration_night"],
                   provenance=bundle["provenance"]))
            cur.execute("CREATE TEMP TABLE lighting_load (LIKE radar_lighting_cells) ON COMMIT DROP")
            fields = ("cell_id","grid_id","grid_m","area_m2","valid_area_fraction","radiance")
            copy_rows(cur, "lighting_load", columns+fields, ((*key, *(r[f] for f in fields)) for r in bundle["cells"]))
            cur.execute("""INSERT INTO radar_lighting_cells SELECT * FROM lighting_load
                ON CONFLICT (dataset,station,period_kind,period,product,collection,cell_id) DO UPDATE SET
                area_m2=excluded.area_m2, valid_area_fraction=excluded.valid_area_fraction, radiance=excluded.radiance""")

    def persist_radar_delivery(self, bundle, event):
        with self.db.transaction():
            self.persist_radar_result(bundle)
            self.db.execute("""INSERT INTO radar_delivery_receipts(dataset,execution_id,result_id,published_at,write_started_at)
                VALUES (%s,%s,%s,%s,transaction_timestamp()) ON CONFLICT(dataset,execution_id) DO NOTHING""",
                (self.dataset,event["execution_id"],event["result_id"],event["published_at"]))

    def persist_processing_event(self, event):
        with self.db.transaction(), self.db.cursor() as cur:
            upsert(cur, "radar_processing_events", ("dataset", "event_id"), {
                "event_id": event["event_id"], "dataset": self.dataset,
                "synthetic": self.synthetic, "state": event["state"],
                **{c: event.get(c) for c in EVENT_COLUMNS}, "event": event,
            })

    def persist_historical_summary(self, summary):
        with self.db.transaction(), self.db.cursor() as cur:
            upsert(
                cur,
                "radar_historical_summaries",
                ("dataset", "station", "solar_period", "period_kind", "period", "config_id"),
                {
                    "dataset": self.dataset, "station": summary["station"],
                    "solar_period": summary["solar_period"], "period_kind": summary["period_kind"],
                    "period": summary["period"], "config_id": summary.get("config_id", "fixture-v1"),
                    "analysis_id": summary.get("analysis_id"), "synthetic": summary["synthetic"],
                    **{c: summary.get(c) for c in SUMMARY_COLUMNS},
                    "metrics": summary.get("metrics"), "circular": summary.get("circular"),
                    "summary": summary,
                },
            )

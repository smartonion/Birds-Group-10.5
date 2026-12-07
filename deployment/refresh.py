"""Update changed migration periods and newly matched radar/lighting observations."""
import argparse
import json
import logging
import os
import tempfile
import time
from collections import defaultdict
from datetime import date
from pathlib import Path

from database.radar_store import PostgresPersistence, connect
from radar_stream.common import Artifacts, Settings, digest, relative
from radar_stream.jobs import scientific_call
from radar_stream.light_analysis import analyze


def groups(scans):
    periods = defaultdict(list)
    for scan in scans:
        d = date.fromisoformat(scan["migration_night"])
        impl, deps = scan["implementation"], scan["dependencies"]
        series = digest([scan["grid_id"],scan["processor_version"],scan["configuration"],scan["clutter_mask"],
                         impl.get("science.R"),impl.get("worker.R"),deps.get("packages"),deps["sha256"]["model"]])
        labels = (("nightly",d.isoformat()),("monthly",d.strftime("%Y-%m")),("annual",str(d.year)),
                  ("seasonal",f"{d.year+int(d.month==12)}-{('DJF','MAM','JJA','SON')[(d.month%12)//3]}"))
        for kind, label in labels:
            periods[series,kind,label].append(scan)
    return periods


def summaries(cfg, scans, kind):
    with tempfile.TemporaryDirectory(dir=cfg.root) as tmp:
        inventory = Path(tmp)/"inventory.json"
        inventory.write_text(json.dumps({"scans":[{"manifest":str(relative(cfg.root,s["native_manifest_ref"]))}
                                                   for s in scans]}))
        result = scientific_call(cfg, {"task":"history","inventory":str(inventory),"period":kind})
        if "failure" in result:
            raise RuntimeError(result["failure"])
        return result["products"]


def refresh():
    cfg = Settings()
    artifacts = Artifacts(cfg.root)
    with connect() as db:
        if not db.execute("SELECT pg_try_advisory_lock(hashtext('release-derived-products'))").fetchone()[0]:
            return
        adapter = PostgresPersistence(cfg, db)
        scans = [r[0] for r in db.execute("""SELECT scan FROM radar_results WHERE dataset='real'
            AND station='KLSX' AND NOT synthetic AND solar_period='night'
            AND migration_night IS NOT NULL ORDER BY utc,result_id""")]
        for (series, kind, label), members in groups(scans).items():
            scope = "/".join((series,kind,label))
            fingerprint = digest([s["native_manifest_sha256"] for s in members])
            if db.execute("SELECT 1 FROM release_history_refresh WHERE scope=%s AND fingerprint=%s",
                          (scope,fingerprint)).fetchone():
                continue
            products = summaries(cfg, members, kind)
            with db.transaction():
                for receipt in products:
                    adapter.persist_historical_summary(artifacts.get("history", receipt))
                db.execute("""INSERT INTO release_history_refresh VALUES (%s,%s)
                    ON CONFLICT(scope) DO UPDATE SET fingerprint=excluded.fingerprint""",(scope,fingerprint))
        ids = db.execute("""SELECT DISTINCT r.result_id,r.utc FROM radar_results r JOIN klsx_preferred_products p
            ON p.dataset=r.dataset AND p.station=r.station AND ((p.period_kind='daily' AND p.period=r.migration_night+1)
            OR (p.period_kind='monthly' AND p.period=date_trunc('month',r.migration_night)::date))
            WHERE r.dataset='real' AND r.station='KLSX' AND NOT EXISTS (
            SELECT FROM klsx_lighting_analysis a WHERE a.subject=r.result_id AND a.period_kind=p.period_kind
            AND a.footprint='observed' AND a.metrics->'inputs'->>'lighting_sha256'=p.sha256
            GROUP BY a.subject HAVING count(DISTINCT a.grid_m)=2) ORDER BY r.utc LIMIT 8""").fetchall()
        if ids:
            analyze(db, None, [r[0] for r in ids])


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--once", action="store_true")
    once = parser.parse_args().once
    while True:
        try:
            refresh()
        except Exception:
            if once:
                raise
            logging.exception("Derived refresh failed. Acquisition continues independently.")
        if once:
            break
        time.sleep(int(os.getenv("RADAR_ANALYSIS_INTERVAL_S","21600")))

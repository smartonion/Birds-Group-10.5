"""Scheduled KLSX discovery and an independent sequential Kafka worker."""

import argparse
import json
import logging
import os
import shutil
import socket
import subprocess
import sys
import time
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from dotenv import load_dotenv
from psycopg.types.json import Jsonb

from database.radar_store import connect
from .blackmarble import ACTIVE_PRODUCT, catalogue, daily, geographic_weights, monthly
from .bus import Publisher, consume, lag, topics
from .common import REPO, Artifacts, Settings, envelope
from .contracts import load_grid, validate_grid, validate_lighting
from .jobs import check_worker_runtime, discover, source_modules, work
from .diagnostics import INTERVAL, WORKER_RESERVE, heartbeat, monitor

MIB = 1024**2


def latest_day(product=ACTIVE_PRODUCT):
    common = None
    for tile, point in (("h08v05","-90.68,38.70"), ("h09v05","-89.9,38.70")):
        params = urlencode({"short_name": product, "version": "2", "point": point,
                            "sort_key[]": "-start_date", "page_size": 12})
        with urlopen("https://cmr.earthdata.nasa.gov/search/granules.json?"+params, timeout=30) as response:
            days = {date.fromisoformat(e["time_start"][:10]) for e in json.load(response)["feed"]["entry"]
                    if f".{tile}.002." in e["producer_granule_id"]}
        common = days if common is None else common & days
    if not common:
        raise RuntimeError(f"No recent complete {product} tile pair")
    return max(common)


def command(role, count):
    return [sys.executable, "-m", "radar_stream", "--dataset", "real", role, "--limit", str(count)]


def pending(cfg, role):
    return sum(r["lag"] for r in lag(cfg) if r["group"]==cfg.group(role))


def drain(cfg):
    # Discovery and the worker can both request storage. Count offsets only after taking the lock.
    with connect() as lock:
        lock.execute("SELECT pg_advisory_lock(hashtextextended(%s,0))", ("live/storage/"+cfg.namespace,))
        count = pending(cfg,"storage")
        if count:
            subprocess.run(command("storage",count),cwd=REPO,check=True)


def run_worker(cfg, publisher, state):
    class LowDisk(Exception):
        pass

    def handle(job):
        if shutil.disk_usage(cfg.root).free < WORKER_RESERVE:
            raise LowDisk
        state("processing", job)
        try:
            work(cfg, publisher, job)
        finally:
            state("idle")

    ready = False
    while True:
        if shutil.disk_usage(cfg.root).free < WORKER_RESERVE:
            state("paused")
            while shutil.disk_usage(cfg.root).free < WORKER_RESERVE:
                time.sleep(INTERVAL)
        if not ready:
            check_worker_runtime(cfg)
            ready = True
        state("idle")
        try:
            return consume(cfg, cfg.group("worker"), ["jobs"], handle, publisher.send,
                           after_commit=lambda: drain(cfg))
        except LowDisk:
            logging.warning("Low disk space; job remains uncommitted")


def poll_radar(cfg, db, publisher):
    def submitted(slot):
        start = datetime.fromtimestamp(slot*900, timezone.utc)
        return db.execute("""SELECT 1 FROM radar_processing_events WHERE dataset=%s AND station=%s
            AND state='submitted' AND utc>=%s AND utc<%s LIMIT 1""",
            (cfg.dataset,cfg.station,start,start+timedelta(minutes=15))).fetchone()

    discover(cfg,publisher,15,True,False,once=True,submitted_slot=submitted,max_catchup=timedelta(hours=6))
    drain(cfg)
    newest = db.execute("""SELECT event->>'source' FROM radar_processing_events WHERE dataset=%s AND station=%s
        AND state='discovered' AND event ? 'source' AND utc>now()-interval '2 hours' ORDER BY utc DESC LIMIT 1""",
        (cfg.dataset,cfg.station)).fetchone()
    if newest:
        download = source_modules(cfg)
        key = download.archive_key(newest[0])
        if not (cfg.cache/key).is_file():
            with urlopen(Request(download.BASE+key,method="HEAD"),timeout=20) as response:
                size = int(response.headers.get("Content-Length") or 0)
            if size and shutil.disk_usage(cfg.root).free >= size+128*MIB:
                download.acquire(key,cfg.cache)


def poll_lighting(cfg, db, publisher):
    state = cfg.root / "live" / cfg.namespace
    state.mkdir(parents=True,exist_ok=True)
    marker = state / (ACTIVE_PRODUCT+".success")
    attempt = state / (ACTIVE_PRODUCT+".attempt")
    today = datetime.now(timezone.utc).date().isoformat()
    if marker.exists() and marker.read_text().strip()==today:
        return
    if attempt.exists() and datetime.now().timestamp()-attempt.stat().st_mtime < 4*3600:
        return
    attempt.touch()
    latest = latest_day()
    logging.info("Latest complete %s acquisition: %s",ACTIVE_PRODUCT,latest)
    missing = db.execute("""SELECT DISTINCT migration_night+1 AS day FROM radar_results r
        WHERE dataset=%s AND station=%s AND migration_night+1 BETWEEN %s AND %s
        AND NOT EXISTS (SELECT FROM radar_lighting_products p WHERE p.dataset=r.dataset AND p.station=r.station
          AND p.period_kind='daily' AND p.period=r.migration_night+1 AND p.product=%s AND p.collection='002')
        ORDER BY day DESC LIMIT 2""",(cfg.dataset,cfg.station,latest-timedelta(days=14),latest,ACTIVE_PRODUCT))
    dates = {latest, latest-timedelta(days=1), *(r[0] for r in missing.fetchall())}
    geometry = grid_ref = None
    artifacts = Artifacts(cfg.root)
    cache = cfg.root / "blackmarble"
    for day in sorted(dates,reverse=True):
        identity = (cfg.dataset,cfg.station,day,ACTIVE_PRODUCT)
        sql = """SELECT count(*) FROM radar_lighting_cells WHERE dataset=%s AND station=%s AND period=%s
            AND product=%s AND period_kind='daily' AND collection='002'"""
        if db.execute(sql,identity).fetchone()[0]==3645:
            continue
        try:
            tiles = catalogue(day,("h08v05","h09v05"),ACTIVE_PRODUCT)
        except HTTPError as exc:
            if day==latest or exc.code!=404:
                raise
            continue
        except ValueError as exc:
            if day==latest or "No Collection 002 granule" not in str(exc):
                raise
            continue
        needed = sum(size for _,name,size in tiles if not (cache/name).is_file() or (cache/name).stat().st_size!=size)
        if shutil.disk_usage(cfg.root).free < needed+128*MIB:
            logging.warning("Insufficient space for satellite tiles on %s",day)
            return
        if geometry is None:
            grid = load_grid(cfg.fixtures)
            validate_grid(grid)
            geometry = geographic_weights(grid)
            grid_ref = artifacts.put("grid",grid)
        bundle = daily(day-timedelta(days=1),cache,geometry,ACTIVE_PRODUCT)
        validate_lighting(bundle,False)
        event = envelope(cfg,"grid_lighting",grid=grid_ref,**artifacts.put("lighting",bundle))
        publisher.send("results",f"{cfg.station}/{ACTIVE_PRODUCT}/daily/{day}",event)
        drain(cfg)
        if db.execute(sql,identity).fetchone()[0]!=3645:
            raise RuntimeError(f"Storage did not confirm {ACTIVE_PRODUCT} for {day}")
    marker.write_text(today)


def poll_monthly(cfg,db,publisher):
    directory = os.getenv("RADAR_MONTHLY_DIR")
    if not directory:
        return
    manifests = [(json.loads(path.read_bytes()),path) for path in Path(directory).glob("*/alignment.json")
                 if (path.parent/"lighting.tif").is_file()]
    if not manifests:
        logging.warning("No monthly alignment found in %s", directory)
        return
    for meta,path in sorted(manifests,key=lambda item:item[0]["month"],reverse=True):
        current = db.execute("""SELECT period FROM map_monthly_radiance WHERE dataset=%s AND station=%s LIMIT 1""",
                             (cfg.dataset,cfg.station)).fetchone()
        if current and meta["month"] < current[0].isoformat()[:7]:
            return
        known = db.execute("""SELECT 1 FROM radar_lighting_products WHERE dataset=%s AND station=%s
            AND period_kind='monthly' AND period=%s AND product='VIIRS monthly DNB' AND collection=%s
            AND provenance->>'output_sha256'=%s""",(cfg.dataset,cfg.station,meta["month"]+"-01",
            meta["product"]["image"]["Name"],meta["output_sha256"])).fetchone()
        if known:
            continue
        grid = load_grid(cfg.fixtures)
        validate_grid(grid)
        bundle = monthly(path.parent,geographic_weights(grid))
        validate_lighting(bundle,False)
        a = Artifacts(cfg.root)
        event = envelope(cfg,"grid_lighting",grid=a.put("grid",grid),**a.put("lighting",bundle))
        publisher.send("results",f"{cfg.station}/monthly/{bundle['period']}",event)
        drain(cfg)
        return


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    role = parser.add_mutually_exclusive_group()
    role.add_argument("--worker", action="store_true", help="Stay subscribed and process one scan at a time")
    role.add_argument("--monitor", action="store_true", help="Sample broker lag and artifact-disk headroom every 20 seconds")
    args = parser.parse_args()
    load_dotenv(REPO/".env")
    os.environ["RADAR_DATASET"] = "real"
    os.environ["RADAR_PERSISTENCE"] = "database.radar_store:PostgresPersistence"
    cfg = Settings()
    cfg.root.mkdir(parents=True,exist_ok=True)
    if args.monitor:
        monitor(cfg)
        return
    with connect() as db:
        lock_name = ("live/worker/" if args.worker else "live/") + cfg.namespace
        if args.worker:
            default_id = socket.gethostname()+"-live"
            worker_name = os.environ.get("RADAR_WORKER_ID") or default_id
            os.environ["RADAR_WORKER_ID"] = worker_name
            if worker_name != default_id:
                lock_name += "/" + worker_name
        if not db.execute("SELECT pg_try_advisory_lock(hashtextextended(%s,0))",(lock_name,)).fetchone()[0]:
            logging.info("Already running: %s", lock_name)
            return
        topics(cfg,int(os.getenv("RADAR_JOB_PARTITIONS","1")))
        publisher = Publisher(cfg)
        drain(cfg)
        if args.worker:
            with heartbeat(cfg) as state:
                run_worker(cfg, publisher, state)
            return
        try:
            poll_radar(cfg,db,publisher)
        finally:
            try:
                try:
                    poll_lighting(cfg,db,publisher)
                finally:
                    poll_monthly(cfg,db,publisher)
            finally:
                free = shutil.disk_usage(cfg.root).free
                db.execute("""INSERT INTO radar_stream_polls VALUES (%s,%s,%s,now(),%s,%s,%s)
                    ON CONFLICT(dataset,station,namespace) DO UPDATE SET checked_at=excluded.checked_at,
                    free_bytes=excluded.free_bytes,inference_paused=excluded.inference_paused,offsets=excluded.offsets""",
                    (cfg.dataset,cfg.station,cfg.namespace,free,free<WORKER_RESERVE,Jsonb(lag(cfg))))


if __name__=="__main__":
    logging.basicConfig(level=logging.INFO,format="%(asctime)s %(message)s")
    main()

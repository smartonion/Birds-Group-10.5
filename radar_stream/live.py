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
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import urlopen

from dotenv import load_dotenv
from psycopg.types.json import Jsonb

from database.radar_store import connect
from .blackmarble import ACTIVE_PRODUCT, catalogue, daily, geographic_weights, monthly
from .bus import Publisher, consume, lag, topics
from .common import REPO, Artifacts, Settings, atomic, envelope
from .contracts import load_grid, validate_grid, validate_lighting
from .jobs import check_worker_runtime, discover, work
from .diagnostics import INTERVAL, heartbeat, monitor, pause_reason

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
    if os.getenv("RADAR_STORAGE_MODE") == "persistent":
        return
    # Discovery and the worker can both request storage. Count offsets only after taking the lock.
    with connect() as lock:
        lock.execute("SELECT pg_advisory_lock(hashtextextended(%s,0))", ("live/storage/"+cfg.namespace,))
        count = pending(cfg,"storage")
        if count:
            subprocess.run(command("storage",count),cwd=REPO,check=True)


def run_worker(cfg, publisher, state):
    class Paused(Exception):
        pass

    def handle(job):
        reason = pause_reason(shutil.disk_usage(cfg.root).free)
        if reason:
            raise Paused(reason)
        state("processing", job)
        try:
            work(cfg, publisher, job)
        finally:
            state("idle")

    ready = False
    while True:
        reason = pause_reason(shutil.disk_usage(cfg.root).free)
        if reason:
            logging.warning("Worker paused: %s", reason)
            state("paused")
            while pause_reason(shutil.disk_usage(cfg.root).free):
                time.sleep(INTERVAL)
        if not ready:
            check_worker_runtime(cfg)
            ready = True
            if os.getenv("RADAR_STORAGE_MODE") == "persistent":
                Path("/tmp/worker-ready").touch()
        state("idle")
        try:
            return consume(cfg, cfg.group("worker"), ["jobs"], handle, publisher.send,
                           after_commit=lambda: drain(cfg))
        except Paused as exc:
            logging.warning("Job remains uncommitted: %s", exc)


def poll_radar(cfg, db, publisher):
    def submitted(scan_id):
        return db.execute("""SELECT 1 FROM radar_processing_events WHERE dataset=%s AND station=%s
            AND state='submitted' AND scan_id=%s AND event->>'namespace'=%s
            UNION ALL SELECT 1 FROM radar_results WHERE dataset=%s AND station=%s AND scan_id=%s LIMIT 1""",
            (cfg.dataset,cfg.station,scan_id,cfg.namespace,cfg.dataset,cfg.station,scan_id)).fetchone()

    minutes = int(os.getenv("RADAR_LIVE_SAMPLE_MINUTES", "0")) or None
    if discover(cfg,publisher,minutes,night_only=False,wind=False,once=True,submitted_slot=submitted,max_catchup=timedelta(hours=6)):
        drain(cfg)


def pending_lighting(cfg, db, publisher):
    directory = cfg.root / "live" / cfg.namespace / "lighting-pending"
    pending = set()
    for path in sorted(directory.glob("*.json")):
        item = json.loads(path.read_bytes())
        kind, day, product, collection = item["identity"]
        count = db.execute("""SELECT count(*) FROM radar_lighting_products p JOIN radar_lighting_cells c
            USING(dataset,station,period_kind,period,product,collection) WHERE p.dataset=%s AND p.station=%s
            AND p.period_kind=%s AND p.period=%s AND p.product=%s AND p.collection=%s AND p.sha256=%s""",
            (cfg.dataset,cfg.station,kind,day,product,collection,item["event"]["sha256"])).fetchone()[0]
        if count == 3645:
            path.unlink()
            logging.info("Stored lighting: %s %s (%d cells)", product, day, count)
            continue
        pending.add(tuple(item["identity"]))
        if time.time() - item.get("sent_at", 0) >= 1800:
            publisher.send("results", item["key"], item["event"])
            item["sent_at"] = time.time()
            atomic(path, json.dumps(item).encode())
    return pending


def publish_lighting(cfg, db, publisher, event, bundle, key):
    if os.getenv("RADAR_STORAGE_MODE") != "persistent":
        publisher.send("results", key, event)
        drain(cfg)
        return
    path = cfg.root / "live" / cfg.namespace / "lighting-pending" / (event["sha256"] + ".json")
    identity = [bundle[name] for name in ("period_kind", "period", "product", "collection")]
    if not path.exists():
        atomic(path, json.dumps(dict(identity=identity, key=key, event=event)).encode())
    pending_lighting(cfg, db, publisher)


def poll_lighting(cfg, db, publisher):
    state = cfg.root / "live" / cfg.namespace
    state.mkdir(parents=True,exist_ok=True)
    marker = state / (ACTIVE_PRODUCT+".success")
    attempt = state / (ACTIVE_PRODUCT+".attempt")
    pending = pending_lighting(cfg, db, publisher)
    if attempt.exists() and datetime.now().timestamp()-attempt.stat().st_mtime < int(os.getenv("RADAR_LIGHT_POLL_S", "14400")):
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
        if ("daily", day.isoformat(), ACTIVE_PRODUCT, "002") in pending:
            continue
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
        publish_lighting(cfg,db,publisher,event,bundle,f"{cfg.station}/{ACTIVE_PRODUCT}/daily/{day}")
        if os.getenv("RADAR_STORAGE_MODE") != "persistent" and db.execute(sql,identity).fetchone()[0]!=3645:
            raise RuntimeError(f"Storage did not confirm {ACTIVE_PRODUCT} for {day}")
    if not pending_lighting(cfg, db, publisher):
        marker.write_text(latest.isoformat())
        days = int(os.getenv("RADAR_SATELLITE_CACHE_DAYS", "0"))
        if days > 0:
            for path in cache.glob(f"{ACTIVE_PRODUCT}.A*.002.*.h5"):
                if path.stat().st_mtime < time.time() - days*86400:
                    stamp = path.name.split(".")[1][1:]
                    if len(stamp) == 7 and stamp.isdigit():
                        day = datetime.strptime(stamp, "%Y%j").date()
                        if db.execute(sql,(cfg.dataset,cfg.station,day,ACTIVE_PRODUCT)).fetchone()[0] == 3645:
                            path.unlink()


def poll_monthly(cfg,db,publisher):
    directory = os.getenv("RADAR_MONTHLY_DIR")
    if not directory:
        return
    pending = pending_lighting(cfg, db, publisher)
    manifests = [(json.loads(path.read_bytes()),path) for path in Path(directory).glob("*/alignment.json")
                 if (path.parent/"lighting.tif").is_file()]
    if not manifests:
        logging.warning("No monthly alignment found in %s", directory)
        return
    for meta,path in sorted(manifests,key=lambda item:item[0]["month"],reverse=True):
        if ("monthly", meta["month"]+"-01", "VIIRS monthly DNB", meta["product"]["image"]["Name"]) in pending:
            continue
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
        publish_lighting(cfg,db,publisher,event,bundle,f"{cfg.station}/monthly/{bundle['period']}")
        return


def update_environment(cfg):
    publisher = Publisher(cfg)
    with connect() as db:
        try:
            poll_lighting(cfg,db,publisher)
        finally:
            poll_monthly(cfg,db,publisher)


def record_poll(cfg, db):
    free = shutil.disk_usage(cfg.root).free
    db.execute("""INSERT INTO radar_stream_polls VALUES (%s,%s,%s,now(),%s,%s,%s)
        ON CONFLICT(dataset,station,namespace) DO UPDATE SET checked_at=excluded.checked_at,
        free_bytes=excluded.free_bytes,inference_paused=excluded.inference_paused,offsets=excluded.offsets""",
        (cfg.dataset,cfg.station,cfg.namespace,free,pause_reason(free) is not None,Jsonb(lag(cfg))))


def watch(cfg, db, publisher):
    interval = int(os.getenv("RADAR_DISCOVERY_POLL_S", "30"))
    if interval <= 0:
        raise ValueError("RADAR_DISCOVERY_POLL_S must be positive")
    next_environment = 0
    next_snapshot = 0
    maintenance = None
    with ThreadPoolExecutor(max_workers=1) as background:
        while True:
            started = time.monotonic()
            if maintenance is not None and maintenance.done():
                try:
                    maintenance.result()
                except Exception:
                    logging.exception("Environmental update failed")
                maintenance = None
            if maintenance is None and started >= next_environment:
                maintenance = background.submit(update_environment, cfg)
                next_environment = started + 900
            try:
                poll_radar(cfg, db, publisher)
                if started >= next_snapshot:
                    record_poll(cfg, db)
                    next_snapshot = started + 900
            except (URLError, TimeoutError, ConnectionError, EOFError) as exc:
                logging.warning("Radar poll interrupted; retrying from its checkpoint: %s", exc)
            time.sleep(max(0, interval - (time.monotonic() - started)))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    role = parser.add_mutually_exclusive_group()
    role.add_argument("--worker", action="store_true", help="Stay subscribed and process one scan at a time")
    role.add_argument("--monitor", action="store_true", help="Sample broker lag and artifact-disk headroom every 20 seconds")
    role.add_argument("--watch", action="store_true", help="Check for newly published nighttime scans every 30 seconds")
    args = parser.parse_args()
    load_dotenv(REPO/".env")
    os.environ["RADAR_DATASET"] = "real"
    os.environ["RADAR_PERSISTENCE"] = "database.radar_store:PostgresPersistence"
    cfg = Settings()
    cfg.root.mkdir(parents=True,exist_ok=True)
    if args.monitor:
        monitor(cfg)
        return
    if args.worker and os.getenv("RADAR_STORAGE_MODE") == "persistent":
        Path("/tmp/worker-ready").unlink(missing_ok=True)
    with connect() as db:
        lock_name = ("live/worker/" if args.worker else "live/") + cfg.namespace
        if args.worker:
            default_id = socket.gethostname()+"-live"
            worker_name = os.environ.get("RADAR_WORKER_ID") or default_id
            os.environ["RADAR_WORKER_ID"] = worker_name
            if worker_name != default_id or os.getenv("RADAR_STORAGE_MODE") == "persistent":
                lock_name += "/" + worker_name
        if not db.execute("SELECT pg_try_advisory_lock(hashtextextended(%s,0))",(lock_name,)).fetchone()[0]:
            logging.info("Already running: %s", lock_name)
            return
        if os.getenv("RADAR_STORAGE_MODE") != "persistent":
            topics(cfg,int(os.getenv("RADAR_JOB_PARTITIONS","1")))
        publisher = Publisher(cfg)
        drain(cfg)
        if args.worker:
            with heartbeat(cfg) as state:
                run_worker(cfg, publisher, state)
            return
        if args.watch:
            watch(cfg, db, publisher)
            return
        try:
            poll_radar(cfg,db,publisher)
            record_poll(cfg,db)
        finally:
            update_environment(cfg)


if __name__=="__main__":
    logging.basicConfig(level=logging.INFO,format="%(asctime)s %(message)s")
    main()

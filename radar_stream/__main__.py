"""Replay KLSX radar scans, process NOAA Level II data and inspect stored results."""

import argparse
import csv
import json
import logging
import math
import os
import sqlite3
from datetime import date
from pathlib import Path

from dotenv import load_dotenv

from .bus import Publisher, consume, lag, topics
from .common import REPO, Artifacts, Settings, envelope
from .contracts import require, timestamp
from .jobs import check_worker_runtime, discover, make_job, sampled, scientific_call, submit, work
from .replay import replay
from .storage import Storage, backend


def parser():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument(
        "--dataset", choices=["fixture", "real"], help="Overrides RADAR_DATASET (default fixture)"
    )
    sub = cli.add_subparsers(dest="command", required=True)
    p = sub.add_parser("topics", help="Create or verify this namespace's topics")
    p.add_argument("--partitions", type=int, default=int(os.getenv("RADAR_JOB_PARTITIONS", "4")))
    sub.add_parser("lag", help="Committed offsets and watermarks per group and partition")
    wind = sub.add_parser("wind", help="Publish a measured wind profile independently of its radar result")
    wind.add_argument("path", type=Path)
    sub.add_parser("inspect", help="Local persistence counts and recent processing failures")
    p = sub.add_parser("replay", help="Replay normalized fixture results and processing attempts")
    p.add_argument("--start", type=date.fromisoformat, help="First UTC date (inclusive)")
    p.add_argument("--end", type=date.fromisoformat, help="Last UTC date (inclusive)")
    p.add_argument("--night", type=date.fromisoformat, help="Local migration night")
    p.add_argument("--result", help="Exact scientific result ID")
    p.add_argument("--limit", type=int, help="Maximum completed observations")
    p.add_argument("--delay", type=float, default=0)
    p.add_argument("--direct", action="store_true", help="Use the same persistence functions without Kafka")
    for cmd, help_text in (("storage", "Persist radar messages"), ("worker", "Process real NOAA scans")):
        p = sub.add_parser(cmd, help=help_text)
        p.add_argument("--limit", type=int, help="Stop after this many messages (default continuous)")
    for cmd, help_text in (
        ("submit", "Queue one NOAA or local scan"),
        ("manifest", "Queue scans from a CSV file"),
        ("backfill", "Queue archived scans within a UTC time range"),
        ("discover", "Watch NOAA for new scans"),
    ):
        p = sub.add_parser(cmd, help=help_text)
        p.add_argument("--wind", action="store_true", help="Request optional HRRR wind pairing")
        if cmd == "submit":
            p.add_argument("source", help="NOAA archive key or local file below RADAR_INPUT_ROOT")
            p.add_argument("--no-velocity", action="store_true")
        elif cmd == "manifest":
            p.add_argument("csv", type=Path, help="CSV with input and optional station,target")
        else:
            p.add_argument("--minutes", type=int, default=int(os.getenv("RADAR_SAMPLE_MINUTES", "15")))
            p.add_argument("--night-only", action="store_true")
            if cmd == "backfill":
                p.add_argument("start", type=timestamp)
                p.add_argument("end", type=timestamp)
            else:
                p.add_argument(
                    "--once", action="store_true", help="Perform one discovery poll and checkpoint"
                )
    p = sub.add_parser("history", help="Summarize radar scans and optional wind profiles")
    p.add_argument("inventory", type=Path)
    p.add_argument("--period", choices=["nightly", "monthly", "seasonal", "annual"], default="monthly")
    return cli


def run(args):
    if args.dataset:
        os.environ["RADAR_DATASET"] = args.dataset
    cfg = Settings()
    cmd = args.command
    artifacts = Artifacts(cfg.root)
    if cmd == "topics":
        return topics(cfg, args.partitions)
    if cmd == "lag":
        return lag(cfg)
    if cmd == "inspect":
        require(
            os.getenv("RADAR_PERSISTENCE", "file") == "file",
            "inspect reads the local file backend. Query the configured persistence backend directly.",
        )
        file = cfg.root / f"{cfg.dataset}-receipts.sqlite3"
        if not file.is_file():
            return {
                "receipts": {},
                "latest_discovered_utc": None,
                "latest_processed_utc": None,
                "recent_failures": [],
            }
        db = sqlite3.connect(file.as_uri() + "?mode=ro", uri=True)
        try:
            counts = dict(db.execute(
                "SELECT kind,count(*) FROM receipts "
                "WHERE kind IN ('grid','result','wind','operation','history','lighting') GROUP BY kind"
            ))
            failures = []
            latest_discovered = latest_processed = None
            for (ref,) in db.execute(
                "SELECT artifact FROM receipts WHERE kind='operation' ORDER BY rowid DESC"
            ):
                row = artifacts.get(
                    "operation", {"artifact_ref": ref, "sha256": Path(ref).name.split(".")[0]}
                )
                if row["state"] == "discovered":
                    latest_discovered = max(latest_discovered or "", row["utc"])
                if row["state"] == "completed":
                    latest_processed = max(latest_processed or "", row["utc"])
                if len(failures) < 5 and row["state"] in ("failed_attempt", "terminal_failure"):
                    failures.append(row)
            return {
                "receipts": counts,
                "latest_discovered_utc": latest_discovered,
                "latest_processed_utc": latest_processed,
                "recent_failures": failures,
            }
        finally:
            db.close()
    if cmd == "replay":
        require(math.isfinite(args.delay) and args.delay >= 0, "Delay must be finite and nonnegative")
        if args.direct:
            storage = Storage(cfg, artifacts, backend(cfg))

            def send(role, key, event):
                storage(event)
        else:
            send = Publisher(cfg).send
        return replay(
            cfg,
            artifacts,
            send,
            start=args.start,
            end=args.end,
            night=args.night,
            result=args.result,
            limit=args.limit,
            delay=args.delay,
        )
    if cmd in ("worker", "storage"):
        require(args.limit is None or args.limit > 0, "Limit must be positive")
    if cmd == "history":
        require(not cfg.synthetic, "Radar history requires --dataset real")
    if cmd == "worker":
        require(not cfg.synthetic, "Run the worker with --dataset real")
        check_worker_runtime(cfg)
    pub = Publisher(cfg)
    if cmd == "wind":
        from .contracts import validate_wind
        profile = json.loads(args.path.read_bytes())
        rid = profile["result_id"]
        profile.setdefault("scan_id", rid.split("-")[0])
        profile.setdefault("station", profile["scan_id"][:4])
        # Native scientific exports have no synthetic flag. Fixtures must identify themselves.
        profile.setdefault("synthetic", False)
        validate_wind(profile,cfg.synthetic)
        event = envelope(cfg,"wind_profile",result_id=rid,**artifacts.put("wind",profile))
        pub.send("results",rid,event)
        return {"result_id":rid,"wind_id":profile["wind_id"]}
    if cmd == "worker":
        if os.getenv("RADAR_PERSISTENCE") == "database.radar_store:PostgresPersistence":
            from .diagnostics import heartbeat
            with heartbeat(cfg) as state:
                def handle(job):
                    state("processing", job)
                    try:
                        work(cfg, pub, job)
                    finally:
                        state("idle")
                state("idle")
                return consume(cfg, cfg.group(cmd), ["jobs"], handle, pub.send, args.limit)
        return consume(cfg, cfg.group(cmd), ["jobs"], lambda job: work(cfg, pub, job), pub.send, args.limit)
    if cmd == "storage":
        return consume(
            cfg,
            cfg.group(cmd),
            ["results", "events"],
            Storage(cfg, artifacts, backend(cfg)),
            pub.send,
            args.limit,
        )
    if cmd == "submit":
        return {
            "job_id": submit(
                cfg, pub, make_job(cfg, args.source, velocity=not args.no_velocity, wind=args.wind)
            )
        }
    if cmd == "manifest":
        count = 0
        with args.csv.open(encoding="utf-8-sig", newline="") as f:
            for row in csv.DictReader(f):
                require(row.get("station", "KLSX") == "KLSX", "Unsupported manifest station")
                submit(
                    cfg, pub, make_job(cfg, row["input"], target=row.get("target") or None, wind=args.wind)
                )
                count += 1
        return {"jobs": count}
    if cmd == "backfill":
        require(not cfg.synthetic, "Backfill requires the real namespace")
        selected = sampled(cfg, args.start, args.end, args.minutes, args.night_only)
        for source in selected.values():
            submit(cfg, pub, make_job(cfg, source, wind=args.wind))
        return {"jobs": len(selected)}
    if cmd == "discover":
        return discover(cfg, pub, args.minutes, args.night_only, args.wind, once=args.once)
    if cmd == "history":
        reply = scientific_call(
            cfg, {"task": "history", "inventory": str(args.inventory.resolve()), "period": args.period}
        )
        if "failure" in reply:
            raise RuntimeError(reply["failure"])
        for summary in reply["products"]:
            pub.send("results", summary["analysis_id"], envelope(cfg, "historical_summary", **summary))
        return {"published": len(reply["products"])}


if __name__ == "__main__":
    load_dotenv(REPO / ".env")
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    try:
        result = run(parser().parse_args())
        if result is not None:
            print(json.dumps(result, indent=2))
    except KeyboardInterrupt:
        pass
    except Exception as exc:
        logging.error("%s: %s", type(exc).__name__, exc)
        raise SystemExit(1)

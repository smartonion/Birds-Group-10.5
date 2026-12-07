"""Select historical KLSX volumes and submit them to the released observatory."""

import argparse
import calendar
import json
import sys
import time
from collections import Counter
from datetime import date, datetime, timedelta, timezone
from zoneinfo import ZoneInfo

from psycopg.rows import namedtuple_row

from database.radar_store import connect
from radar_stream import bus, jobs
from radar_stream.common import Settings, atomic
from radar_stream.contracts import GRID_IDS

ZONE = ZoneInfo("America/Chicago")
UTC = timezone.utc
POLL_SECONDS = 15


def intended_nights(start, end, count):
    month = start.replace(day=1)
    while month <= end:
        days = calendar.monthrange(month.year, month.month)[1]
        slots = min(count, days)
        anchors = [5, 15, 25] if count == 3 else [1 + (2*i + 1)*days//(2*slots) for i in range(slots)]
        for day in anchors:
            night = month.replace(day=day)
            if start <= night <= end:
                yield night
        month += timedelta(days=days)


def select(cfg, start, end, count):
    archive = jobs.source_modules(cfg)
    from radar.context import observation_time

    geometry = json.loads((cfg.processor/"radar/assets/KLSX.json").read_bytes())["geometry"]
    intended = list(intended_nights(start, end, count))
    reserved = set(intended)
    rows = []
    for night in intended:
        row = {"intended_night": night.isoformat()}
        for shift in (0, 1, -1, 2, -2):
            actual = night + timedelta(days=shift)
            if not start <= actual <= end or actual.month != night.month or (shift and actual in reserved):
                continue
            noon = datetime(actual.year, actual.month, actual.day, 12, tzinfo=ZONE).astimezone(UTC)
            context = observation_time(noon, cfg.station, geometry["longitude"], geometry["latitude"], ZONE.key)
            sunset = datetime.fromisoformat(context["next_sunset_utc"])
            target = sunset + timedelta(minutes=150)
            if not shift:
                row["intended_target_utc"] = target.isoformat()
            options = archive.discover(cfg.station, sunset + timedelta(hours=2), sunset + timedelta(hours=3))
            if not options:
                continue
            observed, key = min(options, key=lambda item: (abs(item[0]-target), item[0], item[1]))
            job = jobs.make_job(cfg, key)
            row.update(night=actual.isoformat(), date_shift_days=shift, sunset_utc=sunset.isoformat(),
                       target_utc=target.isoformat(), offset_seconds=int((observed-target).total_seconds()),
                       local_time=observed.astimezone(ZONE).isoformat(), utc=job["utc"], source=key,
                       scan_id=job["scan_id"], job_id=job["job_id"])
            reserved.add(actual)
            break
        rows.append(row)
    return rows


def save(path, rows):
    atomic(path, (json.dumps(rows, indent=2) + "\n").encode())


def plan_path(cfg, args):
    return cfg.root/"backfill"/cfg.namespace/f"{args.start}_{args.end}_{args.scans_per_month}.json"


def science_signature(cfg):
    archive = jobs.source_modules(cfg)
    root = cfg.processor/"radar"
    mask = json.loads((root/"assets/KLSX.json").read_bytes())
    return json.dumps({
        "processing_status": "success", "velocity_version": "1.1",
        "grid_id": GRID_IDS[3000], "grid_id_6km": GRID_IDS[6000],
        "configuration": json.loads((root/"config.json").read_bytes()),
        "clutter_mask": {"status": "applied", "sha256": mask["sha256"]},
        "observation_time": {"timezone": ZONE.key},
        "implementation": {f: archive.sha256(root/f) for f in ("science.R", "worker.R", "velocity.R")},
    })


def outcomes(db, cfg, rows, signature):
    selected = [r for r in rows if "source" in r]
    events = {}
    stored = {}
    with db.cursor(row_factory=namedtuple_row) as cur:
        for event in cur.execute("""
            SELECT s.job_id, s.job_status, s.submitted_at, s.result_id, s.cached_result, s.worker_id,
                   s.execution_id, d.stored_at, s.error
            FROM system_status s LEFT JOIN radar_delivery_receipts d ON
              (d.dataset,d.execution_id,d.result_id)=(s.dataset,s.execution_id,s.result_id)
            WHERE s.dataset='real' AND s.namespace=%s AND s.station=%s AND s.job_id=ANY(%s)
              AND s.job_status <> 'discovered'
            ORDER BY s.submitted_at DESC NULLS LAST, (s.job_status='completed') DESC, s.attempt DESC,
                     (s.job_status='terminal_failure') DESC,
                     (s.job_status='submitted') ASC, s.published_at DESC
            """, (cfg.namespace, cfg.station, [r["job_id"] for r in selected])):
            events.setdefault(event.job_id, []).append(event)
        for result in cur.execute("""
            SELECT scan_id, utc, migration_night, result_id, processing_job->>'submitted_at' AS submission,
                   (scan #>> '{timing_s,mistnet_and_profile}')::float8 AS seconds,
                   scan #>> '{dependencies,sha256,model}' AS model
            FROM radar_results WHERE dataset='real' AND NOT synthetic AND station=%s AND scan_id=ANY(%s)
              AND processor_version='1.2.0' AND scan @> %s::jsonb ORDER BY result_id
            """, (cfg.station, [r["scan_id"] for r in selected], signature)):
            key = (result.scan_id, result.utc, str(result.migration_night))
            stored.setdefault(key, {})[result.result_id] = result

    states = []
    for r in rows:
        if "source" not in r:
            states.append({"state": "missing"})
            continue
        results = stored.get((r["scan_id"], datetime.fromisoformat(r["utc"]), r["night"]), {})
        ticket = r.get("submission", {})
        sent = datetime.fromisoformat(ticket["time"]) if ticket else None
        history = events.get(r["job_id"], [])
        own = [e for e in history if sent and e.submitted_at == sent]
        event = next(iter(own or history), None)
        delivered = event and event.job_status == "completed" and event.stored_at
        if delivered and event.result_id in results:
            result = results[event.result_id]
            state = dict(state="completed" if own else "available", result=result.result_id,
                         cached=event.cached_result, worker=event.worker_id, execution=event.execution_id,
                         stored_at=event.stored_at.isoformat(), mistnet_profile_s=result.seconds,
                         model_sha256=result.model)
        elif delivered and own:
            state = dict(state="failed", detail="Stored result differs from the selected scan or science settings")
        elif results and ticket and any(v.submission == ticket["time"] for v in results.values()):
            state = dict(state="pending", detail="result stored, awaiting the worker event and storage receipt")
        elif results:
            state = dict(state="available", result=next(iter(results)))
        elif event and event.job_status == "terminal_failure":
            state = dict(state="failed", detail=event.error or event.job_status)
        elif (event and not delivered) or ticket.get("acknowledged"):
            state = dict(state="pending", detail=event.job_status if event and not delivered else "Kafka acknowledged")
        else:
            state = dict(state="uncertain" if ticket else "ready")
        if own:
            state["submission_seen"] = True
        states.append(state)
    return states


def capacity(db, cfg):
    states = [r[0] for r in db.execute("""SELECT state FROM worker_status
        WHERE dataset='real' AND station=%s AND namespace=%s AND online""", (cfg.station, cfg.namespace))]
    if not states or any(state != "idle" for state in states):
        return "worker " + (", ".join(states) or "offline"), {}
    offsets = bus.lag(cfg)
    backlog = sum(r["lag"] for r in offsets)
    ends = {str(r["partition"]): r["end"] for r in offsets if r["topic"] == cfg.topics["jobs"]}
    return (f"worker/storage lag {backlog}" if backlog else None), ends


def was_published(cfg, row):
    """Inspect only the log suffix following an interrupted send. Never join the worker group."""
    from confluent_kafka import Consumer, TopicPartition
    topic = cfg.topics["jobs"]
    client = Consumer({"bootstrap.servers": cfg.brokers, "group.id": cfg.namespace+".backfill-inspect",
                       "enable.auto.commit": False, "allow.auto.create.topics": False, "auto.offset.reset": "error"})
    try:
        for partition, start in row["submission"]["offsets"].items():
            part = TopicPartition(topic, int(partition), start)
            low, end = client.get_watermark_offsets(part, timeout=10)
            if not low <= start <= end:
                raise RuntimeError("Kafka history for the interrupted send expired or changed. Inspect " + row["job_id"])
            if start == end:
                continue
            client.assign([part])
            deadline = time.monotonic() + 30
            while time.monotonic() < deadline:
                msg = client.poll(1)
                if msg is None:
                    continue
                if msg.error():
                    raise RuntimeError(str(msg.error()))
                if msg.key() == row["job_id"].encode():
                    return True
                if msg.offset() >= end-1:
                    break
            else:
                raise RuntimeError("Could not establish delivery of " + row["job_id"] + ". Rerun to check again.")
    finally:
        client.close()
    return False


def show(rows, states, start, end, new=0, preview=False):
    totals = Counter()
    by_month = Counter()
    for r, s in zip(rows, states):
        month = r["intended_night"][:7]
        state = s["state"]
        totals[state] += 1
        if "source" not in r:
            print(f"{r['intended_night']}  missing: no volume in the eligible windows")
            continue
        by_month[month, "selected"] += 1
        by_month[month, "stored"] += state in ("completed", "available")
        details = s.get("result", s.get("detail", ""))
        print(f"{r['intended_night']} -> {r['local_time']} / {r['utc']}  "
              f"{r['date_shift_days']:+d}d {r['offset_seconds']:+d}s from 150 min  {state}  {r['source']} {details}")
        if state == "completed":
            print(f"  worker={s['worker']} cached={s['cached']} MistNet+profile={s['mistnet_profile_s']}s "
                  f"stored={s['stored_at']} execution={s['execution']} model={s['model_sha256']}")
    month = start.replace(day=1)
    while month <= end:
        label = month.strftime("%Y-%m")
        print(f"{label}  {by_month[label,'selected']} selected nights  {by_month[label,'stored']} stored"
              if not preview else f"{label}  {by_month[label,'selected']} selected nights")
        month += timedelta(days=calendar.monthrange(month.year, month.month)[1])
    print(f"Selected {len(rows)-totals['missing']}/{len(rows)} intended nights. Missing {totals['missing']}.")
    if not preview:
        sent = sum(bool(r.get("submission", {}).get("acknowledged") or s.get("submission_seen"))
                   for r, s in zip(rows, states))
        print(f"Already available {totals['available']}, completed by this plan {totals['completed']}, "
              f"total acknowledged submissions by this plan {sent}, "
              f"new submissions this run {new}, pending {totals['pending']}, "
              f"uncertain sends {totals['uncertain']}, failed {totals['failed']}, ready {totals['ready']}.")


def run(args):
    cfg = Settings()
    if cfg.synthetic:
        raise ValueError("Use backfill.sh in the deployed real-data Compose environment.")
    path = plan_path(cfg, args)
    print(f"Plan: {path}")
    if args.dry_run:
        rows = json.loads(path.read_bytes()) if path.exists() else select(cfg, args.start, args.end, args.scans_per_month)
        show(rows, [{"state": "selected" if "source" in r else "missing"} for r in rows],
             args.start, args.end, preview=True)
        return 0

    with connect() as db:
        if not args.status and not db.execute(
            "SELECT pg_try_advisory_lock(hashtext(%s))", ("historical-backfill/"+cfg.namespace,)
        ).fetchone()[0]:
            raise RuntimeError("A backfill is already running in this namespace. Use --status.")
        if path.exists():
            rows = json.loads(path.read_bytes())
        elif args.status:
            print("No saved plan for this range. Start with --pilot to create it.")
            return 1
        else:
            rows = select(cfg, args.start, args.end, args.scans_per_month)
            save(path, rows)
        signature = science_signature(cfg)
        new = 0
        previous = None
        while True:
            states = outcomes(db, cfg, rows, signature)
            if args.status:
                show(rows, states, args.start, args.end)
                return 0
            if any(r.get("outcome") != s for r, s in zip(rows, states)):
                for r, s in zip(rows, states):
                    r["outcome"] = s
                save(path, rows)
            fresh = next((s for s in states if s["state"] == "completed" and s["cached"] is not True), None)
            pilot = (fresh and fresh["cached"] is False and (fresh["mistnet_profile_s"] or 0) > 0
                     and len(fresh["model_sha256"] or "") == 64)
            pending = next((r for r, s in zip(rows, states) if s["state"] == "pending"), None)
            candidate = next(((r, s) for r, s in zip(rows, states) if s["state"] == "uncertain"), None)
            if not candidate:
                candidate = next(((r, s) for r, s in zip(rows, states) if s["state"] == "ready"), None)
            failed = any(s["state"] == "failed" for s in states)
            if (args.pilot and (fresh or failed)) or (not pending and not candidate):
                show(rows, states, args.start, args.end, new)
                if args.pilot:
                    print("Pilot verified: uncached MistNet result persisted." if pilot else
                          "Pilot not verified. Check the outcomes above for uncached inference and storage evidence.")
                    return 0 if pilot else 4
                return 3 if failed or not rows or any(s["state"] == "missing" for s in states) else 0

            if pending:
                reason = f"{pending['scan_id']} awaiting worker/storage ({pending['outcome'].get('detail')})"
            else:
                reason, ends = capacity(db, cfg)
                if not reason:
                    row, state = candidate
                    if outcomes(db, cfg, rows, signature) != states:
                        continue
                    if state["state"] == "uncertain":
                        sent = datetime.fromisoformat(row["submission"]["time"])
                        if (datetime.now(UTC)-sent).total_seconds() < 30:
                            reason = "waiting for the interrupted Kafka delivery to settle"
                        elif was_published(cfg, row):
                            row["submission"]["acknowledged"] = True
                            save(path, rows)
                            continue
                    if not reason:
                        target = row["target_utc"] if abs(row["offset_seconds"]) <= 300 else None
                        job = jobs.make_job(cfg, row["source"], target=target)
                        row["submission"] = {"time": job["submitted_at"], "offsets": ends}
                        save(path, rows)
                        jobs.submit(cfg, bus.Publisher(cfg), job)
                        row["submission"]["acknowledged"] = True
                        save(path, rows)
                        new += 1
                        reason = f"submitted {job['scan_id']}  job={job['job_id']}"
            if reason != previous:
                print(reason, flush=True)
                previous = reason
            time.sleep(POLL_SECONDS)


def refresh_history(args):
    from deployment.refresh import refresh

    cfg = Settings()
    if cfg.synthetic:
        raise ValueError("Use the real-data release to refresh Migration Trends.")
    with connect() as db:
        if args.start:
            rows = json.loads(plan_path(cfg, args).read_bytes())
            states = outcomes(db, cfg, rows, science_signature(cfg))
            wanted = {s["result"] for s in states if "result" in s}
        else:
            wanted = {r[0] for r in db.execute("""SELECT result_id FROM radar_results
                WHERE dataset='real' AND station=%s AND NOT synthetic AND solar_period='night'""", (cfg.station,))}
        for _ in range(2):
            refresh()
            # The release skips a busy refresh. Wait for its owner, then check the actual summary inputs.
            db.execute("SELECT pg_advisory_lock(hashtext('release-derived-products'))")
            db.execute("SELECT pg_advisory_unlock(hashtext('release-derived-products'))")
            covered = {r[0] for r in db.execute("""SELECT DISTINCT i->>'result_id'
                FROM radar_historical_summaries h CROSS JOIN LATERAL jsonb_array_elements(h.summary->'inputs') i
                WHERE h.dataset='real' AND h.station=%s AND NOT h.synthetic AND h.period_kind='monthly'
                  AND h.solar_period='night' AND i->>'result_id'=ANY(%s::text[])""", (cfg.station, list(wanted)))}
            missing = wanted - covered
            if not missing:
                print(f"Migration Trends monthly summaries include all {len(wanted)} checked radar results.")
                return 0
        raise RuntimeError(f"{len(missing)} radar results still missing from monthly summaries, including {min(missing)}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--from", dest="start", type=date.fromisoformat, metavar="YYYY-MM-DD")
    parser.add_argument("--to", dest="end", type=date.fromisoformat, metavar="YYYY-MM-DD")
    parser.add_argument("--scans-per-month", type=int, default=3)
    group = parser.add_mutually_exclusive_group()
    group.add_argument("--dry-run", action="store_true", help="preview NOAA object names only")
    group.add_argument("--pilot", action="store_true", help="stop after one verified new uncached result")
    group.add_argument("--status", action="store_true", help="report saved progress using PostgreSQL")
    group.add_argument("--refresh", action="store_true", help="refresh Migration Trends and verify its monthly inputs")
    args = parser.parse_args()
    if args.refresh and args.start is None and args.end is None:
        return refresh_history(args)
    if args.start is None or args.end is None:
        parser.error("Supply both --from and --to for a sampling plan.")
    if args.start > args.end or not 1 <= args.scans_per_month <= 31:
        parser.error("Use an ordered local date range and 1 to 31 scans per month.")
    return refresh_history(args) if args.refresh else run(args)


if __name__ == "__main__":
    try:
        sys.exit(main())
    except KeyboardInterrupt:
        sys.exit(130)
    except Exception as exc:
        sys.exit(f"Backfill stopped: {exc}")

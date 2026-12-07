"""Chronological replay of the supplied, result-ordered fixture collections."""

import gzip
import json
import time
from contextlib import ExitStack
from datetime import date
from itertools import groupby

from .common import digest, envelope
from .contracts import load_grid, require, validate_bundle, validate_grid
from .observatory import extend, extend_bundle

COLLECTIONS = {
    "vertical_profile": "vertical_profiles",
    "radar_cells_3km": "radar_cells_3km",
    "radar_cells_6km": "radar_cells_6km",
    "radial_velocity_cells": "radial_velocity_cells",
}


def publish_grid(cfg, artifacts):
    grid = load_grid(cfg.fixtures)
    validate_grid(grid)
    return artifacts.put("grid", grid)


def result_event(cfg, artifacts, grid, bundle, job_id):
    validate_bundle(bundle, cfg.synthetic)
    extend_bundle(bundle)
    scan = bundle["radar_scan"]
    return envelope(
        cfg,
        "radar_result",
        job_id=job_id,
        result_id=scan["result_id"],
        scan_id=scan["scan_id"],
        station=scan["station"],
        utc=scan["utc"],
        observation=scan["observation"],
        grid=grid,
        **artifacts.put("result", bundle),
    )


def replay(cfg, artifacts, send, *, start=None, end=None, night=None, result=None, limit=None, delay=0):
    require(cfg.synthetic, "Fixture replay requires RADAR_DATASET=fixture")
    require(limit is None or limit > 0, "Limit must be positive")
    if start and end:
        require(start <= end, "Reversed date range")

    def read(name):
        return json.loads((cfg.fixtures / f"{name}.json").read_bytes())

    scans = {r["result_id"]: r for r in read("radar_scans")}
    winds = {r["result_id"]: r for r in read("wind_profiles")}
    jobs = sorted(read("processing_jobs"), key=lambda r: (r["utc"], r["attempt"]))
    require(result is None or result in scans, "Result ID is absent from the supplied fixture")
    selected_scan = scans[result]["scan_id"] if result else None
    last_attempt = {j["scan_id"]: j["attempt"] for j in jobs}
    grid = publish_grid(cfg, artifacts)
    count = attempts = summaries = 0
    with ExitStack() as stack:
        iterators, heads = {}, {}
        for key, stem in COLLECTIONS.items():
            stream = stack.enter_context(gzip.open(cfg.fixtures / f"{stem}.jsonl.gz", "rt", encoding="utf-8"))
            groups = groupby(map(json.loads, stream), key=lambda r: r["result_id"])
            iterators[key] = groups
            heads[key] = next(groups, None)
        for job in jobs:
            day = date.fromisoformat(job["utc"][:10])
            if (
                start
                and day < start
                or end
                and day > end
                or night
                and job["migration_night"] != str(night)
                or selected_scan
                and job["scan_id"] != selected_scan
            ):
                continue
            rid = job["result_id"]
            state = (
                "completed"
                if rid
                else (
                    "terminal_failure" if job["attempt"] == last_attempt[job["scan_id"]] else "failed_attempt"
                )
            )
            logical = digest(["fixture", job["scan_id"]])
            event = envelope(
                cfg,
                "processing_event",
                **{k: v for k, v in job.items() if k != "synthetic"},
                state=state,
                logical_job_id=logical,
                event_id=digest([job["job_id"], state]),
            )
            send("events", logical, event)
            attempts += 1
            if not rid:
                continue
            if delay and count:
                time.sleep(delay)
            scan = scans[rid]
            bundle = dict(
                synthetic=True,
                fixture_version=scan["fixture_version"],
                radar_scan=scan,
                wind_profile=winds[rid],
                processing_job=job,
            )
            for key, groups in iterators.items():
                head = heads[key]
                while head and head[0] < rid:
                    head = next(groups, None)
                if head and head[0] == rid:
                    bundle[key] = list(head[1])
                    head = next(groups, None)
                else:
                    bundle[key] = []
                heads[key] = head
            send("results", rid, result_event(cfg, artifacts, grid, bundle, job["job_id"]))
            count += 1
            if limit and count >= limit:
                break
    if not any((start, end, night, result, limit)):
        for row in read("historical_summaries"):
            send(
                "results",
                digest([row[k] for k in ("station", "solar_period", "period_kind", "period")]),
                envelope(cfg, "historical_summary", **artifacts.put("history", extend("historical_summary", row))),
            )
            summaries += 1
    return {"results": count, "attempts": attempts, "historical_summaries": summaries}

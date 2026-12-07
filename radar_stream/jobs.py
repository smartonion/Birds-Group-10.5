"""KLSX work requests, confirmed discovery checkpoints, and one-job-at-a-time workers."""

import json
import logging
import os
import signal
import sqlite3
import subprocess
import sys
import tempfile
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.error import URLError

from .bus import InvalidEvent
from .common import REPO, digest, envelope, now, relative
from .contracts import require, timestamp


def source_modules(cfg):
    if str(cfg.processor) not in sys.path:
        sys.path.insert(0, str(cfg.processor))
    from radar import download

    return download


def job_identity(job):
    return digest(
        [
            job[k]
            for k in (
                "station",
                "source_kind",
                "source",
                "source_sha256",
                "velocity",
                "include_wind",
                "processor_version",
                "timezone",
            )
        ]
    )


def make_job(cfg, source, *, mode="historical", velocity=True, wind=False, target=None, requested_at=None):
    require(not cfg.synthetic, "Real radar jobs require RADAR_DATASET=real")
    download = source_modules(cfg)
    path = Path(source)
    if path.is_file():
        ref = path.resolve().relative_to(cfg.inputs).as_posix()
        identity = download.inspect_volume(relative(cfg.inputs, ref))
        kind, scan, utc, checksum = "local", identity["scan_id"], identity["utc"], identity["sha256"]
    else:
        ref = download.archive_key(source)
        kind, scan, checksum = "noaa", ref.rsplit("/", 1)[1].removesuffix(".gz"), None
        utc = datetime.strptime(scan[4:19], "%Y%m%d_%H%M%S").strftime("%Y-%m-%dT%H:%M:%SZ")
    job = envelope(
        cfg,
        "radar_job",
        source=ref,
        source_kind=kind,
        source_sha256=checksum,
        scan_id=scan,
        station=scan[:4],
        utc=utc,
        processor_version="1.2.0",
        timezone="America/Chicago",
        velocity=velocity,
        include_wind=wind,
        mode=mode,
        requested_at=requested_at or now(),
        submitted_at=now(),
        target_utc=target,
        attempt=1,
    )
    job["job_id"] = job_identity(job)
    check_job(cfg, job)
    return job


def check_job(cfg, job):
    import re

    try:
        require(
            not cfg.synthetic and job["station"] == cfg.station and not job["synthetic"],
            "Expected real KLSX job",
        )
        require(job["job_id"] == job_identity(job), "Job identity mismatch")
        require(
            job["processor_version"] == "1.2.0" and job["timezone"] == "America/Chicago", "Unknown config"
        )
        require(type(job["attempt"]) is int and 1 <= job["attempt"] <= cfg.attempts, "Invalid attempt")
        require(
            job["mode"] in ("live", "historical")
            and type(job["velocity"]) is bool
            and type(job["include_wind"]) is bool,
            "Unknown job options",
        )
        ref = job["source"]
        download = source_modules(cfg)
        match = download.NAME.fullmatch(job["scan_id"])
        require(match and match[1] == job["station"], "Invalid scan ID")
        utc = timestamp(job["utc"])
        require(utc.astimezone(timezone.utc).strftime("%Y%m%d_%H%M%S") == match[2], "Scan time differs")
        if job["source_kind"] == "noaa":
            require(
                download.archive_key(ref) == ref
                and ref.split("/")[-1].removesuffix(".gz") == job["scan_id"]
                and job["source_sha256"] is None,
                "Noncanonical NOAA source",
            )
        else:
            require(
                job["source_kind"] == "local" and re.fullmatch("[a-f0-9]{64}", job["source_sha256"]),
                "Expected a checksum for a shared local source",
            )
            relative(cfg.inputs, ref)
        timestamp(job["requested_at"])
        timestamp(job["submitted_at"])
        if job["target_utc"] is not None:
            require(
                abs((timestamp(job["target_utc"]) - utc).total_seconds()) <= 300, "Target differs from scan"
            )
    except (KeyError, ValueError, TypeError, AttributeError) as exc:
        raise InvalidEvent(str(exc)) from exc


def operation(cfg, job, state, **metrics):
    base = {
        k: job[k]
        for k in ("job_id", "attempt", "scan_id", "station", "utc", "requested_at", "submitted_at", "mode")
    }
    attempt_id = digest([job["job_id"], job["attempt"]])
    execution = metrics.get("execution_id") or job["submitted_at"]
    return envelope(
        cfg,
        "processing_event",
        namespace=cfg.namespace,
        queued_at=job.get("published_at"),
        **(base | metrics),
        state=state,
        attempt_id=attempt_id,
        event_id=digest([attempt_id, execution, state]),
    )


def submit(cfg, publisher, job):
    key = job["job_id"]
    publisher.send("jobs", key, job)
    publisher.send("events", key, operation(cfg, job, "submitted"))
    return key


def sampled(cfg, start, end, minutes, night_only):
    require(start <= end and (minutes is None or minutes > 0), "Invalid sampling window")
    download = source_modules(cfg)
    from radar.context import solar_elevation

    selected = {}
    for when, key in download.discover(cfg.station, start, end):
        if night_only and solar_elevation(when, -90.6827777778, 38.6986111111) >= -0.833:
            continue
        identity = (key.rsplit("/", 1)[-1].removesuffix(".gz") if minutes is None
                    else int(when.timestamp()) // (minutes * 60))
        selected.setdefault(identity, key)
    return selected


def discover(cfg, publisher, minutes, night_only, wind, *, once=False, submitted_slot=None, max_catchup=None):
    require(not cfg.synthetic and (minutes is None or minutes > 0), "Invalid real discovery interval")
    pause = int(os.getenv("RADAR_DISCOVERY_POLL_S", "120"))
    overlap = int(os.getenv("RADAR_DISCOVERY_OVERLAP_MIN", "60"))
    require(pause > 0 and overlap >= (minutes or 1), "Discovery overlap must cover a sampling interval")
    cfg.root.mkdir(parents=True, exist_ok=True)
    scope = digest([cfg.topics["jobs"], minutes, night_only, wind, cfg.station, "1.2.0"])
    state = sqlite3.connect(cfg.root / "discovery.sqlite3", timeout=60)
    state.executescript("""CREATE TABLE IF NOT EXISTS slots (scope TEXT, bucket INTEGER, PRIMARY KEY(scope,bucket));
                          CREATE TABLE IF NOT EXISTS scans (scope TEXT, scan_id TEXT, PRIMARY KEY(scope,scan_id));
                          CREATE TABLE IF NOT EXISTS checkpoints (scope TEXT PRIMARY KEY, until_utc TEXT);""")
    table, column = ("scans", "scan_id") if minutes is None else ("slots", "bucket")
    try:
        while True:
            current = datetime.now(timezone.utc)
            through = current
            if minutes is not None:
                closed = int(current.timestamp()) // (minutes * 60) * (minutes * 60)
                through = datetime.fromtimestamp(closed, timezone.utc) - timedelta(microseconds=1)
            end = through
            row = state.execute("SELECT until_utc FROM checkpoints WHERE scope=?", (scope,)).fetchone()
            checkpoint = timestamp(row[0]) if row else end
            if max_catchup:
                checkpoint = max(checkpoint, end - max_catchup)
            start = checkpoint - timedelta(minutes=overlap)
            end = min(end, checkpoint + timedelta(days=1))
            try:
                selected = sampled(cfg, start, end, minutes, night_only)
            except (URLError, TimeoutError, ConnectionError) as exc:
                if once:
                    raise
                logging.warning("NOAA listing failed; resuming at %s in %ss: %s", start, pause, exc)
                time.sleep(pause)
                continue
            submitted = 0
            candidates = reversed(selected.items()) if minutes is None else selected.items()
            for slot, key in candidates:
                with state:
                    state.execute("BEGIN IMMEDIATE")
                    if state.execute(
                        f"SELECT 1 FROM {table} WHERE scope=? AND {column}=?", (scope, slot)
                    ).fetchone():
                        continue
                    job = make_job(cfg, key, mode="live", wind=wind)
                    if submitted_slot is None or not submitted_slot(job["scan_id"]):
                        publisher.send(
                            "events", job["job_id"], operation(cfg, job, "discovered", discovered_at=now(), source=key)
                        )
                        submit(cfg, publisher, job)
                        submitted += 1
                    state.execute(f"INSERT INTO {table} VALUES (?,?)", (scope, slot))
            with state:
                state.execute("INSERT OR REPLACE INTO checkpoints VALUES (?,?)", (scope, end.isoformat()))
            logging.info("discovery_through=%s candidates=%d submitted=%d", end, len(selected), submitted)
            if once:
                return submitted
            if end >= through:
                time.sleep(pause)
    finally:
        state.close()


def scientific_call(cfg, job):
    from .diagnostics import ProcessUsage

    cfg.root.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=cfg.root, prefix=".request-") as directory:
        request, reply = Path(directory) / "request.json", Path(directory) / "reply.json"
        request.write_text(json.dumps(job), encoding="utf-8")
        python = os.getenv("RADAR_PYTHON", sys.executable)
        child_env = dict(
            os.environ,
            RADAR_ARTIFACT_ROOT=str(cfg.root),
            RADAR_RAW_CACHE=str(cfg.cache),
            RADAR_PROCESSOR_DIR=str(cfg.processor),
            RADAR_INPUT_ROOT=str(cfg.inputs),
            RADAR_FIXTURE_DIR=str(cfg.fixtures),
        )
        command = [python, "-m", "radar_stream.native", str(request), str(reply)]
        opts = (
            {"start_new_session": True}
            if os.name != "nt"
            else {"creationflags": subprocess.CREATE_NEW_PROCESS_GROUP}
        )
        proc = subprocess.Popen(command, cwd=REPO, env=child_env, **opts)
        def interrupt(signum, frame):
            raise KeyboardInterrupt

        handlers = {}
        if os.name != "nt" and os.getenv("RADAR_STORAGE_MODE") == "persistent":
            handlers = {s: signal.signal(s, interrupt) for s in (signal.SIGTERM, signal.SIGINT)}
        usage = ProcessUsage(proc.pid)
        deadline = time.monotonic() + cfg.timeout
        try:
            while True:
                usage.sample()
                try:
                    status = proc.wait(timeout=max(0,min(1,deadline-time.monotonic())))
                    break
                except subprocess.TimeoutExpired:
                    if time.monotonic() >= deadline:
                        raise
        except (subprocess.TimeoutExpired, KeyboardInterrupt) as exc:
            if os.name == "nt":
                subprocess.run(["taskkill", "/PID", str(proc.pid), "/T", "/F"], check=False)
            else:
                try:
                    os.killpg(proc.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
            proc.wait()
            if isinstance(exc, KeyboardInterrupt):
                raise
            return {
                "failure": f"Scientific job exceeded {cfg.timeout}s",
                "stage": "timeout",
                "retryable": True,
                **usage.fields(),
            }
        finally:
            for sig, handler in handlers.items():
                signal.signal(sig, handler)
        if status != 0 or not reply.exists():
            return {
                "failure": f"Scientific subprocess exited {status} without a response",
                "stage": "runtime",
                "retryable": True,
                **usage.fields(),
            }
        response = json.loads(reply.read_bytes())
        if "job_id" in job:
            response.update(usage.fields())
        return response


def check_worker_runtime(cfg):
    try:
        status = scientific_call(cfg, {"task": "check"})
    except OSError as exc:
        raise RuntimeError(f"Cannot start the scientific Python. Check RADAR_PYTHON: {exc}") from exc
    if "failure" in status:
        raise RuntimeError(
            f"Radar worker setup failed: {status['failure']}. See 'Process real NOAA scans' in README.md."
        )


def work(cfg, publisher, job):
    check_job(cfg, job)
    key = job["job_id"]
    from .diagnostics import worker_id
    identity = worker_id()
    start = now()
    clock = time.monotonic()
    execution = dict(worker_id=identity, started_at=start, execution_id=digest([key, identity, start]))
    publisher.send("events", key, operation(cfg, job, "started", **execution))
    logging.info(
        "state=started worker=%s scan=%s job=%s attempt=%s", identity, job["scan_id"], key, job["attempt"]
    )
    result = scientific_call(cfg, dict(job, **execution))
    processed_at = now()
    resources = {key: result.pop(key) for key in ("peak_tree_rss_bytes","cpu_time_s","sampled_processes")
                 if key in result}
    if "failure" in result:
        metrics = dict(
            **execution,
            **resources,
            processed_at=processed_at,
            finished_at=now(),
            elapsed_s=time.monotonic() - clock,
            processing_status="technical_failure",
            stage=result["stage"],
            error=result["failure"],
        )
        publisher.send("events", key, operation(cfg, job, "failed_attempt", **metrics))
        logging.warning(
            "state=failed_attempt job=%s attempt=%s stage=%s error=%s",
            key,
            job["attempt"],
            result["stage"],
            result["failure"],
        )
        if result["retryable"] and job["attempt"] < cfg.attempts:
            publisher.send(
                "events",
                key,
                operation(cfg, job, "retry_scheduled", next_attempt=job["attempt"] + 1, **metrics),
            )
            publisher.send("jobs", key, dict(job, attempt=job["attempt"] + 1, published_at=now()))
        else:
            publisher.send("events", key, operation(cfg, job, "terminal_failure", **metrics))
            publisher.send(
                "dead",
                key,
                envelope(cfg, "dead_letter", job=job, reason=result["failure"], stage=result["stage"]),
            )
        return
    metrics = result.pop("operation")
    metrics.pop("synthetic", None)
    delivery = envelope(cfg, "radar_result", execution_id=execution["execution_id"], namespace=cfg.namespace, **result)
    publisher.send("results", result["result_id"], delivery)
    metrics.update(execution, **resources, stage="result_delivered", processed_at=processed_at,
                   result_published_at=delivery["published_at"], finished_at=now(), elapsed_s=time.monotonic() - clock)
    publisher.send("events", key, operation(cfg, job, "completed", **metrics))
    logging.info(
        "state=completed worker=%s result=%s cached=%s seconds=%.2f",
        identity,
        result["result_id"],
        metrics["cached"],
        metrics["elapsed_s"],
    )

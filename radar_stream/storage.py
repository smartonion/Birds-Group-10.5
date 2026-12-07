"""Database-independent dispatch and an idempotent local receipt index."""

import hashlib
import importlib
import json
import logging
import os
import sqlite3

from .bus import InvalidEvent
from .common import ArtifactError, Artifacts, relative
from .contracts import (
    GRID_SHA256,
    require,
    timestamp,
    validate_bundle,
    validate_grid,
    validate_lighting,
    validate_wind,
)


class FilePersistence:
    """A small transactional index over immutable JSON artifacts; no second spatial database."""

    def __init__(self, cfg):
        self.synthetic = cfg.synthetic
        self.artifacts = Artifacts(cfg.root)
        cfg.root.mkdir(parents=True, exist_ok=True)
        self.db = sqlite3.connect(cfg.root / f"{cfg.dataset}-receipts.sqlite3", timeout=30)
        self.db.execute("""CREATE TABLE IF NOT EXISTS receipts
            (kind TEXT, identity TEXT, artifact TEXT NOT NULL, row_index INTEGER,
             PRIMARY KEY (kind, identity))""")

    def record(self, kind, identity, ref, *, keep_existing=False):
        sql = "INSERT OR IGNORE" if keep_existing else "INSERT OR REPLACE"
        self.db.execute(
            sql + " INTO receipts (kind, identity, artifact) VALUES (?,?,?)",
            (kind, json.dumps(identity, separators=(",", ":")), ref["artifact_ref"]),
        )

    def persist_grid(self, cells, boundaries):
        grid = dict(cells=cells, boundaries=boundaries)
        validate_grid(grid)
        ref = self.artifacts.put("grid", grid)
        with self.db:
            self.record("grid", ref["sha256"], ref)

    def persist_radar_result(self, bundle):
        validate_bundle(bundle, self.synthetic)
        ref = self.artifacts.put("result", bundle)
        rid = bundle["radar_scan"]["result_id"]
        with self.db:
            wind = bundle["wind_profile"]
            self.record("result", rid, ref, keep_existing=not (wind and wind.get("wind_id")))
            if wind and wind.get("wind_id"):
                self.record("wind", [rid, wind["wind_id"]], ref)

    def persist_lighting(self, bundle):
        ref = self.artifacts.put("lighting", bundle)
        with self.db:
            period = [bundle["station"],bundle["period_kind"],bundle["period"]]
            old = json.dumps(period,separators=(",",":"))
            legacy = self.db.execute("SELECT artifact FROM receipts WHERE kind='lighting' AND identity=?", (old,)).fetchone()
            if legacy:
                path = legacy[0]
                previous = self.artifacts.get("lighting", dict(artifact_ref=path,sha256=path.split("/")[-1].split(".")[0]))
                new = json.dumps(period+[previous["product"],previous["collection"]],separators=(",",":"))
                self.db.execute("UPDATE receipts SET identity=? WHERE kind='lighting' AND identity=?", (new,old))
            self.record("lighting", period+[bundle["product"],bundle["collection"]], ref)

    def persist_wind(self, wind):
        ref = self.artifacts.put("wind",wind)
        with self.db:
            self.record("wind_profile",[wind["result_id"],wind["wind_id"]],ref)

    def persist_processing_event(self, event):
        ref = self.artifacts.put("operation", event)
        with self.db:
            self.record("operation", event["event_id"], ref)

    def persist_historical_summary(self, summary):
        ref = self.artifacts.put("history", summary)
        key = [summary[k] for k in ("station", "solar_period", "period_kind", "period")]
        key.append(summary.get("config_id", "fixture-v1"))
        with self.db:
            self.record("history", key, ref)


def backend(cfg):
    name = os.getenv("RADAR_PERSISTENCE", "file")
    if name == "file":
        return FilePersistence(cfg)
    module, separator, factory = name.partition(":")
    if not separator or not module or not factory:
        raise ValueError("RADAR_PERSISTENCE must be file or importable_module:factory")
    return getattr(importlib.import_module(module), factory)(cfg)


def verify_native(root, scan):
    rid = scan["result_id"]
    ref = scan["native_manifest_ref"]
    require(ref == f"native/{rid}/result.json", "Unexpected native manifest reference")
    path = relative(root, ref)
    try:
        raw = path.read_bytes()
        sha = hashlib.sha256(raw).hexdigest()
        if (
            sha != scan["native_manifest_sha256"]
            or sha != relative(path.parent, "result.sha256").read_text().strip()
        ):
            raise ArtifactError(f"Native manifest checksum mismatch: {ref}")
        manifest = json.loads(raw)
        if not all(manifest[k] == scan[k] for k in ("result_id", "scan_id", "utc", "station")):
            raise ArtifactError(f"Native identity mismatch: {ref}")
        for name, receipt in manifest["artifacts"].items():
            source = relative(path.parent, name)
            if (
                source.stat().st_size != receipt["bytes"]
                or hashlib.sha256(source.read_bytes()).hexdigest() != receipt["sha256"]
            ):
                raise ArtifactError(f"Native artifact checksum mismatch: {rid}/{name}")
    except (OSError, TypeError, KeyError, ValueError) as exc:
        raise ArtifactError(f"Cannot verify {ref}: {exc}") from exc


class Storage:
    def __init__(self, cfg, artifacts, persistence):
        self.cfg = cfg
        self.artifacts = artifacts
        self.persistence = persistence
        self.grids = {}

    def __call__(self, event):
        # Resolve and check input first. Backend and filesystem failures must escape without an offset commit.
        kind = event["event_type"]
        p = self.persistence
        grid = None
        try:
            require(
                event["dataset"] == self.cfg.dataset and event["synthetic"] is self.cfg.synthetic,
                "Incompatible dataset",
            )
            if kind in ("radar_result", "grid_lighting"):
                receipt = event["grid"]
                require(receipt["sha256"] == GRID_SHA256, "Unknown canonical grid geometry")
                info = self.artifacts.path("grid", receipt).stat()
                version = (info.st_size, info.st_mtime_ns)
                if self.grids.get(receipt["sha256"]) != version:
                    grid = self.artifacts.get("grid", receipt)
                    validate_grid(grid)
            if kind == "grid_lighting":
                body = self.artifacts.get("lighting", event)
                validate_lighting(body, self.cfg.synthetic)
                action = p.persist_lighting
            elif kind == "wind_profile":
                body = self.artifacts.get("wind",event)
                validate_wind(body,self.cfg.synthetic)
                require(body["result_id"]==event["result_id"],"Wind result mismatch")
                action = p.persist_wind
            elif kind == "radar_result":
                body = self.artifacts.get("result", event)
                validate_bundle(body, self.cfg.synthetic)
                scan = body["radar_scan"]
                require(
                    all(event[k] == scan[k] for k in ("result_id", "scan_id", "station", "utc")),
                    "Result notification differs from bundle",
                )
                require(body["processing_job"]["job_id"] == event["job_id"], "Processing job mismatch")
                if not self.cfg.synthetic:
                    verify_native(self.cfg.root, scan)
                action = p.persist_radar_result
            elif kind == "processing_event":
                require(
                    event.get("event_id")
                    and event.get("job_id")
                    and event.get("station") == "KLSX"
                    and event.get("state")
                    in (
                        "submitted",
                        "discovered",
                        "started",
                        "completed",
                        "failed_attempt",
                        "retry_scheduled",
                        "terminal_failure",
                    ),
                    "Incomplete event",
                )
                timestamp(event["utc"])
                body, action = event, p.persist_processing_event
            elif kind == "historical_summary":
                body = self.artifacts.get("history", event)
                require(
                    body["synthetic"] is self.cfg.synthetic
                    and body["station"] == "KLSX"
                    and all(body[k] for k in ("period", "period_kind", "solar_period")),
                    "Invalid historical summary",
                )
                require(
                    self.cfg.synthetic
                    or body.get("config_id")
                    and body["analysis_id"] == event["analysis_id"],
                    "Missing or mismatched analytical configuration",
                )
                action = p.persist_historical_summary
            else:
                raise ValueError("Unknown storage action")
        except (ValueError, TypeError, KeyError, AttributeError, IndexError) as exc:
            raise InvalidEvent(str(exc)) from exc
        if grid is not None:
            p.persist_grid(grid["cells"], grid["boundaries"])
            self.grids[receipt["sha256"]] = version
        if kind == "radar_result" and event.get("execution_id") and hasattr(p, "persist_radar_delivery"):
            p.persist_radar_delivery(body, event)
        else:
            action(body)
        if kind == "radar_result":
            logging.info(
                "persisted result=%s utc=%s dataset=%s", event["result_id"], event["utc"], event["dataset"]
            )

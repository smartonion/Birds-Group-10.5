"""Shared settings, portable references and immutable artifacts."""

import gzip
import hashlib
import json
import os
import re
import tempfile
from datetime import datetime, timezone
from pathlib import Path, PureWindowsPath

REPO = Path(__file__).resolve().parents[1]
TOPICS = {
    "jobs": "radar.jobs",
    "results": "radar.results",
    "events": "processing.events",
    "dead": "radar.dead_letter",
}


def now():
    return datetime.now(timezone.utc).isoformat()


def encode(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


def digest(value):
    return hashlib.sha256(encode(value)).hexdigest()


def relative(root, ref):
    if not isinstance(ref, str) or not ref or any(c in ref for c in ("\\", ":", "\x00")):
        raise ValueError("Expected a portable relative artifact reference")
    if PureWindowsPath(ref).drive or any(p in ("", ".", "..") for p in ref.split("/")):
        raise ValueError("Invalid path component in reference")
    path = (root / ref).resolve()
    if root.resolve() not in path.parents:
        raise ValueError("Reference escapes configured root")
    return path


def sync_dir(directory):
    if os.name == "posix":
        fd = os.open(directory, os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)


def atomic(path, data):
    missing = []
    for directory in path.parents:
        if directory.exists():
            break
        missing.append(directory)
    path.parent.mkdir(parents=True, exist_ok=True)
    for directory in reversed(missing):
        sync_dir(directory.parent)
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as stream:
        temp = Path(stream.name)
        try:
            stream.write(data)
            stream.flush()
            os.fsync(stream.fileno())
        except BaseException:
            stream.close()
            temp.unlink(missing_ok=True)
            raise
    try:
        # Concurrent writers to a content-addressed path have the same uncompressed bytes.
        os.replace(temp, path)
        sync_dir(path.parent)
    finally:
        temp.unlink(missing_ok=True)


class Settings:
    def __init__(self):
        self.dataset = os.getenv("RADAR_DATASET", "fixture")
        if self.dataset not in ("fixture", "real"):
            raise ValueError("RADAR_DATASET must be fixture or real")
        self.synthetic = self.dataset == "fixture"
        self.station = os.getenv("RADAR_STATION", "KLSX").upper()
        if self.station != "KLSX":
            raise ValueError("The installed normalized grids and validated clutter mask cover KLSX only")
        self.namespace = os.getenv("RADAR_NAMESPACE", f"klsx.{self.dataset}")
        if not re.fullmatch(r"[A-Za-z0-9_-]+(?:[.][A-Za-z0-9_-]+)*", self.namespace):
            raise ValueError("Invalid Kafka namespace")
        self.topics = {
            role: os.getenv(f"RADAR_TOPIC_{role.upper()}", f"{self.namespace}.{suffix}")
            for role, suffix in TOPICS.items()
        }
        if len(set(self.topics.values())) != len(TOPICS):
            raise ValueError("Each topic needs a distinct name")
        self.brokers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
        self.root = Path(os.getenv("RADAR_ARTIFACT_ROOT", REPO / ".radar-local")).resolve()
        self.fixtures = Path(os.getenv("RADAR_FIXTURE_DIR", REPO / "radar_data")).resolve()
        self.processor = Path(os.getenv("RADAR_PROCESSOR_DIR", REPO / "radar_processing")).resolve()
        self.cache = Path(os.getenv("RADAR_RAW_CACHE", self.root / "raw")).resolve()
        self.inputs = Path(os.getenv("RADAR_INPUT_ROOT", self.root / "inputs")).resolve()
        self.timeout = int(os.getenv("RADAR_JOB_TIMEOUT_S", "1800"))
        self.attempts = int(os.getenv("RADAR_MAX_ATTEMPTS", "3"))
        if self.timeout <= 0 or self.attempts <= 0:
            raise ValueError("Timeout and attempt limit must be positive")

    def group(self, role):
        return os.getenv(f"RADAR_{role.upper()}_GROUP", f"{self.namespace}.{role}")


class ArtifactError(RuntimeError):
    """A publication may be repaired or remounted; leave its offset open."""


class Artifacts:
    def __init__(self, root):
        self.root = Path(root).resolve()

    def put(self, kind, data):
        raw = encode(data)
        sha = hashlib.sha256(raw).hexdigest()
        ref = f"objects/{kind}/{sha}.json.gz"
        receipt = {"artifact_ref": ref, "sha256": sha}
        path = relative(self.root, ref)
        if path.exists():
            self.get(kind, receipt)
        else:
            atomic(path, gzip.compress(raw, compresslevel=3, mtime=0))
        return receipt

    def path(self, kind, receipt):
        sha = receipt["sha256"]
        if not isinstance(sha, str) or not re.fullmatch("[0-9a-f]{64}", sha):
            raise ValueError("Invalid artifact checksum")
        ref = receipt["artifact_ref"]
        if ref != f"objects/{kind}/{sha}.json.gz":
            raise ValueError("Artifact path does not match its type and checksum")
        return relative(self.root, ref)

    def get(self, kind, receipt):
        path = self.path(kind, receipt)
        ref, sha = receipt["artifact_ref"], receipt["sha256"]
        try:
            with gzip.open(path, "rb") as stream:
                raw = stream.read()
            if hashlib.sha256(raw).hexdigest() != sha:
                raise ArtifactError(f"Artifact checksum mismatch: {ref}")
            return json.loads(raw)
        except (OSError, EOFError, ValueError) as exc:
            raise ArtifactError(f"Cannot read {ref}: {exc}") from exc


def envelope(cfg, event_type, **fields):
    if event_type == "processing_event":
        from .observatory import job_fields
        fields.update(job_fields(fields))
    return dict(
        schema_version="1.0",
        event_type=event_type,
        dataset=cfg.dataset,
        synthetic=cfg.synthetic,
        published_at=now(),
        **fields,
    )

"""Application diagnostics for the KLSX pipeline."""
import logging
import os
import shutil
import socket
import threading
import time
from contextlib import contextmanager
from pathlib import Path

import psutil
import psycopg
from psycopg.types.json import Jsonb

from database.radar_store import connect
from .bus import lag

INTERVAL = 20
WORKER_RESERVE = 1536 * 1024**2


def windows_commit_available():
    if os.name != "nt":
        return None
    import ctypes
    from ctypes import wintypes

    class MemoryStatus(ctypes.Structure):
        _fields_ = [("length", wintypes.DWORD), ("load", wintypes.DWORD)] + [
            (field, ctypes.c_ulonglong) for field in
            ("total_physical", "available_physical", "total_commit", "available_commit",
             "total_virtual", "available_virtual", "extended_virtual")
        ]

    memory = MemoryStatus()
    memory.length = ctypes.sizeof(memory)
    if not ctypes.windll.kernel32.GlobalMemoryStatusEx(ctypes.byref(memory)):
        raise ctypes.WinError()
    return memory.available_commit


def linux_memory_available():
    if not Path("/proc/meminfo").is_file():
        return None
    available = psutil.virtual_memory().available
    for limit_path, used_path in (("/sys/fs/cgroup/memory.max", "/sys/fs/cgroup/memory.current"),
                                  ("/sys/fs/cgroup/memory/memory.limit_in_bytes",
                                   "/sys/fs/cgroup/memory/memory.usage_in_bytes")):
        try:
            available = min(available, int(Path(limit_path).read_text()) - int(Path(used_path).read_text()))
        except (OSError, ValueError):
            continue
    return max(available, 0)


def pause_reason(free_bytes):
    if free_bytes < int(os.getenv("RADAR_MIN_FREE_DISK_MIB", "1536")) * 1024**2:
        return "low artifact disk space"
    available = windows_commit_available()
    reserve = int(os.getenv("RADAR_MIN_FREE_MEMORY_MIB", "3072")) * 1024**2
    if available is not None and available < reserve:
        return "low Windows commit available for inference"
    if os.name != "nt":
        available = linux_memory_available()
        if available is not None and available < reserve:
            return "low available host or worker-container memory for inference"
    return None


def worker_id():
    return os.getenv("RADAR_WORKER_ID") or f"{socket.gethostname()}-{os.getpid()}"


class ProcessUsage:
    """Sample simultaneous RSS and cumulative user + system CPU by process lifetime."""
    def __init__(self, pid):
        self.pid = pid
        self.cpu = {}
        self.peak = None

    def sample(self):
        try:
            root = psutil.Process(self.pid)
            tree = [root, *root.children(recursive=True)]
        except (psutil.Error, OSError):
            return
        rss = 0
        seen = False
        for proc in tree:
            try:
                with proc.oneshot():
                    key = (proc.pid, proc.create_time())
                    times = proc.cpu_times()
                    resident = proc.memory_info().rss
                self.cpu[key] = max(self.cpu.get(key, 0), times.user + times.system)
                rss += resident
                seen = True
            except (psutil.Error, OSError):
                continue
        if seen:
            self.peak = max(self.peak or 0, rss)

    def fields(self):
        return dict(peak_tree_rss_bytes=self.peak, cpu_time_s=sum(self.cpu.values()) if self.cpu else None,
                    sampled_processes=len(self.cpu) if self.cpu else None)


@contextmanager
def heartbeat(cfg):
    host = socket.gethostname()
    identity = worker_id()
    state = ("online", None, None)
    lock = threading.Lock()
    stopped = threading.Event()

    def publish():
        try:
            with connect() as db:
                db.execute("""INSERT INTO radar_worker_samples
                    (dataset,station,namespace,worker_id,host,pid,state,job_id,attempt)
                    VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
                    (cfg.dataset,cfg.station,cfg.namespace,identity,host,os.getpid(),*state))
        except psycopg.Error as exc:
            logging.warning("Worker heartbeat unavailable: %s", type(exc).__name__)

    def change(value, job=None):
        nonlocal state
        with lock:
            state = (value, job["job_id"] if job else None, job["attempt"] if job else None)
            publish()

    def tick():
        while not stopped.wait(INTERVAL):
            with lock:
                publish()

    change("online")
    thread = threading.Thread(target=tick, name="worker-heartbeat", daemon=True)
    thread.start()
    try:
        yield change
    finally:
        stopped.set()
        thread.join()
        change("offline")


def monitor(cfg):
    host = socket.gethostname()
    while True:
        try:
            with connect() as db:
                owned = db.execute("SELECT pg_try_advisory_lock(hashtextextended(%s,0))",
                                   ("live/monitor/"+cfg.namespace,)).fetchone()[0]
                if not owned:
                    logging.info("Monitor already running for %s", cfg.namespace)
                    return
                while True:
                    start = time.monotonic()
                    error = None
                    try:
                        offsets = lag(cfg)
                    except Exception as exc:
                        offsets = None
                        error = type(exc).__name__
                        logging.warning("Kafka lag unavailable: %s", error)
                    free = shutil.disk_usage(cfg.root).free
                    with db.transaction():
                        db.execute("""INSERT INTO radar_stream_samples
                            (dataset,station,namespace,host,free_bytes,inference_paused,offsets,lag_error)
                            VALUES (%s,%s,%s,%s,%s,%s,%s,%s)""",
                            (cfg.dataset,cfg.station,cfg.namespace,host,free,pause_reason(free) is not None,
                             Jsonb(offsets) if offsets is not None else None,error))
                        for table in ("radar_stream_samples","radar_worker_samples"):
                            db.execute(f"DELETE FROM {table} WHERE checked_at < now()-interval '14 days'")
                    time.sleep(max(0, INTERVAL-(time.monotonic()-start)))
        except (psycopg.OperationalError,OSError) as exc:
            logging.warning("Monitor will reconnect: %s", type(exc).__name__)
            time.sleep(INTERVAL)

"""Opt-in expiry for NOAA objects registered by this processor."""
from contextlib import contextmanager
import json
import math
import os
import shutil
from pathlib import Path
import tempfile
import time
from .download import acquire, archive_key, sha256


@contextmanager
def leased_volume(source,cache,days,lock):
    if Path(source).is_file():
        yield acquire(source,cache)
        return
    if days is not None and (not math.isfinite(days) or days<0):
        raise ValueError("Cache retention days must be finite and nonnegative")
    root=Path(cache).resolve()
    root.mkdir(parents=True,exist_ok=True)
    registry=root/".flight-cache.json"
    def records():
        return json.loads(registry.read_text()) if registry.exists() else {}
    def store(rows):
        tmp=registry.with_suffix(".tmp")
        tmp.write_text(json.dumps(rows))
        os.replace(tmp,registry)
    with tempfile.TemporaryDirectory(dir=root,prefix=".lease-") as tmp:
        with lock(root/".flight-cache.lock"):
            key=archive_key(source)
            existed=(root/key).exists()
            path,identity,reference=acquire(source,root)
            raw=Path(tmp)/path.name
            try:
                os.link(path,raw)
            except OSError:
                shutil.copyfile(path,raw)
            rows=records()
            if (days is not None and not existed) or key in rows:
                rows[key]={"time":time.time(),"sha256":identity["sha256"]}
                store(rows)
        if days is None:
            yield raw,identity,reference
            return
        try:
            yield raw,identity,reference
        finally:
            with lock(root/".flight-cache.lock"):
                rows=records()
                for key,entry in list(rows.items()):
                    path=(root/archive_key(key)).resolve()
                    if root not in path.parents or time.time()-entry["time"]<days*86400:
                        continue
                    if path.is_file() and sha256(path)==entry["sha256"]:
                        path.unlink()
                    rows.pop(key)
                store(rows)


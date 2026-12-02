"""NOAA Archive II acquisition and content-derived volume identity."""
import argparse
import bz2
import gzip
import hashlib
import json
import os
import re
import shutil
import struct
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
from datetime import datetime, timedelta, timezone
from pathlib import Path

BUCKET = "unidata-nexrad-level2"
BASE = f"https://{BUCKET}.s3.amazonaws.com/"
NAME = re.compile(r"([A-Z][A-Z0-9]{3})(\d{8}_\d{6})_V(\d{2})(?:\.gz)?")
UTC = timezone.utc


def utc(value):
    dt = datetime.fromisoformat(value.replace("Z", "+00:00")) if isinstance(value, str) else value
    if dt.tzinfo is None:
        raise ValueError("Timestamp requires an explicit UTC offset")
    return dt.astimezone(UTC)


def iso(dt):
    return dt.isoformat().replace("+00:00", "Z")


def sha256(path):
    with Path(path).open("rb") as f:
        h = hashlib.sha256()
        for block in iter(lambda: f.read(1024*1024), b""):
            h.update(block)
        return h.hexdigest()


def archive_key(ref):
    text = str(ref)
    for prefix in (BASE, f"s3://{BUCKET}/"):
        if text.startswith(prefix):
            text = text[len(prefix):]
            break
    parts = text.split("/")
    match = NAME.fullmatch(parts[-1])
    if not match or len(parts) != 5:
        raise ValueError(f"Invalid NOAA archive reference: {ref}")
    station, stamp, _ = match.groups()
    date = datetime.strptime(stamp, "%Y%m%d_%H%M%S")
    if parts[:4] != [date.strftime("%Y"), date.strftime("%m"), date.strftime("%d"), station]:
        raise ValueError("Archive date or station differs from object name")
    return text


def inspect_volume(path, expected_name=None):
    """Validate modern bzip2-framed AR2V data, including each block CRC and the final frame."""
    path = Path(path)
    with path.open("rb") as probe:
        compressed = probe.read(2) == b"\x1f\x8b"
    opener = gzip.open if compressed else open
    with opener(path, "rb") as f:
        header = f.read(24)
        if len(header) != 24 or not re.fullmatch(rb"AR2V\d{4}\.\d{3}", header[:12]):
            raise ValueError("Expected a modern NOAA AR2V Level II volume header")
        day, ms, site = struct.unpack(">II4s", header[12:])
        station = site.decode("ascii")
        if not re.fullmatch(r"[A-Z][A-Z0-9]{3}", station) or not 1 <= day <= 100000 or ms >= 86400000:
            raise ValueError("Invalid Level II station or timestamp")
        station_time = datetime(1970,1,1,tzinfo=UTC) + timedelta(days=day-1,milliseconds=ms)
        stamp = station_time.replace(microsecond=0)
        canonical = f"{station}{stamp:%Y%m%d_%H%M%S}_V{int(header[4:8]):02d}"
        for name in (path.name, expected_name):
            if name and (expected_name == name or NAME.fullmatch(name)) and name.removesuffix(".gz") != canonical:
                raise ValueError(f"Archive identity differs from header: {name} versus {canonical}")
        frames = 0
        while True:
            word = f.read(4)
            if len(word) != 4:
                raise ValueError("Missing final Level II frame")
            length, = struct.unpack(">i", word)
            if not 0 < abs(length) <= 64*1024*1024:
                raise ValueError("Unsupported or invalid Level II block length")
            block = f.read(abs(length))
            if len(block) != abs(length):
                raise ValueError("Truncated Level II frame")
            decoder = bz2.BZ2Decompressor()
            decoded = decoder.decompress(block, max_length=64*1024*1024)
            if not decoded or not decoder.eof or decoder.unused_data:
                raise ValueError("Invalid Level II bzip2 frame")
            frames += 1
            if length < 0:
                if frames < 2 or f.read(1):
                    raise ValueError("Incomplete or trailing Level II data")
                break
    return dict(scan_id=canonical, station=station, utc=iso(stamp), header_utc=iso(station_time),
                bytes=path.stat().st_size, sha256=sha256(path), frames=frames, gzip=compressed)


def fetch(url, consumer):
    for attempt in range(3):
        try:
            with urllib.request.urlopen(url, timeout=45) as response:
                return consumer(response)
        except (urllib.error.URLError, TimeoutError, ConnectionError, EOFError) as exc:
            if isinstance(exc, urllib.error.HTTPError) and exc.code not in (408,429,500,502,503,504):
                raise
            if attempt == 2:
                raise
            time.sleep(2**attempt)


def discover(station, start, end):
    """List complete volume objects in an inclusive UTC window, with pagination."""
    start, end = utc(start), utc(end)
    if not re.fullmatch(r"[A-Z][A-Z0-9]{3}", station) or end < start:
        raise ValueError("Invalid station or reversed window")
    day = start.date()
    found = []
    while day <= end.date():
        params = {"list-type":"2","prefix":f"{day:%Y/%m/%d}/{station}/{station}{day:%Y%m%d}_"}
        while True:
            xml = fetch(BASE+"?"+urllib.parse.urlencode(params),lambda response: ET.parse(response).getroot())
            for key in xml.findall("{*}Contents/{*}Key"):
                m = NAME.fullmatch(key.text.split("/")[-1])
                if m and m[1] == station:
                    when = datetime.strptime(m[2],"%Y%m%d_%H%M%S").replace(tzinfo=UTC)
                    if start <= when <= end:
                        found.append((when,archive_key(key.text)))
            if xml.findtext("{*}IsTruncated") != "true":
                break
            params["continuation-token"] = xml.findtext("{*}NextContinuationToken")
            if not params["continuation-token"]:
                raise ValueError("Truncated archive listing without continuation token")
        day += timedelta(days=1)
    return sorted(found)


def closest(station, target, max_seconds=300):
    target = utc(target)
    window = timedelta(seconds=max_seconds)
    candidates = discover(station, target-window, target+window)
    if not candidates:
        raise LookupError("No radar volume within the requested time window")
    when,key = min(candidates, key=lambda entry: abs(entry[0]-target))
    return {"input":BASE+key,"target":iso(target),"offset_seconds":(when-target).total_seconds()}


def acquire(ref, cache):
    """Return a validated local file, its identity and the persistent source reference."""
    if Path(ref).is_file():
        path = Path(ref).resolve()
        return path, inspect_volume(path), str(path)
    key = archive_key(ref)
    final = Path(cache).resolve()/key
    final.parent.mkdir(parents=True,exist_ok=True)
    if final.exists():
        return final, inspect_volume(final,final.name), BASE+key
    with tempfile.TemporaryDirectory(dir=final.parent) as tmp:
        part = Path(tmp)/"volume.part"
        def download(response):
            with part.open("wb") as out:
                shutil.copyfileobj(response,out)
            expected = response.headers.get("Content-Length")
            if expected and part.stat().st_size != int(expected):
                raise EOFError("Incomplete archive transfer")
        fetch(BASE+key,download)
        identity = inspect_volume(part,final.name)
        # Link publication never replaces a competing writer's valid object.
        try:
            os.link(part,final)
        except FileExistsError:
            if sha256(final) != identity["sha256"]:
                raise ValueError("Concurrent archive objects differ")
    return final, identity, BASE+key


if __name__ == "__main__":
    cli = argparse.ArgumentParser()
    cli.add_argument("station")
    cli.add_argument("start")
    cli.add_argument("end",nargs="?")
    cli.add_argument("--max-seconds",type=int,default=300)
    args = cli.parse_args()
    print(json.dumps([BASE+k for _,k in discover(args.station,args.start,args.end)] if args.end
                     else closest(args.station,args.start,args.max_seconds),indent=2))


"""Process a single modern NEXRAD Level II volume on a CPU worker."""
import argparse
from contextlib import contextmanager, ExitStack
import csv
from datetime import timedelta
from functools import lru_cache
import hashlib
import json
import logging
import math
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import time
import uuid

from .download import acquire, sha256, utc
from .context import grid_id, observation_time
from .quality import summarize
from .retention import leased_volume
from datetime import datetime, timezone as utc_zone
from jsonschema import Draft202012Validator, FormatChecker

HERE = Path(__file__).resolve().parent
VERSION = "1.2.0"
SCHEMA = "1.2"
MODEL_HASH = "4658d1921cd408c98039933593904a4735c504b54e2e70522db0d36e93aaa35b"
UNITS = {"VIR":"cm2/km2","vir":"cm2/km2","rtr":"cm2/km/h","ff":"m/s","dd":"degrees clockwise from north, towards",
         "u":"m/s east","v":"m/s north","height":"m above sea level","R":"ratio","overlap":"fraction",
         "eta_sum":"sum of sweep eta, cm2/km3","eta_sum_expected":"sum of sweep eta, cm2/km3",
         "support":"number of usable sweeps","distance_km":"km"}


def read_json(path):
    return json.loads(Path(path).read_text(encoding="utf-8"))


def write_json(path, obj):
    Path(path).write_text(json.dumps(obj,indent=2,allow_nan=False)+"\n",encoding="utf-8")


def digest(obj):
    return hashlib.sha256(json.dumps(obj,sort_keys=True,separators=(",",":"),allow_nan=False).encode()).hexdigest()


def rscript():
    configured = os.environ.get("RADAR_RSCRIPT")
    if configured:
        path = shutil.which(configured)
    else:
        path = shutil.which("Rscript")
        if not path and os.name=="nt":
            paths = sorted((Path(os.environ["ProgramFiles"])/"R").glob("R-*/bin/Rscript.exe"))
            path = str(paths[-1]) if paths else None
    if not path:
        raise RuntimeError("Rscript is unavailable. Set RADAR_RSCRIPT to its executable.")
    return path


def invoke(mode, args, directory, temp, log):
    env = dict(os.environ,TMPDIR=str(temp),TMP=str(temp),TEMP=str(temp),TZ="UTC")
    with Path(log).open("w",encoding="utf-8") as stream:
        try:
            script = temp/"worker.R" if mode=="process" else HERE/"worker.R"
            subprocess.run([rscript(),"--vanilla",str(script),mode,*map(str,args)],
                           cwd=directory,env=env,stdout=stream,stderr=subprocess.STDOUT,check=True,timeout=1800)
        except (subprocess.CalledProcessError, subprocess.TimeoutExpired) as exc:
            tail = Path(log).read_text(errors="replace").splitlines()[-12:]
            if isinstance(exc, subprocess.TimeoutExpired):
                reason = f"timed out after {exc.timeout}s"
            else:
                code = exc.returncode
                reason = f"exited with {code}"
                if os.name == "nt" and code & 0x80000000:
                    reason += f" (0x{code & 0xffffffff:08X})"
            error = RuntimeError(f"R {mode} {reason}: "+"\n".join(tail))
            error.stage = "R_"+mode
            error.worker_log = Path(log).read_bytes()[-65536:].decode(errors="replace")
            raise error from exc


@lru_cache(maxsize=12)
def _file_hash(path, size, modified_ns):
    return sha256(path)


def fingerprint(path):
    path = Path(path)
    stat = path.stat()
    return _file_hash(str(path),stat.st_size,stat.st_mtime_ns)


def environment():
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        invoke("env",[root/"env.json"],root,root,root/"env.log")
        runtime = read_json(root/"env.json")
    paths = {key:runtime.pop(key) for key in ("model","torch","mistnet")}
    runtime["sha256"] = {key:fingerprint(p) for key,p in paths.items()}
    if runtime["sha256"]["model"] != MODEL_HASH:
        raise ValueError("MistNet model checksum differs from the validated weights")
    return runtime, paths["model"]


def configuration(overrides=None):
    cfg = read_json(HERE/"config.json")
    # Changing profile geometry requires a new validated processor version.
    allowed = {"min_range_km","max_range_km","min_overlap","max_adjustment","minimum_usable_cells","aggregate_6km"}
    for key,value in (overrides or {}).items():
        if key not in allowed:
            raise ValueError(f"Unsupported configuration override: {key}")
        if key=="aggregate_6km":
            if type(value) is not bool:
                raise ValueError("aggregate_6km must be boolean")
        elif type(value) not in (int,float) or not math.isfinite(value):
            raise ValueError(f"Expected a finite number for {key}")
        cfg[key] = value
    if not (0<=cfg["min_range_km"]<cfg["max_range_km"]<=cfg["half_width_m"]/1000 and
            0<=cfg["min_overlap"]<=1 and cfg["max_adjustment"]>=0 and
            type(cfg["minimum_usable_cells"]) is int and cfg["minimum_usable_cells"]>=1):
        raise ValueError("Invalid range, overlap, adjustment or cell threshold")
    return cfg


def mask_asset(station, selection):
    if selection=="auto":
        selection = HERE/"assets"/(station+".json")
        if not selection.is_file():
            selection = None
    if selection is None:
        return None, {"status":"unavailable","station":station}
    asset = Path(selection).resolve()
    meta = read_json(asset)
    if meta["station"]!=station:
        raise ValueError("Clutter mask station mismatch")
    path = asset.parent/meta["file"]
    if sha256(path)!=meta["sha256"]:
        raise ValueError("Clutter mask checksum mismatch")
    return str(path), {"status":"applied","station":station,"version":meta["version"],
                       "sha256":meta["sha256"],"provenance_sha256":sha256(asset)}


def night_date(when, lon, lat):
    """Local solar evening date; leave solar transitions and polar cases unresolved."""
    solar = when+timedelta(hours=lon/15)
    gamma = 2*math.pi/365*(solar.timetuple().tm_yday-1+(solar.hour-12)/24)
    c,s = math.cos,math.sin
    eq = 229.18*(.000075+.001868*c(gamma)-.032077*s(gamma)-.014615*c(2*gamma)-.040849*s(2*gamma))
    decl = .006918-.399912*c(gamma)+.070257*s(gamma)-.006758*c(2*gamma)+.000907*s(2*gamma)-.002697*c(3*gamma)+.00148*s(3*gamma)
    lat = math.radians(lat)
    h = (c(math.radians(90.833))-s(lat)*s(decl))/(c(lat)*c(decl))
    if abs(h)>=1:
        return None,"polar"
    daylight_half = 4*math.degrees(math.acos(h))
    minutes = solar.hour*60+solar.minute+solar.second/60+eq
    dawn,dusk = 720-daylight_half,720+daylight_half
    if min(abs(minutes-dawn),abs(minutes-dusk))<=5:
        return None,"transition"
    if dawn<minutes<dusk:
        return None,"day"
    evening = solar.date()-timedelta(days=int(minutes<dawn))
    return evening.isoformat(),"night"


@contextmanager
def result_lock(path):
    path.parent.mkdir(parents=True,exist_ok=True)
    with path.open("a+b") as file:
        if file.tell()==0:
            file.write(b"0")
            file.flush()
        file.seek(0)
        if os.name=="nt":
            import msvcrt
            until = time.monotonic()+1900
            while True:
                try:
                    msvcrt.locking(file.fileno(),msvcrt.LK_NBLCK,1)
                    break
                except OSError:
                    if time.monotonic()>until:
                        raise TimeoutError("Timed out waiting for scan publication")
                    time.sleep(.25)
        else:
            import fcntl
            fcntl.flock(file,fcntl.LOCK_EX)
        yield


@lru_cache(maxsize=3)
def validator(name):
    schema = read_json(HERE/name)
    Draft202012Validator.check_schema(schema)
    return Draft202012Validator(schema, format_checker=FormatChecker())


def check_schema(obj, name):
    err = next(validator(name).iter_errors(obj),None)
    if err:
        detail = next(iter(err.context),err)
        raise ValueError(f"{name} {list(detail.absolute_path)}: {detail.message[:300]}")


def validate_result(directory, expected=None):
    """Verify a completed result against its content receipt and artifact contract."""
    directory = Path(directory)
    path = directory/"result.json"
    if sha256(path)!=(directory/"result.sha256").read_text().strip():
        raise ValueError("Result manifest checksum mismatch")
    m = read_json(path)
    schema_files={"1.0":"result.schema.json","1.1":"flight-result.schema.json","1.2":"result-v1.2.schema.json"}
    if m.get("schema_version") not in schema_files:
        raise ValueError("Unsupported result schema version")
    check_schema(m,schema_files[m["schema_version"]])
    if expected and m["result_id"]!=expected:
        raise ValueError("Result identity mismatch")
    required = {"profile.csv","regional.json","diagnostics.tif","vir_3km.tif"}
    if m["configuration"]["aggregate_6km"]:
        required.add("vir_6km.tif")
    if m.get("velocity_version"):
        required.update(("velocity.json","velocity_profile.csv","radial_cells.csv.gz"))
        velocity=read_json(directory/"velocity.json")
        if velocity.get("version")!=m["velocity_version"]:
            raise ValueError("Velocity artifact version differs from manifest")
        check_schema(velocity,"velocity-v1.1.schema.json" if velocity["version"]=="1.1" else "velocity.schema.json")
    if (m["status"] not in ("usable","insufficient") or
        set(m["artifacts"])!=required or m["scan_id"]!=m["input"]["scan_id"] or
        m["station"]!=m["input"]["station"] or m["utc"]!=m["input"]["utc"]):
        raise ValueError("Invalid result schema")
    for name,info in m["artifacts"].items():
        artifact = directory/name
        if artifact.stat().st_size!=info["bytes"] or sha256(artifact)!=info["sha256"]:
            raise ValueError(f"Corrupt artifact: {name}")
    with (directory/"profile.csv").open() as stream:
        rows = list(csv.DictReader(stream))
    if len(rows)!=m["configuration"]["layers"] or not {"eta","ff","dd","height","w"}<=rows[0].keys():
        raise ValueError("Invalid vertical profile")
    if m["regional"] != read_json(directory/"regional.json"):
        raise ValueError("Regional summary mismatch")
    return m


def _process(source, dest, cache, cfg, mask, target, expected_station, stack, velocity, zone, retention):
    started = time.monotonic()
    raw, identity, reference = stack.enter_context(leased_volume(source,cache,retention,result_lock))
    acquisition = time.monotonic()-started
    station, scan = identity["station"],identity["scan_id"]
    if expected_station and station!=expected_station:
        raise ValueError("Requested station differs from radar header")
    offset = (utc(identity["utc"])-utc(target)).total_seconds() if target else None
    if offset is not None and abs(offset)>300:
        raise ValueError("Requested target is more than five minutes from this volume")
    mask_path, mask_info = mask_asset(station,mask)
    runtime,model = environment()
    files = ["worker.R","science.R","processor.py","quality.py","download.py","context.py","result-v1.2.schema.json"]
    if velocity:
        files.extend(["velocity.R","velocity-v1.1.schema.json"])
    implementation = {name:sha256(HERE/name) for name in files}
    rid = scan+"-"+digest([VERSION,SCHEMA,identity["sha256"],cfg,mask_info,runtime,implementation,zone])[:24]
    final = dest/rid
    request = dict(source=reference,target_utc=target,offset_seconds=offset)
    with result_lock(dest/".locks"/(rid+".lock")):
        if final.exists():
            try:
                m = validate_result(final,rid)
            except (ValueError,KeyError,OSError,TypeError,IndexError):
                # Preserve a damaged publication for inspection; never consume it as a cache hit.
                final.rename(dest/(rid+".incomplete-"+uuid.uuid4().hex))
            else:
                return dict(m,manifest=str(final/"result.json"),cached=True,request=request)
        with tempfile.TemporaryDirectory(dir=dest,prefix=".job-") as tmp:
            tmp = Path(tmp)
            stage = tmp/"publish"
            stage.mkdir()
            # RSL also examines the filename; aliases and gzip inputs use the canonical scan name.
            local = tmp/scan
            if identity["gzip"]:
                import gzip
                with gzip.open(raw,"rb") as src,local.open("wb") as dst:
                    shutil.copyfileobj(src,dst)
            else:
                try:
                    os.link(raw,local)
                except OSError:
                    shutil.copyfile(raw,local)
            job = dict(config=cfg,input=str(local),utc=identity["utc"],station=station,mask=mask_path,model=model,
                       velocity=velocity,result_id=rid)
            write_json(tmp/"job.json",job)
            for name in (n for n in files if n.endswith(".R")):
                snapshot = tmp/name
                shutil.copyfile(HERE/name,snapshot)
                if sha256(snapshot)!=implementation[name]:
                    raise RuntimeError("Scientific source changed before execution")
            invoke("process",[tmp/"job.json"],stage,tmp,tmp/"process.log")
            science = read_json(stage/"science.json")
            (stage/"science.json").unlink()
            log_lines = (tmp/"process.log").read_text(errors="replace").splitlines()
            science["warnings"] = sorted(set(science["warnings"]+[s.strip() for s in log_lines if s.startswith("Warning:")]))
            if sha256(raw)!=identity["sha256"]:
                raise ValueError("Source volume changed during processing")
            grid = science["grid"]
            night,period = night_date(utc(identity["utc"]),grid["longitude"],grid["latitude"])
            # Missing horizontal velocity alone does not invalidate observed reflectivity.
            enough = science["coverage"]["retained"]>=cfg["minimum_usable_cells"] and science["regional"]["vir"] is not None
            artifacts = {p.name:{"bytes":p.stat().st_size,"sha256":sha256(p)} for p in stage.iterdir()}
            m = dict(schema_version=SCHEMA,processor_version=VERSION,result_id=rid,scan_id=scan,
                     station=station,utc=identity["utc"],migration_night=night,solar_period=period,
                     source=reference,initial_request=request,input=identity,configuration=cfg,
                     dependencies=runtime,implementation=implementation,clutter_mask=mask_info,
                     grid_id=grid_id(station,grid),grid_id_6km=grid_id(station,grid,6000),
                     observation_time=observation_time(utc(identity["utc"]),station,grid["longitude"],grid["latitude"],zone),
                     processing_status="success",velocity_version="1.1" if velocity else None,
                     units={"raster":{k:UNITS[k] for k in ("VIR","R","overlap","eta_sum","eta_sum_expected","support","distance_km")},
                            "regional":{k:UNITS[k] for k in ("vir","rtr","ff","dd","u","v","height")}},
                     artifacts=artifacts,
                     status="usable" if enough else "insufficient",**science)
            m["timing_s"].update(acquisition_validation=acquisition,total_to_manifest=time.monotonic()-started)
            c = m["coverage"]
            frac = c["retained"]/c["eligible"] if c["eligible"] else 0
            limited = any(x is None or x<.25 for x in (*c["quadrant_fractions"].values(),*c["range_fractions"].values()))
            m["map_coverage_quality"] = ("empty" if not c["retained"] else
                "limited" if frac<.5 or limited else "broad")
            c["retained_fraction"]=frac
            m["quality"]=summarize(stage,m,read_json(stage/"velocity.json") if velocity else None)
            if m["map_coverage_quality"]!="broad":
                m["warnings"].append("Limited spatial support for regional interpretation of the map.")
            write_json(stage/"result.json",m)
            (stage/"result.sha256").write_text(sha256(stage/"result.json"))
            validate_result(stage,rid)
            stage.rename(final)
    return dict(m,manifest=str(final/"result.json"),cached=False,request=request)


def process_scan(radar_file, output_dir="results", *, cache_dir=None, config=None,
                 clutter_mask="auto", target=None, expected_station=None, velocity=False, timezone=None, cache_days=None):
    """Process one local file or NOAA key/URL. Return its validated manifest and cache status."""
    dest = Path(output_dir).resolve()
    dest.mkdir(parents=True,exist_ok=True)
    try:
        with ExitStack() as stack:
            return _process(radar_file,dest,cache_dir or dest/".cache",configuration(config),clutter_mask,
                        str(target) if target else None,expected_station,stack,velocity,timezone,cache_days)
    except Exception as exc:
        failures = dest/"failures"
        failures.mkdir(exist_ok=True)
        failure=dict(schema_version=SCHEMA,status="technical_failure",processor_version=VERSION,
                     failed_at=datetime.now(utc_zone.utc).isoformat(),velocity=velocity,target=str(target),
                     expected_station=expected_station,source=str(radar_file),stage=getattr(exc,"stage","processor"),
                     error_type=type(exc).__name__,
                     error=str(exc),worker_log=getattr(exc,"worker_log",None))
        check_schema(failure,"result-v1.2.schema.json")
        write_json(failures/(uuid.uuid4().hex+".json"),failure)
        raise


def export_cells(manifest, destination, resolution=3000):
    """Export valid reflectivity cells with resolution-specific geographic and result identities."""
    manifest = Path(manifest).resolve()
    m = validate_result(manifest.parent)
    gid = grid_id(m["station"],m["grid"],resolution)
    path = Path(destination).resolve()
    if path.exists():
        raise FileExistsError(path)
    path.parent.mkdir(parents=True,exist_ok=True)
    with tempfile.TemporaryDirectory(dir=path.parent) as tmp:
        tmp = Path(tmp)
        invoke("export",[manifest,tmp/"cells.csv",resolution,gid],tmp,tmp,tmp/"export.log")
        os.link(tmp/"cells.csv",path)
    return path


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    source = cli.add_mutually_exclusive_group(required=True)
    source.add_argument("--input")
    source.add_argument("--batch",help="CSV with input and optional target and station columns")
    source.add_argument("--check",action="store_true")
    source.add_argument("--export",metavar="MANIFEST")
    cli.add_argument("--output",default="results")
    cli.add_argument("--cache")
    cli.add_argument("--velocity",action="store_true")
    cli.add_argument("--timezone",help="IANA civil timezone; KLSX defaults to America/Chicago")
    cli.add_argument("--cache-days",type=float)
    cli.add_argument("--resolution",type=int,choices=(3000,6000),default=3000)
    cli.add_argument("--config",help="JSON file with quality-control overrides")
    args = cli.parse_args()
    if args.check:
        print(json.dumps(environment()[0],indent=2))
    elif args.export:
        print(export_cells(args.export,args.output,args.resolution))
    else:
        cfg = read_json(args.config) if args.config else None
        if args.batch:
            with Path(args.batch).open(encoding="utf-8-sig",newline="") as f:
                rows = list(csv.DictReader(f))
            if not rows or "input" not in rows[0]:
                raise ValueError("Expected nonempty batch CSV with an input column")
        else:
            rows = [{"input":args.input}]
        failed = False
        for row in rows:
            try:
                m = process_scan(row["input"],args.output,cache_dir=args.cache,config=cfg,
                                 target=row.get("target"),expected_station=row.get("station"),velocity=args.velocity,
                                 timezone=args.timezone,cache_days=args.cache_days)
                print(json.dumps({k:m[k] for k in ("status","manifest","cached")}),flush=True)
            except Exception as exc:
                logging.error("%s: %s",row["input"],exc)
                failed = True
        return int(failed)
    return 0


if __name__=="__main__":
    try:
        sys.exit(main())
    except (OSError,ValueError,RuntimeError) as exc:
        logging.error("%s",exc)
        sys.exit(1)


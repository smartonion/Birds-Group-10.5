"""Runs in the scientific Python environment. No Kafka or database dependencies."""

import csv
import gzip
import hashlib
import json
import math
import os
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from urllib.error import HTTPError

from .common import Artifacts, Settings, atomic, digest, now, relative, sync_dir
from .contracts import GRID_IDS, load_grid, require, validate_bundle, validate_grid
from .observatory import extend, extend_bundle


def read_table(path):
    opener = gzip.open if path.suffix == ".gz" else open
    with opener(path, "rt", encoding="utf-8-sig", newline="") as f:
        for line in csv.DictReader(f):
            row, undetect = {}, []
            for key, value in line.items():
                if value in ("", "NA", "NaN"):
                    row[key] = None
                    if value == "NaN":
                        undetect.append(key)
                elif key in ("dbz", "DBZH") and value == "-Inf":
                    # Zero linear reflectivity has no finite logarithmic representation in JSON.
                    row[key] = None
                    row.setdefault("negative_infinity_fields", []).append(key)
                elif value in ("TRUE", "FALSE"):
                    row[key] = value == "TRUE"
                elif key in ("result_id", "cell_id", "station", "scan_id", "utc"):
                    row[key] = value
                else:
                    try:
                        row[key] = int(value)
                    except ValueError:
                        row[key] = float(value)
                        require(math.isfinite(row[key]), f"Nonfinite {key} in {path.name}")
            if undetect:
                row["undetect_fields"] = undetect
            yield row


def normalize(manifest, grid, work, job=None, wind=None):
    from radar.processor import export_cells, rscript, validate_result

    directory = manifest.parent
    m = validate_result(directory)
    require(m["grid_id"] == GRID_IDS[3000] and m["grid_id_6km"] == GRID_IDS[6000], "Unsupported grid")
    rid = m["result_id"]
    info = {"synthetic": False, "result_id": rid}
    scan = {
        k: m[k]
        for k in (
            "processor_version",
            "velocity_version",
            "scan_id",
            "result_id",
            "station",
            "utc",
            "migration_night",
            "solar_period",
            "observation_time",
            "grid_id",
            "grid_id_6km",
            "processing_status",
            "status",
            "regional",
            "coverage",
            "map_coverage_quality",
            "weather_screen",
            "timing_s",
            "warnings",
            "input",
            "configuration",
            "implementation",
            "dependencies",
            "clutter_mask",
            "units",
        )
    }
    scan["quality"] = {
        name: m["quality"][name]
        for name in (
            "regional_reflectivity", "spatial_reflectivity", "regional_velocity",
            "spatial_doppler", "wind", "weather", "target_composition",
        )
    }
    scan.update(
        synthetic=False,
        source_result_schema_version=m["schema_version"],
        native_manifest_ref=f"native/{rid}/result.json",
        native_manifest_sha256=(directory / "result.sha256").read_text().strip(),
    )
    scan["velocity"] = (
        json.loads((directory / "velocity.json").read_bytes()) if m["velocity_version"] else None
    )
    if wind:
        scan["quality"] = dict(scan["quality"], wind=wind["status"])
    bundle = dict(synthetic=False, radar_scan=scan, processing_job=job, wind_profile=wind)
    subprocess.run(
        [rscript(), "--vanilla", str(Path(__file__).with_name("diagnostics.R")), str(directory), str(work)],
        check=True,
        capture_output=True,
        text=True,
        timeout=120,
    )
    for scale in GRID_IDS:
        csv_path = work / f"valid{scale}.csv"
        available = scale == 3000 or m["configuration"]["aggregate_6km"]
        valid = {}
        if available:
            export_cells(manifest, csv_path, scale)
            valid = {r["cell_id"]: r for r in read_table(csv_path)}
        diagnostics = {r["cell"]: r for r in read_table(work / f"diag{scale}.csv")}
        cells = []
        for cell in grid["cells"]:
            if cell["grid_m"] != scale:
                continue
            cid = cell["cell_id"]
            diag = diagnostics[cell["cell"]]
            row = dict(diag, **info, cell_id=cid, VIR=None, radar_valid=0 if available else None)
            if cid in valid:
                values = valid.pop(cid)
                require(values["result_id"] == rid, "Exported cell result mismatch")
                for field in ("VIR", "R", "support", "overlap", "distance_km", "radar_valid"):
                    row[field] = values[field]
            if scale == 3000:
                require(diag["radar_valid"] == row["radar_valid"], "Diagnostic mask and export differ")
            cells.append(row)
        require(not valid, "Export includes unknown cells")
        bundle[f"radar_cells_{scale // 1000}km"] = cells
    velocity = directory / "velocity_profile.csv"
    layers = {r["height"]: r for r in read_table(velocity)} if m["velocity_version"] else {}
    profile = []
    for r in read_table(directory / "profile.csv"):
        support = layers.pop(r["height"]) if m["velocity_version"] else {}
        # Preserve the original profile and merge the additional named Doppler diagnostics.
        for key in (
            "reference_valid",
            "sectors_of_8",
            "diagnostic_n",
            "paired_n",
            "direction_below_1ms",
            "horizontal_residual_rms_ms",
        ):
            r[key] = support.get(key)
        profile.append(
            dict(
                r,
                **info,
                scan_id=m["scan_id"],
                utc=m["utc"],
                center_m_asl=r["height"] + m["configuration"]["layer_height_m"] / 2,
            )
        )
    require(not layers, "Velocity profile contains unknown heights")
    bundle["vertical_profile"] = profile
    bundle["radial_velocity_cells"] = []
    if m["velocity_version"]:
        for r in read_table(directory / "radial_cells.csv.gz"):
            require(r["result_id"] == rid, "Native Doppler result mismatch")
            bundle["radial_velocity_cells"].append(
                dict(r, synthetic=False, cell_id=f"{m['grid_id']}-{r['cell']}")
            )
    validate_bundle(bundle, False)
    return extend_bundle(bundle)


def process(cfg, job, work):
    from radar.download import sha256
    from radar.processor import process_scan

    source = job["source"]
    if job["source_kind"] == "local":
        source = relative(cfg.inputs, source)
        require(sha256(source) == job["source_sha256"], "Local source checksum changed")
    started = time.monotonic()
    retention = os.getenv("RADAR_CACHE_DAYS")
    run = process_scan(
        source,
        output_dir=cfg.root / "native",
        cache_dir=cfg.cache,
        velocity=job["velocity"],
        expected_station=job["station"],
        timezone=job["timezone"],
        target=job.get("target_utc"),
        cache_days=float(retention) if retention else None,
    )
    require(run["utc"] == job["utc"] and run["scan_id"] == job["scan_id"], "Job and native identity mismatch")
    manifest = Path(run["manifest"])
    for name in (*run["artifacts"], "result.json", "result.sha256"):
        with (manifest.parent / name).open("r+b" if os.name == "nt" else "rb") as stream:
            os.fsync(stream.fileno())
    sync_dir(manifest.parent)
    sync_dir(manifest.parent.parent)
    op = {
        k: job[k]
        for k in (
            "job_id",
            "attempt",
            "scan_id",
            "utc",
            "station",
            "synthetic",
            "submitted_at",
            "requested_at",
            "started_at",
            "worker_id",
            "execution_id",
            "source",
            "source_kind",
            "source_sha256",
            "mode",
            "target_utc",
        )
    }
    op.update(
        result_id=run["result_id"],
        migration_night=run["migration_night"],
        processing_status="success",
        cached=run["cached"],
        timing_s=run["timing_s"],
        input_bytes=run["input"]["bytes"],
        segmented_bytes=run["segmented_bytes"],
        output_bytes=sum(v["bytes"] for v in run["artifacts"].values()),
        stage="normalized",
        error=None,
    )
    grid = load_grid(cfg.fixtures)
    validate_grid(grid)
    bundle = normalize(manifest, grid, work, op)
    if job["include_wind"]:
        # Bound optional network acquisition independently of the radar job.
        budget = min(180, cfg.timeout - (time.monotonic() - started) - 15)
        try:
            if budget <= 0:
                raise TimeoutError("No wind acquisition time remains")
            wind_dir = work / "wind"
            child = subprocess.run(
                [sys.executable, "-m", "radar_stream.native", "--wind", str(manifest), str(wind_dir)],
                timeout=budget,
                capture_output=True,
                text=True,
            )
            if child.returncode:
                raise RuntimeError(child.stderr.strip().splitlines()[-1] if child.stderr else "Wind failed")
            original = (wind_dir / "wind.json").read_bytes()
            wind = json.loads(original)
            ref = f"products/wind/{wind['wind_id']}/{hashlib.sha256(original).hexdigest()}/wind.json"
            atomic(relative(cfg.root, ref), original)
            wind["native_wind_ref"] = ref
        except (OSError, ValueError, RuntimeError, subprocess.TimeoutExpired) as exc:
            wind = {
                "status": "unavailable",
                "result_id": run["result_id"],
                "wind_id": None,
                "layers": [],
                "reason": str(exc)[:1000],
            }
        wind.update(synthetic=False, scan_id=run["scan_id"], utc=run["utc"])
        bundle["wind_profile"] = wind
        bundle["radar_scan"]["quality"] = dict(bundle["radar_scan"]["quality"], wind=wind["status"])
        validate_bundle(bundle, False)
    op.update(
        elapsed_s=time.monotonic() - started,
        finished_at=now(),
        measurement_status=run["status"],
        map_coverage_quality=run["map_coverage_quality"],
        coverage=run["coverage"],
    )
    a = Artifacts(cfg.root)
    extend("processing_job", op)
    extend("wind_profile", bundle.get("wind_profile"))
    return dict(
        observation=bundle["radar_scan"]["observation"],
        result_id=run["result_id"],
        scan_id=run["scan_id"],
        utc=run["utc"],
        station=run["station"],
        job_id=op["job_id"],
        grid=a.put("grid", grid),
        **a.put("result", bundle),
        operation=op,
    )


def radar_history(cfg, spec):
    from radar.history import summarize

    source = Path(spec["inventory"]).resolve()
    inventory = json.loads(source.read_bytes())
    methods = {"wind": set()}
    for entry in inventory.get("scans", []):
        meta = json.loads((source.parent / entry["manifest"]).read_bytes())
        require(meta["station"] == "KLSX" and meta["grid_id"] == GRID_IDS[3000], "Expected KLSX series")
        # Preserve the configuration fingerprint recorded for older radar manifests.
        for name, status in meta.get("quality", {}).items():
            if status == f"requires_{name}_pairing":
                methods.setdefault(name, set())
        if entry.get("wind"):
            wind = json.loads((source.parent / entry["wind"]).read_bytes())
            methods["wind"].add(wind.get("configuration_id") or wind["station"])

    summary = summarize(source, period=spec["period"])
    config = summary["config"]
    settings = {key: value for key, value in config.items() if key != "schedule"}
    settings.update({f"{name}_methods": sorted(ids) for name, ids in methods.items()})
    config_id = digest(settings)

    artifacts = Artifacts(cfg.root)
    products = []
    for group in summary["groups"]:
        row = dict(
            group,
            synthetic=False,
            station="KLSX",
            period_kind=config["period"],
            config_id=config_id,
            analysis_id=summary["analysis_id"],
            configuration=config,
            inputs=summary["inputs"],
        )
        products.append(dict(analysis_id=summary["analysis_id"], **artifacts.put("history", extend("historical_summary", row))))
    return {"products": products}


def main():
    cfg = Settings()
    sys.path.insert(0, str(cfg.processor))
    if sys.argv[1] == "--wind":
        from experiments.hrrr import compare_columns

        compare_columns(
            Path(sys.argv[2]),
            Path(sys.argv[3]),
            ["KSTL", "KSUS"],
            Path(os.getenv("RADAR_WIND_CACHE", cfg.root / "wind-cache")),
        )
        return
    request, response = map(Path, sys.argv[1:])
    with tempfile.TemporaryDirectory(dir=request.parent) as tmp:
        try:
            spec = json.loads(request.read_bytes())
            if spec.get("task") == "check":
                from radar.processor import environment

                validate_grid(load_grid(cfg.fixtures))
                environment()
                value = {}
            elif spec.get("task") == "history":
                value = radar_history(cfg, spec)
            else:
                require("task" not in spec, "Unknown scientific task")
                value = process(cfg, spec, Path(tmp))
        except Exception as exc:
            if isinstance(exc, HTTPError):
                retry = exc.code in (408, 429, 500, 502, 503, 504)
            else:
                retry = not isinstance(exc, (ValueError, KeyError, TypeError))
            value = {
                "failure": str(exc)[-3000:],
                "stage": getattr(exc, "stage", "scientific_worker"),
                "retryable": retry,
            }
        response.write_text(json.dumps(value, allow_nan=False), encoding="utf-8")


if __name__ == "__main__":
    main()

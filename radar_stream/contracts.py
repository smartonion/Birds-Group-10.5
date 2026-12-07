"""Team-facing data contracts. Scientific nulls remain ordinary JSON nulls."""

import json
import math
import re
from datetime import date, datetime, timedelta
from pathlib import Path

from .common import digest

GRID_IDS = {3000: "KLSX-3000-0ac53daf72910700541a", 6000: "KLSX-6000-84ad5206e95cc6c48ed6"}
GRID_SHA256 = "5068c5969b8b77aa39804bd989975f760acdf109e81596a0b0b2d4ab14702d1d"
MAP_FIELDS = {"VIR", "R", "overlap", "support", "distance_km", "radar_valid"}
PROFILE_FIELDS = {"center_m_asl", "eta", "ff", "dd", "u", "v", "w", "n", "gap", "reference_valid"}
DOPPLER_FIELDS = {
    "n",
    "paired",
    "nyquist_ms",
    "observed_radial_ms",
    "expected_horizontal_radial_ms",
    "residual_ms",
    "residual_rms_ms",
}


def require(condition, message):
    if not condition:
        raise ValueError(message)


def timestamp(value):
    require(isinstance(value, str), "Expected an observation timestamp")
    dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    require(dt.utcoffset() is not None, "Timestamp needs an explicit offset")
    return dt


def load_grid(directory):
    directory = Path(directory)
    return {
        "cells": json.loads((directory / "grid_cells.json").read_bytes()),
        "boundaries": json.loads((directory / "grid_boundaries.geojson").read_bytes()),
    }


def validate_grid(grid):
    require(digest(grid) == GRID_SHA256, "Grid differs from the supplied KLSX geometry")
    expected = {
        f"{gid}-{i}"
        for scale, gid in GRID_IDS.items()
        for i in range(1, (2916 if scale == 3000 else 729) + 1)
    }
    cells = grid["cells"]
    require(
        len(cells) == len(expected) and {c["cell_id"] for c in cells} == expected,
        "Incomplete or duplicate canonical grid",
    )
    for c in cells:
        require(
            c["station"] == "KLSX"
            and c["grid_id"] == GRID_IDS[c["grid_m"]]
            and c["cell_id"] == f"{c['grid_id']}-{c['cell']}",
            "Grid cell identity mismatch",
        )
    features = grid["boundaries"]["features"]
    require(
        len(features) == len(expected) and {f["id"] for f in features} == expected,
        "Boundary IDs differ from canonical cells",
    )
    require(
        all(f["properties"]["cell_id"] == f["id"] and f["geometry"]["type"] == "Polygon" for f in features),
        "Invalid cell boundary",
    )


def validate_wind(wind, synthetic):
    rid = wind["result_id"]
    scan = wind["scan_id"]
    utc = timestamp(wind["utc"])
    require(wind["synthetic"] is synthetic and wind["station"] == "KLSX" and
            re.fullmatch(r"KLSX\d{8}_\d{6}_V\d{2}", scan) and rid.startswith(scan+"-") and
            utc.utcoffset()==timedelta(0) and utc.strftime("%Y%m%d_%H%M%S")==scan[4:19] and wind.get("wind_id"),
            "Incompatible wind observation")
    layers = wind["layers"]
    require(isinstance(layers,list) and len({l["center_m_asl"] for l in layers})==len(layers),"Duplicate wind layer")
    for layer in layers:
        height = layer["center_m_asl"]
        require(isinstance(height,(int,float)) and math.isfinite(height) and int(height)==height,"Invalid wind altitude")
        for field in ("groundspeed_ms","ground_track_deg","wind_u_ms","wind_v_ms","air_u_ms","air_v_ms","airspeed_ms","heading_deg"):
            require(layer.get(field) is None or math.isfinite(layer[field]),"Invalid wind measurement")


def validate_lighting(bundle, synthetic):
    require(bundle["station"] == "KLSX" and bundle["synthetic"] is synthetic, "Lighting dataset mismatch")
    day = date.fromisoformat(bundle["period"])
    if bundle["period_kind"] == "daily":
        require(bundle["product"] in ("VNP46A2", "VJ146A2") and bundle["collection"] == "002" and
                date.fromisoformat(bundle["migration_night"]) + timedelta(days=1) == day, "Invalid daily lighting period")
    else:
        require(bundle["period_kind"] == "monthly" and bundle["product"] == "VIIRS monthly DNB"
                and day.day == 1 and bundle["migration_night"] is None, "Invalid monthly reference")
    require(bundle["collection"] and isinstance(bundle["provenance"], dict), "Missing lighting provenance")
    expected = {f"{gid}-{i}" for scale,gid in GRID_IDS.items() for i in range(1,(2916 if scale==3000 else 729)+1)}
    rows = bundle["cells"]
    require(len(rows)==len(expected) and {r["cell_id"] for r in rows}==expected, "Incomplete lighting grid")
    for r in rows:
        fraction, value = r["valid_area_fraction"], r["radiance"]
        require(r["cell_id"].rsplit("-",1)[0]==r["grid_id"]==GRID_IDS[r["grid_m"]], "Invalid lighting cell")
        require(math.isfinite(r["area_m2"]) and r["area_m2"]>0 and 0<=fraction<=1, "Invalid lighting area")
        require((value is None and fraction==0) or
                (value is not None and math.isfinite(value) and fraction>0), "Invalid lighting measurement")
        require(bundle["period_kind"] != "daily" or value is None or value>=0, "Invalid direct radiance")


def validate_bundle(bundle, synthetic):
    scan = bundle["radar_scan"]
    rid = scan["result_id"]
    require(
        isinstance(rid, str)
        and re.fullmatch(r"KLSX\d{8}_\d{6}_V\d{2}", scan["scan_id"])
        and rid.startswith(scan["scan_id"] + "-"),
        "Invalid result identity",
    )
    require(bundle["synthetic"] is synthetic and scan["synthetic"] is synthetic, "Mixed dataset")
    require(
        scan["station"] == "KLSX"
        and scan["grid_id"] == GRID_IDS[3000]
        and scan["grid_id_6km"] == GRID_IDS[6000],
        "Incompatible radar grid",
    )
    require(
        scan["processing_status"] == "success"
        and isinstance(scan["regional"], dict)
        and isinstance(scan["quality"], dict),
        "Incomplete completed scan",
    )
    require(
        {"vir", "rtr", "ff", "dd", "u", "v", "height"}.issubset(scan["regional"])
        and {"eligible", "retained", "total"}.issubset(scan["coverage"])
        and {"regional_reflectivity", "spatial_reflectivity", "target_composition"}.issubset(scan["quality"])
        and scan["status"] in ("insufficient", "usable")
        and scan["processor_version"],
        "Missing scan metrics",
    )
    utc = timestamp(scan["utc"])
    require(
        utc.utcoffset().total_seconds() == 0 and utc.strftime("%Y%m%d_%H%M%S") == scan["scan_id"][4:19],
        "Observation time differs from scan identity",
    )
    require(timestamp(scan["observation_time"]["local_civil"]) == utc, "Local and UTC times differ")

    def linked(row):
        require(row["result_id"] == rid and row["synthetic"] is synthetic, "Cross-result or dataset join")

    for scale, size in ((3000, 2916), (6000, 729)):
        rows = bundle[f"radar_cells_{scale // 1000}km"]
        expected = {f"{GRID_IDS[scale]}-{i}" for i in range(1, size + 1)}
        require(len(rows) == size and {r["cell_id"] for r in rows} == expected, f"Incomplete {scale} m map")
        for row in rows:
            linked(row)
            require(MAP_FIELDS.issubset(row), "Missing map diagnostics")
            validity, value = row["radar_valid"], row["VIR"]
            coarse_disabled = scale == 6000 and not synthetic and not scan["configuration"]["aggregate_6km"]
            require(
                (
                    validity is None
                    if coarse_disabled
                    else type(validity) in (bool, int) and validity in (0, 1)
                )
                and bool(validity) == (value is not None),
                "VIR/validity mismatch",
            )
            require(value is None or type(value) in (float, int) and math.isfinite(value), "Invalid VIR")
    layers = bundle["vertical_profile"]
    require(
        len(layers) == 20 and {r["height"] for r in layers} == set(range(0, 4000, 200)), "Incomplete profile"
    )
    for r in layers:
        linked(r)
        require(
            PROFILE_FIELDS.issubset(r) and r["center_m_asl"] == r["height"] + 100, "Invalid altitude layer"
        )
        require(r["utc"] == scan["utc"] and r["scan_id"] == scan["scan_id"], "Profile identity mismatch")
    radial = bundle["radial_velocity_cells"]
    keys = set()
    for r in radial:
        linked(r)
        require(DOPPLER_FIELDS.issubset(r), "Missing Doppler measurements")
        require(
            type(r["cell"]) is int
            and 1 <= r["cell"] <= 2916
            and r["cell_id"] == f"{GRID_IDS[3000]}-{r['cell']}",
            "Unknown radial cell",
        )
        key = r["cell_id"], r["sweep"], r["base_m_asl"]
        require(key not in keys, "Duplicate radial cell/sweep/layer")
        keys.add(key)
    for optional in ("processing_job", "wind_profile"):
        if bundle[optional] is not None:
            linked(bundle[optional])
            require(bundle[optional]["scan_id"] == scan["scan_id"], "Associated scan mismatch")
    if synthetic:
        require(bundle["fixture_version"] == scan["fixture_version"], "Fixture version mismatch")

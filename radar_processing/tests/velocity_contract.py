"""Audit named fields and cross-table invariants in completed velocity 1.1 products."""
import argparse
import csv
import gzip
import json
import math
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from radar.processor import validate_result


def audit(directory):
    manifest = validate_result(directory)
    if manifest.get("velocity_version") != "1.1":
        raise ValueError("Expected a velocity 1.1 product")
    summary = json.loads((directory / "velocity.json").read_text())
    with (directory / "velocity_profile.csv").open(newline="") as source:
        profile = list(csv.DictReader(source))
    accepted = {int(r["height"]) for r in profile if r["reference_valid"] == "TRUE"}
    if len(accepted) != summary["profile_layers_valid"]:
        raise ValueError("Accepted layer count differs from velocity summary")
    for row in profile:
        if int(row["height"]) in accepted:
            assert math.isclose(math.hypot(float(row["u"]),float(row["v"])),float(row["ff"]),abs_tol=1e-4)
            assert (float(row["ff"]) < 1) == (row["direction_below_1ms"] == "TRUE")
        assert 0 <= int(row["sectors_of_8"]) <= 8
        assert 0 <= int(row["paired_n"]) <= int(row["diagnostic_n"])
    seen = set()
    paired = 0
    with gzip.open(directory / "radial_cells.csv.gz","rt",newline="") as source:
        rows = csv.DictReader(source)
        required = ("sweep cell base_m_asl n paired nyquist_ms observed_radial_ms phase_concentration "
                    "expected_horizontal_radial_ms residual_ms residual_rms_ms residual_mae_ms "
                    "residual_resultant abs_residual_gt5_n result_id").split()
        if not set(required).issubset(rows.fieldnames or []):
            raise ValueError("Missing velocity 1.1 Doppler fields")
        for row in rows:
            key = tuple(row[k] for k in ("sweep","cell","base_m_asl"))
            assert key not in seen and row["result_id"] == manifest["result_id"]
            seen.add(key)
            n = int(row["paired"])
            assert 0 <= int(row["abs_residual_gt5_n"]) <= n <= int(row["n"])
            if n:
                assert int(row["base_m_asl"]) in accepted
                assert 0 <= float(row["residual_mae_ms"]) <= float(row["residual_rms_ms"]) + 1e-9
                assert float(row["residual_rms_ms"]) <= float(row["nyquist_ms"]) + 1e-9
                assert 0 <= float(row["residual_resultant"]) <= 1
            else:
                assert all(row[k] == "" for k in ("residual_ms","residual_rms_ms","residual_mae_ms","residual_resultant"))
            paired += n
    assert paired == summary["paired_gates"]
    return dict(result_id=manifest["result_id"],profile_layers=len(profile),radial_rows=len(seen),paired=paired)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("manifests",nargs="+",type=Path)
    parser.add_argument("--output",type=Path)
    args = parser.parse_args()
    results = [audit(path.parent) for path in args.manifests]
    text = json.dumps(results,indent=2)
    if args.output:
        args.output.write_text(text)
    print(text)

"""Check exported cells against their full WGS84 grid and projected row-major index."""
import argparse
import csv
import hashlib
import json
import sys
from pathlib import Path
from tempfile import TemporaryDirectory

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from radar.boundaries import export
from radar.processor import export_cells, validate_result


def contains(ring, x, y):
    # Each KLSX cell is small and entirely within the continental US.
    inside = False
    for (ax, ay), (bx, by) in zip(ring, ring[1:]):
        if (ay > y) != (by > y) and x < ax + (y - ay) * (bx - ax) / (by - ay):
            inside = not inside
    return inside


def verify(manifest):
    m = validate_result(manifest.parent)
    results = {}
    for spacing in (3000, 6000):
        extent = m["grid"]["extent_m"]
        cols = round((extent[1] - extent[0]) / spacing)
        rows = round((extent[3] - extent[2]) / spacing)
        gid = m["grid_id"] if spacing == 3000 else m["grid_id_6km"]
        with TemporaryDirectory() as tmp:
            path = Path(tmp)
            data = json.loads(export(manifest, path / "grid.geojson", spacing).read_text())
            expected = [f"{gid}-{i}" for i in range(1, rows * cols + 1)]
            rings = {}
            for feature in data["features"]:
                geometry = feature["geometry"]
                assert geometry["type"] in {"Polygon", "MultiPolygon"}
                parts = geometry["coordinates"] if geometry["type"] == "MultiPolygon" else [geometry["coordinates"]]
                assert len(parts) == 1 and len(parts[0]) == 1
                ring = parts[0][0]
                assert ring[0] == ring[-1] and len(ring) >= 5
                cid = feature["properties"]["cell_id"]
                assert cid not in rings and feature["properties"]["grid_m"] == spacing
                rings[cid] = ring
            assert set(rings) == set(expected)
            observed = set()
            with export_cells(manifest, path / "cells.csv", spacing).open() as f:
                for cell in csv.DictReader(f):
                    col = int((float(cell["x_m"]) - extent[0]) // spacing)
                    row = int((extent[3] - float(cell["y_m"])) // spacing)
                    cid = cell["cell_id"]
                    assert cid == expected[row * cols + col] and cid not in observed
                    assert cell["result_id"] == m["result_id"]
                    assert contains(rings[cid], float(cell["longitude"]), float(cell["latitude"]))
                    observed.add(cid)
            assert observed
            id_hash = lambda ids: hashlib.sha256("\n".join(ids).encode()).hexdigest()
            results[str(spacing)] = dict(polygons=len(rings), valid_centers=len(observed),
                                         grid_sha256=id_hash(expected), observed_sha256=id_hash(sorted(observed)))
    return results


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("manifest", type=Path)
    print(json.dumps(verify(cli.parse_args().manifest.resolve()), indent=2))

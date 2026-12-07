"""Synthetic Black Marble lighting for the fixture radar nights so the Grafana lighting panels have data.

python -m database.seed_test_lighting
"""

import json
import math
import random
from datetime import date, timedelta
from types import SimpleNamespace

from database.radar_store import PostgresPersistence
from radar_stream.common import REPO

# (lat, lon, peak nW/cm²/sr, spread km): downtown St. Louis, Clayton, St. Charles, Belleville, Alton
CITIES = [(38.627, -90.199, 80, 10), (38.650, -90.330, 35, 12), (38.784, -90.481, 25, 7),
          (38.520, -89.984, 18, 7), (38.891, -90.184, 10, 5)]


def radiance(lat, lon):
    km = lambda a, b: math.hypot((lat - a) * 111, (lon - b) * 87)
    return 0.3 + sum(peak * math.exp(-(km(a, b) / spread) ** 2) for a, b, peak, spread in CITIES)


def product(cells, kind, period, night, name, collection, rng=None):
    rows = []
    for c in cells:
        value, fraction = radiance(c["latitude"], c["longitude"]), 1.0
        if rng:
            value *= rng.lognormvariate(0, 0.15)
            fraction = 0.0 if rng.random() < 0.05 else 1.0
        rows.append(dict(cell_id=c["cell_id"], grid_id=c["grid_id"], grid_m=c["grid_m"], area_m2=c["grid_m"] ** 2,
                         valid_area_fraction=fraction, radiance=round(value, 3) if fraction else None))
    return dict(station="KLSX", synthetic=True, period_kind=kind, period=str(period), migration_night=night,
                product=name, collection=collection, provenance={"method": "synthetic-test"}, cells=rows)


def main():
    cells = json.loads((REPO / "radar_data/grid_cells.json").read_bytes())
    nights = sorted({s["migration_night"] for s in json.loads((REPO / "radar_data/radar_scans.json").read_bytes())})
    store = PostgresPersistence(SimpleNamespace(dataset="fixture", synthetic=True))
    for month in sorted({n[:7] for n in nights}):
        store.persist_lighting(product(cells, "monthly", f"{month}-01", None, "VIIRS monthly DNB", "synthetic"))
    for night in nights:
        day = date.fromisoformat(night) + timedelta(days=1)
        store.persist_lighting(product(cells, "daily", day, night, "VJ146A2", "002", random.Random(night)))
    store.close()
    print(f"Seeded {len(nights)} daily and {len({n[:7] for n in nights})} monthly lighting products")


if __name__ == "__main__":
    main()

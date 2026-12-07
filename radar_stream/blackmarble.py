"""NASA daily direct retrievals on the existing KLSX grid."""
import csv
import hashlib
import io
import json
import math
import os
import re
import shutil
import tempfile
from datetime import date, timedelta
from pathlib import Path
from urllib.request import Request, urlopen
from urllib.parse import urlencode

from .contracts import load_grid, validate_grid

LAADS = "https://ladsweb.modaps.eosdis.nasa.gov/archive/allData/5200"
CLOUD = "https://data.laadsdaac.earthdatacloud.nasa.gov/prod-lads"
ACTIVE_PRODUCT = "VJ146A2"
SWATH_PRODUCTS = {"VJ146A2": "VJ102DNB", "VNP46A2": "VNP02DNB"}
HDF = b"\x89HDF\r\n\x1a\n"


def tile_names(grid):
    points = [p for f in grid["boundaries"]["features"] for p in f["geometry"]["coordinates"][0]]
    return sorted({f"h{math.floor((x+180)/10):02d}v{math.floor((90-y)/10):02d}" for x,y in points})


def catalogue(day, tiles, product=ACTIVE_PRODUCT):
    if product not in SWATH_PRODUCTS:
        raise ValueError(f"Unsupported daily product {product}")
    stamp = day.strftime("%Y%j")
    with urlopen(f"{LAADS}/{product}/{stamp[:4]}/{stamp[4:]}/.csv", timeout=45) as response:
        rows = list(csv.DictReader(io.StringIO(response.read().decode())))
    found = []
    for tile in tiles:
        pattern = rf"{product}\.A{stamp}\.{tile}\.002\.\d{{13}}\.h5"
        matches = [r for r in rows if re.fullmatch(pattern, r["name"])]
        if not matches:
            raise ValueError(f"No Collection 002 granule for {day} {tile}")
        row = max(matches, key=lambda r: r["name"])
        found.append((tile, row["name"], int(row["size"])))
    return found


def download(cache, name, size):
    cache.mkdir(parents=True, exist_ok=True)
    path = cache / name
    if path.exists() and path.stat().st_size == size:
        with path.open("rb") as f:
            if f.read(8) == HDF:
                return path
    if shutil.disk_usage(cache).free < size + 50_000_000:
        raise OSError("Insufficient space for granule")
    product = name.split(".")[0]
    if product not in SWATH_PRODUCTS:
        raise ValueError("Unsupported granule")
    req = Request(f"{CLOUD}/{product}/{name}")
    # Earthdata redirects to a signed download URL. Only the NASA origin gets the token.
    req.add_unredirected_header("Authorization", "Bearer " + earthdata_token())
    with tempfile.NamedTemporaryFile(dir=cache, delete=False) as f:
        tmp = Path(f.name)
    try:
        with urlopen(req, timeout=90) as response, tmp.open("wb") as output:
            signature = response.read(8)
            if signature != HDF:
                raise ValueError("NASA did not return an HDF5 granule")
            output.write(signature)
            shutil.copyfileobj(response, output)
        if tmp.stat().st_size != size:
            raise OSError(f"Incomplete granule {name}")
        os.replace(tmp, path)
    finally:
        tmp.unlink(missing_ok=True)
    return path


def earthdata_token():
    path = os.getenv("BLACKMARBLE_TOKEN_FILE")
    token = Path(path).read_text().strip() if path else os.getenv("BLACKMARBLE_TOKEN", "").strip()
    if not token or any(c.isspace() for c in token):
        raise ValueError("A valid Earthdata bearer token is required for daily lighting")
    return token


def native_screen(raw, mandatory, cloud, snow, attrs):
    import numpy as np
    # h5py returns the stored values. Decode the direct radiance once.
    radiance = raw.astype("float64") * attrs["scale"] + attrs["offset"]
    valid = (raw != attrs["fill"]) & np.isfinite(radiance) & (radiance >= 0) & (mandatory == 0)
    clear = (cloud != attrs["cloud_fill"]) & ((cloud & 1) == 0) & (((cloud >> 4) & 3) >= 2)
    clear &= (((cloud >> 6) & 3) <= 1) & ((cloud & 0x3700) == 0)
    return radiance, valid & clear & (snow == 0)


def geographic_weights(grid):
    import numpy as np
    import shapely
    from pyproj import Transformer
    from shapely.geometry import shape
    project = Transformer.from_crs(4326, 6933, always_xy=True).transform
    features = {f["id"]: f for f in grid["boundaries"]["features"]}
    cells = sorted((c for c in grid["cells"] if c["grid_m"] == 3000), key=lambda c: c["cell"])
    polygons = [shapely.transform(shape(features[c["cell_id"]]["geometry"]),project,interleaved=False) for c in cells]
    area = np.array([p.area for p in polygons])
    weights = {}
    for tile in tile_names(grid):
        west, north = int(tile[1:3])*10-180, 90-int(tile[4:])*10
        # In equal-area cylindrical EPSG:6933, geographic pixel edges remain horizontal/vertical.
        edges = np.arange(2401)/240
        x = project(west + edges, np.zeros(2401))[0]
        y = project(np.zeros(2401), north - edges)[1]
        rows, cols, indices, overlaps = [], [], [], []
        for i, poly in enumerate(polygons):
            xmin, ymin, xmax, ymax = poly.bounds
            cc = np.arange(max(0, x.searchsorted(xmin)-1), min(2400, x.searchsorted(xmax)))
            rr = np.arange(max(0, (-y).searchsorted(-ymax)-1), min(2400, (-y).searchsorted(-ymin)))
            if not len(rr) or not len(cc):
                continue
            c, r = np.meshgrid(cc, rr)
            c, r = c.ravel(), r.ravel()
            pixels = shapely.box(x[c], y[r+1], x[c+1], y[r])
            a = shapely.area(shapely.intersection(pixels, poly))
            keep = a > 0
            rows.extend(r[keep]); cols.extend(c[keep]); overlaps.extend(a[keep])
            indices.extend([i] * int(keep.sum()))
        weights[tile] = tuple(map(np.array, (indices, rows, cols, overlaps)))
    covered = sum(np.bincount(i, a, minlength=len(cells)) for i, _, _, a in weights.values())
    if not np.allclose(covered, area, rtol=1e-7):
        raise ValueError("Satellite footprint does not cover the canonical grid")
    return cells, area, weights


def cell_records(cells, area, valid, integral):
    rows = []
    parents = {}
    def row(cid, scale, total, good, value):
        return dict(cell_id=cid, grid_m=scale, grid_id=cid.rsplit("-",1)[0], area_m2=float(total),
                    valid_area_fraction=min(1., float(good/total)), radiance=float(value/good) if good else None)
    for c, total, good, value in zip(cells, area, valid, integral, strict=True):
        rows.append(row(c["cell_id"], 3000, total, good, value))
        sums = parents.setdefault(c["parent_cell_id"], [0., 0., 0.])
        sums[0] += total; sums[1] += good; sums[2] += value
    rows.extend(row(cid, 6000, *sums) for cid, sums in parents.items())
    return rows


def swaths(day, product):
    params = urlencode(dict(short_name=SWATH_PRODUCTS[product], version="2", point="-90.68278,38.69861",
                            temporal=f"{day}T00:00:00Z,{day}T12:00:00Z"))
    with urlopen("https://cmr.earthdata.nasa.gov/search/granules.json?"+params, timeout=30) as response:
        entries = json.load(response)["feed"]["entry"]
    return [dict(start=e["time_start"], end=e["time_end"], granule=e["producer_granule_id"]) for e in entries
            if e.get("day_night_flag") == "NIGHT"]


def daily(night, cache, geometry, product=ACTIVE_PRODUCT):
    import h5py
    import numpy as np
    cells, area, weights = geometry
    good = np.zeros(len(cells)); integral = np.zeros(len(cells))
    day = night + timedelta(days=1)
    sources = []
    for tile, name, size in catalogue(day, weights, product):
        path = download(cache, name, size)
        i, r, c, a = weights[tile]
        with h5py.File(path) as f:
            meta = f.attrs
            if (meta["RangeBeginningDate"].decode() != day.isoformat() or meta["ShortName"].decode() != product
                    or meta["VersionID"].decode() != "002"):
                raise ValueError(f"Unexpected identity in {name}")
            fields = f["HDFEOS/GRIDS/VIIRS_Grid_DNB_2d/Data Fields"]
            direct = fields["DNB_BRDF-Corrected_NTL"]
            west, north = int(tile[1:3])*10-180, 90-int(tile[4:])*10
            if (direct.shape != (2400,2400) or direct.dtype.kind != "f" or
                not np.allclose(fields["lat"][:], north-np.arange(2400)/240, rtol=0, atol=1e-6) or
                not np.allclose(fields["lon"][:], west+np.arange(2400)/240, rtol=0, atol=1e-6)):
                raise ValueError(f"Unexpected satellite grid in {name}")
            cloud = fields["QF_Cloud_Mask"]
            attrs = dict(fill=direct.attrs["_FillValue"].item(), scale=direct.attrs["scale_factor"].item(),
                         offset=direct.attrs["offset"].item(), units=direct.attrs["units"].decode().strip(),
                         cloud_fill=cloud.attrs["_FillValue"].item())
            if attrs["units"] != "nWatts/(cm^2 sr)":
                raise ValueError("Unexpected radiance units")
            window = np.s_[r.min():r.max()+1, c.min():c.max()+1]
            mandatory = fields["Mandatory_Quality_Flag"][window]
            cloud_flags = cloud[window]
            snow = fields["Snow_Flag"][window]
            light, valid = native_screen(direct[window], mandatory, cloud_flags, snow, attrs)
            rr, cc = r-r.min(), c-c.min()
            use = valid[rr,cc]
            good += np.bincount(i[use], a[use], minlength=len(cells))
            integral += np.bincount(i[use], a[use]*light[rr[use],cc[use]], minlength=len(cells))
            pixel = r*2400+c
            _,unique = np.unique(pixel,return_index=True)
            def flag_counts(flags):
                codes, counts = np.unique(flags[rr[unique],cc[unique]],return_counts=True)
                return {str(int(code)):int(count) for code,count in zip(codes,counts)}
            with path.open("rb") as stream:
                checksum = hashlib.file_digest(stream, "sha256").hexdigest()
            sources.append(dict(tile=tile, granule=name, sha256=checksum, bytes=size, radiance_metadata=attrs,
                                native_pixels=len(unique), valid_pixels=len(np.unique(pixel[use])),
                                quality_flag_counts=dict(mandatory=flag_counts(mandatory),
                                                         cloud_mask=flag_counts(cloud_flags),snow=flag_counts(snow))))
    return dict(station="KLSX", synthetic=False, period_kind="daily", period=day.isoformat(),
                migration_night=night.isoformat(), product=product, collection="002",
                provenance=dict(sources=sources, candidate_night_swaths_utc=swaths(day,product),
                                method="direct-clear-snowfree-equal-area-v1", satellite_observed_at=None),
                cells=cell_records(cells,area,good,integral))


def monthly(directory, geometry):
    import numpy as np
    import rasterio
    from .contracts import GRID_IDS
    cells, area, _ = geometry
    meta = json.loads((directory/"alignment.json").read_bytes())
    path = directory/"lighting.tif"
    with path.open("rb") as stream:
        sha = hashlib.file_digest(stream,"sha256").hexdigest()
    if meta["output_sha256"] != sha or meta["grid_id"] != GRID_IDS[3000] or meta["method"] != "native-area-v1":
        raise ValueError("Monthly alignment checksum, method or grid mismatch")
    with rasterio.open(path) as f:
        if f.shape != (54,54) or tuple(f.transform)[:6] != (3000,0,-81000,0,-3000,81000):
            raise ValueError("Unexpected monthly raster")
        def band(name):
            return f.read(f.descriptions.index(name)+1, masked=True).astype("float64").filled(np.nan).ravel()
        rad, fraction = band("monthly_radiance"), band("native_valid_area_fraction")
        ok = np.isfinite(rad) & np.isfinite(fraction) & (fraction>0) & (band("lighting_valid")>0)
        valid = np.where(ok, area*fraction, 0.)
    return dict(station="KLSX", synthetic=False, period_kind="monthly", period=meta["month"]+"-01",
                migration_night=None, product="VIIRS monthly DNB", collection=meta["product"]["image"]["Name"],
                provenance=meta, cells=cell_records(cells,area,valid,np.where(ok,rad*valid,0.)))


def main():
    import argparse
    from dotenv import load_dotenv
    from .bus import Publisher
    from .common import Artifacts, REPO, Settings, envelope
    load_dotenv(REPO/".env")
    parser = argparse.ArgumentParser(description="Publish measured KLSX lighting to Kafka")
    parser.add_argument("--night", type=date.fromisoformat, nargs="+", help="St. Louis local evening dates")
    parser.add_argument("--product", choices=SWATH_PRODUCTS, default=ACTIVE_PRODUCT)
    parser.add_argument("--monthly", type=Path, action="append", help="Verified monthly alignment directory")
    args = parser.parse_args()
    if not args.night and not args.monthly:
        parser.error("Supply --night or --monthly")
    os.environ["RADAR_DATASET"] = "real"
    cfg = Settings()
    grid = load_grid(cfg.fixtures)
    validate_grid(grid)
    geometry = geographic_weights(grid)
    artifacts = Artifacts(cfg.root)
    publisher = Publisher(cfg)
    grid_ref = artifacts.put("grid", grid)
    def publish(bundle):
        receipt = artifacts.put("lighting", bundle)
        key = f"KLSX/{bundle['product']}/{bundle['period_kind']}/{bundle['period']}"
        publisher.send("results", key, envelope(cfg,"grid_lighting",grid=grid_ref, **receipt))
        print(f"Delivered {key} ({len(bundle['cells'])} cells) {receipt['sha256']}", flush=True)
    for night in args.night or []:
        publish(daily(night, cfg.root/"blackmarble", geometry, args.product))
    for directory in args.monthly or []:
        publish(monthly(directory, geometry))


if __name__ == "__main__":
    main()

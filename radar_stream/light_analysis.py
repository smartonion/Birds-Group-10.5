"""Run the scientific paired analysis on stored scans or the archived nightly maps."""
import argparse
import csv
import hashlib
import json
import os
import re
import subprocess
import tempfile
from datetime import date, timedelta
from pathlib import Path

from psycopg.types.json import Jsonb
from database.radar_store import connect


def archived_maps(directory):
    import rasterio
    from pyproj import Transformer
    for scale in (3000,6000):
        path = directory/f"nightly_VIR_{scale//1000}km.tif"
        with path.open("rb") as stream:
            checksum = hashlib.file_digest(stream,"sha256").hexdigest()
        with rasterio.open(path) as f:
            dim = 162000//scale
            reference = Transformer.from_crs(f.crs,4326,always_xy=True).transform(0,0)
            if (f.shape != (dim,dim) or tuple(f.transform)[:6] != (scale,0,-81000,0,-scale,81000)
                or abs(reference[0]+90.6827778)>1e-5 or abs(reference[1]-38.6986111)>1e-5
                or "Azimuthal_Equidistant" not in f.crs.to_wkt()):
                raise ValueError(f"Nightly raster differs from KLSX grid: {path.name}")
            for band, name in enumerate(f.descriptions,1):
                if not name or not re.fullmatch(r"VIR_\d{4}-\d{2}-\d{2}",name):
                    raise ValueError("Missing original night identity")
                values = f.read(band,masked=True).astype("float64").filled(float("nan")).ravel()
                yield name[4:],scale,values,dict(file=path.name,sha256=checksum,band=name)


def analyze(db, archive, result_ids=None):
    with tempfile.TemporaryDirectory() as tmp:
        work = Path(tmp)
        identities = {}
        cols = ["source","subject","night","kind","grid_m","cell","domain","x_m","y_m","distance_km","area_km2","vir","light"]
        with (work/"cells.csv").open("w",newline="") as stream:
            writer = csv.writer(stream)
            writer.writerow(cols)
            scans = db.execute("""SELECT result_id,migration_night FROM radar_results r
                WHERE dataset='real' AND station='KLSX' AND (%s::text[] IS NULL OR result_id=ANY(%s))
                AND EXISTS (SELECT FROM klsx_preferred_products p WHERE p.dataset=r.dataset AND p.station=r.station
                AND ((p.period_kind='daily' AND p.period=r.migration_night+1)
                  OR (p.period_kind='monthly' AND p.period=date_trunc('month',r.migration_night)::date)))""",
                (result_ids,result_ids)).fetchall()
            for result,night in scans:
                if not re.fullmatch(r"[A-Za-z0-9_-]+", result):
                    raise ValueError("Invalid scan result ID")
                with (work/(result+".csv")).open("w",newline="") as output:
                    s = db.execute("""SELECT g.cell,v.sweep,v.base_m_asl,v.paired,v.residual_rms_ms,
                        v.residual_mae_ms,v.residual_resultant,v.abs_residual_gt5_n
                        FROM radar_radial_velocity v JOIN radar_grid_cells g USING(cell_id)
                        WHERE v.dataset='real' AND v.result_id=%s AND v.paired>0""",(result,))
                    w = csv.writer(output); w.writerow([c.name for c in s.description]); w.writerows(s)
            for kind in ("daily","monthly"):
                products = dict(db.execute("""SELECT period, sha256 FROM klsx_preferred_products
                    WHERE dataset='real' AND station='KLSX' AND period_kind=%s""",(kind,)).fetchall())
                def select_product(night):
                    return products.get(night+timedelta(days=1) if kind=="daily" else night.replace(day=1))
                for result,night in scans:
                    sha = select_product(night)
                    if not sha:
                        continue
                    rows = db.execute("""SELECT p.grid_m,g.cell,g.within_range::int,g.x_m,g.y_m,g.distance_km,p.area_m2/1e6,
                        CASE WHEN p.radar_valid THEN p.vir END, CASE WHEN p.lighting_quality='usable' THEN p.radiance END
                        FROM klsx_paired_lighting(%s) p JOIN radar_grid_cells g USING(cell_id)
                        WHERE p.dataset='real' AND p.result_id=%s""",(kind,result))
                    for row in rows:
                        writer.writerow(["scan",result,night,kind,*row])
                        identities[result,kind,row[0]] = dict(lighting_sha256=sha)
                if archive:
                    for label,scale,values,receipt in archived_maps(archive):
                        night = date.fromisoformat(label); sha = select_product(night)
                        if not sha:
                            continue
                        period = night+timedelta(days=1) if kind=="daily" else night.replace(day=1)
                        rows = db.execute("""SELECT g.cell,g.within_range::int,g.x_m,g.y_m,g.distance_km,l.area_m2/1e6,
                            CASE WHEN l.lighting_quality='usable' THEN l.radiance END
                            FROM klsx_lighting_map l JOIN radar_grid_cells g USING(cell_id)
                            WHERE l.dataset='real' AND l.period_kind=%s AND l.period=%s AND l.grid_m=%s""",(kind,period,scale))
                        subject = "night-"+label
                        for cell,domain,x,y,dist,area,light in rows:
                            writer.writerow(["nightly",subject,night,kind,scale,cell,domain,x,y,dist,area,values[cell-1],light])
                        identities[subject,kind,scale] = dict(lighting_sha256=sha,radar=receipt)
        if not identities:
            raise ValueError("No matching lighting products for the selected real radar data")
        subprocess.run([os.environ.get("RADAR_RSCRIPT","Rscript"),"--vanilla",
                        str(Path(__file__).with_name("lighting_analysis.R")),tmp],check=True)
        records = json.loads((work/"results.json").read_bytes())
        with db.transaction():
            for row in records:
                if result_ids is not None and row["footprint"] == "common":
                    continue
                identity = identities[row["subject"],row["kind"],row["grid_m"]]
                if row["footprint"] == "common":
                    identity = dict(identity, subjects=sorted({subject for subject, kind, scale in identities
                        if kind==row["kind"] and scale==row["grid_m"] and subject.startswith("night-")==(
                            row["source"]=="nightly")}))
                row["inputs"] = identity
                db.execute("""INSERT INTO klsx_lighting_analysis(subject,night,source,period_kind,grid_m,footprint,metrics)
                    VALUES (%s,%s,%s,%s,%s,%s,%s) ON CONFLICT(subject,period_kind,grid_m,footprint)
                    DO UPDATE SET metrics=excluded.metrics""",
                    (row["subject"],row["night"],row["source"],row["kind"],row["grid_m"],row["footprint"],Jsonb(row)))
        print(f"Stored {sum(result_ids is None or r['footprint']=='observed' for r in records)} lighting comparisons")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--nightly-maps",type=Path,help="Directory with archived nightly_VIR_3km and 6km GeoTIFFs")
    with connect() as db:
        analyze(db,parser.parse_args().nightly_maps)

"""Prepare a PostgreSQL COPY seed from a read-only snapshot of the research database."""
import argparse
import gzip
import hashlib
import json
import os
import shutil
from pathlib import Path

from database.radar_store import connect
from deployment.refresh import groups, summaries
from radar_stream.common import Artifacts, Settings, digest, relative
from radar_stream.contracts import GRID_SHA256
from radar_stream.storage import verify_native


def file_hash(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream,"sha256").hexdigest()


def link(source, target):
    target.parent.mkdir(parents=True,exist_ok=True)
    try:
        os.link(source,target)
    except OSError:
        shutil.copyfile(source,target)


def prepare(out, archive, monthly, nightly):
    out.mkdir(parents=True, exist_ok=False)
    data = out/"tables"
    data.mkdir()
    assets = out/"artifacts"
    src = Artifacts(archive)
    meta = {"format":1,"tables":{},"history":[],"history_refresh":{}}
    with connect() as db, db.transaction():
        db.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        scans = [r[0] for r in db.execute("""SELECT scan FROM radar_results WHERE dataset='real'
            AND NOT synthetic AND station='KLSX' AND scan->>'processing_status'='success'
            AND processor_version='1.2.0' ORDER BY utc,result_id""")]
        ids = {s["result_id"]:s for s in scans}
        if not ids or len({s["scan_id"] for s in scans}) != len(scans):
            raise ValueError("Review empty radar selection or competing scientific configurations")
        for s in scans:
            verify_native(archive,s)
            ref=s["native_manifest_ref"]
            path=relative(archive,ref)
            manifest=json.loads(path.read_bytes())
            for name in ["result.json","result.sha256",*manifest["artifacts"]]:
                link(relative(path.parent,name),assets/Path(ref).parent/name)
        lighting={r[0] for r in db.execute("SELECT sha256 FROM radar_lighting_products WHERE dataset='real' AND station='KLSX'")}
        for kind, hashes in (("grid",{GRID_SHA256}),("lighting",lighting)):
            for sha in hashes:
                ref=f"objects/{kind}/{sha}.json.gz"
                obj=src.get(kind,dict(sha256=sha,artifact_ref=ref))
                if kind=="lighting" and (obj["synthetic"] or len(obj["cells"])!=3645):
                    raise ValueError("Invalid lighting artifact "+sha)
                link(relative(archive,ref),assets/ref)
        seen={}
        for p in sorted((archive/"objects/result").glob("*.json.gz")):
            with gzip.open(p,"rb") as stream:
                raw=stream.read()
            # Fixture bundles carry this top-level marker too. Parse only real candidates.
            if b'"synthetic":false' not in raw:
                continue
            obj=json.loads(raw)
            s=obj["radar_scan"]
            rid=s["result_id"]
            if rid not in ids or obj["synthetic"] or s.get("native_manifest_sha256")!=ids[rid]["native_manifest_sha256"]:
                continue
            if hashlib.sha256(raw).hexdigest()!=p.name.split(".")[0]:
                raise ValueError("Corrupt normalized result "+p.name)
            ref=p.relative_to(archive).as_posix()
            if rid in seen:
                # Reprocessing may add another execution receipt for the same scientific result.
                continue
            link(p,assets/ref)
            seen[rid]=ref
        if set(seen)!=set(ids):
            raise ValueError("Missing normalized result: "+str(set(ids)-set(seen)))
        meta["result_objects"]=seen
        for p in (archive/"objects/wind").glob("*.json.gz"):
            wind=src.get("wind",dict(sha256=p.name.split(".")[0],artifact_ref=p.relative_to(archive).as_posix()))
            if wind.get("synthetic") is False and wind["result_id"] in ids:
                link(p,assets/p.relative_to(archive))
                for raw in (archive/"products/wind"/str(wind["wind_id"])).rglob("wind.json"):
                    original=json.loads(raw.read_bytes())
                    if all(original.get(k)==wind.get(k) for k in ("result_id","wind_id","profile_sha256","layers")):
                        link(raw,assets/raw.relative_to(archive))
        for p in monthly.glob("*/alignment.json"):
            receipt=json.loads(p.read_bytes())
            sha=receipt["output_sha256"]
            if db.execute("SELECT FROM radar_lighting_products WHERE dataset='real' AND provenance->>'output_sha256'=%s",(sha,)).fetchone() is not None:
                raster=p.parent/"lighting.tif"
                if file_hash(raster)!=sha:
                    raise ValueError("Monthly raster checksum mismatch")
                link(p,assets/"monthly"/p.parent.name/p.name)
                link(raster,assets/"monthly"/p.parent.name/raster.name)
        for name,sha in db.execute("""SELECT DISTINCT metrics->'inputs'->'radar'->>'file',metrics->'inputs'->'radar'->>'sha256'
                FROM klsx_lighting_analysis WHERE source='nightly'"""):
            path=relative(nightly,name)
            if file_hash(path)!=sha:
                raise ValueError("Archived study footprint checksum mismatch")
            link(path,assets/"nightly"/name)
        radar_keys="dataset='real' AND result_id=ANY(%s)"
        selections={
            "radar_grid_cells":("station='KLSX'",()),
            **{t:(radar_keys,(list(ids),)) for t in ("radar_results","radar_cells","radar_vertical_profile",
                "radar_radial_velocity","radar_wind_profiles","radar_wind_layers","radar_received_wind")},
            "radar_lighting_products":("dataset='real' AND station='KLSX'",()),
            "radar_lighting_cells":("dataset='real' AND station='KLSX'",()),
            "klsx_lighting_analysis":("""metrics->'inputs'->>'lighting_sha256'=ANY(%s) AND
                 ((source='scan' AND subject=ANY(%s)) OR (source='nightly' AND subject='night-'||night::text))""",
                 (list(lighting),list(ids))),
        }
        for table,(where,params) in selections.items():
            cur=db.execute(f"SELECT * FROM {table} LIMIT 0")
            cols=[c.name for c in cur.description]
            with db.cursor() as cur, cur.copy(f"COPY (SELECT * FROM {table} WHERE {where}) TO STDOUT",params) as copy:
                with gzip.open(data/(table+".copy.gz"),"wb",compresslevel=3) as f:
                    while block:=copy.read():
                        f.write(block)
            meta["tables"][table]={"columns":cols,"rows":db.execute(f"SELECT count(*) FROM {table} WHERE {where}",params).fetchone()[0]}
        meta["snapshot_utc"]=db.execute("SELECT transaction_timestamp()").fetchone()[0].isoformat()
        meta["observations"]={"from":scans[0]["utc"],"through":scans[-1]["utc"],"nights":sorted({s["migration_night"] for s in scans}),
            "movement":sum(s["regional"]["ff"] is not None and s["regional"]["dd"] is not None for s in scans)}
        meta["lighting"]=[{"kind":k,"period":str(d),"product":p,"collection":c} for k,d,p,c in
            db.execute("SELECT period_kind,period,product,collection FROM radar_lighting_products WHERE dataset='real' ORDER BY period,product")]
    os.environ.update(RADAR_ARTIFACT_ROOT=str(assets.resolve()),RADAR_DATASET="real")
    cfg=Settings()
    for (series,kind,label),members in groups(scans).items():
        refs=summaries(cfg,members,kind)
        meta["history"].extend(refs)
        meta["history_refresh"]["/".join((series,kind,label))]=digest([s["native_manifest_sha256"] for s in members])
    (out/"manifest.json").write_text(json.dumps(meta,indent=2)+"\n",encoding="utf-8")
    print(json.dumps({"snapshot":meta["snapshot_utc"],**meta["observations"],"tables":{t:d["rows"] for t,d in meta["tables"].items()},
                      "summaries":len(meta["history"])},indent=2))


if __name__=="__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    for key in ("out","archive","monthly","nightly"):
        parser.add_argument("--"+key,type=Path,required=True)
    prepare(**vars(parser.parse_args()))

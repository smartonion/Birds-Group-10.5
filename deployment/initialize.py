"""Initialize a new or existing deployment without replaying a seed over live data."""
import gzip
import json
import os
import shutil
from pathlib import Path

from psycopg import sql

from database.radar_store import PostgresPersistence, connect
from radar_stream.bus import topics
from radar_stream.common import Artifacts, REPO, Settings, relative

TABLES = ("radar_grid_cells","radar_results","radar_cells","radar_vertical_profile","radar_radial_velocity",
          "radar_wind_profiles","radar_wind_layers","radar_received_wind","radar_lighting_products",
          "radar_lighting_cells","klsx_lighting_analysis")


def install_artifacts(seed, root):
    # Existing archive objects must agree byte for byte. A failed first run can safely resume.
    import filecmp
    for source in (seed/"artifacts").rglob("*"):
        if not source.is_file():
            continue
        target = root/source.relative_to(seed/"artifacts")
        if target.is_file():
            if not filecmp.cmp(source,target,shallow=False):
                raise ValueError(f"Artifact conflict: {target.relative_to(root)}")
            continue
        target.parent.mkdir(parents=True,exist_ok=True)
        tmp=target.with_name(target.name+".installing")
        shutil.copyfile(source,tmp)
        os.replace(tmp,target)


def validate(db, manifest):
    for table in TABLES:
        count=db.execute(sql.SQL("SELECT count(*) FROM {}").format(sql.Identifier(table))).fetchone()[0]
        if count!=manifest["tables"][table]["rows"]:
            raise RuntimeError(f"Seed row count differs for {table}")
    invalid=db.execute("""SELECT
        EXISTS(SELECT FROM radar_results WHERE synthetic OR dataset<>'real' OR station<>'KLSX'
          OR scan->>'processing_status'<>'success' OR (scan->>'utc')::timestamptz<>utc
          OR scan->>'result_id'<>result_id OR scan->>'migration_night'<>migration_night::text)
        OR EXISTS(SELECT FROM radar_results GROUP BY scan_id HAVING count(*)>1)
        OR EXISTS(SELECT FROM radar_results r LEFT JOIN radar_cells c USING(dataset,result_id)
          GROUP BY r.result_id HAVING count(*) FILTER(WHERE c.grid_m=3000)<>2916
          OR count(*) FILTER(WHERE c.grid_m=6000)<>729)
        OR EXISTS(SELECT FROM radar_cells c LEFT JOIN radar_grid_cells g USING(cell_id)
          WHERE g.grid_m IS DISTINCT FROM c.grid_m)
        OR EXISTS(SELECT FROM radar_lighting_products p LEFT JOIN radar_lighting_cells c
          USING(dataset,station,period_kind,period,product,collection) GROUP BY p.dataset,p.station,p.period_kind,p.period,p.product,p.collection
          HAVING count(*) FILTER(WHERE c.grid_m=3000)<>2916 OR count(*) FILTER(WHERE c.grid_m=6000)<>729)
        OR EXISTS(SELECT FROM radar_lighting_cells WHERE dataset<>'real' OR (radiance IS NULL)<>(valid_area_fraction=0))
        OR EXISTS(SELECT FROM radar_received_wind w LEFT JOIN radar_results r USING(dataset,result_id) WHERE r.result_id IS NULL)
        OR EXISTS(SELECT FROM radar_historical_summaries WHERE synthetic OR dataset<>'real')
        OR EXISTS(SELECT FROM radar_historical_summaries h CROSS JOIN LATERAL jsonb_array_elements(h.summary->'inputs') i
          LEFT JOIN radar_results r ON r.dataset=h.dataset AND r.result_id=i->>'result_id'
          WHERE r.scan->>'native_manifest_sha256' IS DISTINCT FROM i->>'manifest_sha256')""").fetchone()[0]
    if invalid or not db.execute("SELECT 1 FROM map_monthly_radiance WHERE dataset='real' LIMIT 1").fetchone():
        raise RuntimeError("Seed violates the geographic, provenance or historical contract")
    if db.execute("SELECT count(*) FROM radar_historical_summaries").fetchone()[0]!=len(manifest["history"]):
        raise RuntimeError("Historical summary count differs")


def initialize(cfg, seed):
    meta=json.loads((seed/"manifest.json").read_bytes())
    if meta["format"]!=1 or set(meta["tables"])!=set(TABLES):
        raise ValueError("Unsupported seed format or table selection")
    with connect() as db, db.transaction():
        db.execute("SELECT pg_advisory_xact_lock(hashtext('birds-release-init'))")
        for name in ("schema.sql","observatory.sql"):
            db.execute((REPO/"database"/name).read_text(encoding="utf-8-sig"),prepare=False)
        db.execute("""CREATE TABLE IF NOT EXISTS release_seed(id text PRIMARY KEY, installed_at timestamptz DEFAULT now());
            CREATE TABLE IF NOT EXISTS release_history_refresh(scope text PRIMARY KEY,fingerprint text NOT NULL)""")
        db.execute("SELECT set_config('birds.reader_password',%s,true)",(os.environ["GRAFANA_READER_PASSWORD"],))
        db.execute((REPO/"database"/"reader.sql").read_text(),prepare=False)
        installed=db.execute("SELECT id FROM release_seed").fetchone()
        if installed:
            if installed[0]==meta["snapshot_utc"]:
                install_artifacts(seed,cfg.root)
            print("Existing installation preserved. Installed seed:",installed[0])
            return
        for table in (*TABLES,"radar_historical_summaries","radar_processing_events","radar_delivery_receipts","radar_worker_samples","radar_stream_samples","radar_stream_polls"):
            if db.execute(sql.SQL("SELECT 1 FROM {} LIMIT 1").format(sql.Identifier(table))).fetchone():
                raise RuntimeError(f"Unmarked database contains {table}; use a fresh deployment volume or explicitly migrate this database")
        install_artifacts(seed,cfg.root)
        for table in TABLES:
            fields=meta["tables"][table]["columns"]
            copy_sql=sql.SQL("COPY {} ({}) FROM STDIN").format(sql.Identifier(table),sql.SQL(",").join(map(sql.Identifier,fields)))
            with db.cursor() as cur,cur.copy(copy_sql) as copy,gzip.open(seed/"tables"/(table+".copy.gz"),"rb") as f:
                while block:=f.read(1024*1024):
                    copy.write(block)
        adapter=PostgresPersistence(cfg,db)
        artifacts=Artifacts(cfg.root)
        for product in meta["history"]:
            adapter.persist_historical_summary(artifacts.get("history",product))
        with db.cursor() as cur:
            cur.executemany("INSERT INTO release_history_refresh VALUES (%s,%s)",meta["history_refresh"].items())
        validate(db,meta)
        db.execute("INSERT INTO release_seed(id) VALUES(%s)",(meta["snapshot_utc"],))
        print("Restored",meta["tables"]["radar_results"]["rows"],"verified real radar observations")


if __name__=="__main__":
    cfg=Settings()
    print("Kafka partitions:",topics(cfg,int(os.getenv("RADAR_JOB_PARTITIONS","4"))))
    initialize(cfg,Path(os.getenv("RADAR_SEED_DIR","/release/seed")))

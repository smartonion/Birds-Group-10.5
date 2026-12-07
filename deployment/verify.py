"""Verify real database measurements, consumer subscriptions and Grafana provisioning."""
import base64
import json
import os
import sys
import time
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

from confluent_kafka.admin import AdminClient
from confluent_kafka import KafkaException
from database.radar_store import connect
from radar_stream.blackmarble import ACTIVE_PRODUCT, CLOUD, HDF, catalogue, earthdata_token
from radar_stream.common import Settings
from radar_stream.live import latest_day

DASHBOARDS={"birds-live-map","birds-light-overlap","birds-vs-light","birds-trends","stl-klsx-system"}


def nasa():
    try:
        token=earthdata_token()
        day=latest_day()
        tile,name,_=catalogue(day,("h08v05","h09v05"),ACTIVE_PRODUCT)[0]
        request=Request(f"{CLOUD}/{ACTIVE_PRODUCT}/{name}",headers={"Range":"bytes=0-7"})
        request.add_unredirected_header("Authorization","Bearer "+token)
        with urlopen(request,timeout=30) as response:
            if response.read(8)!=HDF:
                print("NASA returned a login page or a non-HDF product. Check the fresh token.")
                return 2
        print("Earthdata returned the HDF signature for",day,tile)
        return 0
    except HTTPError as exc:
        print("Earthdata check returned HTTP",exc.code)
        return 2 if exc.code in (401,403) else 3
    except (TimeoutError,URLError,ValueError,OSError) as exc:
        print("Earthdata check unavailable:",type(exc).__name__)
        return 3


def grafana(path):
    req=Request("http://grafana:3000/api/"+path)
    credentials=os.environ["GRAFANA_ADMIN_USER"]+":"+os.environ["GRAFANA_ADMIN_PASSWORD"]
    req.add_header("Authorization","Basic "+base64.b64encode(credentials.encode()).decode())
    with urlopen(req,timeout=10) as response:
        return json.load(response)


def check():
    cfg=Settings()
    with connect() as db:
        with db.transaction():
            db.execute("SET LOCAL ROLE birds_grafana_reader")
            if db.execute("SELECT has_table_privilege(current_user,'radar_results','INSERT')").fetchone()[0]:
                raise RuntimeError("Grafana reader has write access")
            radar=db.execute("""SELECT count(*),max(utc) FROM radar_results WHERE dataset='real'""").fetchone()
            month=db.execute("SELECT period,product FROM map_monthly_radiance WHERE dataset='real' LIMIT 1").fetchone()
            broad=db.execute("""SELECT result_id,night_date FROM observatory_scan('real','Broad','latest','latest',now())""").fetchone()
            if not radar[0] or not month or not broad:
                raise RuntimeError("Missing real map measurements")
            cells=db.execute("""SELECT count(*) FROM bird_map WHERE dataset='real' AND result_id=%s
                AND resolution_km=6 AND radar_valid""",(broad[0],)).fetchone()[0]
            if not cells or not db.execute("SELECT 1 FROM bird_history WHERE dataset='real' LIMIT 1").fetchone():
                raise RuntimeError("Missing real map cells or history")
            print("Real scans:",radar[0],"latest observed:",radar[1],"monthly background:",*month)
            print("Broad map:",broad[0],"valid 6 km cells:",cells)
        groups=[cfg.group("worker"),cfg.group("storage")]
        admin=AdminClient({"bootstrap.servers":cfg.brokers})
        names=admin.describe_consumer_groups(groups,request_timeout=10)
        for name,future in names.items():
            members=future.result().members
            assignments=sum(len(m.assignment.topic_partitions) for m in members if m.assignment)
            if not members or not assignments:
                raise RuntimeError(f"Awaiting Kafka assignment for {name}")
            print(name,"members:",len(members),"assigned partitions:",assignments)
        if not db.execute("""SELECT 1 FROM radar_stream_samples WHERE namespace=%s
            AND checked_at>now()-interval '90 seconds' AND lag_error IS NULL LIMIT 1""",(cfg.namespace,)).fetchone():
            raise RuntimeError("Awaiting a current monitor sample")
    dashboards={d["uid"] for d in grafana("search?type=dash-db")}
    plugin=grafana("plugins/volkovlabs-echarts-panel/settings")
    if dashboards!=DASHBOARDS or plugin["info"]["version"]!="7.1.0":
        raise RuntimeError(f"Unexpected active dashboards or Business Charts version: {sorted(dashboards)}")
    if grafana("datasources/uid/birds-pg/health")["status"].lower()!="ok":
        raise RuntimeError("Grafana could not query PostgreSQL")
    for uid in ("birds-live-map","birds-vs-light"):
        variables=grafana("dashboards/uid/"+uid)["dashboard"]["templating"]["list"]
        if next(v["current"]["value"] for v in variables if v["name"]=="resolution")!="6":
            raise RuntimeError("Unexpected landing resolution")
    print("Grafana datasource healthy. Five dashboards and Business Charts 7.1.0 ready.")


if __name__=="__main__":
    if sys.argv[1:]==["earthdata"]:
        sys.exit(nasa())
    for attempt in range(12):
        try:
            check()
            break
        except (HTTPError,URLError,RuntimeError,KafkaException) as exc:
            if attempt==11:
                raise
            print("Waiting for application readiness:",str(exc))
            time.sleep(5)

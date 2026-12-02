"""Pair horizontal profile vectors with an archived HRRR BUFKIT point sounding."""
import argparse
import bisect
import csv
from datetime import datetime,timedelta,timezone
import hashlib
import json
import math
import os
from pathlib import Path
import re
from urllib.error import HTTPError
from urllib.parse import urlencode
import urllib.request
import tempfile

def read_sounding(text,station):
    header=re.search(r"(?m)^\s*SNPARM\s*=\s*([^\r\n]+)",text)
    if not header or header[1].strip().split(";")!=["PRES","TMPC","TMWC","DWPC","THTE","DRCT","SKNT","OMEG","CFRL","HGHT"]:
        raise ValueError("Unsupported BUFKIT parameter order")
    profiles={}
    for block in re.split(r"(?=STID\s*=)",text):
        head=re.match(r"STID\s*=\s*(\w+).*?TIME\s*=\s*(\d{6}/\d{4})",block)
        if not head or head[1]!=station: continue
        epoch=datetime.strptime(head[2],"%y%m%d/%H%M").replace(tzinfo=timezone.utc)
        loc=re.search(r"SLAT\s*=\s*([-\d.]+)\s+SLON\s*=\s*([-\d.]+)",block)
        lead=int(re.search(r"STIM\s*=\s*(\d+)",block)[1])
        lines=block.split("CFRL HGHT",1)[-1].strip().splitlines()
        levels=[]
        for upper,lower in zip(lines[::2],lines[1::2]):
            a,b=upper.split(),lower.split()
            if len(a)!=8 or len(b)!=2: break
            try: bearing,speed,z=float(a[5]),float(a[6])*.5144444444,float(b[1])
            except ValueError: break
            if 0<=bearing<=360 and speed>=0 and z>-500:
                theta=math.radians(bearing)
                levels.append((z,-speed*math.sin(theta),-speed*math.cos(theta)))
        profiles[epoch]=(sorted(levels),lead,float(loc[1]),float(loc[2]))
    return profiles

def interpolate(levels,height):
    heights=[r[0] for r in levels]
    i=bisect.bisect_right(heights,height)
    if i and heights[i-1]==height:
        return levels[i-1][1:]
    if i==0 or i==len(levels) or heights[i]-heights[i-1]>1000: return None
    f=(height-heights[i-1])/(heights[i]-heights[i-1])
    return tuple(levels[i-1][j]*(1-f)+levels[i][j]*f for j in (1,2))

def archive_url(cycle,station):
    if not re.fullmatch(r"[A-Z0-9]{4}",station): raise ValueError("Invalid BUFKIT station")
    return f"https://mtarchive.geol.iastate.edu/{cycle:%Y/%m/%d}/bufkit/{cycle:%H}/hrrr/hrrr_{station.lower()}.buf"


def verify_sounding(raw,cycle,station):
    profiles=read_sounding(raw.decode("ascii"),station)
    if any(profiles.get(cycle+timedelta(hours=h),([],None))[1]!=h for h in (0,1)):
        raise ValueError("Wrong station, cycle or lead in BUFKIT file")


def download_sounding(cycle,station):
    url=archive_url(cycle,station)
    try:
        with urllib.request.urlopen(url,timeout=45) as stream: raw=stream.read()
    except HTTPError as exc:
        if exc.code not in (404,429,503):
            raise
        query=urlencode(dict(model="HRRR",station=station,runtime=cycle.strftime("%Y-%m-%dT%H:00"),fall=1))
        url="https://mesonet.agron.iastate.edu/api/1/nws/bufkit.txt?"+query
        with urllib.request.urlopen(url,timeout=45) as stream: raw=stream.read()
    verify_sounding(raw,cycle,station)
    return raw,url


def acquire_sounding(cycle,station,cache):
    """Cache one validated hourly BUFKIT file by forecast cycle and station."""
    canonical=archive_url(cycle,station)
    cache=Path(cache); cache.mkdir(parents=True,exist_ok=True)
    target=cache/f"{cycle:%Y%m%d%H}-{station}.buf"
    if target.is_file():
        raw=target.read_bytes()
        verify_sounding(raw,cycle,station)
        return target
    raw,url=download_sounding(cycle,station)
    with tempfile.TemporaryDirectory(dir=cache) as tmp:
        staged=Path(tmp)/"sounding.buf"
        staged.write_bytes(raw)
        try:
            os.link(staged,target)
        except FileExistsError:
            verify_sounding(target.read_bytes(),cycle,station)
            return target
        # Only the publisher of these bytes writes the access receipt.
        receipt=Path(tmp)/"source.json"
        receipt.write_text(json.dumps(dict(source=canonical,retrieval_url=url,sha256=hashlib.sha256(raw).hexdigest())))
        receipt.replace(target.with_suffix(".source.json"))
    return target

def pair(manifest,destination=None,station="KSTL",source_file=None,cache=None):
    manifest=Path(manifest)
    m=json.loads(manifest.read_text())
    when=datetime.fromisoformat(m["utc"].replace("Z","+00:00"))
    cycle=when.replace(minute=0,second=0,microsecond=0)
    url=archive_url(cycle,station)
    retrieved=None
    if source_file is None and cache is not None:
        path=acquire_sounding(cycle,station,cache)
        raw=path.read_bytes()
        receipt=path.with_suffix(".source.json")
        if receipt.exists():
            meta=json.loads(receipt.read_text())
            if meta["source"]!=url or meta["sha256"]!=hashlib.sha256(raw).hexdigest():
                raise ValueError("Wind acquisition receipt mismatch")
            retrieved=meta["retrieval_url"]
    elif source_file is not None:
        raw=Path(source_file).read_bytes()
    else:
        raw,retrieved=download_sounding(cycle,station)
    prof=read_sounding(raw.decode("ascii"),station)
    l0,lead0,lat,lon=prof[cycle]; l1,lead1,_,_=prof[cycle+timedelta(hours=1)]
    if (lead0,lead1)!=(0,1): raise ValueError("Wrong HRRR forecast cycle")
    radar=m["grid"]
    dlat=math.radians(lat-radar["latitude"]); dlon=math.radians(lon-radar["longitude"])
    distance=12742*math.asin(math.sqrt(math.sin(dlat/2)**2+math.cos(math.radians(lat))*
        math.cos(math.radians(radar["latitude"]))*math.sin(dlon/2)**2))
    if distance>50: raise ValueError("Point sounding too distant")
    frac=(when-cycle).total_seconds()/3600
    profile_file=manifest.parent/"velocity_profile.csv"
    profile_hash=hashlib.sha256(profile_file.read_bytes()).hexdigest()
    if profile_hash!=m["artifacts"]["velocity_profile.csv"]["sha256"]:
        raise ValueError("Radar profile checksum mismatch")
    with profile_file.open() as f: rows=list(csv.DictReader(f))
    out=[]
    for row in rows:
        z=float(row["height"])+m["configuration"]["layer_height_m"]/2
        left,right=interpolate(l0,z),interpolate(l1,z)
        if row["reference_valid"]!="TRUE" or left is None or right is None: continue
        u,v=(a*(1-frac)+b*frac for a,b in zip(left,right))
        au,av=float(row["u"])-u,float(row["v"])-v
        air=math.hypot(au,av)
        out.append(dict(center_m_asl=z,groundspeed_ms=float(row["ff"]),ground_track_deg=float(row["dd"]),
            wind_u_ms=u,wind_v_ms=v,air_u_ms=au,air_v_ms=av,airspeed_ms=air,
            heading_deg=math.degrees(math.atan2(au,av))%360 if air>.01 else None))
    data=dict(result_id=m["result_id"],station=station,radar_distance_km=distance,cycle_utc=cycle.isoformat(),
              source=url,retrieval_url=retrieved,source_sha256=hashlib.sha256(raw).hexdigest(),profile_sha256=profile_hash,
              forecast_fraction=frac,layers=out)
    config=dict(method="point-vector-subtraction",stations=[station],version="1.1")
    data.update(version="1.1",configuration=config,wind_id=identity([m["result_id"],profile_hash,config,data["source_sha256"]]),
        status="estimated" if out else "no_common_valid_layers",utc=m["utc"],longitude=lon,latitude=lat,valid_times_utc=[
        cycle.isoformat(),(cycle+timedelta(hours=1)).isoformat()])
    validate(data,"wind-column.schema.json")
    if destination is not None:
        dest=Path(destination);dest.mkdir(parents=True,exist_ok=True)
        (dest/"hrrr.json").write_text(json.dumps(data,indent=2,allow_nan=False))
        if cache is None:
            (dest/"sounding.buf").write_bytes(raw)
    return data

def compare_columns(manifest,destination,stations,cache):
    """Equal-column vector mean and between-site sensitivity on common altitude layers."""
    if len(set(stations))<2 or len(set(stations))!=len(stations):
        raise ValueError("Supply at least two distinct sounding stations")
    pairs=[pair(manifest,station=s,cache=cache) for s in sorted(stations)]
    tables=[{r["center_m_asl"]:r for r in p["layers"]} for p in pairs]
    layers=[]
    for height in sorted(set.intersection(*(set(t) for t in tables))):
        rows=[t[height] for t in tables]
        mean=lambda k:sum(r[k] for r in rows)/len(rows)
        u,v=mean("air_u_ms"),mean("air_v_ms")
        speed=math.hypot(u,v)
        headings=[r["heading_deg"] for r in rows]
        spread=(max(abs((a-b+180)%360-180) for a in headings for b in headings)
                if None not in headings else None)
        layers.append(dict(center_m_asl=height,groundspeed_ms=rows[0]["groundspeed_ms"],
            ground_track_deg=rows[0]["ground_track_deg"],wind_u_ms=mean("wind_u_ms"),wind_v_ms=mean("wind_v_ms"),
            air_u_ms=u,air_v_ms=v,airspeed_ms=speed,
            heading_deg=math.degrees(math.atan2(u,v))%360 if speed>.01 else None,
            max_pairwise_heading_difference_deg=spread,
            max_pairwise_wind_difference_ms=max(math.hypot(a["wind_u_ms"]-b["wind_u_ms"],a["wind_v_ms"]-b["wind_v_ms"])
                for a in rows for b in rows),
            airspeed_range_ms=[min(r["airspeed_ms"] for r in rows),max(r["airspeed_ms"] for r in rows)],
            near_stationary_ground=rows[0]["groundspeed_ms"]<1,
            near_stationary_air=any(r["airspeed_ms"]<1 for r in rows)))
    ref=pairs[0]
    sources=[{k:p[k] for k in ("station","latitude","longitude","radar_distance_km","source","source_sha256")} for p in pairs]
    config=dict(method="equal-column-vector-mean",stations=sorted(stations),version="1.0")
    radar=json.loads(Path(manifest).read_text())["grid"]
    data=dict(version="1.0",result_id=ref["result_id"],utc=ref["utc"],cycle_utc=ref["cycle_utc"],
        valid_times_utc=ref["valid_times_utc"],forecast_fraction=ref["forecast_fraction"],
        profile_sha256=ref["profile_sha256"],configuration=config,configuration_id=identity(config),
        wind_id=identity([ref["result_id"],ref["profile_sha256"],config,sources]),
        sources=[dict(source,retrieval_url=p["retrieval_url"]) for source,p in zip(sources,pairs)],layers=layers,
        radar_location={k:radar[k] for k in ("latitude","longitude")},
        status="estimated" if layers else "no_common_valid_layers")
    validate(data,"wind.schema.json")
    dest=Path(destination);dest.mkdir(parents=True,exist_ok=True)
    (dest/"wind.json").write_text(json.dumps(data,indent=2,allow_nan=False))
    return data

def identity(obj):
    return hashlib.sha256(json.dumps(obj,sort_keys=True,separators=(",",":")).encode()).hexdigest()

def validate(data,name):
    from jsonschema import Draft202012Validator, FormatChecker
    schema=Path(__file__).resolve().parents[1]/"radar"/name
    Draft202012Validator(json.loads(schema.read_text()),format_checker=FormatChecker()).validate(data)

if __name__=="__main__":
    cli=argparse.ArgumentParser(description=__doc__)
    cli.add_argument("manifest");cli.add_argument("destination");cli.add_argument("--file")
    cli.add_argument("--stations",nargs="+",default=["KSTL"]);cli.add_argument("--cache")
    args=cli.parse_args()
    if len(args.stations)>1:
        if args.file or not args.cache: cli.error("Multiple columns require --cache and separate station files")
        d=compare_columns(args.manifest,args.destination,args.stations,args.cache)
    else:
        d=pair(args.manifest,args.destination,args.stations[0],args.file,args.cache)
    print(d["result_id"],len(d["layers"]))


"""Summarize named scan products by local night and equal-weight sampled dates."""
import argparse
from collections import defaultdict
import csv
from datetime import date
import math
from pathlib import Path
from statistics import mean
import tempfile

from .download import utc,sha256
from .processor import validate_result,read_json,write_json,check_schema,digest,export_cells
from .quality import number


def period_label(d, period):
    d=date.fromisoformat(d)
    if period=="nightly": return d.isoformat()
    if period=="monthly": return d.strftime("%Y-%m")
    if period=="annual": return str(d.year)
    if period=="seasonal":
        return f"{d.year+int(d.month==12)}-{('DJF','MAM','JJA','SON')[(d.month%12)//3]}"
    raise ValueError("Unknown period")


def traffic(samples,max_gap_minutes):
    """Trapezoidal transport across adjacent supported samples within one local night."""
    total=hours=0.
    samples=sorted(samples)
    for (t,a),(s,b) in zip(samples,samples[1:]):
        h=(s-t).total_seconds()/3600
        if 0<h<=max_gap_minutes/60 and a is not None and b is not None:
            total+=h*(a+b)/2
            hours+=h
    return (total if hours else None),hours


def summarize(inventory, period="monthly", max_gap_minutes=45, min_fraction=0., resolution=6000):
    """Inventory paths resolve relative to the inventory file. Each scan contributes once."""
    inventory=Path(inventory).resolve()
    spec=read_json(inventory)
    if not math.isfinite(max_gap_minutes) or max_gap_minutes<=0 or not 0<=min_fraction<=1:
        raise ValueError("Invalid time gap or completeness threshold")
    if resolution not in (3000,6000):
        raise ValueError("Unsupported grid resolution")
    if not spec.get("scans") and not any(spec.get("schedule",{}).values()):
        raise ValueError("Provide observations or a sampling schedule")
    roi=set(spec.get("cell_ids",[]))
    if len(roi)!=len(spec.get("cell_ids",[])): raise ValueError("Duplicate ROI cell")
    inputs=[]
    observations=defaultdict(list)
    values=defaultdict(lambda: defaultdict(list))
    directions=defaultdict(lambda: defaultdict(list))
    vectors=defaultdict(list)
    rates=defaultdict(list)
    seen=set()
    series=None
    scopes=set()
    def record(metric,x):
        n=number(x)
        if n is not None: values[key][metric].append(n)
    def bearing(metric,angle,speed):
        if number(angle) is not None and number(speed) is not None and float(speed)>=.5:
            directions[key][metric].append(float(angle)%360)
    for entry in spec.get("scans",[]):
        p=inventory.parent/entry["manifest"]
        m=validate_result(p.parent)
        if p.name!="result.json": raise ValueError("Expected result.json")
        ident=(m["station"],m["scan_id"])
        if ident in seen: raise ValueError("Duplicate scan or competing processing results")
        seen.add(ident)
        implementation=m.get("implementation",{})
        dependencies=m.get("dependencies",{})
        signature=digest([m["grid_id"],m["processor_version"],m["configuration"],m["clutter_mask"],
                          implementation.get("science.R"),implementation.get("worker.R"),
                          dependencies.get("packages"),dependencies.get("sha256",{}).get("model")])
        if series is not None and signature!=series: raise ValueError("Mixed grids, processing versions or QC settings")
        series=signature
        local=m.get("observation_time",{}).get("local_civil")
        d=m.get("migration_night") or (local[:10] if local else None)
        if not d: raise ValueError("Local date unavailable")
        phase=m["solar_period"]
        key=(phase,d)
        observations[key].append(m["result_id"])
        item={"result_id":m["result_id"],"manifest_sha256":sha256(p)}
        inputs.append(item)
        regional=m["regional"]
        for field in ("vir","rtr","ff","u","v","height"): record("regional."+field,regional[field])
        east,north=number(regional["u"]),number(regional["v"])
        if east is not None and north is not None:
            vectors[key].append(complex(east,north))
            bearing("track",regional["dd"],math.hypot(east,north))
        rates[key].append((utc(m["utc"]),number(regional["rtr"])))
        with (p.parent/"profile.csv").open(newline="") as f:
            for row in csv.DictReader(f):
                layer="profile."+row["height"]+"."
                record(layer+"eta",row["eta"])
                if row["gap"].upper() in ("FALSE","0") and (number(row["n"]) or 0)>=25:
                    for field in ("u","v","ff"): record(layer+field,row[field])
        if "wind" in entry:
            wind_file=inventory.parent/entry["wind"]
            wind=read_json(wind_file)
            check_schema(wind,"wind-column.schema.json" if "station" in wind else "wind.schema.json")
            if (wind["result_id"]!=m["result_id"] or utc(wind["utc"])!=utc(m["utc"]) or
                wind["profile_sha256"]!=m["artifacts"]["velocity_profile.csv"]["sha256"]):
                raise ValueError("Wind result mismatch")
            item["wind_sha256"]=sha256(wind_file)
            scopes.add(wind.get("configuration_id") or digest(["point",wind["station"]]))
            for row in wind["layers"]:
                prefix=f"wind.{row['center_m_asl']:g}."
                for field in ("air_u_ms","air_v_ms","airspeed_ms"): record(prefix+field,row[field])
                bearing(prefix+"heading",row["heading_deg"],row["airspeed_ms"])
        if roi:
            from .context import grid_id
            prefix=grid_id(m["station"],m["grid"],resolution)+"-"
            cells=m["grid"]["rows"]*m["grid"]["columns"]//((resolution//3000)**2)
            if any(not cid.startswith(prefix) or not cid[len(prefix):].isdigit() or not 1<=int(cid[len(prefix):])<=cells for cid in roi):
                raise ValueError("ROI contains invalid geographic cells")
            with tempfile.TemporaryDirectory() as tmp:
                export=export_cells(p,Path(tmp)/"cells.csv",resolution)
                with export.open() as f: active={r["cell_id"]:float(r["VIR"]) for r in csv.DictReader(f) if r["cell_id"] in roi}
            coverage=len(active)/len(roi)
            record("roi.completeness",coverage)
            if coverage>=min_fraction and active:
                record("roi.mean_vir",mean(active.values()))
                for cid,x in active.items(): record("cell."+cid+".vir",x)
    if len(scopes)>1: raise ValueError("Mixed wind methods or stations")
    periods=defaultdict(list)
    for phase,d in sorted(observations): periods[(phase,period_label(d,period))].append((phase,d))
    groups=[]
    for (phase,label),keys in periods.items():
        metrics={}
        nobs=sum(len(observations[k]) for k in keys)
        for name in sorted({v for k in keys for v in values[k]}):
            rows=[values[k][name] for k in keys if values[k].get(name)]
            metrics[name]=dict(value=mean(mean(row) for row in rows),dates=len(rows),observations=sum(map(len,rows)))
        daily_vectors=[vectors[k] for k in keys if vectors[k]]
        if daily_vectors:
            vector=sum(sum(rows)/len(rows) for rows in daily_vectors)/len(daily_vectors)
            support=dict(dates=len(daily_vectors),observations=sum(map(len,daily_vectors)))
            metrics["regional.mean_vector_speed"]=dict(value=abs(vector),**support)
            if abs(vector)>=.5:
                metrics["regional.mean_vector_track"]=dict(value=math.degrees(math.atan2(vector.real,vector.imag))%360,**support)
        circular={}
        for name in sorted({v for k in keys for v in directions[k]}):
            rows=[directions[k][name] for k in keys if directions[k].get(name)]
            u=mean(mean(math.sin(math.radians(a)) for a in r) for r in rows)
            v=mean(mean(math.cos(math.radians(a)) for a in r) for r in rows)
            strength=math.hypot(u,v)
            hist=[mean(sum(int((a+22.5)%360//45)==j for a in r)/len(r) for r in rows) for j in range(8)]
            circular[name]=dict(direction_deg=(math.degrees(math.atan2(u,v))%360 if strength>1e-6 else None),
                resultant=strength,sector_fractions=hist,dates=len(rows),observations=sum(map(len,rows)))
        intervals=[traffic(rates[k],max_gap_minutes) for k in keys]
        hrs=sum(h for _,h in intervals)
        scheduled=spec.get("schedule",{}).get(phase,{})
        dates={k[1] for k in keys}
        expected={dt:n for dt,n in scheduled.items() if period_label(dt,period)==label}
        if phase in spec.get("schedule",{}) and (not dates<=expected.keys() or any(type(n)!=int or n<=0 for n in expected.values()) or
                        any(len(observations[(phase,d)])>expected[d] for d in dates)):
            raise ValueError("Observed dates or counts conflict with schedule")
        groups.append(dict(period=label,solar_period=phase,observed_dates=len(keys),observations=nobs,
            expected_dates=len(expected) if expected else None,expected_observations=sum(expected.values()) if expected else None,
            metrics=metrics,circular=circular,observed_transport_cm2_per_km=sum(x for x,_ in intervals if x is not None) if hrs else None,
            integrated_hours=hrs,dates_with_integrated_intervals=sum(h>0 for _,h in intervals)))
    # Preserve a wholly unobserved prescribed interval as a zero-coverage row.
    known={(g["solar_period"],g["period"]) for g in groups}
    for phase,expected in spec.get("schedule",{}).items():
        for dt,n in expected.items():
            if type(n)!=int or n<=0: raise ValueError("Invalid scheduled count")
        for label in sorted({period_label(d,period) for d in expected}):
            if (phase,label) not in known:
                nums=[n for d,n in expected.items() if period_label(d,period)==label]
                groups.append(dict(period=label,solar_period=phase,observed_dates=0,observations=0,expected_dates=len(nums),
                    expected_observations=sum(nums),metrics={},circular={},observed_transport_cm2_per_km=None,
                    integrated_hours=0,dates_with_integrated_intervals=0))
    config=dict(version="1.0",series=series,period=period,max_gap_minutes=max_gap_minutes,min_fraction=min_fraction,
                resolution_m=resolution,cell_ids=sorted(roi),schedule=spec.get("schedule",{}))
    inputs.sort(key=lambda i:i["result_id"])
    result=dict(version="1.0",analysis_id=digest([config,inputs]),config=config,inputs=inputs,groups=groups)
    check_schema(result,"history.schema.json")
    return result


if __name__=="__main__":
    cli=argparse.ArgumentParser(description=__doc__)
    cli.add_argument("inventory");cli.add_argument("output")
    cli.add_argument("--period",choices=("nightly","monthly","seasonal","annual"),default="monthly")
    cli.add_argument("--max-gap-minutes",type=float,default=45)
    cli.add_argument("--min-fraction",type=float,default=0)
    cli.add_argument("--resolution",type=int,choices=(3000,6000),default=6000)
    args=cli.parse_args()
    write_json(args.output,summarize(args.inventory,args.period,args.max_gap_minutes,args.min_fraction,args.resolution))


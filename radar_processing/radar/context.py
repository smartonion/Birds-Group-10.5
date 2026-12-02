"""Geographic grid identity and historical observation context."""
import hashlib
import json
import math
from datetime import timedelta
from zoneinfo import ZoneInfo


def grid_id(station, grid, spacing=3000):
    if spacing not in (3000,6000) or grid["spacing_m"]!=3000:
        raise ValueError("Unsupported grid resolution")
    # Published worker grids are radar-centered WGS84 AEQD. WKT serializations vary by GDAL build.
    if "azimuthal equidistant" not in grid["crs"].lower() or "WGS 84" not in grid["crs"]:
        raise ValueError("Unexpected radar CRS")
    factor=spacing//3000
    key=[station,"AEQD-WGS84",round(grid["longitude"]*1e7),round(grid["latitude"]*1e7),
         *[round(n*1000) for n in grid["extent_m"]],grid["rows"]//factor,grid["columns"]//factor,spacing]
    return station+"-"+str(spacing)+"-"+hashlib.sha256(json.dumps(key,separators=(",",":")).encode()).hexdigest()[:20]


def solar_elevation(t,lon,lat):
    day=t.timetuple().tm_yday
    hour=t.hour+t.minute/60+(t.second+t.microsecond/1e6)/3600
    g=2*math.pi/(366 if t.replace(month=12,day=31).timetuple().tm_yday==366 else 365)*(day-1+(hour-12)/24)
    c,s=math.cos,math.sin
    eq=229.18*(.000075+.001868*c(g)-.032077*s(g)-.014615*c(2*g)-.040849*s(2*g))
    dec=.006918-.399912*c(g)+.070257*s(g)-.006758*c(2*g)+.000907*s(2*g)-.002697*c(3*g)+.00148*s(3*g)
    angle=math.radians((hour*60+4*lon+eq)/4-180)
    phi=math.radians(lat)
    return math.degrees(math.asin(max(-1,min(1,s(phi)*s(dec)+c(phi)*c(dec)*c(angle)))))


def observation_time(t,station,lon,lat,timezone=None):
    zone=timezone or {"KLSX":"America/Chicago"}.get(station)
    out=dict(timezone=zone,local_civil=t.astimezone(ZoneInfo(zone)).isoformat() if zone else None,
             solar_elevation_deg=solar_elevation(t,lon,lat))
    events={"sunrise":[],"sunset":[]}
    left=t-timedelta(hours=30)
    above=solar_elevation(left,lon,lat)>-.833
    for k in range(1,121):
        right=t+timedelta(minutes=30*k-1800)
        now=solar_elevation(right,lon,lat)>-.833
        if above!=now:
            a,b=left,right
            for _ in range(16):
                mid=a+(b-a)/2
                if (solar_elevation(mid,lon,lat)>-.833)==above:
                    a=mid
                else:
                    b=mid
            events["sunrise" if now else "sunset"].append(b.replace(microsecond=0))
        above,left=now,right
    for kind,times in events.items():
        for label,seq in [("previous",[v for v in times if v<=t]),("next",[v for v in times if v>t])]:
            event=(seq[-1] if label=="previous" else seq[0]) if seq else None
            out[label+"_"+kind+"_utc"]=event.isoformat() if event else None
            out["minutes_"+("since_" if label=="previous" else "until_")+kind]=abs((t-event).total_seconds())/60 if event else None
    return out


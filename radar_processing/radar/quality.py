"""Summarize measurement support without discarding observed low values."""
import csv
import math


def number(value):
    try:
        x = float(value)
    except (ValueError, TypeError):
        return None
    return x if math.isfinite(x) else None


def summarize(directory, result, velocity):
    with (directory/"profile.csv").open(newline="") as f:
        profile = list(csv.DictReader(f))
    supported = [p for p in profile if number(p.get("eta")) is not None]
    fits = [p for p in profile if p.get("gap","").upper() in ("FALSE","0")
            and (number(p.get("n")) or 0)>=25 and all(number(p.get(k)) is not None for k in ("u","v","ff"))]
    vir = result["regional"]["vir"]
    u, v = (number(result["regional"].get(k)) for k in ("u","v"))
    resultant = math.hypot(u,v) if u is not None and v is not None else None
    return dict(
        regional_reflectivity=dict(status="unavailable" if vir is None or not supported else
                                   "observed_zero" if vir==0 else "observed",finite_eta_layers=len(supported),
                                   total_layers=len(profile)),
        spatial_reflectivity=result["map_coverage_quality"],
        regional_velocity=dict(supported_layers=len(fits),vector_magnitude_ms=resultant,
                               direction_resolved=bool(fits and resultant is not None and resultant>=0.5)),
        spatial_doppler=velocity["status"] if velocity else "not_requested",
        wind="requires_wind_pairing",
        weather=result.get("weather_screen",{}),target_composition="unresolved")


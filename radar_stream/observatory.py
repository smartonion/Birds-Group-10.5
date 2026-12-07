"""Readable fields derived only from the original scientific values."""

from math import atan2, degrees, hypot


def scaled(value, factor):
    return None if value is None else value * factor


def direction(angle):
    sectors = ("North", "Northeast", "East", "Southeast", "South", "Southwest", "West", "Northwest")
    return None if angle is None else sectors[int(((angle + 22.5) % 360) // 45)]


def ground(row, angle):
    return dict(ground_speed_kmh=scaled(row.get("ff"), 3.6), travel_direction_deg=angle,
                travel_direction=direction(angle), eastward_speed_kmh=scaled(row.get("u"), 3.6),
                northward_speed_kmh=scaled(row.get("v"), 3.6))


def scan_fields(row):
    region = row["regional"]
    angle = region.get("dd")
    velocity_quality = row["quality"].get("regional_velocity")
    if isinstance(velocity_quality, dict) and velocity_quality.get("direction_resolved") is False:
        angle = None
    return dict(station=row["station"], result_id=row["result_id"], scan_id=row["scan_id"],
                synthetic=row["synthetic"], observation_time=row["utc"], night_date=row["migration_night"],
                bird_activity=region.get("vir"), bird_traffic=region.get("rtr"),
                average_altitude_m=region.get("height"), **ground(region, angle),
                radar_coverage_pct=scaled(row["coverage"].get("retained_fraction"), 100),
                measurement_quality=row.get("map_coverage_quality"))


def job_fields(row):
    return dict(job_status=row.get("state", row.get("processing_status")),
                observation_time=row.get("utc"), processing_started_at=row.get("started_at"),
                processing_completed_at=row.get("finished_at"), processing_time_s=row.get("elapsed_s"),
                acquisition_time_s=(row.get("timing_s") or {}).get("acquisition_validation"),
                cached_result=row.get("cached"), retry_count=None if row.get("attempt") is None else row["attempt"] - 1)


def wind_fields(layer):
    u, v = layer.get("wind_u_ms"), layer.get("wind_v_ms")
    available = u is not None and v is not None
    angle = None if layer.get("near_stationary_ground") else layer.get("ground_track_deg")
    heading = None if layer.get("near_stationary_air") else layer.get("heading_deg")
    return dict(altitude_m=layer.get("center_m_asl"), ground_speed_kmh=scaled(layer.get("groundspeed_ms"), 3.6),
                travel_direction_deg=angle, travel_direction=direction(angle),
                flight_speed_kmh=scaled(layer.get("airspeed_ms"), 3.6), flight_heading_deg=heading,
                wind_available=available, wind_speed_kmh=hypot(u, v) * 3.6 if available else None,
                wind_toward_deg=degrees(atan2(u, v)) % 360 if available and (u or v) else None)


def history_fields(row):
    metrics = row["metrics"]

    def value(name, factor=1):
        return scaled(metrics.get(name, {}).get("value"), factor)

    angle = (row.get("circular", {}).get("track") or {}).get("direction_deg")
    completeness = row.get("observation_completeness")
    if completeness is None and row.get("expected_observations") and row.get("observations") is not None:
        completeness = row["observations"] / row["expected_observations"]
    flight_by_altitude = {
        key.split(".")[1]: scaled(metric["value"], 3.6)
        for key, metric in metrics.items()
        if key.startswith("wind.") and key.endswith(".airspeed_ms")
    }
    return dict(average_bird_activity=value("regional.vir"), average_bird_traffic=value("regional.rtr"),
                average_ground_speed_kmh=value("regional.ff", 3.6), average_altitude_m=value("regional.height"),
                travel_direction_deg=angle, travel_direction=direction(angle),
                radar_coverage_pct=value("map.retained_fraction", 100),
                observation_completeness_pct=scaled(completeness, 100),
                flight_speed_by_altitude_kmh=flight_by_altitude or None)


def extend(kind, row):
    if row is None:
        return row
    if kind == "radar_scan":
        row["observation"] = scan_fields(row)
    elif kind in ("radar_cells_3km", "radar_cells_6km"):
        row.update(bird_activity=row.get("VIR"), measurement_support=row.get("support"))
    elif kind == "vertical_profile":
        angle = None if row.get("direction_below_1ms") else row.get("dd")
        row.update(altitude_m=row["center_m_asl"], bird_activity_at_altitude=row.get("eta"),
                   observation_time=row["utc"], measurement_support=row.get("n"),
                   movement_valid=row.get("reference_valid"), **ground(row, angle))
    elif kind == "radial_velocity_cells":
        for raw, alias in (("observed_radial_ms", "radial_speed_kmh"),
                           ("expected_horizontal_radial_ms", "expected_radial_speed_kmh"),
                           ("residual_ms", "movement_difference_kmh"),
                           ("residual_mae_ms", "absolute_movement_difference_kmh"),
                           ("residual_rms_ms", "movement_variation_kmh")):
            row[alias] = scaled(row.get(raw), 3.6)
        row.update(measurement_support=row.get("paired"), movement_valid=row.get("residual_ms") is not None)
    elif kind == "wind_profile":
        for layer in row.get("layers", []):
            layer.update(wind_fields(layer))
    elif kind == "processing_job":
        row.update(job_fields(row))
    elif kind == "historical_summary":
        row.update(history_fields(row))
    return row


def extend_bundle(bundle):
    for kind in ("radar_scan", "wind_profile", "processing_job"):
        extend(kind, bundle.get(kind))
    for kind in ("vertical_profile", "radar_cells_3km", "radar_cells_6km", "radial_velocity_cells"):
        for row in bundle.get(kind, []):
            extend(kind, row)
    return bundle

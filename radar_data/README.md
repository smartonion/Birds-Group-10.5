Start with [example_scan.json](example_scan.json). It contains one complete synthetic KLSX result. Read `radar_scan.observation` for the timestamp, local migration night, activity, traffic, speed, direction, altitude and coverage. The real radar publisher uses the same names.

| File | Contents |
| --- | --- |
| radar_scans.json | 251 observations. Join the other files on result_id. |
| radar_cells_3km.jsonl.gz and radar_cells_6km.jsonl.gz | One row per scan and cell. Use bird_activity, radar_valid and measurement_support. |
| grid_cells.json and grid_boundaries.geojson | Shared cell centres and polygons keyed by cell_id. Includes 2,916 native cells and 729 larger cells. Use parent_cell_id to relate resolutions. |
| vertical_profiles.jsonl.gz | 20 layers per scan. Read altitude_m, bird_activity_at_altitude, ground_speed_kmh and travel_direction. |
| radial_velocity_cells.jsonl.gz | Signed radial speed and movement differences. Keep cell_id, sweep and base_m_asl together. |
| wind_profiles.json | Available layers include flight_speed_kmh, flight_heading_deg, wind_speed_kmh and wind_toward_deg. |
| processing_jobs.json | 260 attempts including failures and retries. Use job_status, retry_count and processing_time_s. |
| historical_summaries.json | 83 nightly, monthly, seasonal and annual summaries. Average activity, traffic, speed and coverage sit alongside the original metrics and their sample counts. |

Speeds are km/h, altitudes are metres above mean sea level and coverage is a percentage. Bird activity uses cm²/km², activity at altitude uses cm²/km³ and bird traffic uses cm²/km/h. Missing measurements are null. All records describe the original synthetic scenarios. Geographic definitions, scientific fields and their original units remain available to existing importers. Satellite radiance is ingested separately.

From the repository root, replay one fixture with `python -m radar_stream replay --direct --limit 1`. For PostgreSQL fields, units and queries, see [KLSX data for PostgreSQL and Grafana](../KAFKA_DATA.md).

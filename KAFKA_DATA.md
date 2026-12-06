# Kafka data for PostgreSQL and Grafana

KLSX weather radar is the primary feed. Radar uses files and SQLite by default. Set `RADAR_PERSISTENCE=database.radar_store:PostgresPersistence` to store it in PostgreSQL with the four methods below. The tables and Grafana views are in `database/schema.sql`. [Complete synthetic scan](radar_data/example_scan.json) · [Radar fixtures and grid](radar_data/)

## What Kafka publishes

Prefix each topic with `klsx.fixture.` or `klsx.real.` (for example, `klsx.real.radar.results`). Each message includes `schema_version`, `event_type`, `dataset`, `synthetic` and `published_at`.

| Topic suffix | Event type | Data and destination |
| --- | --- | --- |
| `radar.results` | `radar_result` | `persist_radar_result(bundle)` receives one completed scan and its measurements, listed below. |
| `radar.results` | `historical_summary` | `persist_historical_summary(summary)` receives nightly, monthly, seasonal or annual metrics, counts, integrated hours and observed transport. Group by `station`, `solar_period`, `period_kind`, `period` and configuration. |
| `processing.events` | `processing_event` | `persist_processing_event(event)` receives job states keyed by `event_id`. Use `job_id`, `attempt`, `state` and, when present, `worker_id`, `elapsed_s`, `cached` and `error` to track progress and failures. |
| `radar.jobs` | `radar_job` | Real scan requests for workers, with source, observation time and processing options. |
| `radar.dead_letter` | `dead_letter` | Rejection or terminal failure reason for troubleshooting. |

Result messages carry `artifact_ref` and `sha256`. Share `RADAR_ARTIFACT_ROOT` across publishers and consumers (`/var/lib/klsx` in containers). Storage verifies the files and passes grid coordinates and polygons to `persist_grid(cells, boundaries)`. Set `RADAR_PERSISTENCE=module:factory` to select the adapter. Commit database writes before returning so storage can acknowledge Kafka. [Storage interface](radar_stream/storage.py)

## Scan fields Grafana can use

| Data in the bundle | Fields and dashboard use |
| --- | --- |
| `radar_scan` | `result_id` identifies a processed result. `scan_id` identifies the original observation. Use `utc` for time and `migration_night` for nights crossing midnight. Show `status`, `quality` and `coverage.retained_fraction` alongside measurements. |
| `radar_scan.regional` | `vir` is vertically integrated biological reflectivity (cm²/km²). `rtr` is reflectivity traffic rate (cm²/km/h). `ff` is ground speed (m/s), `dd` is travel direction (degrees clockwise from north), `u` and `v` are eastward and northward velocity (m/s), and `height` is mean height above sea level (m). |
| `radar_cells_3km`, `radar_cells_6km` | Map `VIR` where `radar_valid` is true. Key by `result_id` and `cell_id`. Join `cell_id` to grid `latitude` and `longitude` for points or to the GeoJSON feature ID for polygons. `support` and `overlap` describe coverage. |
| `vertical_profile` | One row per result and `height`. Plot `eta` (cm²/km³), `ff` or `dd` against `center_m_asl`. Each scan has 20 layers, each 200 m thick. |
| `radial_velocity_cells` | Optional Doppler diagnostics. Key by result, `cell_id`, `sweep` and `base_m_asl`. Map `observed_radial_ms`, `expected_horizontal_radial_ms` or `residual_rms_ms` (m/s). |
| `wind_profile` | Optional wind estimate. Key by result and `wind_id` when available. Layers give altitude, `wind_u_ms`, `wind_v_ms`, `airspeed_ms` and `heading_deg`. |
| `processing_job` | The attempt that produced the result, including `job_id`, `attempt` and stage timings. The processing event stream also records failed attempts. |

Grafana can query `radar_timeseries` for one row per result or `radar_map` for one row per result and cell. Both include station, result ID, UTC, dataset and synthetic status. For real maps, select `dataset = 'real' AND radar_valid`. The `radar_light_by_cell` view adds the latest matching annual VIIRS point to each 3 km row. The point must be inside the cell and its layer year must match the migration night. Missing radiance stays NULL. [Measurement definitions](radar_processing/docs/CONTRACTS.md)

## Verify the integration

With the PostgreSQL adapter selected, run this twice. Direct replay uses the same storage methods as Kafka.

```sh
python -m radar_stream replay --direct --start 2025-10-18 --end 2025-10-18
```

Set Grafana to synthetic KLSX scans on October 18, 2025, from 00:00 to 08:00 UTC (migration night October 17). After either run, expect 22 unique results from 23 attempts, 440 altitude rows, 64,152 cells at 3 km and 16,038 cells at 6 km. Full fixture replay publishes 251 scans, 260 attempts and 83 historical summaries.

## Optional BirdCast feed

`birdcast.observations` carries each interval as JSON. The existing PostgreSQL consumer maps `event_id` to `bird_migration.observation_id` and stores `observed_at`, `region`, `night`, `birds_aloft`, `ground_speed_mph`, `direction_deg`, `mean_height_ft_agl` and `high`. Use `is_synthetic` to filter its rows. [BirdCast sample](birdcast/data/sample.synthetic.json)

# KLSX data for PostgreSQL and Grafana

For the live map, use `map_monthly_radiance` for background lighting, `map_bird_activity` for the selected scan and `map_regional_movement` for its arrow. For any stored scan, use `bird_activity` and `bird_map`. Filter by `dataset` (`real` or `fixture`). One `scan_id` identifies a NOAA observation. A `result_id` identifies a particular processing result. Join radar measurements on **dataset and result_id**. For maps also match `cell_id` and choose one `resolution_km` (3 or 6). The static grid supplies coordinates, boundaries and parent cell IDs.

## PostgreSQL views

Radar views carry dataset, synthetic, station, result_id, observation_time (UTC timestamp) and night_date (local migration night). Map views include grid_id, cell_id, latitude, longitude and resolution_km.

| View | One row per | Measurements and selectors |
| --- | --- | --- |
| bird_activity | Result | scan_id, bird_activity, bird_traffic, ground_speed_kmh, travel_direction_deg, travel_direction, eastward_speed_kmh, northward_speed_kmh, average_altitude_m, radar_coverage_pct, measurement_quality |
| bird_map | Result and cell | bird_activity, radar_valid, measurement_support (native spatial support), distance_km |
| bird_altitudes | Result and altitude | altitude_m, bird_activity_at_altitude, ground_speed_kmh, travel_direction_deg, travel_direction, eastward_speed_kmh, northward_speed_kmh, measurement_support (velocity samples), movement_valid (velocity reference quality) |
| bird_movement | Result and altitude | altitude_m, ground_speed_kmh, travel_direction_deg, travel_direction, movement_valid, flight_speed_kmh, flight_heading_deg, wind_speed_kmh, wind_toward_deg, wind_available. Layers remain visible when wind is missing. |
| bird_movement_map | Result, cell, sweep and layer_base_m | radial_speed_kmh, expected_radial_speed_kmh, movement_difference_kmh (signed residual), absolute_movement_difference_kmh (mean absolute residual), movement_variation_kmh (RMS residual), measurement_support (paired samples), movement_valid (signed residual available) |
| lighting_map | Dataset, station, product, collection, period kind, period and cell | period_kind, period, night_date if supplied, product, collection, radiance, radiance_category, lighting_coverage_pct, lighting_valid, measurement_quality |
| birds_and_lights | Result and cell for the daily product | bird_activity, radiance, radar_valid, lighting_valid, lighting_coverage_pct, radiance_category, paired, high_radiance_high_activity, period_kind, period, product. Use `birds_and_lights('monthly')` for the monthly reference. Each query selects one product kind. |
| lighting_comparison | Subject, product kind, resolution, footprint and radiance category | dataset, synthetic, station, subject, source (scan or nightly), result_id for scans, night_date, period_kind, period, product, collection, lighting_sha256, resolution_km, footprint, radiance_category, average_bird_activity, median_bird_activity, relative_bird_activity, activity_difference_pct, lighting_correlation, distance_adjusted_correlation, city_adjusted_correlation, observed_cells, eligible_cells, observed_area_km2, eligible_area_km2, paired_coverage_pct |
| bird_history | Dataset, station, solar period, summary period and configuration | synthetic, period_kind, period, period_start, solar_period, config_id, analysis_id, average_bird_activity, average_bird_traffic, average_ground_speed_kmh, travel_direction_deg, travel_direction, average_altitude_m, flight_speed_by_altitude_kmh (mean speeds keyed by altitude in m), radar_coverage_pct, observations, sampled_dates, expected_dates, expected_observations, observation_completeness_pct, integrated_hours, observed_transport_cm2_per_km |
| system_status | Processing event | dataset, synthetic, station, event_id, logical_job_id, job_id, attempt, retry_count, job_status, worker_id, scan_id, result_id, observation_time, processing_started_at, processing_completed_at, processing_time_s, acquisition_time_s (includes validation), cached_result, peak_memory_bytes, stage, error, published_at, ingested_at. Count distinct logical_job_id for submitted, completed or terminal_failure states. For data freshness use the latest observation_time or ingested_at. Live Kafka lag is available via `python -m radar_stream --dataset real lag`. |

### Reading the measurements

- `bird_activity` is vertically integrated biological reflectivity (VIR, cm²/km²). `bird_activity_at_altitude` is layer reflectivity (eta, cm²/km³). `bird_traffic` is reflectivity traffic rate (RTR, cm²/km/h). These are radar measurements. Bird counts belong to the separate BirdCast feed.
- Speeds are km/h. Ground speed describes movement over the ground. Flight speed estimates movement relative to the air after accounting for wind. Directions point **toward** the given bearing clockwise from north. Radial speed measures motion along the radar beam. All altitudes are metres above mean sea level. Retain sweep and layer when comparing radial measurements.
- Coverage fields ending in `_pct` range from 0 to 100. NULL denotes an unavailable measurement. A measured zero remains zero. Use quality fields even when a numerical value is present.
- Radiance uses nW/cm²/sr. Daily Black Marble (NOAA-20 VJ146A2 or historical Suomi-NPP VNP46A2, Collection 002) uses direct, quality-screened nighttime retrievals. The KLSX daily product is associated with the UTC acquisition day following the local evening. The monthly VIIRS composite describes the migration night's calendar month. Acquisition date alone gives no exact overpass time.
- Usable lighting covers at least 80% of the cell. Categories within radar range are dark (<1), intermediate (1 to <10), and bright (≥10). High overlap requires a paired cell, bright lighting and activity ≥10,000 cm²/km². Unpaired overlap is NULL.
- Category means and medians use geographic area. Relative activity divides category activity per unit area by the average over the paired footprint. A ratio of 1.25 means 25% higher activity per unit area. Correlations apply to the whole footprint and repeat across its category rows. `observed` uses the available area, and `common` uses the area shared across observations in the analysis. These comparisons describe associations.
- Historical averages retain the processor's date weighting. `observed_transport_cm2_per_km` integrates traffic over supported intervals totaling `integrated_hours`. Detailed metric-specific dates, sample counts and unconverted values remain in `radar_history_metrics`.

## Live map layers

Filter every layer by `dataset='real'` and `station='KLSX'`. Use one resolution at a time. Each marker is a cell centre; the canonical GeoJSON supplies the polygon with the same cell ID.

| Layer | Query interface | Fields to bind |
| --- | --- | --- |
| Monthly background | `map_monthly_radiance` | latitude, longitude, cell_id, resolution_km, radiance, lighting_coverage_pct, period (month), product, collection, sha256. The newest verified month with all 3 km and 6 km cells meeting 80% coverage stays selected. |
| Bird activity | `map_bird_activity` | latitude, longitude, cell_id, bird_activity, radar_valid, result_id, observation_time, age_s, radar_coverage_pct, measurement_quality. Select either `selection='latest'` or `selection='broad'`. Broad coverage requires at least 50% of eligible cells overall and at least 25% coverage in each quadrant and range band. |
| Regional arrow | `map_regional_movement` | Use the same selection as the bird layer. Anchor at latitude/longitude, rotate toward travel_direction_deg, size by ground_speed_kmh, display average_altitude_m. Draw only where arrow_valid. One estimate applies to the region. |
| Daily satellite observations | `daily_radiance_change` | period, product, collection, cell_id, latitude, longitude, radiance, lighting_valid, lighting_coverage_pct, reference_date, reference_radiance, reference_coverage_pct, radiance_change (nW/cm²/sr). The reference is the **preceding calendar day** on the same sensor, collection, grid and processing method. The difference is NULL unless both cells have ≥80% valid area. |
| Scan selectors | `map_radar_scans` | selection, scan_id, result_id, observation_time, age_s, radar_coverage_pct. Display both timestamps when a broad scan is older. An absent broad row means none qualifies. |
| Operations | `stream_performance`, `system_status`, `stream_lag` | Distinct discovered/submitted/completed/failed jobs, failed attempts, mean completed duration, per-attempt status and duration. Worker counts use heartbeats. Kafka lag is per group/topic/partition as of checked_at. free_bytes measures the artifact drive. inference_paused records whether the monitoring host met a pause threshold. |

Use `bird_altitudes` and `bird_movement` for altitude-specific ground and air-relative estimates. `bird_movement_map` retains signed radial diagnostics at their original sweep and altitude. The map background can be displayed with any scan if its month is visible. For a same-night scientific comparison use `birds_and_lights`, which matches periods; it never substitutes the background for missing daily measurements. Where both daily satellites exist, that join prefers NOAA-20. `lighting_map` exposes both products individually. Wind events may precede or follow radar; PostgreSQL matches their exact dataset and result ID.

```sql
SELECT cell_id, latitude, longitude, radiance, period, product
FROM map_monthly_radiance WHERE dataset='real' AND station='KLSX' AND resolution_km=3;

SELECT cell_id, latitude, longitude, bird_activity, observation_time, age_s
FROM map_bird_activity WHERE dataset='real' AND station='KLSX' AND selection='latest' AND resolution_km=3 AND radar_valid;

SELECT latitude, longitude, ground_speed_kmh, travel_direction_deg, average_altitude_m, observation_time
FROM map_regional_movement WHERE dataset='real' AND station='KLSX' AND selection='latest' AND arrow_valid;
```

## Example queries

```sql
-- Regional activity over a local migration night
SELECT observation_time, bird_activity, ground_speed_kmh, travel_direction
FROM bird_activity WHERE dataset='real' AND night_date='2025-10-07' ORDER BY observation_time;

-- Geographic activity and altitude profile for the latest processed scan
SELECT cell_id, longitude, latitude, bird_activity FROM bird_map
WHERE dataset='real' AND result_id IN
  (SELECT result_id FROM map_radar_scans WHERE dataset='real' AND station='KLSX' AND selection='latest')
  AND resolution_km=3 AND radar_valid;

SELECT altitude_m, bird_activity_at_altitude, ground_speed_kmh FROM bird_altitudes
WHERE dataset='real' AND result_id IN
  (SELECT result_id FROM map_radar_scans WHERE dataset='real' AND station='KLSX' AND selection='latest')
ORDER BY altitude_m;

-- Paired map and area-weighted bright/dark comparison
SELECT cell_id, latitude, longitude, bird_activity, radiance, high_radiance_high_activity
FROM birds_and_lights WHERE dataset='real' AND night_date='2025-10-07' AND resolution_km=3 AND paired;

SELECT radiance_category, observed_cells, average_bird_activity, activity_difference_pct
FROM lighting_comparison WHERE dataset='real' AND station='KLSX' AND source='scan' AND night_date='2025-10-07'
  AND period_kind='daily' AND resolution_km=3 AND footprint='observed';
```

## Operational diagnostics

| Interface | How to read it |
| --- | --- |
| `stream_lag_history` | Timestamped committed and end offsets and backlog per dataset, namespace, group, topic and partition. Sum partitions from the same sample. Worker lag includes in-progress and retry messages. |
| `stream_health` | Artifact-drive free bytes, inference pause status, sample time and lag collection error. A pause means less than 1.5 GiB of free artifact space or, on Windows, less than 3 GiB of available commit. If Kafka is unreachable, disk samples continue and the backlog is unknown. |
| `stream_lag` | Most recent sample per namespace. Check its age. An absent partition sample gives no evidence of zero lag. |
| `worker_status`, `worker_history` | Worker ID, host, PID, state, job and attempt. A fresh heartbeat means online. States include starting (`online`), idle, processing and paused. Graceful shutdown reports offline. After 60 seconds without a heartbeat the current view reports offline. Historical rows describe the interval from checked_at until valid_until; gaps beyond that interval indicate a missing heartbeat. |
| `job_latency` | One completed or failed execution. Includes queue_wait_s, processing_s, result_publication_s, persistence_latency_s, end_to_end_s and observation_to_store_s. Persistence splits into storage_wait_s (delivery through validation) and database_write_s (result-write transaction up to its receipt). Use worker_id, execution_id, job_id, attempt and cached_result to compare like runs. |
| `stream_rates(start_time, end_time, bucket, dataset, namespace)` | Counts starts, successful and failed executions, retries scheduled, terminal failures, cache hits and distinct completed logical jobs within each bucket. jobs_per_minute uses actual bucket duration. The namespace argument is optional. |
| `system_status`, `stream_performance` | Detailed event timeline and cumulative totals. online_workers counts fresh non-offline heartbeats, including paused workers. recently_active_workers counts processing workers. |

The monitor samples every 20 seconds. The live discovery poll also records a snapshot. A missing host on a lag sample identifies the older discovery snapshot format. Heartbeats use the worker clock for scheduling and PostgreSQL timestamps for liveness. Sampling continues during R and MistNet execution. Only lag, disk samples and heartbeat history expire after 14 days. An offline worker ages out of the inventory after its last retained heartbeat.

Queue wait starts at the enqueue timestamp for the individual attempt. Processing runs from worker start until the scientific subprocess returns. Publication runs from creating the result envelope until broker acknowledgement. Persistence latency runs from the result envelope timestamp to the receipt recorded after database writes in the same transaction, just before commit. End-to-end latency starts at the original job submission; observation-to-store starts at radar acquisition. Kafka and database I/O may overlap. Clock synchronization matters across hosts. Old executions retain their recorded attempt duration. Missing timings and resources remain NULL. Each new execution has its own persistence receipt, including cached results. Replaying the same message preserves its first receipt.

Job CPU is sampled cumulative user plus system CPU seconds across the scientific Python process and its descendants. `avg_cpu_pct` divides those CPU seconds by processing wall time. One fully used core is 100%, and parallel work can exceed 100%. Peak memory is the largest simultaneous sum of their resident bytes. One-second sampling includes R and MistNet work executing inside R. Short-lived children or spikes between samples may be missed. Shared pages can count in multiple processes. These are application process measurements. Host-wide CPU, container limits, and volume utilization belong to the EC2 monitoring setup. Use host and UTC timestamps to align both sources.

```sql
SELECT checked_at, consumer_group, sum(consumer_lag) AS backlog
FROM stream_lag_history WHERE namespace='klsx.real.laptopdaily'
  AND checked_at >= now()-interval '1 hour'
GROUP BY checked_at,consumer_group ORDER BY checked_at;

SELECT worker_id, host, state, online, checked_at, job_id FROM worker_status
WHERE namespace='klsx.real.laptopdaily';

SELECT processing_started_at, scan_id, worker_id, attempt, cached_result,
       queue_wait_s, processing_s, result_publication_s, storage_wait_s, database_write_s,
       end_to_end_s, cpu_time_s, avg_cpu_pct, peak_memory_bytes
FROM job_latency WHERE namespace='klsx.real.laptopdaily'
ORDER BY processing_started_at DESC LIMIT 30;

SELECT * FROM stream_rates(now()-interval '1 hour',now(),interval '5 minutes',
                           'real','klsx.real.laptopdaily');
```

Attempt success is completed executions divided by completed plus failed executions. Logical-job success is distinct jobs completed divided by distinct jobs with a completion or terminal failure in the bucket. Empty buckets report zero counts and NULL rates when there is no denominator for success. Retryable failures appear before their final job outcome. A job that runs in multiple buckets can appear in each relevant bucket. For one rate across the experiment, use its full duration as the bucket. Earlier events with no recorded namespace appear in the dataset-wide totals when the namespace argument is omitted.

For the one-worker versus two-worker benchmark, use a separate real-data `RADAR_NAMESPACE` per run. Before starting workers, run `python -m radar_stream --dataset real topics --partitions 2` in each namespace. Use one shared jobs consumer group and the same two-partition layout in both runs. Start one or two `python -m radar_stream.live --worker` processes with distinct `RADAR_WORKER_ID` values. Use the same scans and cache conditions, and run one independent monitor per namespace. Submit a manifest with `python -m radar_stream --dataset real manifest PATH_TO_CSV`. Compare completed jobs, failed attempts, cached_result, processing_s, cpu_time_s and peak_memory_bytes. Cached and uncached jobs have different costs. No partition changes are needed on the live laptop topic.

For a recovery demonstration, stop one benchmark worker, keep the monitor running and watch worker_status and stream_lag_history. Restart with the same worker ID. An interrupted attempt can leave a started event without an outcome. Kafka can redeliver its uncommitted job; execution_id distinguishes the new execution and result_id keeps the radar record idempotent.

## Kafka and persistence

Topic names start with `RADAR_NAMESPACE`. Defaults are `klsx.real` and `klsx.fixture`. The configured laptop uses `klsx.real.laptopdaily`. For example, its jobs topic is `klsx.real.laptopdaily.radar.jobs`. Publishers, workers and storage must share the namespace and `RADAR_ARTIFACT_ROOT`.

| Topic suffix | Contents |
| --- | --- |
| `radar.jobs` | One `radar_job` per submitted attempt. It carries the source reference, station, scan_id, utc, processing options, job_id and attempt. Retries retain job_id. |
| `radar.results` | `radar_result`, `historical_summary`, `grid_lighting` and `wind_profile`. Large payloads use a shared artifact path and SHA-256 checksum. |
| `processing.events` | Discovery, submission, start, completion, failed attempt, scheduled retry and terminal failure. Read `system_status` for the stage, error and timing of each attempt. |
| `radar.dead_letter` | Rejected messages and jobs that reached terminal failure. |

Live discovery checks NOAA every 30 seconds. Each completed daytime or nighttime volume has its own scan ID. Overlapping polls catch late files and skip previously submitted scans. One continuous worker consumes the jobs in sequence and commits each job offset after publishing its result or failure outcome. Retryable errors enqueue another attempt, up to three total by default (`RADAR_MAX_ATTEMPTS`). Storage verifies referenced artifacts, persists each message and then commits its own offset. Replaying a result preserves its database identity.

A radar result event carries an `observation` summary. The artifact contains `radar_scan.observation`, both map resolutions, altitude profiles and spatial Doppler measurements. A `grid_lighting` event references one whole product period, including all 2,916 native 3 km cells and 729 derived 6 km cells. Cells with no direct measurement retain NULL radiance and zero valid area. PostgreSQL exposes valid area as a percentage. A standalone wind profile attaches to its radar result by dataset and result_id, including when wind arrives first.

For operations, `observation_time` is when the radar scanned. Use `published_at` to order job events and `processing_time_s` for runtime. The latest submitted scan can be newer than the latest stored observation. Worker lag counts uncommitted messages, including retries. An idle worker can be subscribed with zero lag.

```sql
-- Most recent sample and its broker offsets
SELECT namespace, checked_at, consumer_group, topic, partition, consumer_lag, inference_paused
FROM stream_lag WHERE dataset='real' AND station='KLSX' ORDER BY namespace, topic, partition;

-- Most recent attempts and outcomes
SELECT scan_id, attempt, job_status, observation_time, published_at, processing_time_s, stage, error
FROM system_status WHERE dataset='real' AND station='KLSX'
ORDER BY published_at DESC LIMIT 10;
```

Apply `database/schema.sql` using the existing database setup in the project README. To replay one synthetic scan through the configured storage adapter, run `python -m radar_stream replay --direct --limit 1`. Use `RADAR_PERSISTENCE=database.radar_store:PostgresPersistence` for PostgreSQL. See [the fixture guide](radar_data/README.md) for file mappings.

BirdCast uses `birdcast.observations` and the separate `bird_migration` table. Its bird counts, mph and heights above ground retain their original meanings.

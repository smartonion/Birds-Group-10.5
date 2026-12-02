# Measurement and integration contracts

## Publication and identity

`process_scan(radar_file, output_dir="results", *, cache_dir=None, config=None, clutter_mask="auto", target=None, expected_station=None, velocity=False, timezone=None, cache_days=None)` accepts a compatible Level II path, archive key or supported NOAA URL. It validates the raw header, scan time and station. If supplied, a target must be within five minutes. A successful call publishes in a directory named for its result ID, using a per-result lock, private staging and a final directory rename. Reading a cached publication revalidates its receipt, checksums and declared artifacts. A technical failure raises and writes a separate JSON diagnostic with the source, stage, time and available native worker log.

| Identity | Meaning |
|---|---|
| `scan_id` and input SHA-256 | Radar observation and exact input bytes. Multiple processing results can describe one scan. |
| `result_id` | Scan plus processing identity including configuration, code, native environment, optional velocity and mask. Different systems can produce numerically matching results with different IDs. |
| `grid_id`, `grid_id_6km`, `cell_id` | Geographic footprint and resolution. Canonical WGS84 radar-centered azimuthal equidistant origin, extent and shape avoid dependence on OS-specific WKT. Cell numbers start at one in the northwest and advance by row. |
| `wind_id` | Wind estimate linked to a radar result, forecast cycle, stations and sounding inputs. |
| `config_id`, `analysis_id` | Analytical settings, and the specific derived estimate with its input identities. |

The default raw cache retains inputs. When the caller sets `cache_days`, managed objects are registered with a hash and last access time. Expiry applies after processing and checks the registered checksum. Local inputs and pre-existing unregistered files remain caller-managed. Record the batch's failures separately from completed results to count every scheduled observation.

## Radar result 1.2 and optional velocity 1.1

Read JSON by field and CSV by column name. Published `result.json` is accompanied by `result.sha256`. Manifest schemas 1.0, 1.1 and 1.2 remain available for their corresponding publications. `validate_result(directory)` checks the versioned JSON schema, hash receipt and required artifacts. [Current schema](../radar/result-v1.2.schema.json)

| Product | Units, supports and joins |
|---|---|
| `regional.json` | Identical to the manifest's `regional` object. VIR is integrated radar cross-sectional area, cm²/km². RTR is instantaneous reflectivity traffic rate, cm²/km/h. Ground speed, east and north components use m/s. Track points toward the direction of travel clockwise from north. Mean height is in metres above sea level. The altitude calculation uses the regional profile within the fitting annulus. |
| `profile.csv` | One record per 200 m layer under the validated configuration. `height` is the lower ASL boundary, `eta` is linear cm²/km³; dBZ is logarithmic. Native `n`, `gap`, `sd_vvp` and echo sample counts describe support. Empty fields represent missing values, and the text `NaN` preserves an ODIM undetect where exposed by the reader. Treat `w` as a fit diagnostic. |
| `vir_3km.tif`, `vir_6km.tif` | Screened linear VIR in cm²/km². 3 km uses a radar-gate lookup at each grid center. A 6 km value is the mean of four valid 3 km centers. Missing cells remain missing. |
| `diagnostics.tif` | Named bands include native VIR, adjustment R, beam overlap, sums of observed/expected linear eta, sweep support, range in km, in-range flag, clutter flag and final radar validity. Use the validity band when reading the unscreened diagnostics. |
| Optional `velocity.json`, `velocity_profile.csv`, `radial_cells.csv.gz` | Per-sweep Nyquist limits, altitude fit support and signed or absolute line-of-sight residuals in m/s. A radial row’s `cell` joins to the suffix of its canonical 3 km cell ID. [Velocity schema](../radar/velocity-v1.1.schema.json) |
| Cell export and boundaries | Valid records include result, station, scan, UTC, cell ID, projected meters, WGS84 lon/lat and QC values. GeoJSON polygons also include unobserved cells. A boundary can be cached independently of any scan. |

## Reading quality

`processing_status=success` describes completion. The legacy status `usable` can occur with a single valid map cell. For geographic interpretation read `quality`, the full coverage fractions, altitude support and warnings.

- Regional reflectivity reports finite eta layers and distinguishes observed, observed zero and unavailable. Estimates can be based on a limited height range.
- Map coverage reports retained versus eligible cells, each quadrant, and ranges inside/outside 35 km. A broad map requires at least half of eligible cells and at least a quarter of each reported geographical subdivision. These are display thresholds chosen for this component.
- Regional motion includes screened layer count, magnitude of the regional component vector, and a direction indicator with a 0.5 m/s threshold. The layer-level velocity diagnostic flags speed below 1 m/s separately. Both are empirical interpretive flags. The radial product records its own pairing and measurement counts.
- `weather_screen.fraction` divides weather-or-fringe gates by finite detected, classified gates on the selected sweeps. A value of 0.77 means 77% of those gates were removed by the screen. It cannot validate classification accuracy or establish rain-free retained echoes.
- Wind quality depends on supported heights and agreement between the model sites. The base radar result also records uncertainty about target composition.

## Wind and historical summaries

Add `--wind` to a real scan request to estimate air-relative movement. The wind product records model cycle, valid times, interpolation fraction and source hashes. Read `airspeed_ms` and `heading_deg` together with the supported altitude layers. [Wind schema](../radar/wind.schema.json)

`radar.history.summarize` accepts an inventory with a `scans` array. Each entry names a `manifest` and an optional `wind` file, with paths relative to the inventory. Wind must match the radar result and use a consistent method across the series. Set `schedule` by solar period and local date for expected counts. Set `cell_ids` for a fixed geographic region. Nightly groups use local migration night. December belongs to the following year’s DJF season.

An arithmetic metric is averaged within each date and then across dates with that metric. A densely sampled date therefore has one date's weight. `dates` and `observations` give the effective support **per metric**. Missing quantities have no metric entry. `regional.mean_vector_speed` and `regional.mean_vector_track` use averaged paired east/north components; `regional.ff` averages reported scalar ground speeds. Circular distributions use unit vectors from resolved headings and report their resultant length, mean bearing and eight directional sector fractions. The circular summary is a different question from the direction of the mean velocity vector.

For a fixed region, summaries report each cell and the mean across available cells when coverage meets `min_fraction`. A scheduled empty period has zero observations and null transport. Integrating reflectivity traffic rate uses adjacent finite measurements on the same date and solar phase, up to 45 minutes apart by default. Read `integrated_hours` alongside the estimated transport in cm²/km. [History schema](../radar/history.schema.json)


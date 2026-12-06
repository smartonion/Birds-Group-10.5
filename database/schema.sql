CREATE TABLE IF NOT EXISTS bird_migration (

    observation_id     TEXT PRIMARY KEY,
    region             TEXT NOT NULL,
    observed_at        TIMESTAMPTZ NOT NULL,
    birds_aloft        INTEGER CHECK (birds_aloft >= 0),
    ground_speed_mph   DOUBLE PRECISION CHECK (ground_speed_mph >= 0),
    direction_deg      DOUBLE PRECISION CHECK (direction_deg BETWEEN 0 AND 360),
    mean_height_ft_agl DOUBLE PRECISION CHECK (mean_height_ft_agl >= 0),
    ingested_at        TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS bird_migration_observed_at_idx
    ON bird_migration (observed_at);

ALTER TABLE bird_migration
    ADD COLUMN IF NOT EXISTS night DATE,
    ADD COLUMN IF NOT EXISTS high BOOLEAN,
    ADD COLUMN IF NOT EXISTS is_synthetic BOOLEAN GENERATED ALWAYS AS
        (starts_with(observation_id, 'synthetic:')) STORED;

CREATE UNIQUE INDEX IF NOT EXISTS bird_migration_region_time_dataset_idx
    ON bird_migration (region, observed_at, is_synthetic);
ALTER TABLE bird_migration DROP CONSTRAINT IF EXISTS bird_migration_region_observed_at_key;

CREATE TABLE IF NOT EXISTS light_pollution (
    snapshot_id      TEXT PRIMARY KEY,
    label            TEXT NOT NULL,
    query_layer      TEXT NOT NULL,
    query_type       TEXT NOT NULL CHECK (query_type IN ('point', 'area')),
    longitude        DOUBLE PRECISION NOT NULL,
    latitude         DOUBLE PRECISION NOT NULL,
    radiance_value   DOUBLE PRECISION CHECK (radiance_value IS NULL OR radiance_value >= 0),
    pixel_count      INTEGER CHECK (pixel_count IS NULL OR pixel_count >= 0),
    sum_value        DOUBLE PRECISION,
    mean_value       DOUBLE PRECISION,
    std_dev          DOUBLE PRECISION,
    min_value        DOUBLE PRECISION,
    max_value        DOUBLE PRECISION,
    fetched_at       TIMESTAMPTZ NOT NULL,
    ingested_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    source           TEXT NOT NULL DEFAULT 'lightpollutionmap.info'
);

CREATE INDEX IF NOT EXISTS light_pollution_location_idx
    ON light_pollution (longitude, latitude);

CREATE INDEX IF NOT EXISTS light_pollution_fetched_at_idx
    ON light_pollution (fetched_at);

ALTER TABLE light_pollution
    ADD COLUMN IF NOT EXISTS label TEXT;

ALTER TABLE light_pollution ADD COLUMN IF NOT EXISTS is_synthetic BOOLEAN
    GENERATED ALWAYS AS (starts_with(snapshot_id, 'synthetic:')) STORED;

-- KLSX weather radar (written by database/radar_store.py; see KAFKA_DATA.md).
-- `dataset` is 'fixture' or 'real'. Rows upsert within a dataset and missing values stay NULL.

-- Static 3 km and 6 km analysis grids. `boundary` is the GeoJSON polygon of the cell.
CREATE TABLE IF NOT EXISTS radar_grid_cells (
    cell_id           TEXT PRIMARY KEY,
    station           TEXT NOT NULL,
    grid_id           TEXT NOT NULL,
    grid_m            INTEGER NOT NULL CHECK (grid_m IN (3000, 6000)),
    cell              INTEGER NOT NULL,
    x_m               DOUBLE PRECISION,
    y_m               DOUBLE PRECISION,
    longitude         DOUBLE PRECISION NOT NULL,
    latitude          DOUBLE PRECISION NOT NULL,
    distance_km       DOUBLE PRECISION,
    within_range      BOOLEAN,
    clutter_candidate BOOLEAN,
    parent_cell_id    TEXT,
    boundary          JSONB
);

-- One row per completed scan. `scan` keeps the full radar_scan object.
CREATE TABLE IF NOT EXISTS radar_results (
    dataset              TEXT NOT NULL CHECK (dataset IN ('fixture', 'real')),
    result_id            TEXT NOT NULL,
    scan_id              TEXT NOT NULL,
    station              TEXT NOT NULL,
    utc                  TIMESTAMPTZ NOT NULL,
    migration_night      DATE,
    solar_period         TEXT,
    synthetic            BOOLEAN NOT NULL,
    status               TEXT NOT NULL,
    processor_version    TEXT,
    vir                  DOUBLE PRECISION,
    rtr                  DOUBLE PRECISION,
    ff                   DOUBLE PRECISION,
    dd                   DOUBLE PRECISION,
    u                    DOUBLE PRECISION,
    v                    DOUBLE PRECISION,
    height_m_asl         DOUBLE PRECISION,
    cells_total          INTEGER,
    cells_eligible       INTEGER,
    cells_retained       INTEGER,
    retained_fraction    DOUBLE PRECISION,
    map_coverage_quality TEXT,
    spatial_reflectivity TEXT,
    spatial_doppler      TEXT,
    target_composition   TEXT,
    wind_quality         TEXT,
    weather_fraction     DOUBLE PRECISION,
    job_id               TEXT,
    attempt              INTEGER,
    elapsed_s            DOUBLE PRECISION,
    scan                 JSONB NOT NULL,
    processing_job       JSONB,
    ingested_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (dataset, result_id)
);

CREATE INDEX IF NOT EXISTS radar_results_utc_idx ON radar_results (utc);
CREATE INDEX IF NOT EXISTS radar_results_night_idx ON radar_results (migration_night);

-- Gridded VIR for both scales, one row per result and cell.
CREATE TABLE IF NOT EXISTS radar_cells (
    dataset     TEXT NOT NULL,
    result_id   TEXT NOT NULL,
    cell_id     TEXT NOT NULL,
    grid_m      INTEGER NOT NULL CHECK (grid_m IN (3000, 6000)),
    vir         DOUBLE PRECISION,
    r           DOUBLE PRECISION,
    overlap     DOUBLE PRECISION,
    support     DOUBLE PRECISION,
    distance_km DOUBLE PRECISION,
    radar_valid BOOLEAN,
    PRIMARY KEY (dataset, result_id, cell_id),
    FOREIGN KEY (dataset, result_id) REFERENCES radar_results ON DELETE CASCADE
);

-- 20 altitude layers of 200 m per result.
CREATE TABLE IF NOT EXISTS radar_vertical_profile (
    dataset                    TEXT NOT NULL,
    result_id                  TEXT NOT NULL,
    height                     INTEGER NOT NULL,
    center_m_asl               INTEGER NOT NULL,
    eta                        DOUBLE PRECISION,
    dens                       DOUBLE PRECISION,
    dbz                        DOUBLE PRECISION,
    dbzh                       DOUBLE PRECISION,
    n_dbz                      INTEGER,
    n_dbz_all                  INTEGER,
    n                          INTEGER,
    n_all                      INTEGER,
    gap                        BOOLEAN,
    sd_vvp                     DOUBLE PRECISION,
    reference_valid            BOOLEAN,
    u                          DOUBLE PRECISION,
    v                          DOUBLE PRECISION,
    w                          DOUBLE PRECISION,
    ff                         DOUBLE PRECISION,
    dd                         DOUBLE PRECISION,
    direction_below_1ms        BOOLEAN,
    diagnostic_n               INTEGER,
    paired_n                   INTEGER,
    sectors_of_8               INTEGER,
    horizontal_residual_rms_ms DOUBLE PRECISION,
    PRIMARY KEY (dataset, result_id, height),
    FOREIGN KEY (dataset, result_id) REFERENCES radar_results ON DELETE CASCADE
);

-- Optional Doppler diagnostics on the 3 km grid.
CREATE TABLE IF NOT EXISTS radar_radial_velocity (
    dataset                       TEXT NOT NULL,
    result_id                     TEXT NOT NULL,
    cell_id                       TEXT NOT NULL,
    sweep                         INTEGER NOT NULL,
    base_m_asl                    INTEGER NOT NULL,
    n                             INTEGER,
    paired                        INTEGER,
    nyquist_ms                    DOUBLE PRECISION,
    observed_radial_ms            DOUBLE PRECISION,
    phase_concentration           DOUBLE PRECISION,
    expected_horizontal_radial_ms DOUBLE PRECISION,
    residual_ms                   DOUBLE PRECISION,
    residual_rms_ms               DOUBLE PRECISION,
    residual_mae_ms               DOUBLE PRECISION,
    residual_resultant            DOUBLE PRECISION,
    abs_residual_gt5_n            INTEGER,
    PRIMARY KEY (dataset, result_id, cell_id, sweep, base_m_asl),
    FOREIGN KEY (dataset, result_id) REFERENCES radar_results ON DELETE CASCADE
);

-- Optional wind estimate per result. `profile` keeps the full wind_profile object.
CREATE TABLE IF NOT EXISTS radar_wind_profiles (
    dataset           TEXT NOT NULL,
    result_id         TEXT NOT NULL,
    wind_id           TEXT,
    status            TEXT,
    wind_regime       TEXT,
    cycle_utc         TIMESTAMPTZ,
    forecast_fraction DOUBLE PRECISION,
    configuration_id  TEXT,
    profile           JSONB NOT NULL,
    PRIMARY KEY (dataset, result_id),
    FOREIGN KEY (dataset, result_id) REFERENCES radar_results ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS radar_wind_layers (
    dataset                TEXT NOT NULL,
    result_id              TEXT NOT NULL,
    center_m_asl           INTEGER NOT NULL,
    groundspeed_ms         DOUBLE PRECISION,
    ground_track_deg       DOUBLE PRECISION,
    wind_u_ms              DOUBLE PRECISION,
    wind_v_ms              DOUBLE PRECISION,
    air_u_ms               DOUBLE PRECISION,
    air_v_ms               DOUBLE PRECISION,
    airspeed_ms            DOUBLE PRECISION,
    heading_deg            DOUBLE PRECISION,
    near_stationary_ground BOOLEAN,
    near_stationary_air    BOOLEAN,
    PRIMARY KEY (dataset, result_id, center_m_asl),
    FOREIGN KEY (dataset, result_id) REFERENCES radar_results ON DELETE CASCADE
);

-- Every job state change, including failed attempts that never produced a result.
CREATE TABLE IF NOT EXISTS radar_processing_events (
    event_id         TEXT NOT NULL,
    dataset          TEXT NOT NULL,
    synthetic        BOOLEAN NOT NULL,
    state            TEXT NOT NULL,
    job_id           TEXT NOT NULL,
    attempt          INTEGER,
    scan_id          TEXT,
    station          TEXT NOT NULL,
    utc              TIMESTAMPTZ NOT NULL,
    result_id        TEXT,
    worker_id        TEXT,
    started_at       TIMESTAMPTZ,
    finished_at      TIMESTAMPTZ,
    elapsed_s        DOUBLE PRECISION,
    cached           BOOLEAN,
    stage            TEXT,
    error            TEXT,
    published_at     TIMESTAMPTZ,
    event            JSONB NOT NULL,
    ingested_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (dataset, event_id)
);

DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_constraint
               WHERE conrelid = 'radar_processing_events'::regclass AND contype = 'p'
                 AND pg_get_constraintdef(oid) = 'PRIMARY KEY (event_id)') THEN
        ALTER TABLE radar_processing_events DROP CONSTRAINT radar_processing_events_pkey,
            ADD PRIMARY KEY (dataset, event_id);
    END IF;
END $$;

CREATE INDEX IF NOT EXISTS radar_processing_events_job_idx ON radar_processing_events (job_id, attempt);
CREATE INDEX IF NOT EXISTS radar_processing_events_utc_idx ON radar_processing_events (utc);

-- Nightly, monthly, seasonal and annual summaries. `metrics` maps names like 'regional.vir' to {value, dates, observations}.
CREATE TABLE IF NOT EXISTS radar_historical_summaries (
    dataset                         TEXT NOT NULL,
    station                         TEXT NOT NULL,
    solar_period                    TEXT NOT NULL,
    period_kind                     TEXT NOT NULL,
    period                          TEXT NOT NULL,
    config_id                       TEXT NOT NULL,
    analysis_id                     TEXT,
    synthetic                       BOOLEAN NOT NULL,
    expected_dates                  INTEGER,
    observed_dates                  INTEGER,
    expected_observations           INTEGER,
    observations                    INTEGER,
    observation_completeness        DOUBLE PRECISION,
    integrated_hours                DOUBLE PRECISION,
    dates_with_integrated_intervals INTEGER,
    observed_transport_cm2_per_km   DOUBLE PRECISION,
    metrics                         JSONB,
    circular                        JSONB,
    summary                         JSONB NOT NULL,
    ingested_at                     TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (dataset, station, solar_period, period_kind, period, config_id)
);

-- Grafana time series: one row per result.
CREATE OR REPLACE VIEW radar_timeseries AS
SELECT r.station, r.result_id, r.utc, r.synthetic, r.dataset, r.scan_id, r.migration_night,
       r.solar_period, r.status, r.vir, r.rtr, r.ff, r.dd, r.u, r.v, r.height_m_asl,
       r.retained_fraction, r.map_coverage_quality, r.spatial_reflectivity, r.target_composition,
       r.weather_fraction, w.wind_regime, w.status AS wind_status
FROM radar_results r
LEFT JOIN radar_wind_profiles w USING (dataset, result_id);

-- Grafana map: one row per result and cell, with the cell centre for point layers.
CREATE OR REPLACE VIEW radar_map AS
SELECT r.station, r.result_id, r.utc, r.synthetic, r.dataset, r.migration_night,
       c.grid_m, c.cell_id, g.latitude, g.longitude,
       c.vir, c.r, c.overlap, c.support, c.distance_km, c.radar_valid
FROM radar_cells c
JOIN radar_results r USING (dataset, result_id)
JOIN radar_grid_cells g USING (cell_id);

-- Historical metrics as rows, for plotting one metric across periods.
CREATE OR REPLACE VIEW radar_history_metrics AS
SELECT h.dataset, h.station, h.synthetic, h.solar_period, h.period_kind, h.period, h.config_id,
       m.key AS metric, (m.value ->> 'value')::DOUBLE PRECISION AS value,
       (m.value ->> 'dates')::INTEGER AS dates, (m.value ->> 'observations')::INTEGER AS observations
FROM radar_historical_summaries h
CROSS JOIN LATERAL jsonb_each(h.metrics) m;

-- Maps BirdCast regions to light-pollution labels, so birds and light can be joined.
CREATE TABLE IF NOT EXISTS locations (
    birdcast_region TEXT PRIMARY KEY,
    label           TEXT NOT NULL UNIQUE
);

INSERT INTO locations (birdcast_region, label)
VALUES ('US-MO-510', 'St. Louis City')
ON CONFLICT DO NOTHING;

DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_attribute WHERE attrelid = 'light_pollution'::regclass
               AND attname = 'region' AND NOT attisdropped) THEN
        ALTER TABLE light_pollution ALTER COLUMN region DROP NOT NULL;
        UPDATE light_pollution p SET label = l.label FROM locations l
        WHERE p.label IS NULL AND p.region = l.birdcast_region;
    END IF;
END $$;

CREATE OR REPLACE VIEW bird_light_by_night AS
SELECT b.night, b.observed_at, b.region AS birdcast_region, l.label, b.birds_aloft,
       b.ground_speed_mph, b.direction_deg, b.mean_height_ft_agl, b.high,
       p.radiance_value, p.fetched_at AS light_fetched_at, p.query_layer,
       b.observation_id, b.is_synthetic
FROM bird_migration b
LEFT JOIN locations l ON l.birdcast_region = b.region
LEFT JOIN LATERAL (
    SELECT radiance_value, fetched_at, query_layer FROM light_pollution
    WHERE label = l.label AND is_synthetic = b.is_synthetic AND query_type = 'point'
      AND query_layer = 'viirs_' || to_char(b.night, 'YYYY')
    ORDER BY fetched_at DESC, snapshot_id LIMIT 1
) p ON true;

CREATE OR REPLACE VIEW radar_light_by_cell AS
WITH points AS (
    SELECT DISTINCT ON (g.cell_id, p.query_layer, p.is_synthetic)
           g.cell_id, p.query_layer, p.is_synthetic, p.label, p.longitude, p.latitude,
           p.radiance_value, p.fetched_at
    FROM light_pollution p
    JOIN radar_grid_cells g ON g.grid_m = 3000
       AND point(p.longitude, p.latitude) <@
           translate((g.boundary->'coordinates'->0)::text, '[]', '()')::polygon
    WHERE p.query_type = 'point' AND p.query_layer ~ '^viirs_[0-9]{4}$'
    ORDER BY g.cell_id, p.query_layer, p.is_synthetic, p.fetched_at DESC, p.snapshot_id
)
SELECT m.*, p.label AS light_location, p.longitude AS light_longitude, p.latitude AS light_latitude,
       p.radiance_value, p.query_layer, p.fetched_at AS light_fetched_at
FROM radar_map m
LEFT JOIN points p ON p.cell_id = m.cell_id AND p.is_synthetic = m.synthetic
    AND p.query_layer = 'viirs_' || to_char(m.migration_night, 'YYYY')
WHERE m.grid_m = 3000;

CREATE TABLE IF NOT EXISTS bird_migration (

    observation_id     TEXT PRIMARY KEY,
    region             TEXT NOT NULL,
    observed_at        TIMESTAMPTZ NOT NULL,
    birds_aloft        INTEGER CHECK (birds_aloft >= 0),
    ground_speed_mph   DOUBLE PRECISION CHECK (ground_speed_mph >= 0),
    direction_deg      DOUBLE PRECISION CHECK (direction_deg BETWEEN 0 AND 360),
    mean_height_ft_agl DOUBLE PRECISION CHECK (mean_height_ft_agl >= 0),
    ingested_at        TIMESTAMPTZ NOT NULL DEFAULT now(),

    UNIQUE (region, observed_at)
);

CREATE INDEX IF NOT EXISTS bird_migration_observed_at_idx
    ON bird_migration (observed_at);

ALTER TABLE bird_migration
    ADD COLUMN IF NOT EXISTS night DATE,
    ADD COLUMN IF NOT EXISTS high BOOLEAN,
    ADD COLUMN IF NOT EXISTS is_synthetic BOOLEAN GENERATED ALWAYS AS
        (starts_with(observation_id, 'synthetic:')) STORED;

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

ALTER TABLE light_pollution
    DROP COLUMN IF EXISTS region;

DROP INDEX IF EXISTS light_pollution_region_idx;

-- KLSX radar (written by database/radar_postgres.py via RADAR_PERSISTENCE).
-- Synthetic fixture rows and real NOAA rows are kept apart by the synthetic column in every key.

CREATE TABLE IF NOT EXISTS radar_grid_cell (
    cell_id           TEXT PRIMARY KEY,
    station           TEXT NOT NULL,
    grid_id           TEXT NOT NULL,
    grid_m            INTEGER NOT NULL,
    cell              INTEGER NOT NULL,
    latitude          DOUBLE PRECISION NOT NULL,
    longitude         DOUBLE PRECISION NOT NULL,
    x_m               DOUBLE PRECISION,
    y_m               DOUBLE PRECISION,
    distance_km       DOUBLE PRECISION,
    within_range      BOOLEAN,
    clutter_candidate BOOLEAN,
    parent_cell_id    TEXT,
    boundary          JSONB
);

CREATE TABLE IF NOT EXISTS radar_scan (
    synthetic         BOOLEAN NOT NULL,
    result_id         TEXT NOT NULL,
    scan_id           TEXT NOT NULL,
    station           TEXT NOT NULL,
    utc               TIMESTAMPTZ NOT NULL,
    migration_night   DATE,
    status            TEXT,
    vir               DOUBLE PRECISION,
    rtr               DOUBLE PRECISION,
    ff                DOUBLE PRECISION,
    dd                DOUBLE PRECISION,
    u                 DOUBLE PRECISION,
    v                 DOUBLE PRECISION,
    height_m          DOUBLE PRECISION,
    retained_fraction DOUBLE PRECISION,
    job_id            TEXT,
    quality           JSONB,
    coverage          JSONB,
    ingested_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (synthetic, result_id)
);

CREATE INDEX IF NOT EXISTS radar_scan_utc_idx ON radar_scan (utc);

CREATE TABLE IF NOT EXISTS radar_cell (
    synthetic   BOOLEAN NOT NULL,
    result_id   TEXT NOT NULL,
    cell_id     TEXT NOT NULL,
    utc         TIMESTAMPTZ NOT NULL,
    grid_m      INTEGER NOT NULL,
    vir         DOUBLE PRECISION,
    r           DOUBLE PRECISION,
    overlap     DOUBLE PRECISION,
    support     DOUBLE PRECISION,
    distance_km DOUBLE PRECISION,
    radar_valid BOOLEAN NOT NULL,
    PRIMARY KEY (synthetic, result_id, cell_id)
);

CREATE INDEX IF NOT EXISTS radar_cell_utc_idx ON radar_cell (utc, grid_m);

CREATE TABLE IF NOT EXISTS radar_vertical_profile (
    synthetic    BOOLEAN NOT NULL,
    result_id    TEXT NOT NULL,
    utc          TIMESTAMPTZ NOT NULL,
    height       INTEGER NOT NULL,
    center_m_asl DOUBLE PRECISION NOT NULL,
    eta          DOUBLE PRECISION,
    dens         DOUBLE PRECISION,
    dbz          DOUBLE PRECISION,
    ff           DOUBLE PRECISION,
    dd           DOUBLE PRECISION,
    u            DOUBLE PRECISION,
    v            DOUBLE PRECISION,
    w            DOUBLE PRECISION,
    gap          BOOLEAN,
    PRIMARY KEY (synthetic, result_id, height)
);

CREATE TABLE IF NOT EXISTS radar_wind_layer (
    synthetic        BOOLEAN NOT NULL,
    result_id        TEXT NOT NULL,
    utc              TIMESTAMPTZ NOT NULL,
    center_m_asl     DOUBLE PRECISION NOT NULL,
    wind_u_ms        DOUBLE PRECISION,
    wind_v_ms        DOUBLE PRECISION,
    groundspeed_ms   DOUBLE PRECISION,
    ground_track_deg DOUBLE PRECISION,
    airspeed_ms      DOUBLE PRECISION,
    heading_deg      DOUBLE PRECISION,
    PRIMARY KEY (synthetic, result_id, center_m_asl)
);

CREATE TABLE IF NOT EXISTS radar_processing_event (
    event_id    TEXT PRIMARY KEY,
    synthetic   BOOLEAN NOT NULL,
    job_id      TEXT NOT NULL,
    attempt     INTEGER,
    state       TEXT NOT NULL,
    scan_id     TEXT,
    result_id   TEXT,
    utc         TIMESTAMPTZ NOT NULL,
    elapsed_s   DOUBLE PRECISION,
    error       TEXT,
    body        JSONB NOT NULL
);

CREATE TABLE IF NOT EXISTS radar_historical_summary (
    synthetic                BOOLEAN NOT NULL,
    station                  TEXT NOT NULL,
    solar_period             TEXT NOT NULL,
    period_kind              TEXT NOT NULL,
    period                   TEXT NOT NULL,
    config_id                TEXT NOT NULL,
    observations             INTEGER,
    expected_observations    INTEGER,
    observation_completeness DOUBLE PRECISION,
    integrated_hours         DOUBLE PRECISION,
    body                     JSONB NOT NULL,
    PRIMARY KEY (synthetic, station, solar_period, period_kind, period, config_id)
);

-- Grafana views (KAFKA_DATA.md): one row per result, and one row per result and cell.
CREATE OR REPLACE VIEW radar_scan_series AS
SELECT station, result_id, utc, synthetic, migration_night, status,
       vir, rtr, ff, dd, u, v, height_m, retained_fraction
FROM radar_scan;

CREATE OR REPLACE VIEW radar_cell_map AS
SELECT s.station, c.result_id, c.utc, c.synthetic, c.cell_id, c.grid_m,
       g.latitude, g.longitude, c.vir, c.r, c.support, c.overlap, c.radar_valid
FROM radar_cell c
JOIN radar_scan s USING (synthetic, result_id)
JOIN radar_grid_cell g USING (cell_id);

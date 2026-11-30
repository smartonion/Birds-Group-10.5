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

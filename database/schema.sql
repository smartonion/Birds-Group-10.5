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

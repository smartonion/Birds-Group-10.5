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

CREATE TABLE IF NOT EXISTS radar_lighting_products (
    dataset text NOT NULL CHECK (dataset IN ('real','fixture')),
    station text NOT NULL, period_kind text NOT NULL CHECK (period_kind IN ('daily','monthly')),
    period date NOT NULL, product text NOT NULL, collection text NOT NULL,
    migration_night date, sha256 text NOT NULL, provenance jsonb NOT NULL,
    PRIMARY KEY (dataset,station,period_kind,period,product,collection)
);

CREATE TABLE IF NOT EXISTS radar_lighting_cells (
    dataset text NOT NULL, station text NOT NULL, period_kind text NOT NULL, period date NOT NULL,
    cell_id text NOT NULL REFERENCES radar_grid_cells, grid_id text NOT NULL,
    grid_m integer NOT NULL CHECK (grid_m IN (3000,6000)), area_m2 double precision NOT NULL CHECK (area_m2>0),
    valid_area_fraction double precision NOT NULL CHECK (valid_area_fraction BETWEEN 0 AND 1),
    radiance double precision, CHECK ((radiance IS NULL) = (valid_area_fraction=0)),
    product text NOT NULL, collection text NOT NULL,
    PRIMARY KEY (dataset,station,period_kind,period,product,collection,cell_id),
    FOREIGN KEY (dataset,station,period_kind,period,product,collection) REFERENCES radar_lighting_products
);

-- Upgrade existing volumes without replacing historical satellite observations.
DO $$
DECLARE old_fk name;
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_attribute WHERE attrelid='radar_lighting_cells'::regclass
                   AND attname='product' AND NOT attisdropped) THEN
        ALTER TABLE radar_lighting_cells ADD COLUMN product text, ADD COLUMN collection text;
        UPDATE radar_lighting_cells l SET product=p.product,collection=p.collection
        FROM radar_lighting_products p WHERE (l.dataset,l.station,l.period_kind,l.period)=(p.dataset,p.station,p.period_kind,p.period);
        SELECT conname INTO STRICT old_fk FROM pg_constraint WHERE conrelid='radar_lighting_cells'::regclass
          AND confrelid='radar_lighting_products'::regclass AND contype='f';
        EXECUTE format('ALTER TABLE radar_lighting_cells DROP CONSTRAINT %I',old_fk);
        ALTER TABLE radar_lighting_products DROP CONSTRAINT radar_lighting_products_pkey,
          ADD PRIMARY KEY(dataset,station,period_kind,period,product,collection);
        ALTER TABLE radar_lighting_cells ALTER COLUMN product SET NOT NULL, ALTER COLUMN collection SET NOT NULL,
          DROP CONSTRAINT radar_lighting_cells_pkey, ADD PRIMARY KEY(dataset,station,period_kind,period,product,collection,cell_id),
          ADD FOREIGN KEY(dataset,station,period_kind,period,product,collection) REFERENCES radar_lighting_products;
    END IF;
END $$;

CREATE OR REPLACE VIEW klsx_preferred_products AS
SELECT DISTINCT ON (dataset,station,period_kind,period) p.* FROM radar_lighting_products p
ORDER BY dataset,station,period_kind,period,(product='VJ146A2') DESC,product,collection DESC;

CREATE OR REPLACE VIEW klsx_all_lighting AS
SELECT l.dataset,l.station,l.period_kind,l.period,l.cell_id,l.grid_id,l.grid_m,l.area_m2,l.valid_area_fraction,l.radiance,
       g.longitude,g.latitude,g.within_range,p.product,p.collection,p.migration_night,
       CASE WHEN l.valid_area_fraction>=0.8 THEN 'usable' WHEN l.radiance IS NULL THEN 'missing'
            ELSE 'partial' END AS lighting_quality
FROM radar_lighting_cells l JOIN radar_lighting_products p USING(dataset,station,period_kind,period,product,collection)
JOIN radar_grid_cells g USING(cell_id,station,grid_id,grid_m);

CREATE OR REPLACE VIEW klsx_lighting_map AS
SELECT l.* FROM klsx_all_lighting l JOIN klsx_preferred_products p USING(dataset,station,period_kind,period,product,collection);

CREATE OR REPLACE FUNCTION klsx_paired_lighting(selected_kind text)
RETURNS TABLE(dataset text,station text,result_id text,utc timestamptz,migration_night date,grid_m integer,
    cell_id text,longitude double precision,latitude double precision,radar_valid boolean,
    vir double precision,distance_km double precision,within_range boolean,period date,product text,
    radiance double precision,valid_area_fraction double precision,lighting_quality text,area_m2 double precision,
    paired boolean,category text,high_overlap boolean)
LANGUAGE SQL STABLE AS $$
    SELECT m.dataset,m.station,m.result_id,m.utc,m.migration_night,m.grid_m,m.cell_id,m.longitude,m.latitude,
        m.radar_valid,m.vir,m.distance_km,g.within_range,l.period,l.product,l.radiance,l.valid_area_fraction,
        coalesce(l.lighting_quality,'missing'),l.area_m2,
        coalesce(g.within_range AND m.radar_valid AND m.vir IS NOT NULL AND l.lighting_quality='usable',false),
        CASE WHEN g.within_range AND l.lighting_quality='usable' THEN
            CASE WHEN l.radiance<1 THEN 'dark' WHEN l.radiance<10 THEN 'intermediate' ELSE 'bright' END END,
        coalesce(g.within_range AND m.radar_valid AND m.vir>=10000 AND l.lighting_quality='usable' AND l.radiance>=10,false)
    FROM radar_map m JOIN radar_grid_cells g USING(cell_id)
    LEFT JOIN klsx_lighting_map l ON (l.dataset,l.station,l.cell_id,l.grid_m)=(m.dataset,m.station,m.cell_id,m.grid_m)
      AND l.period_kind=selected_kind AND l.period=CASE selected_kind
        WHEN 'daily' THEN m.migration_night+1 WHEN 'monthly' THEN date_trunc('month',m.migration_night::timestamp)::date END
    WHERE selected_kind IN ('daily','monthly')
$$;

CREATE OR REPLACE FUNCTION klsx_lighting_categories(selected_kind text)
RETURNS TABLE(dataset text,result_id text,grid_m integer,category text,eligible_cells bigint,paired_cells bigint,
    eligible_km2 double precision,paired_km2 double precision,mean_vir double precision,median_vir double precision,
    relative_concentration double precision)
LANGUAGE SQL STABLE AS $$
    WITH ranked AS (
        SELECT p.*, sum(area_m2) FILTER(WHERE paired) OVER
            (PARTITION BY dataset,result_id,grid_m,category ORDER BY vir,cell_id) AS cumulative_area,
            sum(area_m2) FILTER(WHERE paired) OVER (PARTITION BY dataset,result_id,grid_m,category) AS observed
        FROM klsx_paired_lighting(selected_kind) p WHERE category IS NOT NULL
    ), groups AS (
        SELECT dataset,result_id,grid_m,category,count(*) AS eligible,count(*) FILTER(WHERE paired) AS n,
            sum(area_m2) AS eligible_area,coalesce(max(observed),0) AS a,
            sum(vir*area_m2) FILTER(WHERE paired) AS integral,
            min(vir) FILTER(WHERE paired AND cumulative_area>=observed/2) AS med
        FROM ranked GROUP BY dataset,result_id,grid_m,category
    )
    SELECT dataset,result_id,grid_m,category,eligible,n,eligible_area/1e6,a/1e6,integral/nullif(a,0),med,
        (integral/nullif(a,0))*sum(a) OVER w/nullif(sum(integral) OVER w,0)
    FROM groups WINDOW w AS (PARTITION BY dataset,result_id,grid_m)
$$;

CREATE TABLE IF NOT EXISTS klsx_lighting_analysis (
    subject text NOT NULL, night date NOT NULL, source text NOT NULL CHECK(source IN ('scan','nightly')),
    period_kind text NOT NULL, grid_m integer NOT NULL, footprint text NOT NULL, metrics jsonb NOT NULL,
    PRIMARY KEY(subject,period_kind,grid_m,footprint)
);

-- Observatory interfaces. These projections also work on previously ingested artifacts.
CREATE OR REPLACE FUNCTION observatory_direction(angle double precision) RETURNS text
LANGUAGE sql IMMUTABLE STRICT AS $$
    SELECT (ARRAY['North','Northeast','East','Southeast','South','Southwest','West','Northwest'])
        [1 + ((floor((angle + 22.5)/45)::integer % 8 + 8) % 8)]
$$;

CREATE OR REPLACE VIEW bird_activity AS
SELECT dataset, synthetic, station, result_id, scan_id, utc AS observation_time, migration_night AS night_date,
       vir AS bird_activity, rtr AS bird_traffic, ff*3.6 AS ground_speed_kmh, angle AS travel_direction_deg,
       observatory_direction(angle) AS travel_direction, u*3.6 AS eastward_speed_kmh,
       v*3.6 AS northward_speed_kmh, height_m_asl AS average_altitude_m,
       retained_fraction*100 AS radar_coverage_pct, map_coverage_quality AS measurement_quality
FROM radar_results
CROSS JOIN LATERAL (SELECT CASE WHEN (scan #>> '{quality,regional_velocity,direction_resolved}')::boolean
    IS DISTINCT FROM false THEN dd END AS angle) a;

CREATE OR REPLACE VIEW bird_map AS
SELECT m.dataset,m.synthetic,m.station,m.result_id,m.utc AS observation_time,m.migration_night AS night_date,
       g.grid_id,m.cell_id,m.latitude,m.longitude,m.grid_m/1000 AS resolution_km,m.vir AS bird_activity,
       m.radar_valid,m.support AS measurement_support,m.distance_km
FROM radar_map m JOIN radar_grid_cells g USING(cell_id);

CREATE OR REPLACE VIEW bird_altitudes AS
SELECT r.dataset,r.synthetic,r.station,r.result_id,r.utc AS observation_time,r.migration_night AS night_date,
       p.center_m_asl AS altitude_m,p.eta AS bird_activity_at_altitude,p.ff*3.6 AS ground_speed_kmh,
       angle AS travel_direction_deg,observatory_direction(angle) AS travel_direction,
       p.u*3.6 AS eastward_speed_kmh,p.v*3.6 AS northward_speed_kmh,p.n AS measurement_support,
       p.reference_valid AS movement_valid
FROM radar_vertical_profile p JOIN radar_results r USING(dataset,result_id)
CROSS JOIN LATERAL (SELECT CASE WHEN p.direction_below_1ms IS DISTINCT FROM true THEN p.dd END AS angle) a;

CREATE OR REPLACE VIEW bird_movement AS
SELECT p.dataset,p.synthetic,p.station,p.result_id,p.observation_time,p.night_date,p.altitude_m,
       p.ground_speed_kmh,p.travel_direction_deg,p.travel_direction,p.movement_valid,
       w.airspeed_ms*3.6 AS flight_speed_kmh,
       CASE WHEN w.near_stationary_air IS DISTINCT FROM true THEN w.heading_deg END AS flight_heading_deg,
       sqrt(w.wind_u_ms^2 + w.wind_v_ms^2)*3.6 AS wind_speed_kmh,
       CASE WHEN w.wind_u_ms<>0 OR w.wind_v_ms<>0 THEN
         degrees(atan2(w.wind_u_ms,w.wind_v_ms)) + CASE WHEN w.wind_u_ms<0 THEN 360 ELSE 0 END END AS wind_toward_deg,
       w.wind_u_ms IS NOT NULL AND w.wind_v_ms IS NOT NULL AS wind_available
FROM bird_altitudes p LEFT JOIN radar_wind_layers w ON (w.dataset,w.result_id,w.center_m_asl)=(p.dataset,p.result_id,p.altitude_m);

CREATE OR REPLACE VIEW bird_movement_map AS
SELECT r.dataset,r.synthetic,r.station,r.result_id,r.utc AS observation_time,r.migration_night AS night_date,
       g.grid_id,g.grid_m/1000 AS resolution_km,v.cell_id,g.latitude,g.longitude,v.sweep,v.base_m_asl AS layer_base_m,
       v.observed_radial_ms*3.6 AS radial_speed_kmh,v.expected_horizontal_radial_ms*3.6 AS expected_radial_speed_kmh,
       v.residual_ms*3.6 AS movement_difference_kmh,v.residual_mae_ms*3.6 AS absolute_movement_difference_kmh,
       v.residual_rms_ms*3.6 AS movement_variation_kmh,v.paired AS measurement_support,
       v.residual_ms IS NOT NULL AS movement_valid
FROM radar_radial_velocity v JOIN radar_results r USING(dataset,result_id) JOIN radar_grid_cells g USING(cell_id);

CREATE OR REPLACE VIEW lighting_map AS
SELECT dataset,dataset='fixture' AS synthetic,station,grid_id,cell_id,grid_m/1000 AS resolution_km,
       latitude,longitude,period_kind,period,migration_night AS night_date,product,collection,radiance,
       valid_area_fraction*100 AS lighting_coverage_pct,lighting_quality='usable' AS lighting_valid,
       lighting_quality AS measurement_quality,
       CASE WHEN within_range AND lighting_quality='usable' THEN
         CASE WHEN radiance<1 THEN 'dark' WHEN radiance<10 THEN 'intermediate' ELSE 'bright' END END AS radiance_category
FROM klsx_all_lighting;

CREATE OR REPLACE FUNCTION birds_and_lights(selected_kind text)
RETURNS TABLE(dataset text,synthetic boolean,station text,result_id text,observation_time timestamptz,
    night_date date,grid_id text,cell_id text,resolution_km integer,latitude double precision,longitude double precision,
    period_kind text,period date,product text,bird_activity double precision,radiance double precision,
    radar_valid boolean,lighting_valid boolean,lighting_coverage_pct double precision,radiance_category text,
    paired boolean,high_radiance_high_activity boolean)
LANGUAGE sql STABLE AS $$
    SELECT p.dataset,p.dataset='fixture',p.station,p.result_id,p.utc,p.migration_night,g.grid_id,p.cell_id,
           p.grid_m/1000,p.latitude,p.longitude,selected_kind,p.period,p.product,p.vir,p.radiance,p.radar_valid,
           p.lighting_quality='usable',p.valid_area_fraction*100,p.category,p.paired,
           CASE WHEN p.paired THEN p.high_overlap END
    FROM klsx_paired_lighting(selected_kind) p JOIN radar_grid_cells g USING(cell_id)
$$;
CREATE OR REPLACE VIEW birds_and_lights AS SELECT * FROM birds_and_lights('daily');

-- The scientific comparison writer analyzes real KLSX data exclusively.
CREATE OR REPLACE VIEW lighting_comparison AS
SELECT 'real'::text AS dataset,false AS synthetic,'KLSX'::text AS station,a.subject,a.source,
       CASE WHEN a.source='scan' THEN a.subject END AS result_id,a.night AS night_date,a.period_kind,
       p.period,p.product,p.collection,a.metrics #>> '{inputs,lighting_sha256}' AS lighting_sha256,
       a.grid_m/1000 AS resolution_km,a.footprint,
       (ARRAY['dark','intermediate','bright'])[1+(c->>'category')::int] AS radiance_category,
       (c->>'mean_vir')::float8 AS average_bird_activity,(c->>'median_vir')::float8 AS median_bird_activity,
       (c->>'relative_concentration')::float8 AS relative_bird_activity,
       ((c->>'relative_concentration')::float8-1)*100 AS activity_difference_pct,
       (a.metrics #>> '{associations,raw}')::float8 AS lighting_correlation,
       (a.metrics #>> '{associations,range_adjusted}')::float8 AS distance_adjusted_correlation,
       (a.metrics #>> '{associations,range_city_adjusted}')::float8 AS city_adjusted_correlation,
       (c->>'observed_cells')::int AS observed_cells,(c->>'eligible_cells')::int AS eligible_cells,
       (c->>'observed_area_km2')::float8 AS observed_area_km2,(c->>'eligible_area_km2')::float8 AS eligible_area_km2,
       (c->>'completeness')::float8*100 AS paired_coverage_pct
FROM klsx_lighting_analysis a
LEFT JOIN radar_lighting_products p ON p.dataset='real' AND p.station='KLSX' AND p.period_kind=a.period_kind
    AND p.period=CASE WHEN a.period_kind='daily' THEN a.night+1 ELSE date_trunc('month',a.night::timestamp)::date END
    AND p.sha256=a.metrics #>> '{inputs,lighting_sha256}'
LEFT JOIN LATERAL jsonb_array_elements(a.metrics->'categories') c ON true;

CREATE OR REPLACE VIEW bird_history AS
SELECT dataset,synthetic,station,period_kind,period,solar_period,config_id,analysis_id,observations,
       observed_dates AS sampled_dates,expected_dates,expected_observations,
       coalesce(observation_completeness,observations::float8/nullif(expected_observations,0))*100 AS observation_completeness_pct,
       (metrics #>> '{regional.vir,value}')::float8 AS average_bird_activity,
       (metrics #>> '{regional.rtr,value}')::float8 AS average_bird_traffic,
       (metrics #>> '{regional.ff,value}')::float8*3.6 AS average_ground_speed_kmh,
       (metrics #>> '{regional.height,value}')::float8 AS average_altitude_m,
       (circular #>> '{track,direction_deg}')::float8 AS travel_direction_deg,
       observatory_direction((circular #>> '{track,direction_deg}')::float8) AS travel_direction,
       (metrics #>> '{map.retained_fraction,value}')::float8*100 AS radar_coverage_pct,
       (SELECT jsonb_object_agg(split_part(k,'.',2),(v->>'value')::float8*3.6) FROM jsonb_each(metrics) m(k,v)
        WHERE k LIKE 'wind.%.airspeed_ms') AS flight_speed_by_altitude_kmh,
       integrated_hours,observed_transport_cm2_per_km,
       CASE period_kind WHEN 'nightly' THEN period::date WHEN 'monthly' THEN (period||'-01')::date
         WHEN 'annual' THEN make_date(period::integer,1,1) WHEN 'seasonal' THEN
           CASE right(period,3) WHEN 'DJF' THEN make_date(left(period,4)::integer-1,12,1)
             WHEN 'MAM' THEN make_date(left(period,4)::integer,3,1) WHEN 'JJA' THEN make_date(left(period,4)::integer,6,1)
             WHEN 'SON' THEN make_date(left(period,4)::integer,9,1) END END AS period_start
FROM radar_historical_summaries;

CREATE OR REPLACE VIEW system_status AS
SELECT dataset,synthetic,station,event_id,job_id,coalesce(event->>'logical_job_id',job_id) AS logical_job_id,
       scan_id,result_id,utc AS observation_time,state AS job_status,attempt,attempt-1 AS retry_count,
       worker_id,started_at AS processing_started_at,finished_at AS processing_completed_at,
       elapsed_s AS processing_time_s,(event #>> '{timing_s,acquisition_validation}')::float8 AS acquisition_time_s,
       cached AS cached_result,(event->>'peak_tree_rss_bytes')::bigint AS peak_memory_bytes,
       stage,error,published_at,ingested_at,
       event->>'namespace' AS namespace,event->>'execution_id' AS execution_id,
       (event->>'cpu_time_s')::float8 AS cpu_time_s,(event->>'sampled_processes')::int AS sampled_processes,
       (event->>'submitted_at')::timestamptz AS submitted_at,(event->>'queued_at')::timestamptz AS queued_at,
       (event->>'processed_at')::timestamptz AS processed_at,
       (event->>'result_published_at')::timestamptz AS result_published_at
FROM radar_processing_events;

-- Standalone wind can precede the corresponding radar result.
CREATE TABLE IF NOT EXISTS radar_received_wind (
    dataset text NOT NULL, result_id text NOT NULL, profile jsonb NOT NULL,
    PRIMARY KEY(dataset,result_id)
);

CREATE OR REPLACE VIEW map_radar_scans AS
SELECT s.*,extract(epoch FROM now()-observation_time) AS age_s FROM (
    SELECT DISTINCT ON (dataset,station,selection) b.*,k.selection
    FROM bird_activity b CROSS JOIN (VALUES ('latest'),('broad')) k(selection)
    WHERE k.selection='latest' OR measurement_quality='broad'
    ORDER BY dataset,station,selection,observation_time DESC,result_id
) s;

CREATE OR REPLACE VIEW map_bird_activity AS
SELECT m.*,s.selection,s.age_s,s.radar_coverage_pct,s.measurement_quality
FROM bird_map m JOIN map_radar_scans s USING(dataset,station,result_id);

CREATE OR REPLACE VIEW map_regional_movement AS
SELECT s.*,38.6986111111::float8 AS latitude,-90.6827777778::float8 AS longitude,
       travel_direction_deg IS NOT NULL AND ground_speed_kmh IS NOT NULL AS arrow_valid
FROM map_radar_scans s WHERE station='KLSX';

CREATE OR REPLACE VIEW map_monthly_radiance AS
WITH complete AS (
    SELECT DISTINCT ON (dataset,station) dataset,station,period,product,collection
    FROM radar_lighting_cells WHERE period_kind='monthly'
    GROUP BY dataset,station,period,product,collection
    HAVING count(*) FILTER (WHERE grid_m=3000 AND valid_area_fraction>=0.8)=2916
       AND count(*) FILTER (WHERE grid_m=6000 AND valid_area_fraction>=0.8)=729
    ORDER BY dataset,station,period DESC,product,collection DESC
)
SELECT l.*,p.sha256 FROM lighting_map l JOIN complete USING(dataset,station,period,product,collection)
JOIN radar_lighting_products p USING(dataset,station,period_kind,period,product,collection)
WHERE l.period_kind='monthly';

CREATE OR REPLACE VIEW daily_radiance_change AS
SELECT l.*,b.period AS reference_date,b.radiance AS reference_radiance,
       b.valid_area_fraction*100 AS reference_coverage_pct,
       CASE WHEN l.lighting_valid AND b.valid_area_fraction>=0.8 AND
          (p.provenance->>'method')=(prior.provenance->>'method') THEN l.radiance-b.radiance END AS radiance_change,
       p.provenance->>'method' AS method,prior.provenance->>'method' AS reference_method
FROM lighting_map l JOIN radar_lighting_products p USING(dataset,station,period_kind,period,product,collection)
LEFT JOIN radar_lighting_cells b ON
  (b.dataset,b.station,b.period_kind,b.product,b.collection,b.grid_id,b.cell_id,b.period)=
  (l.dataset,l.station,l.period_kind,l.product,l.collection,l.grid_id,l.cell_id,l.period-1)
LEFT JOIN radar_lighting_products prior ON
  (prior.dataset,prior.station,prior.period_kind,prior.period,prior.product,prior.collection)=
  (b.dataset,b.station,b.period_kind,b.period,b.product,b.collection)
WHERE l.period_kind='daily';

CREATE TABLE IF NOT EXISTS radar_stream_polls (
    dataset text NOT NULL,station text NOT NULL,namespace text NOT NULL,checked_at timestamptz NOT NULL,
    free_bytes bigint NOT NULL,inference_paused boolean NOT NULL,offsets jsonb NOT NULL,
    PRIMARY KEY(dataset,station,namespace)
);

CREATE TABLE IF NOT EXISTS radar_delivery_receipts (
    dataset text NOT NULL, execution_id text NOT NULL, result_id text NOT NULL,
    published_at timestamptz NOT NULL, stored_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY(dataset,execution_id), FOREIGN KEY(dataset,result_id) REFERENCES radar_results
);
ALTER TABLE radar_delivery_receipts ADD COLUMN IF NOT EXISTS write_started_at timestamptz;

CREATE TABLE IF NOT EXISTS radar_stream_samples (
    dataset text NOT NULL, station text NOT NULL, namespace text NOT NULL, host text,
    checked_at timestamptz NOT NULL DEFAULT clock_timestamp(), free_bytes bigint NOT NULL,
    inference_paused boolean NOT NULL, offsets jsonb, lag_error text,
    PRIMARY KEY(dataset,station,namespace,checked_at)
);
CREATE INDEX IF NOT EXISTS radar_stream_samples_time ON radar_stream_samples(checked_at);

-- Keep the last pre-upgrade observation and continue accepting existing poll writers.
INSERT INTO radar_stream_samples(dataset,station,namespace,checked_at,free_bytes,inference_paused,offsets)
SELECT dataset,station,namespace,checked_at,free_bytes,inference_paused,offsets FROM radar_stream_polls
WHERE checked_at >= now()-interval '14 days' ON CONFLICT DO NOTHING;

CREATE OR REPLACE FUNCTION record_radar_poll() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO radar_stream_samples(dataset,station,namespace,checked_at,free_bytes,inference_paused,offsets)
    VALUES(NEW.dataset,NEW.station,NEW.namespace,NEW.checked_at,NEW.free_bytes,NEW.inference_paused,NEW.offsets)
    ON CONFLICT DO NOTHING;
    RETURN NEW;
END $$;
CREATE OR REPLACE TRIGGER radar_poll_history AFTER INSERT OR UPDATE ON radar_stream_polls
FOR EACH ROW EXECUTE FUNCTION record_radar_poll();

CREATE TABLE IF NOT EXISTS radar_worker_samples (
    dataset text NOT NULL, station text NOT NULL, namespace text NOT NULL, worker_id text NOT NULL,
    host text NOT NULL,pid integer NOT NULL,checked_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    state text NOT NULL CHECK (state IN ('online','idle','processing','paused','offline')),
    job_id text,attempt integer,PRIMARY KEY(dataset,station,namespace,worker_id,checked_at)
);
CREATE INDEX IF NOT EXISTS radar_worker_samples_time ON radar_worker_samples(checked_at);
CREATE OR REPLACE VIEW worker_history AS
SELECT *, least(checked_at+interval '60 seconds',lead(checked_at) OVER
  (PARTITION BY dataset,station,namespace,worker_id ORDER BY checked_at)) AS valid_until
FROM radar_worker_samples;

CREATE OR REPLACE VIEW worker_status AS
SELECT dataset,station,namespace,worker_id,host,pid,checked_at,
       CASE WHEN fresh THEN state ELSE 'offline' END AS state,
       fresh AND state <> 'offline' AS online,
       CASE WHEN fresh THEN job_id END AS job_id,CASE WHEN fresh THEN attempt END AS attempt
FROM (SELECT DISTINCT ON(dataset,station,namespace,worker_id) *,
      checked_at > now()-interval '60 seconds' AS fresh FROM radar_worker_samples
      ORDER BY dataset,station,namespace,worker_id,checked_at DESC) s;

CREATE OR REPLACE VIEW stream_performance AS
WITH jobs AS (
    SELECT dataset,station,logical_job_id,bool_or(job_status='discovered') AS discovered,
       bool_or(job_status='submitted') AS submitted,bool_or(job_status='completed') AS completed,
       bool_or(job_status='terminal_failure') AS failed,
       count(*) FILTER(WHERE job_status='failed_attempt') AS failed_attempts,
       max(observation_time) FILTER(WHERE job_status IN ('submitted','discovered')) AS observed_at
    FROM system_status GROUP BY dataset,station,logical_job_id
)
SELECT j.dataset,j.station,count(*) FILTER(WHERE discovered) AS discovered_jobs,
    count(*) FILTER(WHERE submitted) AS submitted_jobs,count(*) FILTER(WHERE completed) AS completed_jobs,
    count(*) FILTER(WHERE failed AND NOT completed) AS failed_jobs,sum(failed_attempts) AS failed_attempts,
    max(observed_at) AS newest_input_time,
    (SELECT count(*) FROM worker_status w WHERE (w.dataset,w.station)=(j.dataset,j.station) AND w.state='processing') AS recently_active_workers,
    (SELECT avg(processing_time_s) FROM system_status s WHERE (s.dataset,s.station)=(j.dataset,j.station)
        AND job_status='completed') AS mean_completed_processing_s,
    (SELECT count(*) FROM worker_status w WHERE (w.dataset,w.station)=(j.dataset,j.station) AND w.online) AS online_workers
FROM jobs j GROUP BY j.dataset,j.station;

CREATE OR REPLACE VIEW stream_health AS
SELECT dataset,station,namespace,host,checked_at,free_bytes,inference_paused,lag_error FROM radar_stream_samples;

CREATE OR REPLACE VIEW stream_lag_history AS
SELECT p.dataset,p.station,p.namespace,p.checked_at,p.free_bytes,p.inference_paused,
       e->>'group' AS consumer_group,e->>'topic' AS topic,(e->>'partition')::int AS partition,
       (e->>'committed')::bigint AS committed_offset,(e->>'end')::bigint AS end_offset,
       (e->>'lag')::bigint AS consumer_lag
FROM radar_stream_samples p CROSS JOIN LATERAL jsonb_array_elements(p.offsets) e;

CREATE OR REPLACE VIEW stream_lag AS
SELECT h.* FROM stream_lag_history h JOIN
    (SELECT dataset,station,namespace,max(checked_at) AS checked_at FROM radar_stream_samples GROUP BY 1,2,3) latest
USING(dataset,station,namespace,checked_at);

CREATE OR REPLACE VIEW job_latency AS
SELECT s.dataset,s.station,s.namespace,s.logical_job_id,s.job_id,s.attempt,s.execution_id,s.worker_id,s.scan_id,
       s.result_id,s.job_status,s.cached_result,s.observation_time,s.submitted_at,s.processing_started_at,
       s.processed_at,s.result_published_at,s.processing_completed_at,d.stored_at,
       extract(epoch FROM s.processing_started_at-coalesce(s.queued_at,CASE WHEN s.attempt=1 THEN s.submitted_at END)) AS queue_wait_s,
       extract(epoch FROM s.processed_at-s.processing_started_at) AS processing_s,
       s.processing_time_s AS attempt_duration_s,
       extract(epoch FROM s.processing_completed_at-s.result_published_at) AS result_publication_s,
       extract(epoch FROM d.stored_at-d.published_at) AS persistence_latency_s,
       extract(epoch FROM d.stored_at-s.submitted_at) AS end_to_end_s,
       s.cpu_time_s,s.peak_memory_bytes,s.sampled_processes,
       extract(epoch FROM d.stored_at-s.observation_time) AS observation_to_store_s,
       100.0*s.cpu_time_s/nullif(extract(epoch FROM s.processed_at-s.processing_started_at),0) AS avg_cpu_pct,
       extract(epoch FROM d.write_started_at-d.published_at) AS storage_wait_s,
       extract(epoch FROM d.stored_at-d.write_started_at) AS database_write_s
FROM system_status s LEFT JOIN radar_delivery_receipts d USING(dataset,execution_id,result_id)
WHERE s.job_status IN ('completed','failed_attempt');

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

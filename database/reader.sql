DO $reader$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname='birds_grafana_reader') THEN
        CREATE ROLE birds_grafana_reader LOGIN;
    END IF;
    EXECUTE format('ALTER ROLE birds_grafana_reader PASSWORD %L',current_setting('birds.reader_password'));
END $reader$;
ALTER ROLE birds_grafana_reader SET default_transaction_read_only = on;
GRANT USAGE ON SCHEMA public TO birds_grafana_reader;
ALTER ROLE birds_grafana_reader CONNECTION LIMIT 20;
ALTER ROLE birds_grafana_reader SET statement_timeout = '15s';
ALTER ROLE birds_grafana_reader SET search_path = birds_demo, public;
CREATE SCHEMA IF NOT EXISTS birds_demo;
GRANT USAGE ON SCHEMA birds_demo TO birds_grafana_reader;
REVOKE ALL PRIVILEGES ON ALL TABLES IN SCHEMA public FROM birds_grafana_reader;

CREATE OR REPLACE VIEW birds_demo.radar_processing_events AS  SELECT event_id,
    dataset,
    synthetic,
    state,
    job_id,
    attempt,
    scan_id,
    station,
    utc,
    result_id,
    worker_id,
    started_at,
    finished_at,
    elapsed_s,
    cached,
    stage,
        CASE
            WHEN error IS NULL THEN NULL::text
            ELSE 'See server logs'::text
        END AS error,
    published_at,
    jsonb_build_object('namespace', event -> 'namespace'::text, 'timing_s', event -> 'timing_s'::text) AS event,
    ingested_at
   FROM public.radar_processing_events;
CREATE OR REPLACE VIEW birds_demo.radar_stream_samples AS  SELECT dataset,
    station,
    namespace,
    host,
    checked_at,
    free_bytes,
    inference_paused,
    offsets,
        CASE
            WHEN lag_error IS NULL THEN NULL::text
            ELSE 'See server logs'::text
        END AS lag_error
   FROM public.radar_stream_samples;
CREATE OR REPLACE VIEW birds_demo.stream_health AS  SELECT dataset,
    station,
    namespace,
    host,
    checked_at,
    free_bytes,
    inference_paused,
        CASE
            WHEN lag_error IS NULL THEN NULL::text
            ELSE 'See server logs'::text
        END AS lag_error
   FROM public.stream_health;
CREATE OR REPLACE VIEW birds_demo.system_status AS  SELECT dataset,
    synthetic,
    station,
    event_id,
    job_id,
    logical_job_id,
    scan_id,
    result_id,
    observation_time,
    job_status,
    attempt,
    retry_count,
    worker_id,
    processing_started_at,
    processing_completed_at,
    processing_time_s,
    acquisition_time_s,
    cached_result,
    peak_memory_bytes,
    stage,
        CASE
            WHEN error IS NULL THEN NULL::text
            ELSE 'See server logs'::text
        END AS error,
    published_at,
    ingested_at,
    namespace,
    execution_id,
    cpu_time_s,
    sampled_processes,
    submitted_at,
    queued_at,
    processed_at,
    result_published_at
   FROM public.system_status;

GRANT SELECT ON
    public.bird_activity,
    public.bird_altitudes,
    public.bird_history,
    public.bird_light_by_night,
    public.bird_map,
    public.bird_migration,
    public.bird_movement,
    public.bird_movement_map,
    public.birds_and_lights,
    public.daily_radiance_change,
    public.job_latency,
    public.klsx_all_lighting,
    public.klsx_lighting_analysis,
    public.klsx_lighting_map,
    public.klsx_preferred_products,
    public.light_pollution,
    public.lighting_comparison,
    public.lighting_map,
    public.locations,
    public.map_bird_activity,
    public.map_monthly_radiance,
    public.map_radar_scans,
    public.map_regional_movement,
    public.radar_cells,
    public.radar_delivery_receipts,
    public.radar_grid_cells,
    public.radar_historical_summaries,
    public.radar_history_metrics,
    public.radar_light_by_cell,
    public.radar_lighting_cells,
    public.radar_lighting_products,
    public.radar_map,
    public.radar_radial_velocity,
    public.radar_received_wind,
    public.radar_results,
    public.radar_stream_polls,
    public.radar_timeseries,
    public.radar_vertical_profile,
    public.radar_wind_layers,
    public.radar_wind_profiles,
    public.radar_worker_samples,
    public.stream_lag,
    public.stream_lag_history,
    public.stream_performance,
    public.worker_history,
    public.worker_status
TO birds_grafana_reader;
GRANT SELECT ON birds_demo.system_status, birds_demo.stream_health,
    birds_demo.radar_processing_events, birds_demo.radar_stream_samples TO birds_grafana_reader;

DO $release$
BEGIN
    IF to_regclass('public.release_seed') IS NOT NULL THEN
        GRANT SELECT ON public.release_seed TO birds_grafana_reader;
    END IF;
    IF to_regclass('public.release_history_refresh') IS NOT NULL THEN
        GRANT SELECT ON public.release_history_refresh TO birds_grafana_reader;
    END IF;
END $release$;

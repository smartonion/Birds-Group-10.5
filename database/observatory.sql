-- Grafana sends the same refresh cutoff to every panel, including maps and scan summaries.
CREATE OR REPLACE FUNCTION observatory_scan(ds text, selection text, night text, observation text, cutoff timestamptz)
RETURNS SETOF bird_activity LANGUAGE sql STABLE AS $$
    SELECT b.* FROM bird_activity b
    JOIN radar_results r USING (dataset, result_id)
    WHERE b.dataset = ds AND b.station = 'KLSX' AND (selection = 'Archive' OR r.ingested_at <= cutoff)
      AND (selection <> 'Broad' OR b.measurement_quality = 'broad')
      AND (selection <> 'Archive' OR
           ((night = 'latest' OR b.night_date::text = night)
            AND (observation = 'latest' OR b.result_id = observation)))
    ORDER BY b.observation_time DESC, b.result_id LIMIT 1
$$;

CREATE OR REPLACE FUNCTION observatory_product(ds text, layer text, night date, archive boolean)
RETURNS SETOF radar_lighting_products LANGUAGE sql STABLE AS $$
    SELECT p.* FROM klsx_preferred_products p
    WHERE p.dataset = ds AND p.station = 'KLSX'
      AND CASE layer WHEN 'Monthly' THEN p.period_kind = 'monthly' AND
          CASE WHEN archive THEN p.period = date_trunc('month', night::timestamp)::date
               ELSE EXISTS (
                   SELECT 1 FROM radar_lighting_cells c
                   WHERE (c.dataset,c.station,c.product,c.collection,c.period_kind,c.period) =
                         (p.dataset,p.station,p.product,p.collection,p.period_kind,p.period)
                   GROUP BY c.dataset
                   HAVING count(*) FILTER (WHERE grid_m=3000 AND valid_area_fraction >= 0.8) = 2916
                      AND count(*) FILTER (WHERE grid_m=6000 AND valid_area_fraction >= 0.8) = 729)
          END
          WHEN 'Daily' THEN p.period_kind = 'daily' AND p.migration_night = night
          WHEN 'Change' THEN p.period_kind = 'daily' AND p.migration_night = night
          ELSE false END
    ORDER BY p.period DESC LIMIT 1
$$;

#!/bin/sh
psql -X -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB" <<'SQL'
\getenv reader_password GRAFANA_READER_PASSWORD
BEGIN;
SELECT set_config('birds.reader_password', :'reader_password', true) IS NOT NULL AS reader_configured;
\i /opt/birds-reader.sql
COMMIT;
SQL

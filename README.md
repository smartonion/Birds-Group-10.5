The main pipeline follows nighttime migration around St. Louis using KLSX weather radar. Kafka carries scan jobs and results. PostgreSQL stores bird activity, movement by altitude, and daily and monthly satellite radiance on the same geographic grid. Start with the synthetic radar sample, then use active collection for real scans.

Start here

Use Python 3.12–3.14. Run these commands from the repository root. The first demo needs only Python.

Windows PowerShell

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
```

macOS or Linux

```sh
python3 -m venv .venv
. .venv/bin/activate
python -m pip install -r requirements.txt
```

Activate the environment in each new terminal. If PowerShell blocks activation, use `.\.venv\Scripts\python.exe` in place of `python` after creating the environment.

Try one radar scan

```sh
python -m radar_stream replay --direct --limit 1
python -m radar_stream inspect
```

Expect one grid, one operation, one result and one wind profile, even after replay. The scan has 20 altitude layers and maps at 3 km and 6 km. See `radar_data/example_scan.json` for an example. Results go in `.radar-local/`. Run tests with `python -m pytest -q`.

Start Kafka

Start Docker. Create the broker once. To restart it later, run `docker start birds-kafka`.

```sh
docker run -d --name birds-kafka -p 127.0.0.1:9092:9092 apache/kafka:4.4.0
```

The default is `localhost:9092`. Set `KAFKA_BOOTSTRAP_SERVERS` to use another broker. Send and store one radar scan on a fresh broker in one terminal.

```sh
python -m radar_stream topics
python -m radar_stream replay --limit 1
python -m radar_stream storage --limit 2
python -m radar_stream inspect
```

The two messages are a processing event and its result. For all 251 scans, 260 attempts and 83 summaries, leave `python -m radar_stream storage` running in one terminal and run `python -m radar_stream replay` in another. Select a demo day with `replay --start 2025-10-18 --end 2025-10-18 --delay 1` (UTC). Check progress with `python -m radar_stream lag`.

Set up the real radar worker

Windows x86-64 workers need Python 3.13, R 4.4.1 and `Rscript` on PATH. Install the scientific runtime once.

```powershell
py -3.13 -m venv .venv-radar
.\.venv-radar\Scripts\python.exe -m pip install -r radar_processing/environment/python-windows.lock
$env:RADAR_PYTHON = (Resolve-Path .venv-radar/Scripts/python.exe).Path
$env:R_LIBS_USER = (New-Item -Force -ItemType Directory .venv-radar/R-library).FullName
Push-Location radar_processing
Rscript --vanilla environment/setup.R all
& $env:RADAR_PYTHON -m radar.processor --check
Pop-Location
```

Keep `RADAR_PYTHON` and `R_LIBS_USER` in the worker terminal or save their absolute paths in `.env` using forward slashes. The worker checks the model and grid before subscribing. To run the optional real-scan tests, set `RADAR_TEST_MANIFEST` to the original KLSX 1.2.0 release’s `verification/windows-high/KLSX20251008_012035_V06-1b24e871fde55f98a943e968/result.json` outside the repo, then run `python -m pytest -q` with both runtime paths set.

Radar storage

See `KAFKA_DATA.md` for the records PostgreSQL receives and the fields Grafana can display.

The default replay writes files and SQLite receipts. For PostgreSQL, copy `.env.example` to `.env` on first setup. Use `Copy-Item .env.example .env` in PowerShell or `cp .env.example .env` on macOS/Linux. Compose and Python read `POSTGRES_USER`, `POSTGRES_PASSWORD`, `POSTGRES_DB` and `POSTGRES_PORT` from that file. Uncomment `RADAR_PERSISTENCE=database.radar_store:PostgresPersistence` to send manual replays and storage commands to PostgreSQL. Active collection selects PostgreSQL automatically.

Start the database and apply the schema to the current volume.

```sh
docker compose up -d --wait postgres
docker compose exec postgres sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -v ON_ERROR_STOP=1 -1 -f /docker-entrypoint-initdb.d/schema.sql'
```

To verify PostgreSQL with a synthetic night, run the following command twice. The fixture keeps 22 results, 440 altitude rows, 64,152 cells at 3 km and 16,038 cells at 6 km.

```sh
python -m radar_stream --dataset fixture replay --direct --start 2025-10-18 --end 2025-10-18
```

`python -m pytest -q` also tests the adapter in a temporary schema when PostgreSQL is reachable, and skips it otherwise. Units and quality flags are in `radar_processing/docs/CONTRACTS.md`.

Active collection

Start Kafka and PostgreSQL, apply the schema and configure the scientific runtime as described above. Set `BLACKMARBLE_TOKEN` in your local `.env` for NASA downloads. Install the lighting dependencies in the application environment.

```sh
python -m pip install -r radar_stream/requirements-lighting.txt
```

Use the same `KAFKA_BOOTSTRAP_SERVERS`, `RADAR_NAMESPACE` and `RADAR_ARTIFACT_ROOT` for the poll, worker and any manual publisher. Real runs default to `localhost:9092`, `klsx.real` and `.radar-local/`. Keep the artifact directory between runs. Both live commands handle storage using the same PostgreSQL database.

Run discovery once to check for new data. Schedule this command every 15 minutes for ongoing collection.

```sh
python -m radar_stream.live
```

In a separate terminal, start one worker and leave it running.

```sh
python -m radar_stream.live --worker
```

Discovery selects one nighttime scan per completed 15-minute interval year-round. It checks the previous hour for late NOAA files and can catch up six hours plus that overlap after a restart. The worker processes queued jobs back-to-back. Below 1.5 GiB free on the artifact drive it pauses, keeps reporting its heartbeat, and resumes when space recovers. Retryable failures go back into Kafka.

Start the stream monitor once in a separate terminal using the same environment. It records worker and storage lag and free space on the artifact drive every 20 seconds, including when the worker is down. Samples and worker heartbeats are kept for 14 days. Use `worker_status` for current worker state and `job_latency` for timing and resource measurements. See `KAFKA_DATA.md` for performance queries and benchmark setup.

```sh
python -m radar_stream.live --monitor
```

On the configured laptop, Windows Task Scheduler runs `KLSX Daily Observatory` for discovery and starts `KLSX Radar Worker` while signed in. It checks every 15 minutes for an exited worker. The laptop keeps its shared artifacts in `KLSX-local-archive/.radar-local/` beside the checkout. Check its queue from a separate PowerShell terminal with the application environment active.

```powershell
Get-ScheduledTask -TaskName 'KLSX Daily Observatory','KLSX Radar Worker','KLSX Stream Monitor' | Select-Object TaskName,State
$env:RADAR_NAMESPACE = 'klsx.real.laptopdaily'
python -m radar_stream --dataset real lag
```

A positive jobs lag counts uncommitted job messages, including retries and work in progress. Results and events have separate storage lag. Query PostgreSQL to see what has finished.

```sql
SELECT selection, observation_time, radar_coverage_pct, age_s
FROM map_radar_scans WHERE dataset='real' AND station='KLSX';
```

The `latest` row gives the newest processed scan, even when coverage is sparse. The `broad` row gives the newest scan with broad geographic coverage and may be older. Use the same selection for the bird layer and the regional arrow. Show the observation time for each.

Radar and lighting sources

To request a historical NOAA scan, submit it using the same namespace and artifact directory as the worker. Add `--wind` to request HRRR wind for that scan. A measured wind profile can also arrive later with the original result ID and timestamp.

```sh
python -m radar_stream --dataset real submit 2025/10/08/KLSX/KLSX20251008_012035_V06
python -m radar_stream --dataset real wind PATH_TO_WIND_JSON
```

Active collection checks NASA daily for NOAA-20 VJ146A2 Collection 002 tiles `h08v05` and `h09v05`. An unsuccessful check can retry after four hours. To acquire specific dates, pass St. Louis local evening dates. For example, November 27 selects the November 28 UTC product. Use `--product VNP46A2` for historical Suomi-NPP data.

```sh
python -m radar_stream.blackmarble --night 2026-11-27
python -m radar_stream.blackmarble --product VNP46A2 --night 2025-10-07 2025-04-15
```

Daily radiance uses direct, quality-screened satellite observations. Missing cells stay empty. The map background uses the newest complete monthly VIIRS composite and carries its observation month. For automatic import, set `RADAR_MONTHLY_DIR` to a directory whose subfolders contain verified `alignment.json` and `lighting.tif` pairs. To publish one aligned month manually, run the following command.

```sh
python -m radar_stream.blackmarble --monthly PATH_TO_ALIGNMENT
```

The live poll drains manually published products on its next run. For a standalone manual pipeline, run `python -m radar_stream --dataset real topics` and leave `python -m radar_stream --dataset real storage` running in its own terminal instead. Use `inspect` with file storage and the views in `KAFKA_DATA.md` with PostgreSQL.

For range-adjusted correlations, common-footprint comparisons and Doppler diagnostics, run the scientific summaries after ingestion. This step needs Rscript on PATH (or `RADAR_RSCRIPT`) and the R package `jsonlite`. To include the six archived nights, pass their original map directory.

```sh
python -m radar_stream.light_analysis
python -m radar_stream.light_analysis --nightly-maps PATH_TO_KLSX_SIX_NIGHT
```

For radar and wind summaries, run `python -m radar_stream history --help`.

Radar containers

To try the radar sample with Docker alone, run from the repository root.

```sh
docker build -f radar_stream/Dockerfile -t klsx-stream .
docker run --rm -v "${PWD}/radar_data:/app/radar_data:ro" klsx-stream replay --direct --limit 1
```

For real inference on x86-64 Linux, budget 8–12 GiB disk for the build and 4 GiB RAM per worker.

```sh
docker build -t klsx-final:1.2 radar_processing
docker run --rm klsx-final:1.2 --check
docker build -f radar_stream/Dockerfile --build-arg BASE_IMAGE=klsx-final:1.2 -t klsx-worker .
```

For streaming containers, configure a container-reachable advertised Kafka listener and share one volume at `/var/lib/klsx` across radar services. Share `RADAR_INPUT_ROOT` for local raw scans. Reserve host port 9092 for one broker. The scientific image still needs a clean build verification.

Grafana

After the consumer has stored observations, start Grafana with PostgreSQL.

```sh
docker compose up -d --wait postgres grafana
```

Open http://127.0.0.1:3000 and sign in with `GRAFANA_ADMIN_USER` and `GRAFANA_ADMIN_PASSWORD` from `.env`. The included BirdCast Migration Demo dashboard reads `bird_migration` and opens on the synthetic sample night (`2030-10-14` America/Chicago). For real data, change the time picker to the nights you downloaded.

The laptop’s KLSX live feed is a local dashboard. A fresh checkout provides the radar SQL views and example queries in `KAFKA_DATA.md`.

Grafana listens on `localhost:3000` (`GRAFANA_PORT`) and reaches PostgreSQL at `postgres:5432` using the PostgreSQL settings from `.env`.

Light Pollution Map point feed (optional)

Light pollution uses a separate Kafka topic and consumer. Target coordinates live in `lightpollution/data/locations.json` (`label`, `longitude`, `latitude` only — no BirdCast region codes). The API key belongs only in `.env` as `LIGHT_POLLUTION_API_KEY` (see `.env.example`).

Apply the database schema, create the point-feed topic and start the consumer in its own terminal.

```sh
docker exec birds-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic lightpollution.points --partitions 1 --replication-factor 1
python -m kafka.light_consumer
```

Publish the offline sample in another terminal.

```sh
python -m lightpollution.producer
```

To fetch live data, the producer makes one request per location.

```sh
python -m lightpollution.producer --fetch
```

Check stored snapshots.

```sh
docker compose exec postgres sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "SELECT label, longitude, latitude, query_layer, radiance_value, fetched_at FROM light_pollution ORDER BY label"'
```

Attribution when using the Light Pollution Map API: Jurij Stare, www.lightpollutionmap.info
Add `--delay 1` to the producer for one second between messages.

BirdCast and PostgreSQL (optional)

BirdCast provides regional migration estimates. Its producer includes a synthetic sample, and its consumer stores observations in PostgreSQL.

With Kafka running, start PostgreSQL and create the topic.

```sh
docker compose up -d --wait postgres
docker exec birds-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic birdcast.observations --partitions 1 --replication-factor 1
```

On a fresh broker, publish the sample, store ten messages and query the example database.

```sh
python -m birdcast.producer
python -m kafka.consumer --max-messages 10
docker compose exec postgres psql -U birds -d birds -c "SELECT night, region, count(*) FROM bird_migration WHERE is_synthetic GROUP BY night, region"
```

Expect 10 rows for `US-MO-510` on `2030-10-14`, including after replay. On a broker with older messages, leave `python -m kafka.consumer` running in its own terminal. Stop it with Ctrl+C.

PostgreSQL 16 listens on `localhost:5433` from the host and `postgres:5432` inside Compose. Update an older database volume with `docker compose exec postgres psql -U birds -d birds -v ON_ERROR_STOP=1 -f /docker-entrypoint-initdb.d/schema.sql`.

Get historical BirdCast data

```sh
python -m birdcast.extractor --region US-MO-510 --start 2026-11-05 --end 2026-11-05 --output-dir birdcast/data/real
python -m birdcast.producer --input birdcast/data/real/US-MO-510_2026-11-05.json
```

PostgreSQL stores the event ID, region, timestamp, migration night, high-migration flag, synthetic flag and four migration measurements. The full event, including source metadata and additional measurements, stays in Kafka.

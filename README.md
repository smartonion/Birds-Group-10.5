Our priority is the KLSX weather radar pipeline. It measures airborne biological reflectivity and movement near St. Louis. Start with the included synthetic radar sample.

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
docker run -d --name birds-kafka -p 127.0.0.1:9092:9092 apache/kafka:4.4.0
docker exec birds-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic birdcast.observations --partitions 1 --replication-factor 1
docker exec birds-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic lightpollution.points --partitions 1 --replication-factor 1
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

Process real NOAA scans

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

In terminal one, start real-data storage.

```sh
python -m radar_stream --dataset real topics
python -m radar_stream --dataset real storage
```

In terminal two, run `python -m radar_stream --dataset real worker`. In terminal three, request one NOAA scan.

```sh
python -m radar_stream --dataset real submit 2025/10/08/KLSX/KLSX20251008_012035_V06
```

After the worker finishes, run `python -m radar_stream --dataset real inspect`. Add `--wind` to `submit` for HRRR wind. Use `manifest radar_processing/examples/four-dates.csv` for a batch or `discover --minutes 15` to follow new scans.

Radar storage

See `KAFKA_DATA.md` for the records PostgreSQL receives and the fields Grafana can display.

The four topics under `klsx.fixture.` and `klsx.real.` are `radar.jobs` (work), `radar.results` (scans and historical summaries), `processing.events` (attempts, timing and coverage) and `radar.dead_letter` (rejections).

By default radar uses files and SQLite. Copy `.env.example` to `.env` and uncomment `RADAR_PERSISTENCE=database.radar_store:PostgresPersistence` there. From the repository root, start PostgreSQL, apply the schema to a new or existing volume, and try the synthetic radar sample.

```sh
docker compose up -d --wait postgres
docker compose exec postgres sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -v ON_ERROR_STOP=1 -1 -f /docker-entrypoint-initdb.d/schema.sql'
python -m radar_stream replay --direct --start 2025-10-18 --end 2025-10-18
```

Running it twice still gives 22 results, 23 attempts, 440 altitude rows, 64,152 cells at 3 km and 16,038 at 6 km. With the same adapter selected, `python -m radar_stream --dataset real storage` stores real Kafka results. Radar tables and views include:

| Table or view | Contents |
| --- | --- |
| `radar_results` | One row per scan: regional `vir`, `rtr`, `ff`, `dd`, `u`, `v`, height, coverage, quality, and the full scan as JSONB |
| `radar_cells` | VIR per result and cell at 3 km and 6 km (`grid_m`) |
| `radar_grid_cells` | Cell centres and GeoJSON polygons |
| `radar_vertical_profile`, `radar_radial_velocity` | 20 altitude layers per scan, and Doppler diagnostics |
| `radar_wind_profiles`, `radar_wind_layers` | Optional wind estimate per scan |
| `radar_processing_events` | Every job state, including failed attempts |
| `radar_historical_summaries` | Nightly, monthly, seasonal and annual summaries |
| `radar_timeseries` (view) | Grafana time series, one row per result |
| `radar_map` (view) | Grafana map, one row per result and cell with latitude and longitude. Filter on `radar_valid` |
| `radar_history_metrics` (view) | One row per summary and metric, such as `regional.vir` |
| `radar_light_by_cell` (view) | One row per 3 km map cell and result, with matching annual VIIRS point radiance when available |

For real maps, filter on `dataset = 'real' AND radar_valid`. Lighting must fall inside the cell and use the annual `viirs_YYYY` layer for the migration night's year. The BirdCast view `bird_light_by_night` uses the configured region label and the same year rule. Both views keep unmatched rows with NULL radiance, separate real and synthetic inputs, and choose the most recently fetched matching point. The fetch timestamp records when the API was called. Annual radiance describes background lighting for that year.

`python -m pytest -q` also tests the adapter in a temporary schema when PostgreSQL is reachable, and skips it otherwise. Units and quality flags are in `radar_processing/docs/CONTRACTS.md`.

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

BirdCast and PostgreSQL (optional)

BirdCast provides regional migration estimates. Its producer includes a synthetic sample, and its consumer stores observations in PostgreSQL.

Run `Copy-Item .env.example .env` in PowerShell or `cp .env.example .env` on macOS/Linux. Compose and Python read `POSTGRES_USER`, `POSTGRES_PASSWORD`, `POSTGRES_DB` and `POSTGRES_PORT` from `.env`. The example password is for local use.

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

## Light pollution pipeline

Light pollution uses a separate Kafka topic and consumer. Target coordinates live in `lightpollution/data/locations.json` (`label`, `longitude`, `latitude` only — no BirdCast region codes). The API key belongs only in `.env` as `LIGHT_POLLUTION_API_KEY` (see `.env.example`).

Create the topic once (included in the Kafka setup commands above). Apply `database/schema.sql` so the `light_pollution` table exists. Start the light consumer in its own terminal:

```sh
.venv/bin/python -m kafka.light_consumer
```

**Offline sample** (no API call — same pattern as BirdCast):

```sh
.venv/bin/python -m lightpollution.producer
```

**Live API** (one request per row in `locations.json`; respect the daily quota):

```sh
.venv/bin/python -m lightpollution.producer --fetch
```

Check stored snapshots:

```sh
docker compose exec postgres sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "SELECT label, longitude, latitude, query_layer, radiance_value, fetched_at FROM light_pollution ORDER BY label"'
```

Attribution when using the Light Pollution Map API: Jurij Stare, www.lightpollutionmap.info
Add `--delay 1` to the producer for one second between messages.

Grafana

After the consumer has stored observations, start Grafana with PostgreSQL.

```sh
docker compose up -d --wait postgres grafana
```

Open http://127.0.0.1:3000 and sign in with `GRAFANA_ADMIN_USER` and `GRAFANA_ADMIN_PASSWORD` from `.env`. The **BirdCast → BirdCast Migration Demo** dashboard reads `bird_migration` and opens on the synthetic sample night (`2030-10-14` America/Chicago). For real data, change the time picker to the nights you downloaded.

Grafana listens on `localhost:3000` (`GRAFANA_PORT`) and reaches PostgreSQL at `postgres:5432` using the PostgreSQL settings from `.env`.

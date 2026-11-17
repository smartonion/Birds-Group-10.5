# Birds-Group-10.5

The producer sends BirdCast interval observations to `birdcast.observations`. The consumer stores them in PostgreSQL 16. The ten records in `birdcast/data/sample.synthetic.json` drive the demo.

## Local setup

Start Docker Desktop. From the repository root on Windows, run the first-time setup with Python 3.14:

```powershell
Copy-Item .env.example .env
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
docker compose up -d --wait postgres
```

On macOS or Linux, use `cp .env.example .env`, `python3.14 -m venv .venv` and `.venv/bin/python` for the Python commands below. Copy the template only for a new environment. Compose and both Python entry points read the repository's `.env`. Shell environment values take precedence.

Use the running standalone `birds-kafka` broker on localhost:9092. On a fresh machine, create it with `docker run -d --name birds-kafka -p 127.0.0.1:9092:9092 apache/kafka:4.4.0`. For a stopped existing broker, use `docker start birds-kafka`. Ensure the topic exists:

```sh
docker exec birds-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic birdcast.observations --partitions 1 --replication-factor 1
```

## Demo

Start the consumer in one terminal. A new group reads the retained topic history. The default group resumes from its last committed offset.

```powershell
.\.venv\Scripts\python.exe -m kafka.consumer
```

In a second terminal, stream the sample, then query the database. Run the producer again and repeat the query. Expect ten synthetic rows for this region and night after either run. Stop the consumer with Ctrl+C.

```powershell
.\.venv\Scripts\python.exe birdcast/producer.py --delay 1
docker compose exec postgres sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "SELECT night, region, count(*), max(birds_aloft) AS peak FROM bird_migration WHERE is_synthetic GROUP BY night, region"'
```

The producer defaults to the bundled synthetic sample. Use `--input path/to/observations.json` for another saved dataset.

## Configuration and storage

The template sets `POSTGRES_USER=birds`, `POSTGRES_DB=birds`, a local demo password in `POSTGRES_PASSWORD`, and `POSTGRES_PORT=5433` for host connections. Keep real credentials in the ignored `.env`. PostgreSQL persists in the named `postgres-data` volume. On an existing volume, use the credentials originally used to initialize it. Apply the updated schema once with:

```sh
docker compose exec postgres sh -c 'psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB" -f /docker-entrypoint-initdb.d/schema.sql'
```

For Grafana on the same Compose network, use PostgreSQL at `postgres:5432` with the configured database and credentials. For a future containerized consumer, set `POSTGRES_HOST=postgres` and override its `POSTGRES_PORT=5432` in that service. Set `KAFKA_BOOTSTRAP_SERVERS` to the broker's advertised container listener. Coordinate the move from standalone Kafka before publishing port 9092 from Compose. Local Python defaults to localhost for both services.

Grafana can graph `birds_aloft`, `ground_speed_mph`, `direction_deg` and `mean_height_ft_agl` by `observed_at` (UTC instant). `night` is the local evening across midnight. `high` and measurements can be null. Filter on `is_synthetic` for demos. The table maps `event_id` to `observation_id`. The validated ID prefix identifies synthetic rows. `ingested_at` records first insertion. Existing rows acquire the synthetic flag from their IDs and can recover night/high by replay.

The demo stores the four plotted measurements plus night, high, region, observation ID and time. Kafka retains the full original event, including source metadata, local clock, time zone, speed class, upper-height statistic and `vid`. The database keeps one record per region and instant. Use distinct region/time pairs for simulated and real observations.

The consumer commits the database write before acknowledging the message. A restart after a successful write can safely repeat the upsert. A malformed record or rejected write stops processing and prints its partition and offset. Correct the cause before restarting. To replay retained history, choose a fresh group with `python -m kafka.consumer --group demo-replay-2`.

Run local checks with `python -m pip install pytest`, `python -m pytest -q` and `docker compose --env-file .env.example config --quiet` using the project environment.

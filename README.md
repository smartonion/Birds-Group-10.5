The BirdCast producer sends observations to Kafka. The consumer stores them in PostgreSQL. `birdcast/data/sample.synthetic.json` shows the data format and provides 10 records for development.

Start Docker Desktop and run these commands from the repository root. On a new machine, create the Kafka broker and topic once.

```sh
docker run -d --name birds-kafka -p 127.0.0.1:9092:9092 apache/kafka:4.4.0
docker exec birds-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic birdcast.observations --partitions 1 --replication-factor 1
```

Set up Python 3.14 and PostgreSQL once, then start the consumer.

Windows (PowerShell)

```powershell
Copy-Item .env.example .env
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
docker compose up -d --wait postgres
.\.venv\Scripts\python.exe -m kafka.consumer
```

macOS or Linux (Terminal)

```sh
cp .env.example .env
python3.14 -m venv .venv
.venv/bin/python -m pip install -r requirements.txt
docker compose up -d --wait postgres
.venv/bin/python -m kafka.consumer
```

To get BirdCast data for St. Louis City, run this in a second terminal from the repository root.

Windows (PowerShell)

```powershell
.\.venv\Scripts\python.exe -m birdcast.extractor
```

macOS or Linux (Terminal)

```sh
.venv/bin/python -m birdcast.extractor
```

To stream the sample, run the producer. To stream a downloaded file, add `--input path/to/observations.json`.

Windows (PowerShell)

```powershell
.\.venv\Scripts\python.exe birdcast/producer.py --delay 1
```

macOS or Linux (Terminal)

```sh
.venv/bin/python birdcast/producer.py --delay 1
```

Check the stored observations. The sample gives 10 rows for region `US-MO-510` on migration night `2030-10-14`. Running the producer again keeps the count at 10.

```sh
docker compose exec postgres sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "SELECT night, region, count(*) FROM bird_migration WHERE is_synthetic GROUP BY night, region"'
```

## Grafana demo

After the consumer has stored observations, start Grafana with PostgreSQL:

```sh
docker compose up -d --wait postgres grafana
```

Open [http://127.0.0.1:3000](http://127.0.0.1:3000) and sign in with `GRAFANA_ADMIN_USER` and `GRAFANA_ADMIN_PASSWORD` from `.env` (defaults in `.env.example`).

The **BirdCast → BirdCast Migration Demo** dashboard is provisioned automatically. It reads from `bird_migration` and defaults to the synthetic sample night (`2030-10-14` America/Chicago). If panels are empty, widen the time range to include that night or load data with the producer first.

With real extractor data, change the dashboard time picker to the nights you downloaded. Re-streaming the same observations does not duplicate rows because PostgreSQL upserts by `observation_id`.

Compose and Python read `POSTGRES_USER`, `POSTGRES_PASSWORD`, `POSTGRES_DB` and `POSTGRES_PORT` from `.env`. PostgreSQL defaults to `localhost:5433` on the host and `postgres:5432` for Grafana on the Compose network. Grafana defaults to `localhost:3000`. The standalone Kafka broker uses `localhost:9092`. A future Compose broker needs its own host port while the standalone broker is running.

If you change `POSTGRES_PASSWORD` in `.env`, update the password in `grafana/provisioning/datasources/postgres.yml` to match (demo provisioning only).

For a PostgreSQL volume created with the earlier schema, keep its original credentials and apply the update once before starting the consumer.

```sh
docker compose exec postgres sh -c 'psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB" -f /docker-entrypoint-initdb.d/schema.sql'
```

PostgreSQL stores the event ID, region, timestamp, migration night, high-migration flag, synthetic flag and four migration measurements. The full event, including source metadata and additional measurements, stays in Kafka.

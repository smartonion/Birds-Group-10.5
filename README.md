The BirdCast producer sends observations to Kafka. The consumer stores them in PostgreSQL. `birdcast/data/sample.synthetic.json` shows the data format and provides 10 records for development.

Start Docker Desktop and run these commands from the repository root. On a new machine, create the Kafka broker and topic once.

```sh
docker run -d --name birds-kafka -p 127.0.0.1:9092:9092 apache/kafka:4.4.0
docker exec birds-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic birdcast.observations --partitions 1 --replication-factor 1
docker exec birds-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic lightpollution.points --partitions 1 --replication-factor 1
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

Compose and Python read `POSTGRES_USER`, `POSTGRES_PASSWORD`, `POSTGRES_DB` and `POSTGRES_PORT` from `.env`. PostgreSQL defaults to `localhost:5433` on the host and `postgres:5432` for Grafana on the Compose network. The standalone Kafka broker uses `localhost:9092`. A future Compose broker needs its own host port while the standalone broker is running.

For a PostgreSQL volume created with the earlier schema, keep its original credentials and apply the update once before starting the consumer.

```sh
docker compose exec postgres sh -c 'psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB" -f /docker-entrypoint-initdb.d/schema.sql'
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

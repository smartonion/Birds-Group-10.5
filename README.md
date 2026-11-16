# Birds-Group-10.5

The Kafka producer is implemented. `birdcast/data/sample.synthetic.json` shows the observation format and provides 10 records for PostgreSQL development while the BirdCast scraper is unfinished.

Start Docker Desktop. From the repository root on Windows or macOS, run:

```sh
docker run -d --name birds-kafka -p 127.0.0.1:9092:9092 apache/kafka:4.4.0
docker exec birds-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic birdcast.observations --partitions 1 --replication-factor 1
```

Create the Python 3.14 environment and stream the sample using the commands for your system.

Windows (PowerShell)

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
.\.venv\Scripts\python.exe .\birdcast\producer.py --input .\birdcast\data\sample.synthetic.json --delay 1
```

macOS (Terminal)

```sh
python3.14 -m venv .venv
.venv/bin/python -m pip install -r requirements.txt
.venv/bin/python birdcast/producer.py --input birdcast/data/sample.synthetic.json --delay 1
```

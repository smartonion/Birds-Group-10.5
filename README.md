The main pipeline follows nighttime migration around St. Louis using KLSX weather radar. Kafka carries scan jobs and results. PostgreSQL stores bird activity, movement by altitude, and daily and monthly satellite radiance on the same geographic grid. Start with the synthetic radar sample, then use active collection for real scans.


```sh
python3 -m venv .venv
. .venv/bin/activate
python -m pip install -r requirements.txt
```


START APP
```sh
docker compose up -d --wait postgres grafana
```
Then login with username and password in .env


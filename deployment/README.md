St. Louis Bird Observatory on EC2

Use Ubuntu 24.04 LTS on x86-64. Allow inbound SSH on port 22 from your IP. The instance needs outbound HTTPS for NOAA, NASA and basemap requests. Kafka and PostgreSQL use the private Compose network. Grafana listens on loopback.

Plan for 4 vCPU, 12 GiB RAM and 60 GiB SSD as the minimum for one worker. Prefer 4 vCPU, 16 GiB and 80–100 GiB gp3 for normal use. For two workers use 8 vCPU, 32 GiB and at least 100 GiB. These are sizing estimates. Local completed uncached jobs had a median of about 44 seconds and sampled process-tree memory peaked around 2.3 GiB. Kafka, PostgreSQL, the collector, the OS and the filesystem cache also need memory. Building the science image from source requires additional CPU time and at least 12 GiB of temporary disk. The supplied release includes Linux images and needs no build on EC2.

Install current Docker Engine and the Docker Compose plugin. On a fresh Ubuntu instance the installation commands are:

```sh
sudo apt-get update
sudo apt-get install -y ca-certificates curl
sudo install -m 0755 -d /etc/apt/keyrings
sudo curl -fsSL https://download.docker.com/linux/ubuntu/gpg -o /etc/apt/keyrings/docker.asc
sudo chmod a+r /etc/apt/keyrings/docker.asc
echo "deb [arch=amd64 signed-by=/etc/apt/keyrings/docker.asc] https://download.docker.com/linux/ubuntu $(. /etc/os-release && echo "$VERSION_CODENAME") stable" | sudo tee /etc/apt/sources.list.d/docker.list >/dev/null
sudo apt-get update
sudo apt-get install -y docker-ce docker-ce-cli containerd.io docker-buildx-plugin docker-compose-plugin
sudo systemctl enable --now docker
sudo usermod -aG docker "$USER"
exit
```

Reconnect over SSH for Docker group membership to take effect. Upload from PowerShell and sign in:

```powershell
scp -i .\key.pem "$HOME\Downloads\birds-release.tar.gz" ubuntu@EC2_PUBLIC_IP:~/
ssh -i .\key.pem ubuntu@EC2_PUBLIC_IP
```

Deploy on EC2:

```sh
tar -xzf birds-release.tar.gz && cd birds-release && bash deploy.sh
```

Enter a fresh NASA Earthdata token at the hidden prompt. The launcher generates the database and Grafana passwords once. Grafana uses the admin login and GRAFANA_ADMIN_PASSWORD from the private .env file. For unattended deployment, place the token in secrets/earthdata with mode 600 before running the launcher.

Open a second PowerShell window:

```powershell
ssh -i .\key.pem -N -L 3000:127.0.0.1:3000 ubuntu@EC2_PUBLIC_IP
```

Open http://localhost:3000. The five provisioned dashboards use the read-only birds-pg datasource. Map tiles come from Esri and require browser network access. External notifications are paused.

From the extracted directory on EC2:

```sh
docker compose ps
docker compose logs -f radar-worker
docker compose logs --tail=50 collector storage monitor
docker compose run --rm --no-deps verify
docker compose up -d --scale radar-worker=2 radar-worker
docker compose up -d --scale radar-worker=1 radar-worker
docker compose stop
bash deploy.sh
```

The source Compose file is compose.ec2.yml. In the release archive it is named docker-compose.yml. Use the matching prebuilt release images, seed and checksum inventory. These large release artifacts are distributed separately. The active Grafana version is 12.4.16 with Business Charts 7.1.0. A fresh installation needs outbound access for the Grafana image and plugin.

The deployed instance runs two workers. Set RADAR_WORKER_COUNT=1 for a smaller host. The live collector and history refresh use the host source files mounted by Compose. Grafana reads the five JSON dashboards under grafana/provisioning/dashboards/active. The anonymous Viewer datasource uses birds_demo and public with a 15-second query timeout.

The public URL comes from a separate Cloudflare Quick Tunnel. For a new deployment, create it after verifying the read-only datasource permissions. Run this once on the Linux host:

```sh
docker run -d --name birds-public --network host cloudflare/cloudflared:latest tunnel --no-autoupdate --url http://127.0.0.1:3000
docker logs birds-public
```

Keep the existing tunnel running to preserve its assigned public URL. On an existing deployment, compare production overrides and reader permissions before applying release updates. It checks the images and seed, applies schema changes and preserves committed data. If an unmarked database already contains observations, initialization stops for review. A failed first import rolls back its database writes and can be retried. Keep the extracted release directory and the persistent Docker volumes.

The collector checks NOAA every 30 seconds for completed KLSX volumes around the clock. The default submits every new scan. Set RADAR_LIVE_SAMPLE_MINUTES=10 or 15 in .env to sample on a smaller machine. The first poll covers one hour. Restart catch-up is bounded to six hours plus a one-hour overlap. VJ146A2 daily lighting checks about every four hours on an independent thread. Its timestamps, direct measurements and missing cells are retained. The monthly background in this release is December 2025. To update it, place a verified alignment.json and lighting.tif together in a new subdirectory under /var/lib/klsx/monthly on the shared artifact volume.

Workers share four job partitions. Database writes precede Kafka offset commits. Raw NOAA cache entries expire after two days and confirmed satellite downloads after seven. Native results and referenced artifacts are retained. Use System stats to check disk, lag, online workers and completions. Allow additional space as the historical archive grows. Use real processing duration and peak memory on your instance before scaling.

The analysis service checks changed migration periods every six hours. It refreshes up to eight newly paired scans per cycle using the observed footprint. Common-footprint comparisons refer to the cohort used to compute them. To recompute the full cohort, including the six archived October nightly maps, run:

```sh
docker compose run --rm --no-deps analysis radar_stream.light_analysis --nightly-maps /var/lib/klsx/nightly
```

To test fresh inference immediately on EC2, submit this verified NOAA scan once. Its result is outside the seed. Look for the same scan in worker and storage logs, a completed job with cached=False and a stored result.

```sh
docker compose run --rm --no-deps storage radar_stream --dataset real submit 2025/10/08/KLSX/KLSX20251008_012615_V06
docker compose logs -f radar-worker storage
```

Keep a backup of the PostgreSQL and artifact volumes together. RELEASE.txt records the seed contents and test results.

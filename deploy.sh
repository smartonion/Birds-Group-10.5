#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "$0")"
umask 077
fail() { printf '%s\n' "$*" >&2; exit 1; }
[[ "$(uname -sm)" == "Linux x86_64" ]] || fail "This release requires Linux x86-64."
command -v docker >/dev/null && docker info >/dev/null 2>&1 || fail "Install Docker Engine, start it and grant this user Docker access. See README.md."
docker compose version >/dev/null 2>&1 || fail "Install the docker-compose-plugin package. See README.md."
for cmd in python3 sha256sum df awk flock; do command -v "$cmd" >/dev/null || fail "Missing prerequisite: $cmd"; done
exec 9>.deploy.lock
flock -n 9 || fail "Another deployment is in progress."
[[ -s checksums.txt && -s assets/images.txt && -s seed/manifest.json ]] || fail "Extract the complete release archive first."
sha256sum --quiet --check checksums.txt || fail "Release checksum failed. Re-extract the original archive."
[[ -f .env ]] || cp .env.example .env
chmod 600 .env
# Generate values privately and replace only blank template entries.
python3 - <<'PY'
import os, secrets
from pathlib import Path
p = Path(".env")
lines = p.read_text().splitlines()
changed = False
for i, line in enumerate(lines):
    key, sep, val = line.partition("=")
    if sep and not val and key in {"POSTGRES_PASSWORD","GRAFANA_ADMIN_PASSWORD","GRAFANA_READER_PASSWORD","KAFKA_CLUSTER_ID"}:
        lines[i] = key+"="+(secrets.token_urlsafe(16) if key=="KAFKA_CLUSTER_ID" else secrets.token_hex(24))
        changed = True
if changed:
    tmp = p.with_name(".env.installing")
    tmp.write_text("\n".join(lines)+"\n")
    os.replace(tmp,p)
PY
mkdir -p secrets
chmod 700 secrets
if [[ ! -s secrets/earthdata ]]; then
    [[ -t 0 ]] || fail "Place a fresh NASA token in secrets/earthdata (mode 600), then run bash deploy.sh again."
    read -rsp 'Fresh NASA Earthdata token: ' token
    printf '\n'
    [[ -n "$token" && "$token" != *[[:space:]]* ]] || fail "A fresh token is required."
    printf '%s' "$token" >secrets/earthdata
    unset token
fi
chmod 600 secrets/earthdata
dc=(docker compose)
"${dc[@]}" config --quiet
memory_kib=$(awk '/^MemTotal:/ {print $2}' /proc/meminfo)
(( memory_kib >= 11000000 )) || fail "This stack needs at least 12 GiB installed RAM for one worker."
load_required=false
image_key() {
    docker image inspect --format '{{.Os}}/{{.Architecture}} {{json .RootFS.Layers}} {{json .Config.Entrypoint}} {{json .Config.Cmd}} {{json .Config.Env}} {{json .Config.WorkingDir}} {{json .Config.User}}' "$1" | sha256sum | cut -d' ' -f1
}
while read -r tag expected; do
    actual=$(image_key "$tag" 2>/dev/null || true)
    if [[ "$actual" != "$expected" ]]; then load_required=true; fi
done < assets/images.txt
docker_root=$(docker info --format '{{.DockerRootDir}}')
# Some installations restrict access to the daemon directory. Check its accessible parent mount.
disk_path=$docker_root
while [[ ! -r "$disk_path" || ! -x "$disk_path" ]]; do disk_path=$(dirname "$disk_path"); done
free_kib=$(df -Pk "$disk_path" | awk 'END {print $4}')
if $load_required; then
    (( free_kib >= 18*1024*1024 )) || fail "Free at least 18 GiB on the Docker filesystem to load images."
    docker load -i assets/images.tar
else
    (( free_kib >= 4*1024*1024 )) || fail "Free at least 4 GiB on the Docker filesystem before startup."
fi
while read -r tag expected; do
    [[ "$(image_key "$tag")" == "$expected" ]] || fail "Image verification failed for $tag"
done < assets/images.txt
grafana_port=$("${dc[@]}" config --format json | python3 -c 'import sys,json; print(json.load(sys.stdin)["services"]["grafana"]["ports"][0]["published"])')
if [[ -z "$("${dc[@]}" ps -q grafana)" ]] && command -v ss >/dev/null && [[ -n "$(ss -H -ltn "sport = :$grafana_port")" ]]; then
    fail "Grafana port $grafana_port is already in use. Set GRAFANA_PORT in .env."
fi
"${dc[@]}" up -d --wait --wait-timeout 180 kafka postgres
"${dc[@]}" up -d init
init_id=$("${dc[@]}" ps --all -q init)
[[ -n "$init_id" ]] || fail "Initialization container was not created."
if [[ "$(docker wait "$init_id")" != 0 ]]; then
    "${dc[@]}" logs --tail=40 init
    fail "Initialization failed. Fix the reported error and rerun. Seed writes are transactional."
fi
"${dc[@]}" up -d --no-deps --wait --wait-timeout 240 storage collector radar-worker monitor analysis grafana
"${dc[@]}" run --rm --no-deps verify
"${dc[@]}" ps
printf 'Workers running: %s\n' "$("${dc[@]}" ps -q radar-worker | wc -l)"
"${dc[@]}" exec -T collector python3 -c 'import os; print("NOAA poll:",os.environ["RADAR_DISCOVERY_POLL_S"],"seconds. Sample minutes (0 = every scan):",os.environ["RADAR_LIVE_SAMPLE_MINUTES"],"Lighting poll:",os.environ["RADAR_LIGHT_POLL_S"],"seconds.")'
printf 'Grafana is on EC2 loopback port %s. Forward it over SSH as shown in README.md.\n' "$grafana_port"
printf '%s\n' 'New inference is confirmed by a completed job and a stored result after deployment.'
if "${dc[@]}" run --rm --no-deps collector deployment.verify earthdata; then :
else
    code=$?
    if [[ "$code" == 2 ]]; then
        fail "The stack is running. Replace secrets/earthdata with a fresh valid token and rerun deploy.sh."
    fi
    printf '%s\n' 'NASA verification is temporarily unavailable. Check collector logs. Radar continues independently.' >&2
fi

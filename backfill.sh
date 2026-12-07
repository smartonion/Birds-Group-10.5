#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "$0")"

refresh() {
    docker compose exec -T analysis /opt/app-venv/bin/python -u - "$@" < backfill.py
}

[[ -f backfill.py ]] || { echo "Place backfill.py next to backfill.sh." >&2; exit 1; }
refresh_after=true
for arg in "$@"; do
    case "$arg" in
        --refresh) refresh "$@"; exit ;;
        --dry-run|--status|--pilot|--help|-h) refresh_after=false ;;
    esac
done

rc=0
docker compose run --rm --no-deps -T \
    --volume "$PWD/backfill.py:/app/backfill.py:ro" storage backfill "$@" || rc=$?
# A partial batch still has real observations to include in Migration Trends.
if [[ $refresh_after == true && ( $rc == 0 || $rc == 3 ) ]]; then
    refresh --refresh "$@"
fi
exit "$rc"

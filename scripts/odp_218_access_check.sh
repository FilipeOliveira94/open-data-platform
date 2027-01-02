#!/usr/bin/env bash
# ODP-218 live evidence: the on-call agent's accounts on real PostgreSQL and MinIO.
#
#   scripts/odp_218_access_check.sh
#
# The project odp-218 has its own containers, subnet, ports, volumes and passwords
# (.local/odp-218), so it touches no other project and never ~/.config/odp. It reads
# no .env and builds nothing. At the end it stops, and its volumes stay.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
OUT=.local/odp-218
[[ ! -e .env ]] || { echo "run it in a worktree without a .env" >&2; exit 2; }
mkdir -p "${OUT}"

settings="${OUT}/settings"
if [[ ! -f "${settings}" ]]; then  # The volumes keep these, so they are made once.
  (umask 077; for name in POSTGRES MINIO_ROOT ODP_SOURCE_READER ODP_CDC; do
    echo "${name}_PASSWORD=$(openssl rand -hex 20)"
  done > "${settings}")
fi
set -a
. ./.env.example
# shellcheck disable=SC1090
. "${settings}"
COMPOSE_PROJECT_NAME=odp-218
COMPOSE_FILE="docker-compose.yml:${OUT}/compose.override.yml"
POSTGRES_HOST=127.0.0.1 POSTGRES_PORT=25432
MINIO_API_PORT=29000 MINIO_CONSOLE_PORT=29001 MINIO_ENDPOINT_URL=http://127.0.0.1:29000
set +a

cat > "${OUT}/compose.override.yml" <<'YML'
services:
  postgres:
    container_name: odp-218-postgres
    command: [postgres, -c, wal_level=logical, -c, log_statement=all]
  minio: {container_name: odp-218-minio}
networks: {default: {ipam: {config: [{subnet: 10.54.218.0/24}]}}}
YML

trap 'docker compose stop > /dev/null 2>&1' EXIT
docker compose up -d --wait --pull never postgres minio > "${OUT}/up.txt" 2>&1 \
  || { tail -n 5 "${OUT}/up.txt" >&2; exit 1; }
if [[ "$(docker exec odp-218-postgres psql -U "${POSTGRES_USER}" -d postgres -Atc "SELECT count(*) FROM pg_database WHERE datname = 'airflow'")" == 0 ]]; then
  docker exec odp-218-postgres psql -qU "${POSTGRES_USER}" -d postgres -c "CREATE DATABASE airflow"
fi
uv run python -c 'import os; from open_data_platform.lakehouse.medallion_build import ensure_catalog_database as e; e(os.environ)'
uv run python -m open_data_platform.ingestion.olist_synth_cdc setup-roles
uv run pytest -q -m integration tests/integration/infrastructure/test_oncall_access_live.py

#!/usr/bin/env bash
# ODP-252 live evidence: the on-call agent's users on real Trino and Airflow.
#
#   scripts/odp_252_access_check.sh
#
# The project odp-252 has its own containers, subnet, ports, volumes and passwords
# (.local/odp-252), so it touches no other project and never ~/.config/odp. It reads
# no .env and builds nothing. At the end it stops, and its volumes stay.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
OUT="${PWD}/.local/odp-252"
[[ ! -e .env ]] || { echo "run it in a worktree without a .env" >&2; exit 2; }
mkdir -p "${OUT}" data/raw .local/spark-ivy

settings="${OUT}/settings"
if [[ ! -f "${settings}" ]]; then  # The volumes keep these, so they are made once.
  (umask 077; for name in POSTGRES_PASSWORD MINIO_ROOT_PASSWORD AIRFLOW_ADMIN_PASSWORD \
    AIRFLOW_JWT_SECRET ODP_SOURCE_READER_PASSWORD ODP_CDC_PASSWORD; do
    echo "${name}=$(openssl rand -hex 32)"
  done > "${settings}"
  echo "AIRFLOW_FERNET_KEY=$(openssl rand -base64 32 | tr '+/' '-_')" >> "${settings}")
fi
set -a
. ./.env.example
# shellcheck disable=SC1090
. "${settings}"
COMPOSE_PROJECT_NAME=odp-252
COMPOSE_FILE="docker-compose.yml:${OUT}/compose.override.yml"
ODP_TRINO_SECRETS_DIR="${OUT}/trino" ODP_ONCALL_SECRETS_DIR="${OUT}/oncall"
POSTGRES_HOST=127.0.0.1 POSTGRES_PORT=25452 AIRFLOW_PORT=28052 ODP_TRINO_HTTPS_HOST_PORT=28452
MINIO_API_PORT=29052 MINIO_CONSOLE_PORT=29053 MINIO_ENDPOINT_URL=http://127.0.0.1:29052
set +a

# The configuration is shown to the administrator, so that its refusal to the agent
# is one of the role.
cat > "${OUT}/compose.override.yml" <<'YML'
services:
  postgres: {container_name: odp-252-postgres}
  minio: {container_name: odp-252-minio}
  airflow-apiserver: {environment: {AIRFLOW__API__EXPOSE_CONFIG: "True"}}
networks: {default: {ipam: {config: [{subnet: 10.54.252.0/24}]}}}
YML

up() { docker compose up -d --wait --no-build --pull never "$@" >> "${OUT}/up.txt" 2>&1 \
  || { tail -n 5 "${OUT}/up.txt" >&2; exit 1; }; }
SECONDS=0
trap 'docker stats --no-stream --format "{{.Name}} {{.MemUsage}}" | grep "^odp-252-" > "${OUT}/memory.txt" || true
  echo "ended after ${SECONDS} s; memory at the end: ${OUT}/memory.txt"
  docker compose --profile lakehouse --profile orchestration stop > /dev/null 2>&1 \
    || { echo "STOP FAILED: run docker compose -p odp-252 stop" >&2; exit 1; }' EXIT
uv run python -m open_data_platform.trino_auth setup
up postgres minio
uv run python -c 'import os; from open_data_platform.lakehouse.medallion_build import ensure_catalog_database as e; e(os.environ)'
# Spark makes these two in a real stack; Trino needs them and does not.
docker exec -i odp-252-postgres psql -qU "${POSTGRES_USER}" -d "${ICEBERG_CATALOG_DB}" -v ON_ERROR_STOP=1 <<'SQL'
CREATE TABLE IF NOT EXISTS iceberg_tables (
  catalog_name varchar(255), table_namespace varchar(255), table_name varchar(255),
  metadata_location varchar(1000), previous_metadata_location varchar(1000),
  iceberg_type varchar(5), PRIMARY KEY (catalog_name, table_namespace, table_name));
CREATE TABLE IF NOT EXISTS iceberg_namespace_properties (
  catalog_name varchar(255), namespace varchar(255), property_key varchar(255),
  property_value varchar(1000), PRIMARY KEY (catalog_name, namespace, property_key));
SQL
up trino airflow-apiserver airflow-scheduler airflow-dag-processor
uv run pytest -q -m integration tests/integration/infrastructure/test_oncall_trino_airflow_live.py

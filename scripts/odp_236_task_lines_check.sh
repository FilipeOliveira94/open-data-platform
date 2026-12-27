#!/usr/bin/env bash
# ODP-236 live evidence: Spark's INFO lines about tasks are not in the kept log
# of telemetry-bronze, and a task that fails can still be read there.
#
#   export ENV_FILE=<main checkout>/.env COMPOSE_PROJECT_NAME=odp-236
#   scripts/odp_236_task_lines_check.sh setup run
#   docker compose -p odp-236 stop
#
#   setup   New volumes and services. No Airflow, no Trino.
#   run     Three triggers with the simulator. Then Spark can no longer write
#           its shuffle files, so a task of the stream fails and the service
#           ends. `docker logs` is compared with the bucket.
#
# A Compose override renames the containers with fixed names, so no other
# project's container is touched. Output is names, counts and states.
set -u
cd "$(dirname "${BASH_SOURCE[0]}")/.." || exit 1
OUT=".local/odp-236"
: "${ENV_FILE:?path of the .env to load}"
[[ "${COMPOSE_PROJECT_NAME:-}" == odp-236 ]] || { echo "COMPOSE_PROJECT_NAME must be odp-236" >&2; exit 2; }
mkdir -p "${OUT}"
# shellcheck source=scripts/lib/live_check.sh
. scripts/lib/live_check.sh
export ODP_BIOGUARDIA_SEED=7 ODP_BIOGUARDIA_SCALE=1 ODP_SERVICE_LOG_BUCKET=odp-service-logs

cat > "${OUT}/compose.override.yml" <<YML
services:
  postgres: {container_name: odp-236-postgres}
  minio: {container_name: odp-236-minio}
  kafka: {container_name: odp-236-kafka}
networks:
  default:
    ipam:
      config: [{subnet: "${SUBNET:-10.54.236.0/24}"}]
YML
COMPOSE=(docker compose -f docker-compose.yml -f "${OUT}/compose.override.yml"
  --profile lakehouse --profile streaming --profile telemetry)
RUN=("${COMPOSE[@]}" run --rm -T --no-deps)

need() {  # need <description> <command...>: stops the script when it fails
  local before="${FAILURES}"
  check "$@"
  (( FAILURES == before )) || { log "stopped: the rest needs this"; exit 1; }
}
quiet() { "$@" >> "${OUT}/commands.txt" 2>&1; }
until_true() {  # until_true <seconds> <command...>
  local end=$(( $(date +%s) + $1 )); shift
  until "$@"; do (( $(date +%s) < end )) || return 1; sleep 2; done
}
s3() { uv run python scripts/odp_220_bucket.py "$@"; }
container() { "${COMPOSE[@]}" ps -aq telemetry-bronze; }
batches() { (( $(docker logs "$(container)" 2>&1 | grep -cE 'telemetry_bronze: readings batch [0-9]+: rows [1-9]') >= $1 )); }
ended() { [[ "$(docker inspect -f '{{.State.Status}}' "$(container)")" == exited ]]; }

setup() {
  need "no volumes of ${COMPOSE_PROJECT_NAME} yet" test -z "$(docker volume ls -q --filter "name=^${COMPOSE_PROJECT_NAME}_")"
  mkdir -p .local/spark-ivy/{cache,jars,local} && chmod -R a+rwX .local/spark-ivy 2> /dev/null
  need "services" quiet "${COMPOSE[@]}" up -d --wait postgres minio kafka
  need "Spark jars" quiet "${RUN[@]}" spark /opt/odp/spark/warm_ivy.sh
  need "buckets" s3 make "${ODP_WAREHOUSE_BUCKET}"
  need "the catalog" quiet "${RUN[@]}" spark python -m open_data_platform.lakehouse.medallion_build ensure-catalog --run-label odp236-setup
  need "topics" quiet "${COMPOSE[@]}" run --rm -T kafka-init
  need "checkpoint folder" quiet "${COMPOSE[@]}" run --rm -T stream-checkpoints-init
}

run() {
  local id start
  need "no container of an earlier run" quiet "${COMPOSE[@]}" rm -sf telemetry-bronze
  need "the producer" quiet "${COMPOSE[@]}" up -d --no-deps bioguardia-telemetry
  need "the service" quiet "${COMPOSE[@]}" up -d --no-deps telemetry-bronze
  id="$(container)"
  # One start only, so that docker logs and one folder of the bucket compare.
  need "no restart by Docker" quiet docker update --restart=no "${id}"
  need "three triggers with rows" until_true 600 batches 3
  start="$(docker exec "${id}" sh -c 'ls /opt/odp/checkpoints/service-logs/telemetry-bronze | tail -n 1')"
  need "Spark cannot write its shuffle files" docker exec -u 0 "${id}" sh -c 'chmod 000 /tmp/blockmgr-*'
  need "the service ended" until_true 300 ended
  check "with a failure" test "$(docker inspect -f '{{.State.ExitCode}}' "${id}")" != 0
  docker logs "${id}" > "${OUT}/docker.txt" 2>&1
  rm -rf "${OUT}/bucket"
  need "the bucket's logs" s3 fetch "${OUT}/bucket"
  check "${start}: docker logs and the bucket agree" uv run python scripts/odp_236_compare.py "${OUT}/docker.txt" "${OUT}/bucket/telemetry-bronze/${start}"
}

(( $# )) || { sed -n '2,15p' "$0"; exit 2; }
for step in "$@"; do
  SCENARIO="${step}"
  log "== ${step}"
  case "${step}" in
    setup | run) "${step}" ;;
    *) echo "unknown step: ${step}" >&2; exit 2 ;;
  esac
  log "== ${step}: ${FAILURES} failed checks"
  (( FAILURES == 0 )) || exit 1
done

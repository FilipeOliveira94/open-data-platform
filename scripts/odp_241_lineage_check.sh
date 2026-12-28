#!/usr/bin/env bash
# ODP-241 live evidence: the lineage events of Bronze and Silver.
#
#   export ENV_FILE=<main checkout>/.env COMPOSE_PROJECT_NAME=odp-241
#   scripts/odp_241_lineage_check.sh setup nothing refresh failed spark values
#   docker compose -p odp-241 stop
#
#   nothing  Airflow, with an empty raw bucket: which steps are skipped.
#   refresh  Airflow, with one drop. Bronze is stopped after its first tables and
#            starts again. The events against the landing's and against Trino.
#   failed   By hand, with a second drop: Silver before the Bronze checks, and the
#            checks with a lineage bucket that is refused.
#   spark    By hand: Silver with too little memory for Spark to start, and with a
#            column of `incidents` dropped in this project's own table.
#   values   No secret, and no value of the people in the drops, in an event.
#
# An override renames the containers, so no other project's container is
# touched. Every table is a Spark start: the whole check takes about 25 minutes.
set -u
cd "$(dirname "${BASH_SOURCE[0]}")/.." || exit 1
OUT=".local/odp-241"
: "${ENV_FILE:?path of the .env to load}"
[[ "${COMPOSE_PROJECT_NAME:-}" == odp-241 ]] || { echo "COMPOSE_PROJECT_NAME must be odp-241" >&2; exit 2; }
mkdir -p "${OUT}" .local/spark-ivy/{cache,jars,local} data/raw
chmod -R a+rwX .local/spark-ivy 2> /dev/null
# shellcheck source=scripts/lib/live_check.sh
. scripts/lib/live_check.sh
export ODP_BIOGUARDIA_SEED=7 ODP_BIOGUARDIA_SCALE=0.1 ODP_BIOGUARDIA_HISTORY_START=2026-11-19
export ODP_LINEAGE_BUCKET=odp-lineage

cat > "${OUT}/compose.override.yml" <<YML
services:
  postgres: {container_name: odp-241-postgres}
  minio: {container_name: odp-241-minio}
networks: {default: {ipam: {config: [{subnet: "${SUBNET:-10.54.241.0/24}"}]}}}
YML
COMPOSE=(docker compose -f docker-compose.yml -f "${OUT}/compose.override.yml"
  --profile lakehouse --profile orchestration --profile sources)
RUN=("${COMPOSE[@]}" run --rm -T --no-deps)
pgq() { docker exec odp-241-postgres psql -U "${POSTGRES_USER}" -d "$1" -AtF ' ' -c "$2"; }
events() { uv run python scripts/odp_241_events.py "$@"; }
same() { check "$1: ${3:-nothing}" test -n "$2" -a "$2" = "$3"; }  # same <what> <expected> <actual>
need() {  # need <what> <command...>: stops the script when it fails
  local before="${FAILURES}"
  check "$@"
  (( FAILURES == before )) || { log "stopped: the rest needs this"; exit 1; }
}
quiet() { "$@" >> "${OUT}/commands.txt" 2>&1; }

by_hand() {  # by_hand <expected status> <run id> <step> [docker flags...]
  local want="$1" run="$2" step="$3" rc; shift 3
  "${RUN[@]}" "$@" spark python -m open_data_platform.lakehouse.medallion_build "${step}" --run-label "${run}" \
    > "${OUT}/${run}-${step}.out" 2> "${OUT}/${run}-${step}.err"
  rc=$?
  check "${run} ${step}: exit status ${rc}" test "${rc}" = "${want}"
}
land() {  # land <run id> <day>
  quiet "${RUN[@]}" -e ODP_LANDING_BUCKET -e "AIRFLOW_CTX_DAG_RUN_ID=$1" spark \
    python -m open_data_platform.ingestion.bioguardia.landing land --source bioguardia_ops --export-date "$2" \
    --export-version 1 --lookback-days 0 --no-coverage
}
open_checks() { pgq "${CATALOG_DB}" "SELECT 'iceberg.$1.' || source_id || '__' || dataset FROM lakehouse_state.layer_checks WHERE layer = '$1' AND status <> 'passed' ORDER BY 1"; }

setup() {
  need "no volumes of ${COMPOSE_PROJECT_NAME} yet" test -z "$(docker volume ls -q --filter "name=^${COMPOSE_PROJECT_NAME}_")"
  need "/ has 20 GB free or more" test "$(df -BG --output=avail / | tail -n 1 | tr -dc 0-9)" -ge 20
  need "Trino secrets" quiet uv run python -m open_data_platform.trino_auth setup
  need "services" quiet "${COMPOSE[@]}" up -d --wait postgres minio trino
  need "buckets" quiet uv run python scripts/odp_220_bucket.py make "${ODP_LANDING_BUCKET}" "${ODP_EVALUATION_BUCKET}" \
    "${ODP_RAW_BUCKET}" "${ODP_WAREHOUSE_BUCKET}" "${ODP_DBT_ARTIFACTS_BUCKET}" "${ODP_AIRFLOW_LOG_BUCKET}"
  need "Spark jars" quiet "${RUN[@]}" spark /opt/odp/spark/warm_ivy.sh
  need "drops" quiet "${RUN[@]}" bioguardia-ops-export export generate --source ops --start 2026-11-28 --end 2026-11-29 --workers 4
  need "Airflow" quiet "${COMPOSE[@]}" up -d --wait airflow-apiserver airflow-scheduler airflow-dag-processor
  need "the DAG is unpaused" eval 'for _ in $(seq 60); do airflow dags unpause "${TRANSFORM}" > /dev/null && break; sleep 5; done'
}

nothing() {
  local step
  trigger "${TRANSFORM}" nothing
  wait_run "${TRANSFORM}" nothing 900
  same "nothing: the run ended" success "$(last_state)"
  for step in bronze silver; do
    check "nothing: ${step} ran and was skipped" events step nothing "${step}" 1 skipped
    # Its write step was skipped, so Airflow never starts the check.
    check "nothing: ${step}-checks has no event" events none nothing "${step}-checks"
  done
  check "nothing: prune-work finds no old folder" events step nothing prune-work 1 skipped
}

restart() {  # restart <run id> <task>: clears a running task, as the button in Airflow does
  AF_USER="${AIRFLOW_ADMIN_USER:-airflow}" AF_PASSWORD="${AIRFLOW_ADMIN_PASSWORD:-odp}" \
    "${COMPOSE[@]}" exec -T -e AF_USER -e AF_PASSWORD airflow-apiserver python - "${TRANSFORM}" "$@" <<'PY'
import json, os, sys, urllib.request
def call(path, body, token=""):
    headers = {"Content-Type": "application/json", **({"Authorization": f"Bearer {token}"} if token else {})}
    request = urllib.request.Request("http://localhost:8080" + path, json.dumps(body).encode(), headers, method="POST")
    return json.load(urllib.request.urlopen(request))
token = call("/auth/token", {"username": os.environ["AF_USER"], "password": os.environ["AF_PASSWORD"]})["access_token"]
dag, run, task = sys.argv[1:]
body = {"dry_run": False, "dag_run_id": run, "task_ids": [task], "only_failed": False}
print(call(f"/api/v2/dags/{dag}/clearTaskInstances", body, token)["total_entries"], "task cleared")
PY
}
refresh() {
  local layer
  need "28 November lands" land landed-28 2026-11-28
  trigger "${TRANSFORM}" refresh
  need "Bronze has written three tables" eval 'for _ in $(seq 200); do (( $(events count refresh bronze COMPLETE) >= 3 )) && break; sleep 3; done; (( $(events count refresh bronze COMPLETE) >= 3 ))'
  need "Bronze is cleared while it runs" restart refresh bronze
  need "Bronze ran again" wait_ti "${TRANSFORM}" refresh silver "running|success" 1200
  check "Bronze, first try: FAIL of the table in work" events failed refresh bronze 1 terminated
  check "Bronze, second try" events step refresh bronze 2 ran
  need "the Silver checks pass" wait_ti "${TRANSFORM}" refresh silver_checks "success|failed" 1800
  "${COMPOSE[@]}" stop airflow-scheduler > /dev/null 2>&1  # Gold has no events yet
  check "Bronze checks" events step refresh bronze-checks 1 ran
  check "Silver" events step refresh silver 1 ran
  check "Silver checks" events step refresh silver-checks 1 ran
  check "silver-scd2 has no event" events none refresh silver-scd2
  check "Bronze read what the landing wrote" events chain landed-28 refresh
  for layer in bronze silver; do
    trino "SELECT table_name FROM iceberg.information_schema.tables WHERE table_schema = '${layer}'" > "${OUT}/${layer}-tables.txt"
    check "${layer}: the names are those of Trino" events names refresh "${layer}" "${OUT}/${layer}-tables.txt"
  done
  same "step_runs has the run id" 2 "$(pgq "${CATALOG_DB}" "SELECT count(*) FROM lakehouse_state.step_runs WHERE run_label = 'refresh' AND step = 'bronze'")"
}

line() { tail -n 1 "${OUT}/$1.err"; }
failed() {
  local open
  need "29 November lands" land landed-29 2026-11-29
  by_hand 0 second bronze
  check "Bronze by hand" events step second bronze 1 ran
  open="$(open_checks bronze | LC_ALL=C sort)"
  check "$(wc -l <<< "${open}") Bronze checks are open" test "$(wc -l <<< "${open}")" -gt 5
  by_hand 1 second silver
  check "blocked: the same id, step and type as the line" events line second silver 1 "$(line second-silver)"
  same "blocked: the Bronze tables with an open check" "$(echo "${open}" | md5sum)" "$(events inputs second silver 1 | md5sum)"
  by_hand 0 second bronze-checks -e ODP_LINEAGE_BUCKET=Not_A_Bucket
  check "refused bucket: the log counts the lost events" grep -E '^lineage: 2 of 2 events not written: s3_' "${OUT}/second-bronze-checks.err"
  same "refused bucket: open Bronze checks" 0 "$(open_checks bronze | grep -c .)"
  by_hand 0 second storage
  check "storage" events step second storage 1 ran
}

silver_fails() {  # silver_fails <run id> <error type> [docker flags...]
  local run="$1" kind="$2"; shift 2
  by_hand 1 "${run}" silver "$@"
  check "${run}: FAIL of the table in work" events failed "${run}" silver 1 "${kind}"
  check "${run}: the same id, step, type and table as the line" events line "${run}" silver 1 "$(line "${run}-silver")"
}
spark() {
  # 450 MB is the least that Spark starts with.
  pgq "${CATALOG_DB}" "DELETE FROM lakehouse_state.silver_applied_objects WHERE dataset = 'incidents' AND dt = '2026-11-29'" > /dev/null
  silver_fails no-start spark_error -e ODP_SPARK_DRIVER_MEMORY=440m
  need "Silver incidents loses a column" trino "ALTER TABLE iceberg.silver.bioguardia_ops__incidents DROP COLUMN notes"
  silver_fails no-column spark_missing_object
  check "no-column: the other tables stay complete" test "$(events count no-column silver FAIL)" = 1
}

values() { check "no secret and no value of a person in an event" events people; }

(( $# )) || { sed -n '2,19p' "$0"; exit 2; }
for step in "$@"; do
  SCENARIO="${step}"
  log "== ${step}"
  case "${step}" in
    setup | nothing | refresh | failed | spark | values) "${step}" ;;
    *) echo "unknown step: ${step}" >&2; exit 2 ;;
  esac
  log "== ${step}: ${FAILURES} failed checks"
  (( FAILURES == 0 )) || exit 1
done

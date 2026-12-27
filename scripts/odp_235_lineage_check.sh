#!/usr/bin/env bash
# ODP-235 live evidence: the lineage events of the BioGuardia landing.
#
#   export ENV_FILE=<main checkout>/.env COMPOSE_PROJECT_NAME=odp-235
#   scripts/odp_235_lineage_check.sh setup landed failed held airflow values
#   docker compose -p odp-235 stop
#
#   landed   Both sources; the same run again; a lineage bucket that is refused.
#   failed   A wrong row count beside made-up personal values; a wrong password.
#   held     A landing that waits for the coverage ledger, with its files in raw:
#            MinIO is paused before its events are uploaded; then SIGTERM.
#   airflow  The DAG lands a day, and the next day has no drop.
#   values   The 30-day rule, and no secret or made-up value in an event.
#
# Events are compared with the objects in MinIO, not with the landing's log. An
# override renames the containers, so no other project's container is touched.
set -u
cd "$(dirname "${BASH_SOURCE[0]}")/.." || exit 1
OUT=".local/odp-235"
: "${ENV_FILE:?path of the .env to load}"
[[ "${COMPOSE_PROJECT_NAME:-}" == odp-235 ]] || { echo "COMPOSE_PROJECT_NAME must be odp-235" >&2; exit 2; }
mkdir -p "${OUT}" .local/spark-ivy data/raw
# shellcheck source=scripts/lib/live_check.sh
. scripts/lib/live_check.sh
export ODP_BIOGUARDIA_SEED=7 ODP_BIOGUARDIA_SCALE=0.1 ODP_BIOGUARDIA_HISTORY_START=2026-11-19
export ODP_LINEAGE_BUCKET=odp-lineage
OPS=bioguardia_ops
DAG=ingest_bioguardia_ops

cat > "${OUT}/compose.override.yml" <<YML
services:
  postgres: {container_name: odp-235-postgres}
  minio: {container_name: odp-235-minio}
networks: {default: {ipam: {config: [{subnet: "${SUBNET:-10.54.235.0/24}"}]}}}
YML
COMPOSE=(docker compose -f docker-compose.yml -f "${OUT}/compose.override.yml"
  --profile lakehouse --profile orchestration --profile sources)
RUN=("${COMPOSE[@]}" run --rm -T --no-deps)
pgq() { docker exec odp-235-postgres psql -U "${POSTGRES_USER}" -d "$1" -AtF ' ' -c "$2"; }
s3() { uv run python scripts/odp_235_events.py "$@"; }
same() { check "$1: $3" test -n "$2" -a "$2" = "$3"; }  # same <what> <expected> <actual>
need() {  # need <description> <command...>: stops the script when it fails
  local before="${FAILURES}"
  check "$@"
  (( FAILURES == before )) || { log "stopped: the rest needs this"; exit 1; }
}
quiet() { "$@" >> "${OUT}/commands.txt" 2>&1; }
until_true() {  # until_true <seconds> <command...>
  local end=$(( $(date +%s) + $1 )); shift
  until "$@"; do (( $(date +%s) < end )) || return 1; sleep 1; done
}
land() {  # land <expected status> <name> <source> <day> [docker flags...]: run odp235-<RUN_NAME or name>
  local want="$1" name="$2" source="$3" day="$4" start rc; shift 4
  start=$(date +%s)
  "${RUN[@]}" --name odp-235-land -e ODP_LANDING_BUCKET -e "AIRFLOW_CTX_DAG_RUN_ID=odp235-${RUN_NAME:-${name}}" "$@" \
    spark python -m open_data_platform.ingestion.bioguardia.landing land --source "${source}" --export-date "${day}" \
    --export-version 1 --lookback-days 0 --ingestion-ts 2026-12-01T00:00:00+00:00 \
    > "${OUT}/${name}.out" 2> "${OUT}/${name}.err"
  rc=$?
  check "${name}: exit status ${rc} after $(( $(date +%s) - start )) s" test "${rc}" = "${want}"
  [[ "${rc}" == "${want}" ]]
}
events() { check "$1: its events ($4, $7)" s3 attempt "$@"; }  # the arguments of attempt()
failed_with() { check "$1: the last line is the failure line, $2" grep -qE "^event=step_failed .*error_type=$2 " <(tail -n 1 "${OUT}/$1.err"); }
lost() { check "$1: the log counts the lost events" grep -E "^lineage: [0-9]+ of [0-9]+ events not written: $2" "${OUT}/$1.err"; }

setup() {
  local name
  need "no volumes of ${COMPOSE_PROJECT_NAME} yet" test -z "$(docker volume ls -q --filter "name=^${COMPOSE_PROJECT_NAME}_")"
  need "Trino secrets" quiet uv run python -m open_data_platform.trino_auth setup
  need "services" quiet "${COMPOSE[@]}" up -d --wait postgres minio
  need "buckets" uv run python scripts/odp_220_bucket.py make "${ODP_LANDING_BUCKET}" "${ODP_EVALUATION_BUCKET}" \
    "${ODP_RAW_BUCKET}" "${ODP_WAREHOUSE_BUCKET}" "${ODP_AIRFLOW_LOG_BUCKET}"
  for name in "ops 2026-11-26 2026-11-26" "ops 2026-11-28 2026-11-30" "finance 2026-11-28 2026-11-28"; do
    # shellcheck disable=SC2086
    set -- ${name}
    need "drops: ${name}" quiet "${RUN[@]}" bioguardia-ops-export export generate --source "$1" --start "$2" --end "$3" --workers 4
  done
}

landed() {
  local folder before raw files="/${OPS}/.*(?<!_COMPLETE)\$"  # a marker holds the time
  land 0 ops "${OPS}" 2026-11-28
  events odp235-ops land-drop 1 - "${OPS}" 2026-11-28 drop
  land 0 finance bioguardia_finance 2026-11-28
  events odp235-finance land-drop 1 - bioguardia_finance 2026-11-28 drop

  folder="$(s3 folder odp235-ops land-drop 1)"
  before="$(s3 digest "${ODP_LINEAGE_BUCKET}" "^${folder}/")"
  raw="$(s3 digest "${ODP_RAW_BUCKET}" "${files}")"
  RUN_NAME=ops land 0 again "${OPS}" 2026-11-28
  events odp235-ops land-drop 2 - "${OPS}" 2026-11-28 drop
  same "the first attempt's events are as they were" "${before}" "$(s3 digest "${ODP_LINEAGE_BUCKET}" "^${folder}/")"
  ODP_LINEAGE_BUCKET=Not_A_Bucket land 0 refused "${OPS}" 2026-11-28
  lost refused s3_
  same "raw after three landings" "${raw}" "$(s3 digest "${ODP_RAW_BUCKET}" "${files}")"
}

failed() {
  need "a file of 30 November gets a row" s3 plant "${OPS}" 2026-11-30
  land 77 rejected "${OPS}" 2026-11-30
  check "rejected: for its row count" grep -qh 'records, the manifest says' "${OUT}"/rejected.{out,err}
  failed_with rejected input_rejected
  events odp235-rejected land-drop 1 input_rejected "${OPS}" 2026-11-30 file
  MINIO_ROOT_PASSWORD=k4Vt9mQz7LxR2wBn land 1 password "${OPS}" 2026-11-29 -e MINIO_ROOT_PASSWORD
  lost password s3_access_denied
  failed_with password s3_access_denied
}

locks() { [[ "$(pgq "${CATALOG_DB}" "SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND granted = $1")" == 1 ]]; }
hold() {  # hold <name>: a landing that waits for the lock of coverage.py, in the background
  docker exec -d odp-235-postgres psql -U "${POSTGRES_USER}" -d "${CATALOG_DB}" \
    -c "SELECT pg_advisory_lock($((0x0D9C0BE))), pg_sleep(600)"
  need "the coverage ledger is locked" until_true 30 locks true
  land "$2" "$1" "${OPS}" 2026-11-29 &
  need "$1: the landing waits for the ledger" until_true 240 locks false
}
release() { pgq "${CATALOG_DB}" "SELECT pg_terminate_backend(pid) FROM pg_locks WHERE locktype = 'advisory' AND granted" > /dev/null; }
held() {
  local began
  hold paused 0
  docker pause odp-235-minio > /dev/null
  began="$(date +%s)"
  release
  check "paused: it ended as expected" wait "$!"
  began=$(( $(date +%s) - began ))
  same "MinIO was paused all the time" true "$(docker inspect -f '{{.State.Paused}}' odp-235-minio)"
  docker unpause odp-235-minio > /dev/null
  check "paused: it ended ${began} s after the ledger was free, 4 to 10" test "${began}" -ge 4 -a "${began}" -le 10
  lost paused 'not uploaded 5 seconds'
  hold stopped 143
  docker kill -s TERM odp-235-land > /dev/null
  check "stopped: it ended as expected" wait "$!"
  release
  events odp235-stopped land-drop 1 terminated "${OPS}" 2026-11-29 drop
}

run_number() { afq "SELECT run_id FROM dag_run WHERE dag_id = '${DAG}' ORDER BY logical_date LIMIT 1 OFFSET $1 - 1" | grep .; }
airflow_runs() {
  local run
  need "Airflow" quiet "${COMPOSE[@]}" up -d --wait airflow-apiserver airflow-scheduler airflow-dag-processor
  need "the DAG's first run" until_true 300 eval 'airflow dags unpause "${DAG}" > /dev/null; run_number 1'
  run="$(run_number 1)"
  need "${run}: 26 November lands" wait_ti "${DAG}" "${run}" land_drop success 300
  events "${run}" land-drop 1 - "${OPS}" 2026-11-26 drop
  need "the DAG's second run" until_true 120 run_number 2
  run="$(run_number 2)"
  need "${run}: 27 November has no drop" wait_ti "${DAG}" "${run}" wait_for_drop failed 300
  airflow dags pause "${DAG}" > /dev/null
  events "${run}" wait-for-drop 1 drop_overdue "${OPS}" 2026-11-27 manifest
}

values() {
  check "the 30-day rule, and the expiry of a real event" env ODP_SERVICE_LOG_BUCKET="${ODP_LINEAGE_BUCKET}" \
    uv run python scripts/odp_220_bucket.py rule
  check "no secret and no made-up value in an event" s3 search
}

(( $# )) || { sed -n '2,17p' "$0"; exit 2; }
for step in "$@"; do
  SCENARIO="${step}"
  log "== ${step}"
  case "${step}" in
    setup | landed | failed | held | values) "${step}" ;;
    airflow) airflow_runs ;;
    *) echo "unknown step: ${step}" >&2; exit 2 ;;
  esac
  log "== ${step}: ${FAILURES} failed checks"
  (( FAILURES == 0 )) || exit 1
done

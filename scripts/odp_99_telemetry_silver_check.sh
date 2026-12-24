#!/usr/bin/env bash
# ODP-99 live check: telemetry Silver and hourly aggregates on the live stream.
#
#   scripts/odp_99_telemetry_silver_check.sh STEP   (make telemetry-silver-check STEP=...)
#
# Needs the devices Type 2 table (`make live-scd2` after the ops drops) and the
# stream to Bronze (`make telemetry-bronze-up`). Every step that runs the job
# ends with the Trino checks and the independent reference
# (scripts/odp_99_telemetry_reference.py), which recomputes every table from
# Bronze and the devices table at the run's snapshots: 0 differing rows.
#
# run          One run (`telemetry_silver run`), its duration and counts, the
#              Trino checks, then the reference.
# reference    The reference for the last recorded run.
# kill         Start a run, kill its container after the readings Silver
#              table committed (before the aggregates and health), show that
#              no run was recorded and that Trino reads the tables, then run
#              again: the retry starts from the same snapshots.
# rebuild      Stop the stream to Bronze; run to catch up; run again (nothing
#              new: exit 99, no Spark); fingerprint every table; run
#              `--full-rebuild`; fingerprint again (equal); reference; start
#              the stream again.
# drop         Publish the ops drop of DAY (default today, --allow-future),
#              land it, and build Bronze, Silver and the Type 2 tables
#              (`make live-bronze live-silver`).
# calibration  `drop`, then `run`: the run reads the devices change and
#              recomputes the hours it names.
#
# Prints counts, hours, durations, snapshot ids and run labels only. Output
# also goes to .local/odp-99/<step>.log.
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.."
STEP="${1:?usage: $0 run|reference|kill|rebuild|drop|calibration}"
OUT=".local/odp-99"
mkdir -p "${OUT}"
exec > >(tee -a "${OUT}/${STEP}.log") 2>&1

set -a
# shellcheck disable=SC1091
[[ -f .env.example ]] && . ./.env.example
# shellcheck disable=SC1091
[[ -f .env ]] && . ./.env
set +a

COMPOSE=(docker compose --profile lakehouse)
TELEMETRY=(docker compose --profile streaming --profile lakehouse --profile telemetry)
JOB=(python -m open_data_platform.streaming.telemetry_silver)
KILLED=odp99-telemetry-silver-kill

log() { echo "[$(date -u +%H:%M:%SZ)] $*"; }
fail() {
  log "FAIL $*"
  exit 1
}

label() { echo "odp99-$1-$(date -u +%Y%m%dT%H%M%S)"; }

silver() {
  # One telemetry_silver mode in a one-off Spark container; prints its status.
  local status=0
  "${COMPOSE[@]}" run --rm -T spark "${JOB[@]}" "$@" || status=$?
  return "${status}"
}

trino() { "${COMPOSE[@]}" exec -T trino odp-trino --output-format TSV --execute "$1"; }

reference() { uv run python scripts/odp_99_telemetry_reference.py "$@"; }

timed_run() {
  local name started status=0
  name="$(label "$1")"
  shift
  started=$(date +%s)
  silver run --run-label "${name}" "$@" || status=$?
  log "run ${name}: exit ${status} in $(($(date +%s) - started)) s"
  return "${status}"
}

checked() {
  silver status --limit 1
  silver check || fail "telemetry_silver check"
  reference
}

step_run() {
  timed_run run || fail "run"
  checked
}

step_kill() {
  local name started
  name="$(label kill)"
  started=$(date +%s)
  "${COMPOSE[@]}" run --rm -T --name "${KILLED}" spark "${JOB[@]}" run \
    --run-label "${name}" >"${OUT}/kill-job.log" 2>&1 &
  local pid=$!
  # The job prints "readings: N hours written" after the Silver commit.
  until grep -q "readings: [0-9]* hours written" "${OUT}/kill-job.log"; do
    kill -0 "${pid}" 2>/dev/null || fail "the job ended before the kill point"
    sleep 1
  done
  docker kill "${KILLED}" >/dev/null
  wait "${pid}" || true
  log "killed ${name} after $(($(date +%s) - started)) s, after the readings commit"
  local recorded
  recorded=$(docker compose exec -T postgres psql -U "${POSTGRES_USER}" \
    -d "${ICEBERG_CATALOG_DB}" -tAc \
    "SELECT count(*) FROM lakehouse_state.telemetry_silver_runs WHERE run_label = '${name}'")
  log "runs recorded for the killed label: ${recorded}"
  [[ "${recorded}" == 0 ]] || fail "a killed run was recorded"
  for dataset in readings readings_device_hour health; do
    log "Trino reads ${dataset}: $(trino "SELECT count(*) FROM iceberg.silver.bioguardia_telemetry__${dataset}") rows"
  done
  timed_run retry || fail "retry"
  checked
}

step_rebuild() {
  "${TELEMETRY[@]}" stop telemetry-bronze
  trap '"${TELEMETRY[@]}" start telemetry-bronze >/dev/null' EXIT
  timed_run catchup || fail "catch-up run"
  local status=0
  timed_run nothing-new || status=$?
  [[ "${status}" == 99 ]] || fail "nothing new should exit 99, got ${status}"
  silver check || fail "telemetry_silver check"
  reference --fingerprint | tee "${OUT}/fingerprint-before.txt"
  timed_run rebuild --full-rebuild || fail "rebuild"
  reference --fingerprint | tee "${OUT}/fingerprint-after.txt"
  if diff -q "${OUT}/fingerprint-before.txt" "${OUT}/fingerprint-after.txt" >/dev/null; then
    log "rebuild equals the incremental tables: $(wc -l <"${OUT}/fingerprint-after.txt")"
  else
    fail "rebuild differs from the incremental tables"
  fi
  checked
}

step_drop() {
  local day="${DAY:-$(date -u +%Y-%m-%d)}" started
  started=$(date +%s)
  make --no-print-directory bioguardia-export START="${day}" END="${day}" ARGS=--allow-future
  "${COMPOSE[@]}" run --rm -T -e ODP_LANDING_BUCKET spark python -m \
    open_data_platform.ingestion.bioguardia.landing land --source bioguardia_ops \
    --export-date "${day}" --export-version 1 --lookback-days 0 --no-coverage
  make --no-print-directory live-bronze
  make --no-print-directory live-silver
  log "drop ${day}: exported, landed, Bronze, Silver and Type 2 in $(($(date +%s) - started)) s"
}

step_calibration() {
  step_drop
  step_run
  log "hours the devices change named: devices_hours in the job's result above"
}

"${COMPOSE[@]}" up -d --wait trino >/dev/null
case "${STEP}" in
  run) step_run ;;
  reference) reference ;;
  kill) step_kill ;;
  rebuild) step_rebuild ;;
  drop) step_drop ;;
  calibration) step_calibration ;;
  *) fail "unknown step ${STEP}" ;;
esac
log "${STEP}: done"

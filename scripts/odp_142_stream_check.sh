#!/usr/bin/env bash
# ODP-142 live evidence: reconciliation R2, stream completeness.
#
#   scripts/odp_142_stream_check.sh STEP...
#
# On fresh volumes (its own Compose project, no telemetry; the ODP-187 shape):
#   drops      Drops of 2026-10-01 and 10-02 at scale 0.1, landed and promoted
#              to Silver.
#   batch      The rest up to dbt-build: every R2 day is not_streamed, no loss
#              column has a value, the dbt unit and reconciliation tests pass,
#              and a forced second build writes nothing to the R2 tables.
#
# On a stack with telemetry (Bronze and Silver caught up, the drops landed):
#   unit       The dbt unit tests of the R2 models.
#   build      One incremental build of the reconciliation models.
#   report     Day statuses, findings per reason, and the time of each model.
#   idle       A build with nothing new: no R2 table gets a snapshot.
#   compare    DAY=YYYY-MM-DD: the compared day against the planted lists, the
#              simulator and Bronze (scripts/odp_142_planted_compare.py).
#   kill       A build killed after the landed table committed and before the
#              findings did, then the same build again: the three tables equal
#              the ones before (DAY's rows are first removed from all three).
#   loss       Positive control: DAY loses one device's readings of one hour
#              in Silver. R2 reports exactly those events as unexplained, the
#              reconciliation tests fail, and after the Silver rollback both
#              are clean again.
#   refresh    --full-refresh gives the same three tables as the increments.
#   reconcile  The dbt reconciliation tests of the schema.
#
# `kill` and `loss` write to this checkout's own volumes; run them only there.
# Output is names, dates, counts and durations, never a key or a row value.
# Logs go to .local/odp-142/.
set -u
cd "$(dirname "${BASH_SOURCE[0]}")/.."
OUT=".local/odp-142"
mkdir -p "${OUT}"
# shellcheck source=scripts/lib/live_check.sh
. scripts/lib/live_check.sh

RUN=("${COMPOSE[@]}" --profile lakehouse run --rm -T spark)
LAND=("${COMPOSE[@]}" --profile lakehouse run --rm -T -e ODP_LANDING_BUCKET spark)
R="iceberg.bioguardia_reconciliation"
S="iceberg.silver"
LANDED=mart_bioguardia_stream_landed
COMPLETE=mart_bioguardia_stream_completeness
FINDINGS=fct_bioguardia_stream_findings
R2=("${LANDED}" "${COMPLETE}" "${FINDINGS}")
MODELS="path:models/bioguardia_reconciliation"
DAY="${DAY:-}"

timed() {  # timed <name> <command...>; logs rc and seconds
  local name="$1"; shift
  local start rc
  start=$(date +%s)
  "$@" > "${OUT}/${name}.out" 2>&1
  rc=$?
  log "${name}: rc=${rc} seconds=$(( $(date +%s) - start ))"
  return "${rc}"
}
step() {  # step <label> <medallion step> [flags...]
  local label="$1" name="$2"; shift 2
  timed "${label}-${name}" "${RUN[@]}" python -m open_data_platform.lakehouse.medallion_build \
    "${name}" --run-label "${label}" "$@"
}
dbt_r2() {  # dbt_r2 <label> build|refresh|reconcile|unit [container name]
  local label="$1" action="$2" name="${3:-}" args
  case "${action}" in
    build) args="build --select ${MODELS} --exclude tag:reconciliation test_type:unit" ;;
    refresh) args="build --full-refresh --select ${R2[*]} --exclude tag:reconciliation test_type:unit" ;;
    reconcile) args="test --select path:tests/reconciliation/bioguardia_reconciliation" ;;
    unit) args="test --select ${R2[*]/%/,test_type:unit}" ;;
  esac
  timed "${label}-${action}" "${COMPOSE[@]}" --profile lakehouse run --rm -T \
    ${name:+--name "${name}"} --entrypoint bash spark -c \
    "python -m open_data_platform.lakehouse.dbt_exec ${args} --project-dir /opt/odp/repo/dbt --profiles-dir /opt/odp/repo/dbt --target-path /tmp/dbt-target --log-path /tmp/dbt-logs"
}
q() { trino "$1" < /dev/null | tr -d '"'; }
snapshot() { q "SELECT snapshot_id FROM $1 ORDER BY committed_at DESC LIMIT 1"; }
r2_snapshots() {
  local t
  for t in "${R2[@]}"; do snapshot "${R}.\"${t}\$snapshots\""; done | tr '\n' ' '
}
fingerprint() {  # rows and an order-free checksum of each R2 table
  local t columns
  for t in "${R2[@]}"; do
    columns="$(q "SELECT array_join(array_agg(column_name ORDER BY ordinal_position), ', ') FROM iceberg.information_schema.columns WHERE table_schema = 'bioguardia_reconciliation' AND table_name = '${t}'")"
    q "SELECT '${t} ' || cast(count(*) AS varchar) || ' ' || coalesce(to_hex(checksum(ROW(${columns}))), '-') FROM ${R}.${t}"
  done
}
need_day() { [[ "${DAY}" =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}$ ]] || { log "FAIL set DAY=YYYY-MM-DD"; exit 2; }; }

unit() { check "dbt unit tests of R2" dbt_r2 "${TAG}" unit; grep -E "^.*(Done|FAIL|ERROR)" "${OUT}/${TAG}-unit.out" | tail -5; }
reconcile() { check "dbt reconciliation tests" dbt_r2 "${TAG}" reconcile; }
build() {
  check "incremental build" dbt_r2 "${TAG}" build
  sed 's/\x1b\[[0-9;]*m//g' "${OUT}/${TAG}-build.out" \
    | grep -oE "OK created .*bioguardia_stream[a-z_]+ .* in [0-9.]+s" \
    | while IFS= read -r line; do log "    ${line}"; done
}
report() {
  log "    days: $(q "SELECT array_join(array_agg(cast(utc_date AS varchar) || '=' || day_status || '(' || cast(n AS varchar) || ')' ORDER BY utc_date), ' ') FROM (SELECT utc_date, day_status, count(*) n FROM ${R}.${COMPLETE} GROUP BY 1, 2)")"
  q "SELECT cast(utc_date AS varchar) || ' ' || reason || ' findings=' || cast(count(*) AS varchar) || ' records=' || cast(sum(records) AS varchar) FROM ${R}.${FINDINGS} GROUP BY utc_date, reason ORDER BY 1" \
    | while IFS= read -r line; do log "    ${line}"; done
}
idle() {
  local before after
  before="$(r2_snapshots)"
  check "a build with nothing new" dbt_r2 "${TAG}-idle" build
  after="$(r2_snapshots)"
  check "no R2 table has a new snapshot" test -n "${before// /}" -a "${before}" = "${after}"
}
compare() {
  need_day
  check "${DAY} equals the planted lists, the simulator and Bronze" \
    timed "${TAG}-compare" uv run python scripts/odp_142_planted_compare.py --day "${DAY}"
  while IFS= read -r line; do log "    ${line}"; done < "${OUT}/${TAG}-compare.out"
}
kill_build() {
  need_day
  local before after first name="odp142-kill" t
  before="$(fingerprint)"
  for t in "${R2[@]}"; do
    local column=utc_date
    [[ "${t}" == "${LANDED}" ]] && column=clock_date
    q "DELETE FROM ${R}.${t} WHERE ${column} = DATE '${DAY}'" > /dev/null
  done
  first="$(snapshot "${R}.\"${LANDED}\$snapshots\"")"
  dbt_r2 "${TAG}-kill" build "${name}" &
  local job=$!
  while kill -0 "${job}" 2>/dev/null \
    && [[ "$(snapshot "${R}.\"${LANDED}\$snapshots\"")" == "${first}" ]]; do sleep 0.3; done
  docker kill "${name}" > /dev/null
  wait "${job}"
  check "the landed table committed and the findings of ${DAY} did not" \
    test "$(q "SELECT (SELECT count(*) FROM ${R}.${LANDED} WHERE clock_date = DATE '${DAY}') > 0 AND (SELECT count(*) FROM ${R}.${FINDINGS} WHERE utc_date = DATE '${DAY}') = 0")" = true
  check "the retry" dbt_r2 "${TAG}-retry" build
  after="$(fingerprint)"
  check "the three tables equal the ones before the kill" test -n "${before}" -a "${before}" = "${after}"
}
loss() {
  need_day
  local table="${S}.bioguardia_telemetry__readings" before after held lost pick
  before="$(fingerprint)"
  held="$(snapshot "${S}.\"bioguardia_telemetry__readings\$snapshots\"")"
  # The lowest device id with readings at 20:00Z; chosen inside Trino.
  pick="(SELECT min(device_id) FROM ${table} WHERE event_hour = TIMESTAMP '${DAY} 20:00:00 UTC')"
  lost="$(q "SELECT count(*) FROM ${table} WHERE event_hour = TIMESTAMP '${DAY} 20:00:00 UTC' AND device_id = ${pick}")"
  q "DELETE FROM ${table} WHERE event_hour = TIMESTAMP '${DAY} 20:00:00 UTC' AND device_id = ${pick}" > /dev/null
  dbt_r2 "${TAG}-loss" build || log "FAIL build after the planted loss"
  check "the ${lost} deleted events are one unexplained_loss finding" \
    test "$(q "SELECT cast(count(*) AS varchar) || ' ' || cast(sum(records) AS varchar) FROM ${R}.${FINDINGS} WHERE reason = 'unexplained_loss'")" = "1 ${lost}"
  if dbt_r2 "${TAG}-loss" reconcile; then
    check "the reconciliation tests fail on the loss" false
  else
    check "the reconciliation tests fail on the loss" \
      grep -q "FAIL .*fct_bioguardia_stream_findings" "${OUT}/${TAG}-loss-reconcile.out"
  fi
  q "ALTER TABLE ${table} EXECUTE rollback_to_snapshot(${held})" > /dev/null
  check "the build after the rollback" dbt_r2 "${TAG}-restored" build
  after="$(q "SELECT count(*) FROM ${R}.${FINDINGS} WHERE reason = 'unexplained_loss'")"
  check "no unexplained loss after the rollback" test "${after}" = 0
  check "completeness and findings equal the ones before" \
    test "$(tail -n 2 <<< "${before}")" = "$(fingerprint | tail -n 2)"
}
refresh() {
  local before after
  before="$(fingerprint)"
  check "full refresh" dbt_r2 "${TAG}" refresh
  after="$(fingerprint)"
  while IFS= read -r line; do log "    ${line}"; done <<< "${after}"
  check "the full refresh equals the increments" test -n "${before}" -a "${before}" = "${after}"
}
medallion() {  # medallion <step...>; stops at the first step that fails
  local s
  for s in "$@"; do
    step "batch-${TAG}" "${s}" && continue
    log "FAIL ${s}"; FAILURES=$((FAILURES + 1)); return 1
  done
}
drops() {
  export ODP_BIOGUARDIA_SEED=7 ODP_BIOGUARDIA_SCALE=0.1
  export ODP_BIOGUARDIA_SCHEMA_V2_FROM=2026-10-04 ODP_BIOGUARDIA_HISTORY_START=2026-09-24
  local d s
  uv run python -c '
import os
from open_data_platform.object_storage import client_from_env, ensure_bucket
client = client_from_env(os.environ)
for name in ("ODP_LANDING_BUCKET", "ODP_EVALUATION_BUCKET", "ODP_RAW_BUCKET", "ODP_WAREHOUSE_BUCKET"):
    ensure_bucket(client, os.environ[name])
'
  check "drops" timed batch-generate uv run python -m open_data_platform.simulators.bioguardia \
    export generate --start 2026-10-01 --end 2026-10-02 --source all --workers 4
  for d in 2026-10-01 2026-10-02; do
    for s in bioguardia_ops bioguardia_finance; do
      check "land ${s} ${d}" timed "batch-land-${d}-${s}" "${LAND[@]}" \
        python -m open_data_platform.ingestion.bioguardia.landing land --source "${s}" \
        --export-date "${d}" --export-version 1 --lookback-days 0 --no-coverage
    done
  done
  medallion ensure-catalog bronze bronze-checks silver
}
batch() {
  medallion silver-scd2 silver-checks stage-quarantine dbt-build || return
  report
  check "no telemetry table exists" \
    test "$(q "SELECT count(*) FROM iceberg.information_schema.tables WHERE table_name LIKE 'bioguardia_telemetry__%'")" = 0
  check "every day is not_streamed and measures nothing" \
    test "$(q "SELECT count(DISTINCT utc_date) = 2 AND count_if(day_status <> 'not_streamed') = 0 AND count(missing_events) + count(device_dropped) + count(gateway_skipped) + count(unexplained) = 0 FROM ${R}.${COMPLETE}")" = true
  check "one finding per day" \
    test "$(q "SELECT count(*) = 2 AND count_if(reason <> 'not_streamed') = 0 FROM ${R}.${FINDINGS}")" = true
  idle
  unit
  reconcile
}

for name in "$@"; do
  SCENARIO="check-${name}"
  case "${name}" in
    drops | batch | unit | build | report | idle | compare | loss | refresh | reconcile) "${name}" ;;
    kill) kill_build ;;
    *) echo "unknown step ${name}" >&2; exit 2 ;;
  esac
done
log "failures: ${FAILURES}"
exit $(( FAILURES > 0 ))

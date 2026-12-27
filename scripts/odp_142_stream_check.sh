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
# On a stack with telemetry (Kafka and the producer running, the
# telemetry-bronze service stopped):
#   drain      Reads what Kafka holds into Bronze, once. Needs PostgreSQL and
#              MinIO up, and volumes the stream already wrote to (it starts no
#              dependency, so it cannot prepare new ones).
#   land       DAY=YYYY-MM-DD: the ops and finance drops of DAY, landed and
#              promoted to Silver with the devices Type 2 table.
#   catchup    One telemetry Silver run and its checks (after drain and land).
#   gold       The whole dbt-build, through its gate: the real entry point.
# and, with those done:
#   unit       The dbt unit tests of the R2 models.
#   build      One incremental build of the reconciliation models.
#   report     Day statuses, findings per reason, and the time of each model.
#   idle       A build with nothing new: no R2 table gets a snapshot.
#   compare    DAY=YYYY-MM-DD: the compared day against the planted lists, the
#              simulator and Bronze (scripts/odp_142_planted_compare.py).
#   kill       A build killed after the landed table committed, and one killed
#              after the completeness mart did, each before the findings; then
#              the same build again: the three tables equal the ones before
#              (DAY's rows are first removed from all three).
#   loss       Positive control: DAY loses one device's readings and one's
#              health events of one hour (Silver) and one's alerts (Bronze).
#              R2 reports exactly those events as unexplained and the
#              reconciliation tests fail. Then Silver loses everything up to
#              the end of DAY, which stays compared. After the rollback all is
#              clean again.
#   compact    DAY's Silver files are split and compacted, same content: the
#              next build reads DAY again and gives the same result.
#   gate       A Silver run killed after its first commit closes the gate, and
#              R2 keeps its tables until a whole run passed its checks.
#   gone       Without the telemetry tables (renamed, then renamed back) a
#              build passes and R2 keeps its tables.
#   refresh    --full-refresh gives the same three tables as the increments.
#   reconcile  The dbt reconciliation tests of the schema.
#
# Every step but `gate` needs the telemetry-bronze service and the Silver DAG
# stopped; `gate` needs Bronze to hold events that Silver has not read (run
# `drain` first), and moves Silver on (run `build` before `idle`).
# `kill`, `loss`, `compact`, `gate` and `gone` write to this checkout's own
# volumes; run them only there.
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
    "python -m open_data_platform.lakehouse.dbt_exec ${args} ${R2_VARS:+--vars '${R2_VARS}'} --project-dir /opt/odp/repo/dbt --profiles-dir /opt/odp/repo/dbt --target-path /tmp/dbt-target --log-path /tmp/dbt-logs"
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
  check "${DAY} equals the evaluation lists, the simulator and Bronze" \
    timed "${TAG}-compare" uv run python scripts/odp_142_planted_compare.py --day "${DAY}"
  while IFS= read -r line; do log "    ${line}"; done < "${OUT}/${TAG}-compare.out"
}
killed_after() {  # killed_after <table>: a build killed once <table> committed
  local last="$1" name="odp142-kill" job first t column landed complete
  for t in "${R2[@]}"; do
    column=utc_date
    [[ "${t}" == "${LANDED}" ]] && column=clock_date
    q "DELETE FROM ${R}.${t} WHERE ${column} = DATE '${DAY}'" > /dev/null
  done
  first="$(snapshot "${R}.\"${last}\$snapshots\"")"
  dbt_r2 "${TAG}-kill-${last}" build "${name}" &
  job=$!
  while kill -0 "${job}" 2>/dev/null \
    && [[ "$(snapshot "${R}.\"${last}\$snapshots\"")" == "${first}" ]]; do sleep 0.3; done
  docker kill "${name}" > /dev/null
  wait "${job}"
  landed="$(q "SELECT count(*) > 0 FROM ${R}.${LANDED} WHERE clock_date = DATE '${DAY}'")"
  complete="$(q "SELECT count(*) > 0 FROM ${R}.${COMPLETE} WHERE utc_date = DATE '${DAY}'")"
  check "killed after ${last} (landed ${landed}, completeness ${complete}), no finding of ${DAY}" \
    test "${landed}" = true -a "$(q "SELECT count(*) FROM ${R}.${FINDINGS} WHERE utc_date = DATE '${DAY}'")" = 0 \
    -a "${complete}" = "$([[ "${last}" == "${COMPLETE}" ]] && echo true || echo false)"
  check "the retry" dbt_r2 "${TAG}-retry-${last}" build
}
kill_build() {
  need_day
  local before table
  before="$(fingerprint)"
  for table in "${LANDED}" "${COMPLETE}"; do
    killed_after "${table}"
    check "the three tables equal the ones before the kill" \
      test -n "${before}" -a "${before}" = "$(fingerprint)"
  done
}
restore() {  # restore <table> <snapshot id>
  q "ALTER TABLE $1 EXECUTE rollback_to_snapshot($2)" > /dev/null
}
newest() {  # newest <catalog.schema.table>: the current snapshot, also after a rollback
  q "SELECT snapshot_id FROM ${1%.*}.\"${1##*.}\$refs\" WHERE name = 'main'"
}
quiet() {  # stops the script while a service that writes telemetry tables runs
  local running
  running="$("${COMPOSE[@]}" --profile '*' ps --status running --services | grep -E '^(telemetry-bronze|airflow-scheduler)$' | tr '\n' ' ')"
  [[ -z "${running}" ]] || { log "FAIL stop ${running}first: this step would lose what it writes"; exit 2; }
}
loss() {
  need_day
  quiet
  local readings="${S}.bioguardia_telemetry__readings" health="${S}.bioguardia_telemetry__health"
  local alerts="iceberg.bronze.bioguardia_telemetry__alerts" before after lost=0 n table where
  local hour="event_hour = TIMESTAMP '${DAY} 20:00:00 UTC'"
  local plain="SELECT device_id FROM ${R}.${COMPLETE} WHERE utc_date = DATE '${DAY}' AND explained_above_missing = 0"
  local marks="event_id LIKE '%-${DAY//-/}-A%'"
  local -A held
  before="$(fingerprint)"
  for table in "${readings}" "${health}" "${alerts}"; do held["${table}"]="$(newest "${table}")"; done
  # One device per stream, the lowest id whose count holds no excess (that
  # would hide the loss); chosen inside Trino, so no key is in the statement.
  for table in "${readings}" "${health}" "${alerts}"; do
    where="${hour} AND device_id = (SELECT min(device_id) FROM ${table} WHERE ${hour} AND device_id IN (${plain}))"
    [[ "${table}" == "${alerts}" ]] \
      && where="${marks} AND split_part(event_id, '-${DAY//-/}-', 1) = (SELECT min(split_part(event_id, '-${DAY//-/}-', 1)) FROM ${table} WHERE ${marks} AND split_part(event_id, '-${DAY//-/}-', 1) IN (${plain}))"
    n="$(q "SELECT count(DISTINCT event_id) FROM ${table} WHERE ${where}")"
    q "DELETE FROM ${table} WHERE ${where}" > /dev/null
    check "deleted ${n} events of one device from ${table##*__}" test "${n:-0}" -gt 0
    lost=$((lost + n))
  done
  dbt_r2 "${TAG}-loss" build || log "FAIL build after ${lost} events were deleted"
  check "the ${lost} deleted events are the unexplained loss" \
    test "$(q "SELECT sum(records) FROM ${R}.${FINDINGS} WHERE reason = 'unexplained_loss'")" = "${lost}"
  if dbt_r2 "${TAG}-loss" reconcile; then
    check "the reconciliation tests fail on the loss" false
  else
    check "the reconciliation tests fail on the loss" \
      grep -q "FAIL .*fct_bioguardia_stream_findings" "${OUT}/${TAG}-loss-reconcile.out"
  fi
  # The start of the stream lost: ${DAY} is now before the first landed event,
  # and still compared.
  for table in "${readings}" "${health}"; do
    q "DELETE FROM ${table} WHERE event_hour < TIMESTAMP '${DAY} 00:00:00 UTC' + INTERVAL '1' DAY" > /dev/null
  done
  dbt_r2 "${TAG}-head" build || log "FAIL build after the lost start"
  check "${DAY} stays compared when the stream loses its start, and shows the loss" \
    test "$(q "SELECT count(DISTINCT day_status) = 1 AND min(day_status) = 'compared' AND sum(unexplained) > ${lost} FROM ${R}.${COMPLETE} WHERE utc_date = DATE '${DAY}'")" = true
  for table in "${readings}" "${health}" "${alerts}"; do restore "${table}" "${held["${table}"]}"; done
  check "the build after the rollback" dbt_r2 "${TAG}-restored" build
  after="$(q "SELECT count(*) FROM ${R}.${FINDINGS} WHERE reason = 'unexplained_loss'")"
  check "no unexplained loss after the rollback" test "${after}" = 0
  check "completeness and findings equal the ones before" \
    test -n "${before}" -a "$(tail -n 2 <<< "${before}")" = "$(fingerprint | tail -n 2)"
}
day_files() {  # day_files <readings|health>: Silver's data and delete files of DAY
  q "SELECT count(*) FROM ${S}.\"bioguardia_telemetry__$1\$files\" WHERE CAST(partition.event_hour AT TIME ZONE 'UTC' AS date) = DATE '${DAY}'"
}
compact() {
  need_day
  quiet
  local before table first landed day split merged
  day="event_hour >= TIMESTAMP '${DAY} 00:00:00 UTC' AND event_hour < TIMESTAMP '${DAY} 00:00:00 UTC' + INTERVAL '1' DAY"
  before="$(fingerprint | tail -n 2)"
  landed="$(newest "${R}.${LANDED}")"
  for table in readings health; do
    # A Silver run leaves one file per hour, which optimize skips. Setting a
    # few rows to their own value adds files without changing the content.
    q "UPDATE ${S}.bioguardia_telemetry__${table} SET _written_run = _written_run WHERE ${day} AND event_time < event_hour + INTERVAL '10' MINUTE" > /dev/null
    split="$(day_files "${table}")"
    first="$(newest "${S}.bioguardia_telemetry__${table}")"
    q "ALTER TABLE ${S}.bioguardia_telemetry__${table} EXECUTE optimize WHERE ${day}" > /dev/null
    merged="$(day_files "${table}")"
    log "    ${table}: ${split:-no} files of ${DAY} before optimize, ${merged:-no} after"
    check "${table} was rewritten" test -n "${first}" -a "$(newest "${S}.bioguardia_telemetry__${table}")" != "${first}"
    check "${table} has fewer files" test "${merged:-0}" -gt 0 -a "${merged:-0}" -lt "${split:-0}"
  done
  check "the build after compacting ${DAY}" dbt_r2 "${TAG}-compact" build
  check "the build read ${DAY} again" test -n "${landed}" -a "$(newest "${R}.${LANDED}")" != "${landed}"
  check "completeness and findings equal the ones before" \
    test -n "${before}" -a "${before}" = "$(fingerprint | tail -n 2)"
}
silver() { "${RUN[@]}" python -m open_data_platform.streaming.telemetry_silver "$@"; }
drain() {  # --no-deps: Compose must not touch the running Kafka
  quiet
  check "Bronze read what Kafka holds" timed "${TAG}-drain" "${COMPOSE[@]}" \
    --profile streaming --profile lakehouse --profile telemetry \
    run --rm -T --no-deps telemetry-bronze drain
}
land() {
  need_day
  local s
  buckets
  check "drops of ${DAY}" timed "${TAG}-generate" uv run python -m open_data_platform.simulators.bioguardia \
    export generate --start "${DAY}" --end "${DAY}" --source all --workers 4
  for s in bioguardia_ops bioguardia_finance; do land_one "${TAG}" "${s}" "${DAY}"; done
  medallion ensure-catalog bronze bronze-checks silver silver-scd2 silver-checks stage-quarantine
}
catchup() {
  check "telemetry Silver run" timed "${TAG}-silver" silver run --run-label "odp142-${TAG}"
  check "telemetry Silver checks" timed "${TAG}-silver-check" silver check
  check "the gate is open" test "$(gate_state)" = True
}
gold() {
  medallion dbt-build || return
  check "dbt-build had models to build" \
    test "$(grep -c "no model built" "${OUT}/batch-${TAG}-dbt-build.out")" = 0
  report
}
gate_state() {  # what dbt-build would ask: True or False
  "${RUN[@]}" python -c 'import os; from open_data_platform.lakehouse.medallion_build import telemetry_checked; print("checked", telemetry_checked(os.environ))' \
    2> /dev/null | sed -n 's/^checked //p'
}
gate() {
  local before first job name="odp142-silver-kill" readings="${S}.bioguardia_telemetry__readings"
  before="$(fingerprint)"
  check "the gate is open before" test "$(gate_state)" = True
  first="$(newest "${readings}")"
  timed "${TAG}-silver-kill" "${COMPOSE[@]}" --profile lakehouse run --rm -T --name "${name}" spark \
    python -m open_data_platform.streaming.telemetry_silver run --run-label "${TAG}-kill" &
  job=$!
  while kill -0 "${job}" 2>/dev/null && [[ "$(newest "${readings}")" == "${first}" ]]; do sleep 0.3; done
  docker kill "${name}" > /dev/null
  wait "${job}"
  check "a Silver run killed after its readings commit closes the gate" \
    test "$(newest "${readings}")" != "${first}" -a "$(gate_state)" = False
  check "the killed run was not recorded" \
    test "$(pgq "${CATALOG_DB}" "SELECT count(*) FROM lakehouse_state.telemetry_silver_runs WHERE run_label = '${TAG}-kill'")" = 0
  R2_VARS='{"bioguardia_stream_checked": false}' dbt_r2 "${TAG}-gated" build || log "FAIL gated build"
  check "the three tables did not change" test -n "${before}" -a "${before}" = "$(fingerprint)"
  check "the retry of the Silver run" timed "${TAG}-silver-retry" silver run --run-label "${TAG}-retry"
  check "it stays closed until the checks pass" test "$(gate_state)" = False
  check "the Silver checks" timed "${TAG}-silver-check" silver check
  check "the gate is open again" test "$(gate_state)" = True
}
gone() {
  quiet
  local before table tables=()
  before="$(fingerprint)"
  for table in readings readings_quarantine health health_quarantine alerts alerts_quarantine; do tables+=("${S}.bioguardia_telemetry__${table}"); done
  for table in readings health alerts gateway; do tables+=("iceberg.bronze.bioguardia_telemetry__${table}"); done
  for table in "${tables[@]}"; do q "ALTER TABLE ${table} RENAME TO ${table}_away" > /dev/null; done
  check "no telemetry table is left" \
    test "$(q "SELECT count(*) FROM iceberg.information_schema.tables WHERE table_name LIKE 'bioguardia_telemetry__%' AND table_name NOT LIKE '%_away' AND table_name NOT LIKE '%_hour'")" = 0
  check "a build without them" dbt_r2 "${TAG}-gone" build
  for table in "${tables[@]}"; do q "ALTER TABLE ${table}_away RENAME TO ${table}" > /dev/null; done
  check "the ten tables are back" \
    test "$(q "SELECT count_if(table_name LIKE '%_away') = 0 AND count(*) = 10 FROM iceberg.information_schema.tables WHERE table_name LIKE 'bioguardia_telemetry__%' AND table_name NOT LIKE '%_hour'")" = true
  check "the three tables did not change" test -n "${before}" -a "${before}" = "$(fingerprint)"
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
buckets() {
  uv run python -c '
import os
from open_data_platform.object_storage import client_from_env, ensure_bucket
client = client_from_env(os.environ)
for name in ("ODP_LANDING_BUCKET", "ODP_EVALUATION_BUCKET", "ODP_RAW_BUCKET", "ODP_WAREHOUSE_BUCKET"):
    ensure_bucket(client, os.environ[name])
'
}
land_one() {  # land_one <label> <source> <date>
  check "land $2 $3" timed "$1-land-$3-$2" "${LAND[@]}" \
    python -m open_data_platform.ingestion.bioguardia.landing land --source "$2" \
    --export-date "$3" --export-version 1 --lookback-days 0 --no-coverage
}
drops() {
  export ODP_BIOGUARDIA_SEED=7 ODP_BIOGUARDIA_SCALE=0.1
  export ODP_BIOGUARDIA_SCHEMA_V2_FROM=2026-10-04 ODP_BIOGUARDIA_HISTORY_START=2026-09-24
  local d s
  buckets
  check "drops" timed batch-generate uv run python -m open_data_platform.simulators.bioguardia \
    export generate --start 2026-10-01 --end 2026-10-02 --source all --workers 4
  for d in 2026-10-01 2026-10-02; do
    for s in bioguardia_ops bioguardia_finance; do land_one batch "${s}" "${d}"; done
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
    drops | batch | drain | land | catchup | gold | unit | build | report | idle | compare | loss | compact | gate | gone | refresh | reconcile) "${name}" ;;
    kill) kill_build ;;
    *) echo "unknown step ${name}" >&2; exit 2 ;;
  esac
done
log "failures: ${FAILURES}"
exit $(( FAILURES > 0 ))

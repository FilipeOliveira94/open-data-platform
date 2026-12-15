#!/usr/bin/env bash
# ODP-101 live evidence: reconciliation R1 (export totals) and R3 (fines) of
# the BioGuardia exports on this checkout's stack (fresh volumes).
#
#   scripts/odp_101_reconciliation_check.sh all|generate|rounds|scale1|refresh
#
# generate  Drops 2026-10-01..15 at scale 0.1, seed 7 (10-01 has a version 2;
#           10-12 is a defect day with a missing file).
# rounds    Lands drops, runs bronze through dbt-build, and checks after each
#           round:
#             r1 10-01 (first build) | r2 10-02..10-05
#             r3 10-01 v2, late: version 1 becomes superseded_by_version
#             r4 nothing new, then a forced dbt build: the R1 tables keep
#                their rows, and the control and duplicate-key tables get no
#                new snapshot
#             r5 10-06..10-11 (patrol, incident and report deletes)
#             r6 10-12 rejected at landing (missing file), 10-13 lands
#             r7 10-14 with the dbt build killed during the lineage MERGE,
#                then the same build again
#             r8 the ops drop of 10-15 alone: notices paid that day are
#                in_transit; r8b its finance drop: none of them is
# scale1    One scale-1 drop (10-16, r10): durations at full size. The
#           scale-1 world reuses notice and payment ids of the scale-0.1
#           history, so R3 checks its reference only there.
# refresh   Saves the incremental R1 tables, rebuilds them with
#           --full-refresh and compares (r9).
#
# Checks per round: every planted R1 and R3 defect of every landed drop is in
# the findings and every finding is explained (scripts/odp_101_planted_compare.py,
# which reads odp-evaluation; the pipeline never does), R3 equals an
# independent SQL reference over Silver, every control row matches, no
# unexplained difference, and the dbt reconciliation tests of the schema
# pass. Output is names, counts and durations, never row values or keys.
# Logs go to .local/odp-101/.
set -u
cd "$(dirname "${BASH_SOURCE[0]}")/.."
OUT=".local/odp-101"
mkdir -p "${OUT}"
# shellcheck source=scripts/lib/live_check.sh
. scripts/lib/live_check.sh

export ODP_BIOGUARDIA_SEED=7
export ODP_BIOGUARDIA_SCALE="${SCALE:-0.1}"
export ODP_BIOGUARDIA_SCHEMA_V2_FROM=2026-10-04
export ODP_BIOGUARDIA_HISTORY_START=2026-09-24
RUN=("${COMPOSE[@]}" --profile lakehouse run --rm -T spark)
LAND=("${COMPOSE[@]}" --profile lakehouse run --rm -T -e ODP_LANDING_BUCKET spark)
R="iceberg.bioguardia_reconciliation"
INCREMENTAL=(mart_bioguardia_export_control fct_bioguardia_export_duplicate_keys mart_bioguardia_export_lineage)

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
land() {  # land <date> <version>
  local d="$1" v="$2"
  timed "land-${d}-v${v}-ops" "${LAND[@]}" python -m open_data_platform.ingestion.bioguardia.landing \
    land --source bioguardia_ops --export-date "${d}" --export-version "${v}" \
    --lookback-days 0 --no-coverage || return 1
  [[ "${v}" == 1 ]] || return 0
  timed "land-${d}-v1-finance" "${LAND[@]}" python -m open_data_platform.ingestion.bioguardia.landing \
    land --source bioguardia_finance --export-date "${d}" --export-version 1 \
    --lookback-days 0 --no-coverage
}
# dbt on the BioGuardia models only: this stack holds no other Silver.
BG_MODELS="path:models/bioguardia_shared path:models/bioguardia_biodiversity path:models/bioguardia_operations path:models/bioguardia_restoration path:models/bioguardia_reconciliation path:models/gold_audit"
R_MODELS="path:models/bioguardia_reconciliation"
R_TESTS="path:tests/reconciliation/bioguardia_reconciliation path:tests/reconciliation/reconciliation_internal"
dbt_bg() {  # dbt_bg <label> build|rbuild|refresh|reconcile|unit
  local label="$1" action="$2" args
  case "${action}" in
    build) args="build --select ${BG_MODELS} --exclude tag:reconciliation test_type:unit" ;;
    rbuild) args="build --select ${R_MODELS} --exclude tag:reconciliation test_type:unit" ;;
    refresh) args="build --full-refresh --select ${R_MODELS} --exclude tag:reconciliation test_type:unit" ;;
    reconcile) args="test --select ${R_TESTS}" ;;
    unit) args="test --select test_type:unit,${R_MODELS}" ;;
  esac
  timed "${label}-dbt-${action}" "${COMPOSE[@]}" --profile lakehouse run --rm -T --entrypoint bash spark -c \
    "python -m open_data_platform.lakehouse.dbt_exec ${args} --project-dir /opt/odp/repo/dbt --profiles-dir /opt/odp/repo/dbt --target-path /tmp/dbt-target --log-path /tmp/dbt-logs"
}
refresh() {  # refresh <label>: medallion steps through Gold
  local s
  for s in bronze bronze-checks silver silver-checks stage-quarantine dbt-build; do
    step "$1" "${s}" || { log "FAIL $1 ${s}"; FAILURES=$((FAILURES + 1)); return 1; }
  done
}
q() { trino "$1" < /dev/null | tr -d '"'; }
latest_snapshot() { q "SELECT snapshot_id FROM ${R}.\"$1\$snapshots\" ORDER BY committed_at DESC LIMIT 1"; }

report() {  # report <label>
  LABEL="$1"
  log "== ${LABEL}"
  check "${LABEL}: planted R1 and R3 defects equal the findings; R3 equals its reference" \
    timed "${LABEL}-compare" uv run python scripts/odp_101_planted_compare.py
  while IFS= read -r line; do log "    ${line}"; done < "${OUT}/${LABEL}-compare.out"
  check "${LABEL}: every control row matches its manifest" \
    test "$(q "SELECT count_if(NOT matches) FROM ${R}.mart_bioguardia_export_control")" = 0
  check "${LABEL}: every manifest entry has a lineage row" \
    test "$(q "SELECT count(*) FROM ${R}.mart_bioguardia_export_control c WHERE c.measure = 'rows' AND NOT EXISTS (SELECT 1 FROM ${R}.mart_bioguardia_export_lineage l WHERE l.source_id = c.source_id AND l.execution_id = c.execution_id AND l.table_name = c.table_name)")" = 0
  check "${LABEL}: no unexplained difference" \
    test "$(q "SELECT count_if(unexplained_rows <> 0) FROM ${R}.mart_bioguardia_export_lineage")" = 0
  check "${LABEL}: dbt reconciliation tests pass" dbt_bg "${LABEL}" reconcile
  log "    lineage totals: $(q "SELECT 'executions=' || cast(count(DISTINCT source_id || execution_id) AS varchar) || ' bronze=' || cast(sum(bronze_rows) AS varchar) || ' silver=' || cast(sum(silver_rows) AS varchar) || ' version=' || cast(sum(superseded_by_version_rows) AS varchar) || ' duplicate=' || cast(sum(duplicate_key_rows) AS varchar) || ' null_key=' || cast(sum(null_key_rows) AS varchar) || ' newer=' || cast(sum(superseded_by_newer_row_rows) AS varchar) || ' deleted=' || cast(sum(deleted_rows) AS varchar) || ' not_latest_snapshot=' || cast(sum(not_latest_snapshot_rows) AS varchar) FROM ${R}.mart_bioguardia_export_lineage")"
  log "    findings: $(q "SELECT array_join(array_agg(reason || '=' || cast(n AS varchar) ORDER BY reason), ' ') FROM (SELECT reason, count(*) n FROM ${R}.fct_bioguardia_reconciliation_findings GROUP BY 1)")"
  log "    R3 classes: $(q "SELECT array_join(array_agg(reconciliation_class || '=' || cast(notices AS varchar) || '/' || cast(payments + refunds AS varchar) ORDER BY reconciliation_class), ' ') || ' as of ops ' || cast(max(ops_as_of) AS varchar) || ', finance ' || cast(max(finance_as_of) AS varchar) FROM ${R}.mart_bioguardia_fine_reconciliation")"
  log "    reconciliation model seconds: $(sed 's/\x1b\[[0-9;]*m//g' "${OUT}/${LABEL}-dbt-build.out" 2>/dev/null | grep -oE "OK created sql [a-z]+ model bioguardia_reconciliation\.[a-z_]+ .* in [0-9.]+s" | sed -E 's/.*bioguardia_reconciliation\.([a-z_]+) .*\((.*)\) in ([0-9.]+s)/\1 \3 (\2)/; s/.*bioguardia_reconciliation\.([a-z_]+) .* in ([0-9.]+s)/\1 \2/' | tr '\n' ';')"
}

generate() {
  SCENARIO=generate
  uv run python -c '
import os
from open_data_platform.object_storage import client_from_env, ensure_bucket
client = client_from_env(os.environ)
for name in ("ODP_LANDING_BUCKET", "ODP_EVALUATION_BUCKET", "ODP_RAW_BUCKET", "ODP_WAREHOUSE_BUCKET"):
    ensure_bucket(client, os.environ[name])
'
  timed generate uv run python -m open_data_platform.simulators.bioguardia \
    export generate --start 2026-10-01 --end 2026-10-15 --source all --workers 4 \
    || { log "FAIL generate"; FAILURES=$((FAILURES + 1)); }
}

round() {  # round <label> <date:version>...
  local label="$1" item; shift
  for item in "$@"; do land "${item%%:*}" "${item##*:}" || { log "FAIL land ${item}"; FAILURES=$((FAILURES + 1)); }; done
  refresh "${label}" && report "${label}"
}

late_v2_round() {  # r3: version 2 of 10-01 after the newer dates
  round r3 2026-10-01:2
  check "r3: every 10-01 v1 row is superseded by version 2" \
    test "$(q "SELECT count_if(superseded_by_version_rows <> bronze_rows OR silver_rows <> 0) FROM ${R}.mart_bioguardia_export_lineage WHERE source_id = 'bioguardia_ops' AND execution_id = '2026-10-01-v1'")" = 0
  check "r3: 10-01 v2 is in force" \
    test "$(q "SELECT count_if(NOT in_force) FROM ${R}.mart_bioguardia_export_lineage WHERE execution_id = '2026-10-01-v2'")" = 0
}

save_tables() {  # save_tables <suffix>
  local t
  q "CREATE SCHEMA IF NOT EXISTS iceberg.odp101_check" > /dev/null
  for t in "${INCREMENTAL[@]}" fct_bioguardia_reconciliation_findings; do
    q "CREATE OR REPLACE TABLE iceberg.odp101_check.${t}_$1 AS SELECT * FROM ${R}.${t}" > /dev/null
  done
}
same_tables() {  # same_tables <label> <suffix>
  local t bad
  for t in "${INCREMENTAL[@]}" fct_bioguardia_reconciliation_findings; do
    bad="$(q "SELECT (SELECT count(*) FROM (SELECT * FROM ${R}.${t} EXCEPT ALL SELECT * FROM iceberg.odp101_check.${t}_$2)) + (SELECT count(*) FROM (SELECT * FROM iceberg.odp101_check.${t}_$2 EXCEPT ALL SELECT * FROM ${R}.${t}))")"
    check "$1: ${t} has the same rows (${bad} differ of $(q "SELECT count(*) FROM ${R}.${t}"))" test "${bad}" = 0
  done
}

noop_round() {  # r4: nothing new, then a forced build
  local control dups
  save_tables r4
  control="$(latest_snapshot mart_bioguardia_export_control)"
  dups="$(latest_snapshot fct_bioguardia_export_duplicate_keys)"
  refresh r4
  check "r4: dbt-build skips with nothing new" grep -q "Gold is not pending" "${OUT}/r4-dbt-build.out"
  dbt_bg r4b rbuild || { FAILURES=$((FAILURES + 1)); return 1; }
  same_tables r4b r4
  check "r4b: a forced build commits nothing to the control table" test "$(latest_snapshot mart_bioguardia_export_control)" = "${control}"
  check "r4b: a forced build commits nothing to the duplicate keys" test "$(latest_snapshot fct_bioguardia_export_duplicate_keys)" = "${dups}"
  log "    lineage snapshots after the forced build: $(q "SELECT count(*) FROM ${R}.\"mart_bioguardia_export_lineage\$snapshots\"")"
  report r4b
}

delete_round() {  # r5: six days with deletes
  round r5 2026-10-06:1 2026-10-07:1 2026-10-08:1 2026-10-09:1 2026-10-10:1 2026-10-11:1
  check "r5: tombstones explain deleted rows" \
    test "$(q "SELECT sum(deleted_rows) FROM ${R}.mart_bioguardia_export_lineage WHERE table_name IN ('patrols', 'incidents', 'citizen_reports')")" -gt 0
  check "r5: newer rows explain superseded change rows" \
    test "$(q "SELECT sum(superseded_by_newer_row_rows) FROM ${R}.mart_bioguardia_export_lineage")" -gt 0
}

gap_round() {  # r6: 10-12 rejected at landing, 10-13 lands
  local rc
  "${LAND[@]}" python -m open_data_platform.ingestion.bioguardia.landing \
    land --source bioguardia_ops --export-date 2026-10-12 --export-version 1 --lookback-days 0 --no-coverage \
    > "${OUT}/land-2026-10-12-v1-ops.out" 2>&1
  rc=$?
  check "r6: 10-12 (missing file) is rejected at landing: rc=${rc}" test "${rc}" -eq 77
  timed "land-2026-10-12-v1-finance" "${LAND[@]}" python -m open_data_platform.ingestion.bioguardia.landing \
    land --source bioguardia_finance --export-date 2026-10-12 --export-version 1 --lookback-days 0 --no-coverage
  round r6 2026-10-13:1
  check "r6: R1 has no ops execution of 10-12" \
    test "$(q "SELECT count(*) FROM ${R}.mart_bioguardia_export_control WHERE source_id = 'bioguardia_ops' AND export_date = DATE '2026-10-12'")" = 0
}

kill_round() {  # r7: kill the dbt build during the lineage MERGE, then retry
  local label=r7 pid waited=0 qid before after
  land 2026-10-14 1
  for s in bronze bronze-checks silver silver-checks stage-quarantine; do step "${label}" "${s}" || return 1; done
  before="$(latest_snapshot mart_bioguardia_export_lineage)"
  "${RUN[@]}" python -m open_data_platform.lakehouse.medallion_build dbt-build --run-label "${label}" \
    > "${OUT}/${label}-killed-dbt-build.out" 2>&1 &
  pid=$!
  until qid="$(q "SELECT query_id FROM system.runtime.queries WHERE state = 'RUNNING' AND query LIKE '%merge into \"iceberg\".\"bioguardia_reconciliation\".\"mart_bioguardia_export_lineage\"%' LIMIT 1")"; [[ -n "${qid}" ]]; do
    sleep 1; waited=$((waited + 1)); (( waited > 900 )) && break
    kill -0 "${pid}" 2>/dev/null || break
  done
  docker ps --filter "label=com.docker.compose.service=spark" --format '{{.Names}}' | grep -- '-run-' | xargs -r docker kill > /dev/null
  [[ -n "${qid}" ]] && q "CALL system.runtime.kill_query(query_id => '${qid}', message => 'odp-101 drill')" > /dev/null
  wait "${pid}"
  after="$(latest_snapshot mart_bioguardia_export_lineage)"
  check "r7: the lineage MERGE was running when the build was killed" test -n "${qid}"
  check "r7: the killed MERGE committed nothing to the lineage" test "${before}" = "${after}"
  check "r7: the Gold marks stay pending after the kill" test "$(pgq "${CATALOG_DB}" "SELECT count(*) FROM lakehouse_state.pending_layers WHERE layer = 'gold'")" -gt 0
  step "${label}" dbt-build || { FAILURES=$((FAILURES + 1)); return 1; }
  report "${label}"
}

in_transit_15() {  # notices paid on 10-15 that R3 classes in_transit
  q "SELECT count(*) FROM ${R}.fct_bioguardia_reconciliation_findings f JOIN iceberg.silver.bioguardia_ops__infraction_notices n ON n.notice_id = f.business_key WHERE f.reason = 'in_transit' AND n.status = 'paid' AND date(n.status_changed_at AT TIME ZONE 'America/Sao_Paulo') = DATE '2026-10-15'"
}

transit_round() {  # r8: the ops drop of 10-15 lands a day before its finance drop
  local waiting
  timed "land-2026-10-15-v1-ops" "${LAND[@]}" python -m open_data_platform.ingestion.bioguardia.landing \
    land --source bioguardia_ops --export-date 2026-10-15 --export-version 1 --lookback-days 0 --no-coverage \
    || { log "FAIL land 10-15 ops"; FAILURES=$((FAILURES + 1)); }
  refresh r8 && report r8
  waiting="$(in_transit_15)"
  check "r8: notices paid on 10-15 wait for the finance drop (in_transit=${waiting})" test "${waiting}" -gt 0
  timed "land-2026-10-15-v1-finance" "${LAND[@]}" python -m open_data_platform.ingestion.bioguardia.landing \
    land --source bioguardia_finance --export-date 2026-10-15 --export-version 1 --lookback-days 0 --no-coverage \
    || { log "FAIL land 10-15 finance"; FAILURES=$((FAILURES + 1)); }
  refresh r8b && report r8b
  check "r8b: once the finance drop lands, no notice of 10-15 is in transit" test "$(in_transit_15)" = 0
}

scale1() {  # r10; the scale-1 world reuses ids, so R3 checks its reference only
  SCENARIO=scale1
  ODP_BIOGUARDIA_SCALE=1 timed generate-scale1 uv run python -m open_data_platform.simulators.bioguardia \
    export generate --start 2026-10-16 --end 2026-10-16 --source all --workers 4 || return 1
  ODP_101_R3_PLANTED=0 round r10 2026-10-16:1
}

full_refresh() {  # incremental tables against a full refresh of the same inputs
  SCENARIO=refresh
  save_tables r9
  dbt_bg r9 refresh || { FAILURES=$((FAILURES + 1)); return 1; }
  same_tables r9 r9
  report r9
}

rounds() {
  SCENARIO=rounds
  round r1 2026-10-01:1
  check "r1: dbt unit tests of the reconciliation models pass" dbt_bg r1 unit
  round r2 2026-10-02:1 2026-10-03:1 2026-10-04:1 2026-10-05:1
  late_v2_round
  noop_round
  delete_round
  gap_round
  kill_round
  transit_round
}

case "${1:-}" in
  generate) generate ;;
  rounds) rounds ;;
  scale1) scale1 ;;
  refresh) full_refresh ;;
  all) generate; rounds; full_refresh; scale1 ;;
  # Development: land and refresh some drops without the checks.
  land) shift; SCENARIO=dev; label="$1"; shift; for i in "$@"; do land "${i%%:*}" "${i##*:}"; done; refresh "${label}" ;;
  dbt) shift; SCENARIO=dev; dbt_bg "$1" "$2" ;;
  report) shift; SCENARIO=dev; report "$1" ;;
  *) echo "usage: $0 all|generate|rounds|scale1|refresh" >&2; exit 2 ;;
esac
log "failures: ${FAILURES}"
exit $(( FAILURES > 0 ))

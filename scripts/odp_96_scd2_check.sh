#!/usr/bin/env bash
# ODP-96 live evidence: the SCD Type 2 tables through the refresh, on this
# checkout's own stack (fresh volumes, seed 7, schema 2 from 2026-10-04).
#
#   scripts/odp_96_scd2_check.sh all|generate|finance|early|dag|late
#
# generate  Ops drops 2026-10-01..15 at scale 0.1 (10-01 has a version 2,
#           10-12 a missing file) and 10-16 at scale 1, to the landing bucket.
# finance   Finance drops 10-01..11: Gold joins them, so a DAG run that
#           builds Gold needs them.
# early     r1 10-01 v1 (first build), through the refresh steps;
#           r2 10-02..05 as a transform_lakehouse DAG run (Airflow; its Gold
#              fails without the finance source);
#           r3 10-01 v2 after the newer dates: behind every watermark, so
#              the gate starts no Spark and the checks run;
#           r4 nothing new, as a DAG run: silver_scd2 starts no Spark;
#           r4b the same through the refresh steps.
# dag       r4c finance 10-01..05 as a DAG run: green, Gold built, no Spark
#              for the SCD2 tables.
# late      r5 ops and finance 10-06..11 as a DAG run;
#           r6 10-12 (rejected at landing), 10-13, 10-14;
#           r7 10-15 with the SCD2 job killed after its first table's
#              result line, then r7b the retry;
#           r8 silver-scd2 --full-rebuild: equals r7b, every column;
#           r9 10-16 at scale 1.
# The refresh steps are those of transform_lakehouse up to silver-checks
# (Gold is not built outside the DAG rounds). After each round every Type 2
# table is compared with the independent reference
# (scripts/odp_174_scd2_reference.py), silver-checks must pass, and the
# round's counts (scripts/odp_96_scd2_counts.py), job counts and table
# sizes are logged.
#
# Output is names, counts, sizes and durations, never row values.
# Logs and extracts go to .local/odp-96/.
set -u
cd "$(dirname "${BASH_SOURCE[0]}")/.."
OUT=".local/odp-96"
mkdir -p "${OUT}"
# shellcheck source=scripts/lib/live_check.sh
. scripts/lib/live_check.sh

export ODP_BIOGUARDIA_SEED=7
export ODP_BIOGUARDIA_SCALE=0.1
export ODP_BIOGUARDIA_SCHEMA_V2_FROM=2026-10-04
export ODP_BIOGUARDIA_HISTORY_START=2026-09-24
RUN=("${COMPOSE[@]}" --profile lakehouse run --rm -T spark)
LAND=("${COMPOSE[@]}" --profile lakehouse run --rm -T -e ODP_LANDING_BUCKET spark)
TABLES=(devices staff species reserves zones)

timed() {  # timed <name> <command...>; logs rc and seconds, keeps the output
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
land() {  # land <date> <version> [source]: one drop of that version
  local d="$1" v="$2" source="${3:-bioguardia_ops}"
  timed "land-${source}-${d}-v${v}" "${LAND[@]}" python -m open_data_platform.ingestion.bioguardia.landing \
    land --source "${source}" --export-date "${d}" --export-version "${v}" \
    --lookback-days 0 --no-coverage
}
land_finance() {  # land_finance <date>...: Gold joins the finance source
  local d
  for d in "$@"; do land "${d}" 1 bioguardia_finance; done
}

finance() {  # the finance drops, so the DAG rounds can build Gold
  SCENARIO=finance
  timed generate-finance uv run python -m open_data_platform.simulators.bioguardia \
    export generate --start 2026-10-01 --end 2026-10-11 --source finance --workers 4 \
    || fail "generate finance"
}

dag() {  # r4c: finance 10-01..05 as a DAG run; the SCD2 tables have nothing new
  SCENARIO=dag
  land_finance 2026-10-01 2026-10-02 2026-10-03 2026-10-04 2026-10-05
  dag_round r4c
  check "r4c: silver_scd2 succeeded without Spark (no audit row)" test "$(audit_rows odp96_r4c)" -eq 0
  check "r4c: dbt_build built Gold" test "$(ti_state "${TRANSFORM}" odp96_r4c dbt_build | cut -d' ' -f1)" = success
  check "r4c: record_storage, the leaf, ran" test "$(ti_state "${TRANSFORM}" odp96_r4c record_storage | cut -d' ' -f1)" = success
}
fail() { log "FAIL $*"; FAILURES=$((FAILURES + 1)); }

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
    export generate --start 2026-10-01 --end 2026-10-15 --source ops --workers 4 \
    || fail generate
  ODP_BIOGUARDIA_SCALE=1 timed generate-scale1 uv run python -m open_data_platform.simulators.bioguardia \
    export generate --start 2026-10-16 --end 2026-10-16 --source ops --workers 4 \
    || fail "generate scale 1"
}

job() {  # job <out file>: the job's per-table counts and seconds
  grep -E '^\{' "$1" | uv run python -c '
import json, sys
for line in sys.stdin:
    r = json.loads(line)
    print("   ", r["dataset"], "steps", len(r["steps"]), "behind", len(r["behind"]),
          "keys", r.get("keys", {}).get("driver_keys", 0), "written", r.get("versions_written", 0),
          "deleted", r.get("versions_deleted", 0), "commit", r.get("commit", False),
          "seconds", r["seconds"])
' | tee -a "${OUT}/${SCENARIO}.log"
}

sizes() {  # files, delete files, records and bytes per table
  local t
  for t in "${TABLES[@]}"; do
    log "    ${t}: $(trino "SELECT count(*), count_if(content <> 0), sum(record_count), sum(file_size_in_bytes) FROM iceberg.silver.\"bioguardia_ops__${t}_scd2\$files\"" | tr '\t' ' ') (files delete_files records bytes); snapshots $(trino "SELECT count(*) FROM iceberg.silver.\"bioguardia_ops__${t}_scd2\$snapshots\"")"
  done
}

open_scd2_checks() {
  pgq "${CATALOG_DB}" "SELECT count(*) FROM lakehouse_state.layer_checks WHERE layer = 'silver' AND dataset LIKE '%\_scd2' AND status <> 'passed'"
}

compare() {  # compare <label> [previous label]
  uv run python scripts/odp_174_scd2_reference.py --label "$1" --out "${OUT}" \
    > "${OUT}/$1-reference.out" 2>&1
  local rc=$?
  tee -a "${OUT}/${SCENARIO}.log" < "${OUT}/$1-reference.out"
  check "$1: every SCD2 table equals the reference" test "${rc}" -eq 0
  check "$1: no SCD2 check is open" test "$(open_scd2_checks)" -eq 0
  uv run python scripts/odp_96_scd2_counts.py --label "$1" ${2:+--prev "$2"} --out "${OUT}" \
    2>&1 | tee -a "${OUT}/${SCENARIO}.log"
  sizes
}

refresh() {  # refresh <label>: transform_lakehouse's steps up to silver-checks
  local label="$1" s
  for s in bronze bronze-checks silver silver-scd2 silver-checks; do
    step "${label}" "${s}" || { fail "${label} ${s}"; return 1; }
  done
  job "${OUT}/${label}-silver-scd2.out"
}

dag_round() {  # dag_round <label>: one transform_lakehouse run in Airflow
  local run="odp96_$1"
  trigger "${TRANSFORM}" "${run}"
  wait_run "${TRANSFORM}" "${run}" 5400
  check "$1: transform_lakehouse run succeeded" test "$(last_state)" = success
  step_runs "${run}"
}
scd2_step_status() {  # what medallion_build recorded for the DAG run's silver-scd2
  pgq "${CATALOG_DB}" "SELECT status FROM lakehouse_state.step_runs WHERE run_label = 'odp96_$1' AND step = 'silver-scd2' ORDER BY started_at DESC LIMIT 1"
}
audit_rows() {  # applied audit rows a run label wrote (one per table and step)
  trino "SELECT count(*) FROM iceberg.silver_audit.scd2_applied WHERE run_label = '$1' AND outcome = 'applied'"
}

early() {
  SCENARIO=early
  land 2026-10-01 1
  refresh r1 && compare r1

  local d
  for d in 2026-10-02 2026-10-03 2026-10-04 2026-10-05; do land "${d}" 1; done
  make airflow-up > "${OUT}/airflow-up.out" 2>&1 || fail "airflow-up"
  airflow dags unpause "${TRANSFORM}" > /dev/null
  dag_round r2
  check "r2: silver_scd2 ran" test "$(ti_state "${TRANSFORM}" odp96_r2 silver_scd2 | cut -d' ' -f1)" = success
  check "r2: the job applied 10-02..05 in all five tables" test "$(audit_rows odp96_r2)" -eq 20
  check "r2: silver_checks ran" test "$(ti_state "${TRANSFORM}" odp96_r2 silver_checks | cut -d' ' -f1)" = success
  compare r2 r1

  land 2026-10-01 2
  refresh r3
  # The late version 2 is behind every watermark: the gate starts no Spark,
  # and Silver's open checks open the five SCD2 checks.
  check "r3: the gate started no Spark for the late version 2" \
    grep -q "no Spark started; checks opened for devices, staff, species, reserves, zones" \
    "${OUT}/r3-silver-scd2.out"
  check "r3: no table committed" test "$(audit_rows r3)" -eq 0
  compare r3 r2

  dag_round r4
  check "r4: silver_scd2 skipped" test "$(ti_state "${TRANSFORM}" odp96_r4 silver_scd2 | cut -d' ' -f1)" = skipped
  check "r4: the step recorded a skip" test "$(scd2_step_status r4)" = skipped
  check "r4: the job wrote no audit row (no Spark)" test "$(audit_rows odp96_r4)" -eq 0
  refresh r4b
  check "r4b: outside Airflow, the gate starts no Spark either" \
    grep -q "no Spark started" "${OUT}/r4b-silver-scd2.out"
}

kill_round() {  # r7: kill the job after its first table's result line, then retry
  land 2026-10-15 1
  local s
  for s in bronze bronze-checks silver; do step r7 "${s}" || { fail "r7 ${s}"; return 1; }; done
  "${RUN[@]}" python -m open_data_platform.lakehouse.medallion_build silver-scd2 --run-label r7 \
    > "${OUT}/r7-killed-silver-scd2.out" 2>&1 &
  local pid=$! waited=0
  until grep -qE '^\{' "${OUT}/r7-killed-silver-scd2.out" 2>/dev/null; do
    sleep 1; waited=$((waited + 1))
    kill -0 "${pid}" 2>/dev/null || break
  done
  docker ps --filter "label=com.docker.compose.service=spark" --format '{{.Names}}' | grep -- '-run-' | xargs -r docker kill > /dev/null
  wait "${pid}"
  log "  killed the SCD2 job after ${waited}s: rc=$?"
  local reads=0 failed=0 t
  for t in "${TABLES[@]}"; do
    reads=$((reads + 1))
    [[ -n "$(trino "SELECT count(*) FROM iceberg.silver.bioguardia_ops__${t}_scd2")" ]] || failed=$((failed + 1))
  done
  check "r7: Trino reads the five tables after the kill (${reads} reads)" test "${failed}" -eq 0
  local committed
  committed="$(trino "SELECT count(DISTINCT dataset) FROM iceberg.silver_audit.scd2_applied WHERE run_label = 'r7' AND outcome = 'applied'")"
  log "  tables applied before the kill: ${committed}"
  check "r7: the kill left between 1 and 4 tables applied" test "${committed}" -ge 1 -a "${committed}" -le 4
  check "r7: the SCD2 checks stayed open" test "$(open_scd2_checks)" -eq 5
  step r7b silver-scd2 || fail "r7b silver-scd2"
  job "${OUT}/r7b-silver-scd2.out"
  check "r7b: the retry applied only the tables the kill left" \
    test "$(grep -c '"steps": \["2026-10-15-v1"\]' "${OUT}/r7b-silver-scd2.out")" -eq $((5 - committed))
  step r7b silver-checks || fail "r7b silver-checks"
}

late() {
  SCENARIO=late
  local d
  for d in 2026-10-06 2026-10-07 2026-10-08 2026-10-09 2026-10-10 2026-10-11; do land "${d}" 1; done
  land_finance 2026-10-06 2026-10-07 2026-10-08 2026-10-09 2026-10-10 2026-10-11
  dag_round r5
  check "r5: silver_scd2 applied 10-06..11 in all five tables" test "$(audit_rows odp96_r5)" -eq 30
  check "r5: silver_checks ran" test "$(ti_state "${TRANSFORM}" odp96_r5 silver_checks | cut -d' ' -f1)" = success
  check "r5: record_storage, the leaf, ran" test "$(ti_state "${TRANSFORM}" odp96_r5 record_storage | cut -d' ' -f1)" = success
  compare r5 r3

  land 2026-10-12 1
  check "r6: 10-12 is rejected at landing" \
    grep -q "rc=77" <(grep "land-bioguardia_ops-2026-10-12-v1" "${OUT}/${SCENARIO}.log")
  for d in 2026-10-13 2026-10-14; do land "${d}" 1; done
  rest
}

rest() {  # from the r6 refresh on (its drops landed)
  SCENARIO=late
  refresh r6 && compare r6 r5
  check "r5-r6: a pending version turned current with no new row" \
    test "$(grep -oE 'flips=[0-9]+' "${OUT}/${SCENARIO}.log" | grep -vc 'flips=0')" -ge 1

  kill_round && compare r7b r6

  step r8 silver-scd2 --full-rebuild || fail "r8 rebuild"
  job "${OUT}/r8-silver-scd2.out"
  step r8 silver-checks || fail "r8 silver-checks"
  compare r8 r7b
  local t
  for t in "${TABLES[@]}"; do
    check "r8: the rebuilt ${t} equals the incremental table" \
      cmp -s <(sort "${OUT}/r7b-scd2-${t}.tsv") <(sort "${OUT}/r8-scd2-${t}.tsv")
  done

  ODP_BIOGUARDIA_SCALE=1 land 2026-10-16 1
  refresh r9 && compare r9 r8
}

FAILURES=0
case "${1:-all}" in
  generate) generate ;;
  early) early ;;
  finance) finance ;;
  dag) dag ;;
  late) late ;;
  rest) rest ;;
  all) generate; finance; early; dag; late ;;
  *) echo "usage: $0 all|generate|finance|early|dag|late|rest" >&2; exit 2 ;;
esac
log "failures: ${FAILURES}"
exit $(( FAILURES > 0 ))

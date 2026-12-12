#!/usr/bin/env bash
# ODP-149 live evidence: BioGuardia Silver on this checkout's own stack.
#
#   scripts/odp_149_silver_check.sh all|generate|rounds|continue|rebuild|scale1
#
# generate  Writes drops 2026-10-01..08 and 2026-10-12 to the landing bucket
#           (scale 0.1, seed 7, schema 2 from 2026-10-04). Seed 7 gives
#           2026-10-01 a version 2 and makes 2026-10-12 a defect day.
# rounds    Lands drops in this order and runs bronze, bronze-checks, silver,
#           silver-checks and storage after each round:
#             r1 10-01 v1 | r2 10-02, 10-03 | r3 10-04, 10-05 (schema 2)
#             r4 10-01 v2, late, after newer dates | r5 10-06, 10-07
#             r6 nothing new (no Silver table may get a new version)
#             10-12 is rejected at landing (a missing file), so no round
#             r7 10-08, with the Silver step killed mid-MERGE under a Trino
#                reader loop, then the same refresh again
#           After each round: the Silver count against an independent Trino
#           reference over Bronze (scripts/odp_149_reference.py), one row per
#           key in every append table, changed days, scans, storage.
# continue  For a stack whose r1 and r2 ran before the manifest key changed
#           to (export_date, table): rebuilds the drop tables (label rekey),
#           then rounds from r3, without r4 (10-01 v2 landed in r2 through
#           the lander's lookback, before rounds passed --lookback-days 0).
# rebuild   Fingerprints every Silver table, rebuilds the drop tables from the
#           executions in force (--full-rebuild, BioGuardia sources only: this
#           stack holds no other source), and compares the fingerprints.
# scale1    One scale-1 drop (10-09) for the MERGE durations.
#
# Output is names, counts, sizes, checksums and durations, never row values.
# Logs go to .local/odp-149/.
set -u
cd "$(dirname "${BASH_SOURCE[0]}")/.."
OUT=".local/odp-149"
mkdir -p "${OUT}"
# shellcheck source=scripts/lib/live_check.sh
. scripts/lib/live_check.sh

export ODP_BIOGUARDIA_SEED=7
export ODP_BIOGUARDIA_SCALE="${SCALE:-0.1}"
export ODP_BIOGUARDIA_SCHEMA_V2_FROM=2026-10-04
export ODP_BIOGUARDIA_HISTORY_START=2026-09-24
RUN=("${COMPOSE[@]}" --profile lakehouse run --rm -T spark)
# The lander reads the landing bucket, which the spark service does not set.
LAND=("${COMPOSE[@]}" --profile lakehouse run --rm -T -e ODP_LANDING_BUCKET spark)
REFERENCE="${OUT}/reference.tsv"
SUMMARY="${OUT}/summary.tsv"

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
land() {  # land <date> <version>: lands ops (that version) and finance (v1)
  # --lookback-days 0: a version 2 lands only in its own round, not with the
  # next date's landing.
  local d="$1" v="$2"
  timed "land-${d}-v${v}-ops" "${LAND[@]}" python -m open_data_platform.ingestion.bioguardia.landing \
    land --source bioguardia_ops --export-date "${d}" --export-version "${v}" \
    --lookback-days 0 --no-coverage || return 1
  [[ "${v}" == 1 ]] || return 0
  timed "land-${d}-v1-finance" "${LAND[@]}" python -m open_data_platform.ingestion.bioguardia.landing \
    land --source bioguardia_finance --export-date "${d}" --export-version 1 \
    --lookback-days 0 --no-coverage
}
refresh() {  # refresh <label>
  local s
  for s in bronze bronze-checks silver silver-checks storage; do
    step "$1" "${s}" || { log "FAIL $1 ${s}"; FAILURES=$((FAILURES + 1)); return 1; }
  done
}
silver_versions() {
  pgq "${CATALOG_DB}" "SELECT table_name, metadata_location FROM iceberg_tables WHERE table_namespace = 'silver' AND table_name LIKE 'bioguardia%' ORDER BY 1"
}
statements() { uv run python scripts/odp_149_reference.py; }

report() {  # report <label>
  local label="$1" kind name sql row mismatched=0 dup=0 references=0 keyed=0
  log "== ${label}"
  if [[ -f "${OUT}/${label}-silver.out" ]]; then
    grep -E "^silver bioguardia" "${OUT}/${label}-silver.out" \
      | awk '{print $3, $4}' | sort | uniq -c | sed 's/^/    writes /' | tee -a "${OUT}/${SCENARIO}.log"
    grep -cE "^spark silver: bioguardia" "${OUT}/${label}-silver.out" \
      | sed 's/^/    spark scripts /' | tee -a "${OUT}/${SCENARIO}.log"
  fi
  # trino runs `docker compose exec`, which would read the loop's stdin.
  while IFS=$'\t' read -r kind name sql; do
    case "${kind}" in
      reference)
        references=$((references + 1))
        row="$(trino "${sql}" < /dev/null | tr -d '"')"
        printf '%s\t%s\n' "${label}" "${row}" >> "${REFERENCE}"
        awk -F'\t' 'NF == 3 && $2 == $3 {ok = 1} END {exit !ok}' <<< "${row}" || { mismatched=$((mismatched + 1)); log "    reference mismatch ${name} ${row}"; }
        ;;
      keys)
        keyed=$((keyed + 1))
        row="$(trino "${sql}" < /dev/null | tr -d '"')"
        awk -F'\t' 'NF == 2 && $1 == $2 {ok = 1} END {exit !ok}' <<< "${row}" || { dup=$((dup + 1)); log "    duplicate keys ${name} ${row}"; }
        ;;
    esac
  done < <(statements)
  check "${label}: every Silver count equals the Bronze reference (${references} tables)" \
    test "${mismatched}" -eq 0 -a "${references}" -eq 25
  check "${label}: every append table has one row per key (${keyed} tables)" \
    test "${dup}" -eq 0 -a "${keyed}" -eq 12
  log "    changed days: $(trino "SELECT scope, count(*), count(DISTINCT dataset) FROM iceberg.silver_audit.changed_days WHERE run_label = '${label}' GROUP BY scope" | tr '\n' ' ')"
  log "    silver scans: $(pgq "${CATALOG_DB}" "SELECT sum(scanned_files), sum(skipped_files), sum(added_files), sum(removed_files), sum(added_rows) FROM lakehouse_state.table_io WHERE run_label = '${label}' AND layer = 'silver' AND source_id LIKE 'bioguardia%'")"
  row="$(pgq "${CATALOG_DB}" "SELECT sum(stored_bytes), sum(total_records), sum(data_files), sum(delete_files), round(sum(stored_bytes)::numeric / nullif(sum(total_records), 0), 1) FROM lakehouse_state.storage_bytes WHERE run_label = '${label}' AND namespace = 'silver' AND table_name LIKE 'bioguardia%'")"
  log "    silver storage (bytes records data_files delete_files bytes/record): ${row}"
  printf '%s\t%s\n' "${label}" "${row}" >> "${SUMMARY}"
  log "    seconds per silver dataset (max, sum): $(pgq "${CATALOG_DB}" "SELECT max(seconds), sum(seconds) FROM lakehouse_state.dataset_runs WHERE run_label = '${label}' AND layer = 'silver' AND source_id LIKE 'bioguardia%'")"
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
  local ranges=("$@")
  (( ${#ranges[@]} )) || ranges=("2026-10-01 2026-10-08" "2026-10-12 2026-10-12")
  for range in "${ranges[@]}"; do
    set -- ${range}
    timed "generate-$1" uv run python -m open_data_platform.simulators.bioguardia \
      export generate --start "$1" --end "$2" --source all --workers 4 \
      || { log "FAIL generate $1"; FAILURES=$((FAILURES + 1)); }
  done
}

round() {  # round <label> <date:version>...
  local label="$1"; shift
  local item
  for item in "$@"; do land "${item%%:*}" "${item##*:}" || { log "FAIL land ${item}"; FAILURES=$((FAILURES + 1)); }; done
  refresh "${label}" && report "${label}"
}

defect_day() {  # 10-12 has a missing file: the lander rejects it (exit 77)
  local rc
  "${LAND[@]}" python -m open_data_platform.ingestion.bioguardia.landing \
    land --source bioguardia_ops --export-date 2026-10-12 --export-version 1 --lookback-days 0 --no-coverage \
    > "${OUT}/land-2026-10-12-v1-ops.out" 2>&1
  rc=$?
  check "10-12 (missing file) is rejected at landing: rc=${rc}" test "${rc}" -eq 77
}

kill_round() {  # 10-08: kill the Silver step mid-MERGE, read Silver meanwhile, re-run
  local label="r7" pid waited=0 reads=0 failed=0 table="iceberg.silver.bioguardia_ops__acoustic_detections"
  land 2026-10-08 1
  step "${label}" bronze && step "${label}" bronze-checks || return 1
  "${RUN[@]}" python -m open_data_platform.lakehouse.medallion_build silver --run-label "${label}" \
    > "${OUT}/${label}-killed-silver.out" 2>&1 &
  pid=$!
  until grep -q "^spark silver: bioguardia_ops__incidents" "${OUT}/${label}-killed-silver.out" 2>/dev/null; do
    sleep 1; waited=$((waited + 1)); (( waited > 900 )) && break
    kill -0 "${pid}" 2>/dev/null || break
  done
  sleep 8
  for _ in $(seq 1 5); do
    reads=$((reads + 1)); trino "SELECT count(*) FROM ${table}" > /dev/null || failed=$((failed + 1))
  done
  docker ps --filter "label=com.docker.compose.service=spark" --format '{{.Names}}' | grep -- '-run-' | xargs -r docker kill > /dev/null
  wait "${pid}"
  log "  killed silver step after ${waited}s: rc=$? ($(grep -c '^spark silver:' "${OUT}/${label}-killed-silver.out") scripts started)"
  for _ in $(seq 1 5); do
    reads=$((reads + 1)); trino "SELECT count(*) FROM ${table}" > /dev/null || failed=$((failed + 1))
  done
  check "Trino reads Silver during and after the kill (${reads} reads)" test "${failed}" -eq 0
  log "  pending silver after the kill: $(pgq "${CATALOG_DB}" "SELECT count(*) FROM lakehouse_state.pending_layers WHERE layer = 'silver' AND source_id LIKE 'bioguardia%'")"
  for s in silver silver-checks storage; do step "${label}" "${s}" || { log "FAIL ${label} ${s}"; FAILURES=$((FAILURES + 1)); return 1; }; done
  report "${label}"
}

rounds() {  # rounds [continue]
  SCENARIO=rounds
  if [[ "${1:-}" == continue ]]; then
    # A stack whose r1 and r2 ran before the manifest key changed (and whose
    # r2 landed 10-01 v2 through the lander's lookback): rebuild the drop
    # tables once, then go on from r3 without r4.
    log "continue: rekey, then r3"
    full_rebuild rekey || return 1
    step rekey storage
    report rekey
  else
    : > "${REFERENCE}"; : > "${SUMMARY}"
    step setup ensure-catalog
    round r1 2026-10-01:1
    log "  power_source before schema 2: $(trino "SELECT count(*), count(power_source) FROM iceberg.silver.bioguardia_ops__devices" | tr '\n' ' ')"
    round r2 2026-10-02:1 2026-10-03:1
  fi
  round r3 2026-10-04:1 2026-10-05:1
  log "  power_source from schema 2: $(trino "SELECT count(*), count(power_source) FROM iceberg.silver.bioguardia_ops__devices" | tr '\n' ' ')"
  if [[ "${1:-}" != continue ]]; then
    round r4 2026-10-01:2
    check "r4: the late version 2 recorded its day 2026-10-01 as changed" \
      test "$(trino "SELECT count(*) FROM iceberg.silver_audit.changed_days WHERE run_label = 'r4' AND event_day = DATE '2026-10-01'" | tr -d '"')" -gt 0
  fi
  log "  superseded rows left: $(trino "SELECT count(*) FROM iceberg.silver.bioguardia_ops__acoustic_detections WHERE execution_id = '2026-10-01-v1'" | tr -d '"') detections of 2026-10-01-v1"
  round r5 2026-10-06:1 2026-10-07:1
  silver_versions > "${OUT}/r6-before.txt"
  refresh r6
  silver_versions > "${OUT}/r6-after.txt"
  check "r6: nothing new, no Silver table gets a new version" diff -q "${OUT}/r6-before.txt" "${OUT}/r6-after.txt"
  check "r6: no Silver Spark script ran" test "$(grep -c '^spark silver:' "${OUT}/r6-silver.out")" -eq 0
  defect_day
  kill_round
}

fingerprints() {  # fingerprints <file>
  local kind name sql
  while IFS=$'\t' read -r kind name sql; do
    [[ "${kind}" == fingerprint ]] && trino "${sql}" < /dev/null | tr -d '"'
  done < <(statements) > "$1"
}

full_rebuild() {  # full_rebuild <label>: --full-rebuild of the BioGuardia drop tables, then checks
  # This stack holds BioGuardia only, so the rebuild covers its sources.
  timed "$1-silver" "${RUN[@]}" python -c '
import sys
from open_data_platform.lakehouse import medallion_build
from open_data_platform.lakehouse.silver import cli

selected = cli.selected_entries
cli.selected_entries = lambda **kw: tuple(
    e for e in selected(**kw) if e[0].source_id.startswith("bioguardia_")
)
sys.exit(medallion_build.main(["silver", "--run-label", sys.argv[1], "--full-rebuild"]))
' "$1" || { log "FAIL $1"; FAILURES=$((FAILURES + 1)); return 1; }
  step "$1" silver-checks || { log "FAIL $1 checks"; FAILURES=$((FAILURES + 1)); return 1; }
}

rebuild() {
  SCENARIO=rebuild
  fingerprints "${OUT}/fingerprint-incremental.tsv"
  full_rebuild rebuild
  fingerprints "${OUT}/fingerprint-rebuild.tsv"
  check "every table fingerprinted: $(wc -l < "${OUT}/fingerprint-rebuild.tsv") of 25" \
    test "$(wc -l < "${OUT}/fingerprint-incremental.tsv")" -eq 25 -a "$(wc -l < "${OUT}/fingerprint-rebuild.tsv")" -eq 25
  check "the rebuild equals the incremental tables (count and checksum of every column)" \
    diff -q "${OUT}/fingerprint-incremental.tsv" "${OUT}/fingerprint-rebuild.tsv"
}

scale1() {
  SCENARIO=scale1
  ODP_BIOGUARDIA_SCALE=1 timed generate-scale1 uv run python -m open_data_platform.simulators.bioguardia \
    export generate --start 2026-10-09 --end 2026-10-09 --source all --workers 4 || return 1
  round r8 2026-10-09:1
}

case "${1:-all}" in
  generate) shift; generate "$@" ;;  # generate ["<start> <end>"...]
  rounds) rounds ;;
  continue) rounds continue ;;
  report) SCENARIO=report; report "${2:-now}" ;;  # the checks of a report on the current tables
  rebuild) rebuild ;;
  scale1) scale1 ;;
  all) generate; rounds; rebuild; scale1 ;;
  *) echo "usage: $0 all|generate|rounds|continue|rebuild|scale1" >&2; exit 2 ;;
esac
log "failures: ${FAILURES}"
[[ "${FAILURES}" -eq 0 ]]

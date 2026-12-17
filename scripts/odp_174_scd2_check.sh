#!/usr/bin/env bash
# ODP-174 live evidence: the SCD Type 2 writer on this checkout's own stack.
#
#   scripts/odp_174_scd2_check.sh all|generate|rounds
#
# generate  Writes drops 2026-10-01..05 to the landing bucket (scale 0.1,
#           seed 7, schema 2 from 2026-10-04). Seed 7 gives 10-01 a version 2.
# rounds    r1 lands 10-01 v1 and v2, 10-02 and 10-03, runs bronze,
#              bronze-checks and silver-scd2 (version 1 of 10-01 is
#              superseded before any SCD2 run, so only version 2 applies);
#           r2 lands 10-04 and 10-05 (schema 2: power_source arrives), then
#              the same steps;
#           r3 nothing new: silver-scd2 again (no table may get a commit);
#           r4 silver-scd2 --full-rebuild.
#           After r1, r2 and r4 every table is compared with the independent
#           reference over every Bronze snapshot in force
#           (scripts/odp_174_scd2_reference.py); after each round, the job's
#           counts and duration, and each table's files, records and bytes.
#
# Output is names, counts, sizes and durations, never row values.
# Logs and extracts go to .local/odp-174/.
set -u
cd "$(dirname "${BASH_SOURCE[0]}")/.."
OUT=".local/odp-174"
mkdir -p "${OUT}"
# shellcheck source=scripts/lib/live_check.sh
. scripts/lib/live_check.sh

export ODP_BIOGUARDIA_SEED=7
export ODP_BIOGUARDIA_SCALE="${SCALE:-0.1}"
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
land() {  # land <date> <version>: the ops drop of that version
  local d="$1" v="$2"
  timed "land-${d}-v${v}" "${LAND[@]}" python -m open_data_platform.ingestion.bioguardia.landing \
    land --source bioguardia_ops --export-date "${d}" --export-version "${v}" \
    --lookback-days 0 --no-coverage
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
  timed "generate" uv run python -m open_data_platform.simulators.bioguardia \
    export generate --start 2026-10-01 --end 2026-10-05 --source ops --workers 4 \
    || { log "FAIL generate"; FAILURES=$((FAILURES + 1)); }
}

job() {  # job <label>: the job's per-table counts and seconds
  grep -E '^\{' "${OUT}/$1-silver-scd2.out" | uv run python -c '
import json, sys
for line in sys.stdin:
    r = json.loads(line)
    print("   ", r["dataset"], "steps", len(r["steps"]), "behind", len(r["behind"]),
          "keys", r.get("keys", {}).get("driver_keys", 0), "written", r.get("versions_written", 0),
          "deleted", r.get("versions_deleted", 0), "commit", r.get("commit", False),
          "seconds", r["seconds"])
' | tee -a "${OUT}/${SCENARIO}.log"
}

sizes() {  # sizes <label>: files, delete files, records and bytes per table
  local t
  for t in "${TABLES[@]}"; do
    log "    ${t}: $(trino "SELECT count(*), count_if(content <> 0), sum(record_count), sum(file_size_in_bytes) FROM iceberg.silver.\"bioguardia_ops__${t}_scd2\$files\"" | tr '\t' ' ') (files delete_files records bytes); snapshots $(trino "SELECT count(*) FROM iceberg.silver.\"bioguardia_ops__${t}_scd2\$snapshots\"")"
  done
}

compare() {  # compare <label>
  uv run python scripts/odp_174_scd2_reference.py --label "$1" --out "${OUT}" \
    > "${OUT}/$1-reference.out" 2>&1
  local rc=$?
  tee -a "${OUT}/${SCENARIO}.log" < "${OUT}/$1-reference.out"
  check "$1: every SCD2 table equals the reference" test "${rc}" -eq 0
}

round() {  # round <label> [flags] : bronze, bronze-checks, silver-scd2
  local label="$1"; shift
  step "${label}" bronze && step "${label}" bronze-checks \
    || { log "FAIL ${label} bronze"; FAILURES=$((FAILURES + 1)); return 1; }
  step "${label}" silver-scd2 "$@" || { log "FAIL ${label} silver-scd2"; FAILURES=$((FAILURES + 1)); }
  job "${label}"
  sizes "${label}"
}

rounds() {
  SCENARIO=rounds
  local d
  for d in 2026-10-01:1 2026-10-01:2 2026-10-02:1 2026-10-03:1; do land "${d%%:*}" "${d##*:}"; done
  round r1 && compare r1
  for d in 2026-10-04 2026-10-05; do land "${d}" 1; done
  round r2 && compare r2
  step r3 silver-scd2; job r3; sizes r3
  check "r3: nothing new commits nothing" \
    test "$(grep -c '"commit": true' "${OUT}/r3-silver-scd2.out")" -eq 0
  step r4 silver-scd2 --full-rebuild; job r4; sizes r4
  compare r4
}

FAILURES=0
case "${1:-all}" in
  generate) generate ;;
  rounds) rounds ;;
  all) generate; rounds ;;
  *) echo "usage: $0 all|generate|rounds" >&2; exit 2 ;;
esac
log "failures: ${FAILURES}"
exit $(( FAILURES > 0 ))

#!/usr/bin/env bash
# ODP-158 live evidence: malformed BioGuardia timestamps become type_mismatch
# findings, on this checkout's stack (fresh volumes, scale 0.1, seed 7).
#
#   scripts/odp_158_timestamp_check.sh before|after|noop
#
# before  Run on the code before the change: lands 2026-10-01 (v1, then v2) and
#         10-02, builds through Gold, and saves every BioGuardia Gold table to
#         iceberg.odp158_check.
# after   Run on the changed code, same volumes: follows the existing-Silver
#         procedure in docs/architecture/silver-layer.md (land each date again,
#         full rebuild, R1 full refresh), then checks the planted rows, the
#         findings and every mart against the saved tables. The rebuild covers
#         the BioGuardia tables only: this stack has no other source's raw data.
# noop    A refresh with nothing new: no Iceberg table gets a new version.
#
# Output is names, counts and durations, never keys or row values.
set -u
cd "$(dirname "${BASH_SOURCE[0]}")/.."
OUT=".local/odp-158"
mkdir -p "${OUT}"
# shellcheck source=scripts/lib/live_check.sh
. scripts/lib/live_check.sh

export ODP_BIOGUARDIA_SEED=7 ODP_BIOGUARDIA_SCALE=0.1
export ODP_BIOGUARDIA_SCHEMA_V2_FROM=2026-10-04 ODP_BIOGUARDIA_HISTORY_START=2026-09-24
RUN=("${COMPOSE[@]}" --profile lakehouse run --rm -T)
C="iceberg.odp158_check"
BG="path:models/bioguardia_shared path:models/bioguardia_biodiversity path:models/bioguardia_operations path:models/bioguardia_restoration path:models/bioguardia_reconciliation"
NO_EXTRAS="--exclude tag:reconciliation test_type:unit"
q() { trino "$1" < /dev/null | tr -d '"'; }

timed() {  # timed <name> <command...>; logs rc and seconds
  local name="$1" start rc; shift
  start=$(date +%s)
  "$@" > "${OUT}/${name}.out" 2>&1; rc=$?
  log "${name}: rc=${rc} seconds=$(( $(date +%s) - start ))"
  return "${rc}"
}
must() { "$@" || { log "FAIL $2 stopped the round"; log "failures: $((FAILURES + 1))"; exit 1; }; }
step() {  # step <label> <medallion step> [flags...]
  local label="$1" name="$2"; shift 2
  must timed "${label}-${name}" "${RUN[@]}" spark python -m open_data_platform.lakehouse.medallion_build \
    "${name}" --run-label "${label}" "$@"
}
rebuild() {  # rebuild <medallion step>, over the BioGuardia tables only
  "${RUN[@]}" spark python - "$1" --run-label after --full-rebuild < scripts/odp_158_bioguardia_rebuild.py
}
land() {  # land <label> <source> <date> [flags...]
  local label="$1" source="$2" day="$3"; shift 3
  must timed "${label}-land-${source}-${day}${2:+-v$2}" "${RUN[@]}" -e ODP_LANDING_BUCKET spark \
    python -m open_data_platform.ingestion.bioguardia.landing land --source "${source}" \
    --export-date "${day}" --lookback-days 0 "$@"
}
dbt() {  # dbt <name> <dbt arguments>
  timed "$1" "${RUN[@]}" --entrypoint bash spark -c \
    "python -m open_data_platform.lakehouse.dbt_exec $2 --project-dir /opt/odp/repo/dbt --profiles-dir /opt/odp/repo/dbt --target-path /tmp/dbt-target --log-path /tmp/dbt-logs"
}
dbt_checks() {  # dbt_checks <label>
  local m unit="" recon=""
  for m in ${BG}; do unit+="test_type:unit,${m} "; recon+="${m/models/tests/reconciliation} "; done
  check "$1: dbt reconciliation tests pass" dbt "$1-dbt-reconcile" "test --select ${recon}"
  check "$1: dbt unit tests pass" dbt "$1-dbt-unit" "test --select ${unit}"
}
gold_tables() { q "SELECT table_schema || '.' || table_name FROM iceberg.information_schema.tables WHERE table_schema LIKE 'bioguardia\_%' ESCAPE '\' ORDER BY 1"; }
reasons() { q "SELECT array_join(array_agg(k || '=' || cast(n AS varchar) ORDER BY k), ' ') FROM (SELECT issue_class || ':' || reason || ':' || field AS k, count(*) AS n FROM $1 GROUP BY 1)"; }
planted() { check "$1: $2" timed "$1-planted" uv run python scripts/odp_158_planted_compare.py "$1"; while IFS= read -r l; do log "    ${l}"; done < "${OUT}/$1-planted.out"; }

before() {
  local s t
  must timed setup make up
  must timed ivy make spark-ivy-warm
  must timed buckets uv run python -c '
import os
from open_data_platform.object_storage import client_from_env, ensure_bucket
for name in ("LANDING", "EVALUATION", "RAW", "WAREHOUSE"):
    ensure_bucket(client_from_env(os.environ), os.environ[f"ODP_{name}_BUCKET"])
'
  must timed generate uv run python -m open_data_platform.simulators.bioguardia \
    export generate --start 2026-10-01 --end 2026-10-02 --source all --workers 4
  land before bioguardia_ops 2026-10-01 --export-version 1
  land before bioguardia_ops 2026-10-01 --export-version 2
  land before bioguardia_ops 2026-10-02 --export-version 1
  land before bioguardia_finance 2026-10-01 --export-version 1
  land before bioguardia_finance 2026-10-02 --export-version 1
  step before ensure-catalog
  must timed trino "${COMPOSE[@]}" --profile lakehouse up -d --wait trino
  for s in bronze bronze-checks silver silver-scd2 silver-checks stage-quarantine dbt-build; do step before "${s}"; done
  q "CREATE SCHEMA IF NOT EXISTS ${C}" > /dev/null
  for t in $(gold_tables); do q "CREATE OR REPLACE TABLE ${C}.${t#*.} AS SELECT * FROM iceberg.${t}" > /dev/null; done
  s="$(gold_tables | wc -l)"
  check "before: every Gold table is saved (${s})" test "${s}" -gt 0 -a "${s}" = "$(q "SHOW TABLES FROM ${C}" | wc -l)"
  planted before "every planted malformed row is unparsed and unflagged"
}

same_marts() {  # same_marts <label>: every saved Gold table but the findings
  local t row tables
  tables="$(gold_tables | grep -v quality_findings)"
  check "$1: there are marts to compare" test -n "${tables}"
  for t in ${tables}; do
    row="$(q "SELECT (SELECT count(*) FROM (SELECT * FROM iceberg.${t} EXCEPT ALL SELECT * FROM ${C}.${t#*.})) + (SELECT count(*) FROM (SELECT * FROM ${C}.${t#*.} EXCEPT ALL SELECT * FROM iceberg.${t})), (SELECT count(*) FROM ${C}.${t#*.})")"
    check "$1: ${t} is unchanged (${row#*$'\t'} rows, ${row%$'\t'*} differ)" test "${row%$'\t'*}" = 0
  done
}

after() {
  local s d f
  for d in 2026-10-01 2026-10-02; do
    land after bioguardia_ops "${d}"
    land after bioguardia_finance "${d}"
  done
  for s in bronze silver silver-scd2 stage-quarantine; do
    must timed "after-${s}" rebuild "${s}"
    [[ "${s}" == bronze ]] && step after bronze-checks
    [[ "${s}" == silver-scd2 ]] && step after silver-checks
  done
  step after dbt-build
  must dbt after-dbt-r1 "build --full-refresh --select path:models/bioguardia_reconciliation ${NO_EXTRAS}"
  planted after "each planted malformed row is flagged with one type_mismatch finding"
  for f in biodiversity operations restoration; do
    log "    ${f} findings before: $(reasons "${C}.fct_bioguardia_${f}_quality_findings")"
    log "    ${f} findings after: $(reasons "iceberg.bioguardia_${f}.fct_bioguardia_${f}_quality_findings")"
  done
  same_marts after
  dbt_checks after
}

noop() {
  local s
  catalog_versions > "${OUT}/noop-before.txt"
  for s in bronze bronze-checks silver silver-scd2 silver-checks stage-quarantine dbt-build; do step noop "${s}"; done
  catalog_versions > "${OUT}/noop-after.txt"
  check "noop: the catalog lists tables" test -s "${OUT}/noop-after.txt"
  check "noop: no table gets a new version ($(wc -l < "${OUT}/noop-after.txt") tables)" \
    cmp -s "${OUT}/noop-before.txt" "${OUT}/noop-after.txt"
}

SCENARIO="${1:-}"
case "${SCENARIO}" in
  before|after|noop) log "== ${SCENARIO} on $(git rev-parse --short HEAD)"; "${SCENARIO}" ;;
  *) echo "usage: $0 before|after|noop" >&2; exit 2 ;;
esac
log "failures: ${FAILURES}"
exit $(( FAILURES > 0 ))

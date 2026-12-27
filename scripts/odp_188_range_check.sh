#!/usr/bin/env bash
# ODP-188 live evidence: BioGuardia values outside their valid range become
# out_of_range findings, on this checkout's stack (fresh volumes, scale 0.1,
# seed 7).
#
#   git restore --source origin/main -- config dbt src   # the code before
#   scripts/odp_188_range_check.sh before
#   git restore --source HEAD -- config dbt src          # the changed code
#   scripts/odp_188_range_check.sh after|noop|superseded
#
# before  Lands 2026-10-01 (v1, then v2), 11-18 and 12-04, builds through Gold,
#         and saves every BioGuardia Gold table to iceberg.odp188_check.
# after   Same volumes: follows "Landing a drop again" in
#         docs/architecture/silver-layer.md, then checks the planted rows, the
#         findings and every mart against the saved tables.
# noop    Lands 12-04 again (every sidecar keeps its ETag), then a refresh with
#         nothing new: no Iceberg table gets a new version.
#
# superseded  Lands 10-01 v1 again: its findings are staged and Gold ignores them.
#
# Output is names, counts and durations, never keys or row values.
#
# CHECK_ISSUE, CHECK_DATES and CHECK_COMPARE run the same rounds for another
# landing rule (scripts/odp_189_reference_check.sh). The first date lands v1 and v2.
# CHECK_PLANT is a script that edits the generated drops before they land
# (scripts/odp_196_date_check.sh).
set -u
cd "$(dirname "${BASH_SOURCE[0]}")/.."
ISSUE="${CHECK_ISSUE:-188}"
read -ra DATES <<< "${CHECK_DATES:-2026-10-01 2026-11-18 2026-12-04}"
COMPARE="${CHECK_COMPARE:-scripts/odp_188_planted_compare.py}"
PLANT="${CHECK_PLANT:-}"
LAST="${DATES[-1]}"
OUT=".local/odp-${ISSUE}"
mkdir -p "${OUT}"
# shellcheck source=scripts/lib/live_check.sh
. scripts/lib/live_check.sh

export ODP_BIOGUARDIA_SEED=7 ODP_BIOGUARDIA_SCALE=0.1
export ODP_BIOGUARDIA_SCHEMA_V2_FROM=2026-10-04 ODP_BIOGUARDIA_HISTORY_START=2026-09-24
RUN=("${COMPOSE[@]}" --profile lakehouse run --rm -T)
C="iceberg.odp${ISSUE}_check"
BG="path:models/bioguardia_shared path:models/bioguardia_biodiversity path:models/bioguardia_operations path:models/bioguardia_restoration path:models/bioguardia_reconciliation"
q() { trino "$1" < /dev/null | tr -d '"'; }

timed() {  # timed <name> <command...>; logs rc and seconds
  local name="$1" start rc; shift
  start=$(date +%s)
  "$@" > "${OUT}/${name}.out" 2>&1; rc=$?
  log "${name}: rc=${rc} seconds=$(( $(date +%s) - start ))"
  return "${rc}"
}
must() { "$@" || { log "FAIL $2 stopped the round"; log "failures: $((FAILURES + 1))"; exit 1; }; }
step() {  # step <label> <medallion step>
  must timed "$1-$2" "${RUN[@]}" spark python -m open_data_platform.lakehouse.medallion_build "$2" --run-label "$1"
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
gold_tables() { q "SELECT table_schema || '.' || table_name FROM iceberg.information_schema.tables WHERE table_schema LIKE 'bioguardia\_%' ESCAPE '\' ORDER BY 1"; }
planted() { check "$1: listed values" timed "$1-compare" uv run python "${COMPARE}" "$1"; while IFS= read -r l; do log "    ${l}"; done < "${OUT}/$1-compare.out"; }
sidecars() {  # every BioGuardia sidecar: key and ETag
  uv run python -c '
import os
from open_data_platform.object_storage import client_from_env
pages = client_from_env(os.environ).get_paginator("list_objects_v2")
for page in pages.paginate(Bucket=os.environ["ODP_RAW_BUCKET"], Prefix="quarantine/bioguardia_"):
    for item in page.get("Contents", []):
        print(item["Key"], item["ETag"])
'
}

before() {
  local s t d
  must timed setup make up
  must timed ivy make spark-ivy-warm
  must timed buckets uv run python -c '
import os
from open_data_platform.object_storage import client_from_env, ensure_bucket
for name in ("LANDING", "EVALUATION", "RAW", "WAREHOUSE"):
    ensure_bucket(client_from_env(os.environ), os.environ[f"ODP_{name}_BUCKET"])
'
  for d in "${DATES[@]}"; do
    must timed "generate-${d}" uv run python -m open_data_platform.simulators.bioguardia \
      export generate --start "${d}" --end "${d}" --source all --workers 4
  done
  # shellcheck disable=SC2086
  [[ -z "${PLANT}" ]] || must timed write-dates uv run python ${PLANT}
  land before bioguardia_ops "${DATES[0]}" --export-version 1
  land before bioguardia_ops "${DATES[0]}" --export-version 2
  for d in "${DATES[@]:1}"; do land before bioguardia_ops "${d}" --export-version 1; done
  for d in "${DATES[@]}"; do land before bioguardia_finance "${d}" --export-version 1; done
  step before ensure-catalog
  must timed trino "${COMPOSE[@]}" --profile lakehouse up -d --wait trino
  for s in bronze bronze-checks silver silver-scd2 silver-checks stage-quarantine dbt-build; do step before "${s}"; done
  q "CREATE SCHEMA IF NOT EXISTS ${C}" > /dev/null
  for t in $(gold_tables); do q "CREATE OR REPLACE TABLE ${C}.${t#*.} AS SELECT * FROM iceberg.${t}" > /dev/null; done
  s="$(gold_tables | wc -l)"
  check "before: every Gold table is saved (${s})" test "${s}" -gt 0 -a "${s}" = "$(q "SHOW TABLES FROM ${C}" | wc -l)"
  planted before
}

same_marts() {  # every saved Gold table but the quality findings
  local t row tables
  tables="$(gold_tables | grep -v quality_findings)"
  check "after: there are marts to compare" test -n "${tables}"
  for t in ${tables}; do
    row="$(q "SELECT (SELECT count(*) FROM (SELECT * FROM iceberg.${t} EXCEPT ALL SELECT * FROM ${C}.${t#*.})) + (SELECT count(*) FROM (SELECT * FROM ${C}.${t#*.} EXCEPT ALL SELECT * FROM iceberg.${t})), (SELECT count(*) FROM ${C}.${t#*.})")"
    check "after: ${t} is unchanged (${row#*$'\t'} rows, ${row%$'\t'*} differ)" test "${row%$'\t'*}" = 0
  done
}

after() {
  local s d m unit="" recon=""
  for d in "${DATES[@]}"; do
    land after bioguardia_ops "${d}"
    land after bioguardia_finance "${d}"
  done
  for s in bronze silver silver-scd2 stage-quarantine; do
    must timed "after-${s}" rebuild "${s}"
    [[ "${s}" == bronze ]] && step after bronze-checks
    [[ "${s}" == silver-scd2 ]] && step after silver-checks
  done
  step after dbt-build
  must dbt after-dbt-r1 "build --full-refresh --select path:models/bioguardia_reconciliation --exclude tag:reconciliation test_type:unit"
  planted after
  same_marts
  for m in ${BG}; do unit+="test_type:unit,${m} "; recon+="${m/models/tests/reconciliation} "; done
  check "after: dbt reconciliation tests pass" dbt after-dbt-reconcile "test --select ${recon}"
  check "after: dbt unit tests pass" dbt after-dbt-unit "test --select ${unit}"
}

noop() {
  local s
  sidecars > "${OUT}/sidecars-before.txt"
  land noop bioguardia_ops "${LAST}"
  sidecars > "${OUT}/sidecars-after.txt"
  check "noop: there are sidecars" test -s "${OUT}/sidecars-after.txt"
  check "noop: ${LAST} landed again keeps every sidecar ($(wc -l < "${OUT}/sidecars-after.txt"))" \
    cmp -s "${OUT}/sidecars-before.txt" "${OUT}/sidecars-after.txt"
  catalog_versions > "${OUT}/noop-before.txt"
  for s in bronze bronze-checks silver silver-scd2 silver-checks stage-quarantine dbt-build; do step noop "${s}"; done
  catalog_versions > "${OUT}/noop-after.txt"
  check "noop: the catalog lists tables" test -s "${OUT}/noop-after.txt"
  check "noop: no table gets a new version ($(wc -l < "${OUT}/noop-after.txt") tables)" \
    cmp -s "${OUT}/noop-before.txt" "${OUT}/noop-after.txt"
}

superseded() {  # a refresh skips staging and Gold here (nothing is pending), so rebuild them
  local a models=""
  land superseded bioguardia_ops "${DATES[0]}" --export-version 1
  must timed superseded-stage-quarantine rebuild stage-quarantine
  for a in biodiversity operations restoration shared; do models+="fct_bioguardia_${a}_quality_findings "; done
  must dbt superseded-dbt-findings "build --select ${models} --exclude tag:reconciliation test_type:unit"
  planted superseded
}

SCENARIO="${1:-}"
case "${SCENARIO}" in
  before) CODE=origin/main ;;
  after|noop|superseded) CODE=HEAD ;;
  *) echo "usage: $0 before|after|noop|superseded" >&2; exit 2 ;;
esac
log "== ${SCENARIO} with the pipeline code of ${CODE} ($(git rev-parse --short "${CODE}"))"
check "${SCENARIO}: config, dbt and src are those of ${CODE}" git diff --quiet "${CODE}" -- config dbt src
(( FAILURES == 0 )) && "${SCENARIO}"
log "failures: ${FAILURES}"
exit $(( FAILURES > 0 ))

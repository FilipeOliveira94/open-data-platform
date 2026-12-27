#!/usr/bin/env bash
# ODP-147 live evidence: Gold refresh per source.
#
# Each scenario compares the Iceberg metadata location of every table in the
# JDBC catalog before and after, and reports which tables got a new version.
# Output is table names, counts, step results and durations, never row values.
#
#   seed  Land every batch source the Gold models read on this checkout's own
#         Compose volumes, then one incremental refresh (every dataset is new).
#         Olist reads the CSVs staged in data/raw (no download). IBGE and
#         DummyJSON call their public APIs. demo_storefront is generated.
#         olist_synth_cdc gets its schema, the synthetic fixture and one window.
#   check Six scenarios on the seeded stack:
#         1. olist_synth_cdc re-extract, refresh: only olist_synth_operations
#            Gold tables change.
#         2. demo_storefront new batch, refresh: only storefront_behavior.
#         2b. ibge_localidades re-extract: the changed Gold tables equal the
#            models `dbt ls` selects downstream of IBGE (several schemas),
#            the geography findings model included.
#         3. olist_synth_cdc re-extract, dbt fails (ODP_DBT_BIN=/bin/false):
#            the Gold marks stay and no Gold table changes; the retry builds
#            olist_synth_operations and clears them.
#         4. refresh with nothing new: no table changes.
#         5. dbt-build --full-rebuild: every Gold table changes.
#
# Local stack only. Usage: scripts/odp_147_gold_selection_check.sh seed|check|all
set -u
cd "$(dirname "${BASH_SOURCE[0]}")/.."
OUT=".local/odp-147"
mkdir -p "${OUT}"
# shellcheck source=scripts/lib/live_check.sh
. scripts/lib/live_check.sh

RUN=("${COMPOSE[@]}" --profile lakehouse run --rm -T spark python -m)
GOLD_SCHEMAS="gold_shared brazil_geography marketplace_operations customer_crm seller_acquisition catalog_commerce storefront_behavior olist_synth_operations"
WINDOW_START=2026-10-01T00:00:00Z
WINDOW_END=2026-12-01T00:00:00Z

timed() {  # timed <name> <command...>; logs rc and seconds, keeps the output
  local name="$1"; shift
  local start rc
  start=$(date +%s)
  "$@" > "${OUT}/${name}.out" 2>&1
  rc=$?
  log "${name}: rc=${rc} seconds=$(( $(date +%s) - start ))"
  grep -E "^(bronze|silver|stage-quarantine|dbt-build)[: ]|blocked|Done\. PASS" "${OUT}/${name}.out" \
    | grep -v "^bronze .*: mode=" | tail -8 | sed 's/^/    /' | tee -a "${OUT}/${SCENARIO}.log"
  return "${rc}"
}
step() {  # step <label> <medallion step> [flags...]
  local label="$1" name="$2"; shift 2
  timed "${label}-${name}" "${RUN[@]}" open_data_platform.lakehouse.medallion_build \
    "${name}" --run-label "${label}" "$@"
}
refresh() {  # refresh <label>: the live-refresh steps in order, stop at a failure
  local s
  for s in bronze bronze-checks silver silver-checks stage-quarantine dbt-build; do
    step "$1" "${s}" || return 1
  done
}
snapshot() { catalog_versions > "${OUT}/$1.txt"; }
dbt_ls() {  # dbt_ls <selector>: schema.model of each model dbt selects, sorted
  "${COMPOSE[@]}" --profile lakehouse run --rm -T spark bash -c \
    'cd /opt/odp/repo/dbt && python -m open_data_platform.lakehouse.dbt_exec ls --project-dir . --profiles-dir . --target-path /tmp/odp147-ls --log-path /tmp/odp147-ls --resource-type model --quiet --select "$0"' "$1" 2>/dev/null \
    | grep '^open_data_platform\.' | awk -F. '{print $(NF-1) "." $NF}' | sort
}
changed() {  # changed <before> <after>: tables whose metadata location changed
  join -j 1 <(sort "${OUT}/$1.txt") <(sort "${OUT}/$2.txt") \
    | awk '$2 != $3 {print $1}' | sort
}
gold_tables() { grep -E "^($(echo "${GOLD_SCHEMAS}" | tr ' ' '|'))\." "${OUT}/$1.txt" | awk '{print $1}' | sort; }
in_schema() { grep -E "^($(echo "$1" | tr ' ' '|'))\." || true; }
gold_marks() { pgq "${CATALOG_DB}" "SELECT source_id || '.' || dataset FROM lakehouse_state.pending_layers WHERE layer = 'gold' ORDER BY 1"; }
synth_extract() {  # synth_extract <execution id>
  timed "extract-$1" "${RUN[@]}" open_data_platform.ingestion.olist_synth_cdc extract \
    --window-start "${WINDOW_START}" --window-end "${WINDOW_END}" --execution-id "$1"
}
report() {  # report <before> <after>: changed Gold tables per schema
  local s
  for s in ${GOLD_SCHEMAS}; do
    log "    ${s}: $(changed "$1" "$2" | in_schema "${s}" | grep -c .) of $(gold_tables "$2" | in_schema "${s}" | grep -c .) changed"
  done
}

seed() {
  SCENARIO=seed
  log "### seed on compose project $(basename "$PWD")"
  "${COMPOSE[@]}" up -d --wait postgres minio > /dev/null
  "${COMPOSE[@]}" --profile lakehouse up -d --wait trino > /dev/null
  step "odp147-seed" ensure-catalog
  # The CSVs are staged, so nothing is downloaded; the CLI still refuses to
  # start without a Kaggle setting, and this placeholder is never sent.
  timed olist "${COMPOSE[@]}" --profile lakehouse run --rm -T \
    -e KAGGLE_API_TOKEN=unused-staged-csvs spark \
    python -m open_data_platform.ingestion.olist --execution-id odp147-olist
  timed ibge "${RUN[@]}" open_data_platform.ingestion.ibge_localidades --execution-id odp147-ibge
  timed dummyjson "${RUN[@]}" open_data_platform.ingestion.dummyjson_products --execution-id odp147-dummyjson
  timed storefront "${RUN[@]}" open_data_platform.ingestion.demo_storefront \
    --execution-id odp147-storefront-1 --seed 147 --count 400 --event-time-start 2026-12-01T00:00:00Z
  timed synth-schema "${RUN[@]}" open_data_platform.ingestion.olist_synth_cdc apply-schema
  timed synth-seed "${RUN[@]}" open_data_platform.ingestion.olist_synth_cdc seed
  timed source-roles make source-roles
  synth_extract odp147-synth-1
  refresh "odp147-seed-$TAG"
  check "dim_date exists after the first refresh (gold_static on an empty gold_shared)" \
    test "$(trino "SELECT count(*) FROM iceberg.gold_shared.dim_date" | tr -d '"')" -gt 0
  check "no Gold mark left" test -z "$(gold_marks)"
}

scenario_source() {  # scenario_source <name> <expected schema> <land command...>
  local name="$1" schema="$2"; shift 2
  SCENARIO="${name}"
  log "### ${name}"
  snapshot "${name}-before"
  "$@"
  refresh "odp147-${name}-$TAG"
  snapshot "${name}-after"
  report "${name}-before" "${name}-after"
  local gold_changed
  gold_changed=$(changed "${name}-before" "${name}-after" | in_schema "${GOLD_SCHEMAS}")
  check "${schema} Gold tables all changed" \
    test "$(echo "${gold_changed}" | in_schema "${schema}" | grep -c .)" -eq "$(gold_tables "${name}-after" | in_schema "${schema}" | grep -c .)"
  check "no other Gold table changed" test -z "$(echo "${gold_changed}" | grep -v "^${schema}\." || true)"
  check "no Gold mark left" test -z "$(gold_marks)"
}

# IBGE feeds several schemas (dim_municipality and its descendants). Its
# quality findings model reads IBGE only from quarantine, so it needs the
# explicit dbt edge to be selected (code-reviewer round 1).
scenario_ibge() {
  SCENARIO=ibge
  log "### ibge_localidades re-extract"
  snapshot ibge-before
  timed ibge-2 "${RUN[@]}" open_data_platform.ingestion.ibge_localidades --execution-id "odp147-ibge-$TAG"
  refresh "odp147-ibge-$TAG"
  snapshot ibge-after
  report ibge-before ibge-after
  changed ibge-before ibge-after | in_schema "${GOLD_SCHEMAS}" > "${OUT}/ibge-changed.txt"
  dbt_ls source:silver.ibge_localidades__municipios+ > "${OUT}/ibge-selected.txt"
  log "  selected by dbt ls: $(grep -c . "${OUT}/ibge-selected.txt"), changed: $(grep -c . "${OUT}/ibge-changed.txt")"
  check "the changed Gold tables are exactly the models dbt selects" \
    diff -q "${OUT}/ibge-selected.txt" "${OUT}/ibge-changed.txt"
  check "fct_geography_quality_findings changed" grep -qx "brazil_geography.fct_geography_quality_findings" "${OUT}/ibge-changed.txt"
  check "no Gold mark left" test -z "$(gold_marks)"
}

scenario_failed_build() {
  SCENARIO=failed-build
  log "### failed dbt build keeps the marks"
  local label="odp147-failed-$TAG"
  snapshot failed-before
  synth_extract "odp147-synth-3-$TAG"
  for s in bronze bronze-checks silver silver-checks stage-quarantine; do step "${label}" "${s}"; done
  log "  gold marks before dbt: $(gold_marks | tr '\n' ' ')"
  local marks_before
  marks_before=$(gold_marks)
  timed "${label}-dbt-build-bin-false" \
    "${COMPOSE[@]}" --profile lakehouse run --rm -T -e ODP_DBT_BIN=/bin/false spark python -m \
    open_data_platform.lakehouse.medallion_build dbt-build --run-label "${label}"
  check "dbt-build with ODP_DBT_BIN=/bin/false fails" test "$?" -ne 0
  snapshot failed-mid
  check "the Gold marks are unchanged" test "$(gold_marks)" == "${marks_before}"
  check "no Gold table changed" test -z "$(changed failed-before failed-mid | in_schema "${GOLD_SCHEMAS}")"
  step "${label}-retry" dbt-build
  snapshot failed-after
  report failed-mid failed-after
  check "the retry clears every mark" test -z "$(gold_marks)"
  check "the retry changed only olist_synth_operations" \
    test -z "$(changed failed-mid failed-after | in_schema "${GOLD_SCHEMAS}" | grep -v '^olist_synth_operations\.' || true)"
}

scenario_noop() {
  SCENARIO=no-new-data
  log "### refresh with nothing new"
  snapshot noop-before
  refresh "odp147-noop-$TAG"
  snapshot noop-after
  check "no Iceberg table changed" test -z "$(changed noop-before noop-after)"
}

scenario_full() {
  SCENARIO=full-rebuild
  log "### dbt-build --full-rebuild"
  snapshot full-before
  step "odp147-full-$TAG" dbt-build --full-rebuild
  snapshot full-after
  report full-before full-after
  check "every Gold table changed" \
    test "$(changed full-before full-after | in_schema "${GOLD_SCHEMAS}" | grep -c .)" -eq "$(gold_tables full-after | grep -c .)"
}

check_all() {
  # Execution ids carry the run tag: a reused id overwrites the same raw keys
  # and lands no new object, so nothing would be pending.
  scenario_source olist-synth olist_synth_operations synth_extract "odp147-synth-2-$TAG"
  scenario_source storefront storefront_behavior \
    timed storefront-2 "${RUN[@]}" open_data_platform.ingestion.demo_storefront \
    --execution-id "odp147-storefront-2-$TAG" --seed 148 --count 50 --event-time-start 2026-12-02T00:00:00Z
  scenario_ibge
  scenario_failed_build
  scenario_noop
  scenario_full
}

case "${1:-all}" in
  seed) seed ;;
  check) check_all ;;
  all) seed && check_all ;;
  *) echo "usage: $0 seed|check|all" >&2; exit 2 ;;
esac
SCENARIO=summary
log "failures: ${FAILURES}"
[[ "${FAILURES}" -eq 0 ]]

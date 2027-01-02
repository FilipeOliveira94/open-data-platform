#!/usr/bin/env bash
# ODP-57 live evidence: lineage events from the landing files to Gold.
#
#   export ENV_FILE=<main checkout>/.env COMPOSE_PROJECT_NAME=odp-57
#   scripts/odp_57_lineage_check.sh setup refresh full failed values
#   docker compose -p odp-57 stop
#
#   setup    Services and one delivery of every batch source. IBGE and DummyJSON
#            call their public APIs; the Olist CSVs come from the main checkout.
#   refresh  Airflow, from one BioGuardia drop to Gold. The walk back from two Gold
#            tables to the landing files uses only the events in MinIO.
#   full     By hand: one day of telemetry, then every Gold model at once, the
#            hourly refresh, the dbt unit tests and the reconciliation.
#   failed   By hand: Type 2 and quarantine without memory for Spark, a dbt test, a
#            dbt model, and a stop while dbt works.
#   values   No secret, and no value of the people in the drops, in an event.
#
# An override renames the containers, so no other project's container is touched.
set -u
cd "$(dirname "${BASH_SOURCE[0]}")/.." || exit 1
OUT=".local/odp-57"
: "${ENV_FILE:?path of the .env to load}"
[[ "${COMPOSE_PROJECT_NAME:-}" == odp-57 ]] || { echo "COMPOSE_PROJECT_NAME must be odp-57" >&2; exit 2; }
mkdir -p "${OUT}" .local/spark-ivy/{cache,jars,local} data/raw
chmod -R a+rwX .local/spark-ivy 2> /dev/null
# shellcheck source=scripts/lib/live_check.sh
. scripts/lib/live_check.sh
export ODP_BIOGUARDIA_SEED=7 ODP_BIOGUARDIA_SCALE=0.1 ODP_BIOGUARDIA_HISTORY_START=2026-11-24
export ODP_LINEAGE_BUCKET=odp-lineage DAY=2026-12-01  # canopy_surveys come on a month's first day

cat > "${OUT}/compose.override.yml" <<YML
services:
  postgres: {container_name: odp-57-postgres}
  minio: {container_name: odp-57-minio}
  kafka: {container_name: odp-57-kafka}
networks: {default: {ipam: {config: [{subnet: "${SUBNET:-10.54.57.0/24}"}]}}}
YML
export COMPOSE_FILE="docker-compose.yml:${OUT}/compose.override.yml"  # telemetry_backfill.sh reads it too
COMPOSE=(docker compose --profile lakehouse --profile orchestration --profile sources --profile streaming)
RUN=("${COMPOSE[@]}" run --rm -T --no-deps)
pgq() { docker exec odp-57-postgres psql -U "${POSTGRES_USER}" -d "$1" -AtF ' ' -c "$2"; }
events() { uv run python scripts/odp_57_events.py "$@"; }
need() {  # need <what> <command...>: stops the script when it fails
  local before="${FAILURES}"
  check "$@"
  (( FAILURES == before )) || { log "stopped: the rest needs this"; exit 1; }
}
quiet() { "$@" >> "${OUT}/commands.txt" 2>&1; }
job() { quiet "${RUN[@]}" -e KAGGLE_API_TOKEN=unused-staged-csvs -e AIRFLOW_DB -e ODP_CDC_USER -e ODP_CDC_PASSWORD \
  spark python -m "open_data_platform.$1" "${@:2}"; }
tables() {  # tables <file> <condition>: names in Trino
  trino "SELECT 'iceberg.' || table_schema || '.' || table_name FROM iceberg.information_schema.tables WHERE table_schema NOT IN ('information_schema', 'system') AND ($2)" > "${OUT}/$1.txt"
}
by_hand() {  # by_hand <expected status> <run id> <step> [flags of the step...]; DOCKER: flags of docker
  local want="$1" run="$2" step="$3" rc start; shift 3
  start=$(date +%s)
  "${RUN[@]}" "${DOCKER[@]}" spark python -m open_data_platform.lakehouse.medallion_build "${step}" --run-label "${run}" "$@" \
    > "${OUT}/${run}-${step}.out" 2> "${OUT}/${run}-${step}.err"
  rc=$?
  check "${run} ${step}: exit status ${rc} after $(( $(date +%s) - start )) s" test "${rc}" = "${want}"
  check "${run} ${step}: no lost event and no lineage error" test -z "$(grep -h '^lineage: ' "${OUT}/${run}-${step}".{out,err})"
}
DOCKER=()
GOLD="table_schema NOT IN ('bronze', 'silver', 'silver_audit', 'gold_staging') AND table_name <> 'gold_applied_changes'"

setup() {
  local source
  need "no volumes of ${COMPOSE_PROJECT_NAME} yet" test -z "$(docker volume ls -q --filter "name=^${COMPOSE_PROJECT_NAME}_")"
  need "/ has 25 GB free or more" test "$(df -BG --output=avail / | tail -n 1 | tr -dc 0-9)" -ge 25
  need "the Olist CSVs" cp -rn "$(dirname "${ENV_FILE}")"/data/raw/olist_{brazilian_ecommerce,marketing_funnel} data/raw/
  need "Trino secrets" quiet uv run python -m open_data_platform.trino_auth setup
  need "services" quiet "${COMPOSE[@]}" up -d --wait postgres minio trino
  need "the image has the three OpenLineage packages of uv.lock" "${RUN[@]}" spark python -c 'from importlib.metadata import version as v
assert {v("openlineage-" + n) for n in ("python", "sql", "integration-common")} == {"1.55.0"}'
  need "buckets" quiet uv run python scripts/odp_220_bucket.py make "${ODP_LANDING_BUCKET}" "${ODP_EVALUATION_BUCKET}" \
    "${ODP_RAW_BUCKET}" "${ODP_WAREHOUSE_BUCKET}" "${ODP_DBT_ARTIFACTS_BUCKET}" "${ODP_AIRFLOW_LOG_BUCKET}"
  need "Spark jars" quiet "${RUN[@]}" spark /opt/odp/spark/warm_ivy.sh
  need "Olist" job ingestion.olist --execution-id odp57
  need "IBGE" job ingestion.ibge_localidades --execution-id odp57
  need "DummyJSON" job ingestion.dummyjson_products --execution-id odp57
  need "storefront" job ingestion.demo_storefront --execution-id odp57 --seed 57 --count 400 --event-time-start 2026-12-01T00:00:00Z
  need "olist_synth schema" job ingestion.olist_synth_cdc apply-schema
  need "olist_synth rows" job ingestion.olist_synth_cdc seed
  need "olist_synth roles" job ingestion.olist_synth_cdc setup-roles
  need "olist_synth extract" job ingestion.olist_synth_cdc extract --execution-id odp57 \
    --window-start 2026-10-01T00:00:00Z --window-end 2026-12-01T00:00:00Z
  for source in ops finance; do
    need "${source} drop" quiet "${RUN[@]}" bioguardia-ops-export export generate --source "${source}" --start "${DAY}" --end "${DAY}" --workers 4
    need "${source} lands" quiet "${RUN[@]}" -e ODP_LANDING_BUCKET -e "AIRFLOW_CTX_DAG_RUN_ID=landed-${source}" spark \
      python -m open_data_platform.ingestion.bioguardia.landing land --source "bioguardia_${source}" --export-date "${DAY}" \
      --export-version 1 --lookback-days 0 --no-coverage
  done
  need "Airflow" quiet "${COMPOSE[@]}" up -d --wait airflow-apiserver airflow-scheduler airflow-dag-processor
  need "the DAG is unpaused" eval 'for _ in $(seq 60); do airflow dags unpause "${TRANSFORM}" > /dev/null && break; sleep 5; done'
}

refresh() {
  local mart=iceberg.bioguardia_biodiversity
  need "no earlier run has this id" test -z "$(run_state "${TRANSFORM}" refresh)"
  trigger "${TRANSFORM}" refresh
  wait_run "${TRANSFORM}" refresh 3600
  need "refresh: the run ended well" test "$(last_state)" = success
  pgq "${CATALOG_DB}" "SELECT step || ' ' || status FROM lakehouse_state.step_runs WHERE run_label = 'refresh'" | LC_ALL=C sort > "${OUT}/step-runs.txt"
  check "refresh: $(wc -l < "${OUT}/step-runs.txt") steps in step_runs, the same in the events" diff "${OUT}/step-runs.txt" <(events steps refresh)
  tables every true
  tables scd2 "table_schema = 'silver' AND table_name LIKE '%\_scd2' ESCAPE '\\'"
  tables staging "table_schema = 'gold_staging'"
  tables gold "${GOLD}"
  check "Type 2 tables" events wrote refresh silver-scd2 "${OUT}/scd2.txt" "${OUT}/every.txt"
  check "quarantine staging" events wrote refresh stage-quarantine "${OUT}/staging.txt" "${OUT}/every.txt"
  check "Gold" events wrote refresh dbt-build "${OUT}/gold.txt" "${OUT}/every.txt"
  check "from species activity, through a Type 2 table, to the landing files" events walk \
    "${mart}.mart_bioguardia_species_activity" iceberg.silver.bioguardia_ops__devices_scd2 "${OUT}/walk-type2.txt"
  check "from the findings, through the quarantine, to the landing files" events walk \
    "${mart}.fct_bioguardia_biodiversity_quality_findings" iceberg.gold_staging.quarantine_findings "${OUT}/walk-quarantine.txt"
}

full() {
  "${COMPOSE[@]}" stop airflow-scheduler airflow-dag-processor airflow-apiserver > /dev/null 2>&1
  need "one day of telemetry" quiet bash scripts/telemetry_backfill.sh "${DAY}" "${DAY}"
  by_hand 0 full dbt-build --full-rebuild
  tables every true
  tables gold "${GOLD}"
  need "Gold has 90 tables" test "$(wc -l < "${OUT}/gold.txt")" = 90
  need "all 182 events of a full build" events wrote full dbt-build "${OUT}/gold.txt" "${OUT}/every.txt"
  by_hand 0 full gold-watershed
  tables watershed "table_name IN ('mart_bioguardia_river_gauge_hours', 'mart_bioguardia_soil_drought')"
  check "the two hourly marts" events wrote full gold-watershed "${OUT}/watershed.txt" "${OUT}/every.txt"
  by_hand 0 full dbt-unit
  check "dbt unit tests" events step full dbt-unit 0 ran
  by_hand 0 full dbt-reconcile
  check "dbt reconciliation" events step full dbt-reconcile 0 ran
}

fails() {  # fails <run id> <step> <error type> <tables that failed> [flags of the step...]
  by_hand 1 "$1" "$2" "${@:5}"
  check "$1: FAIL of the step and of $4 tables, as in the failure line" events broken "$1" "$2" "$3" "$4" "$(tail -n 1 "${OUT}/$1-$2.err")"
}
failed() {
  local products=iceberg.silver.dummyjson_products__products
  DOCKER=(-e ODP_SPARK_DRIVER_MEMORY=440m)  # 450 MB is the least that Spark starts with
  fails no-staging stage-quarantine spark_error 1 --full-rebuild
  DOCKER=()
  pgq "${CATALOG_DB}" "INSERT INTO lakehouse_state.pending_layers VALUES ('gold', 'dummyjson_products', 'products', 'odp-57', now()) ON CONFLICT DO NOTHING" > /dev/null
  need "a product is there twice" trino "INSERT INTO ${products} SELECT * FROM ${products} WHERE id = 1"
  fails no-test dbt-build dbt_test_failed 0
  need "products lose a column" trino "ALTER TABLE ${products} DROP COLUMN brand"
  fails no-model dbt-build trino_user_error 1
  DOCKER=(--name odp-57-stopped)
  (for _ in $(seq 120); do sleep 1; grep -q 'OK created' "${OUT}/stopped-dbt-build.out" && break; done
    docker kill -s TERM odp-57-stopped > /dev/null) &
  by_hand 143 stopped dbt-build --full-rebuild
  wait
  check "stopped: the last event is the FAIL of the step" events stopped stopped dbt-build
  # Last: it leaves the Type 2 checks open, and they block Gold.
  DOCKER=(-e ODP_SPARK_DRIVER_MEMORY=440m)
  fails no-type2 silver-scd2 spark_error 5 --full-rebuild
  DOCKER=()
}

values() { check "no secret and no value of a person in an event" events people; }

(( $# )) || { sed -n '2,18p' "$0"; exit 2; }
for step in "$@"; do
  SCENARIO="${step}"
  log "== ${step}"
  # The host port of MinIO could be another project's.
  [[ "${step}" == setup ]] || need "this project's MinIO runs" test "$(docker inspect -f '{{.State.Running}}' odp-57-minio 2> /dev/null)" = true
  case "${step}" in
    setup | refresh | full | failed | values) "${step}" ;;
    *) echo "unknown step: ${step}" >&2; exit 2 ;;
  esac
  log "== ${step}: ${FAILURES} failed checks"
  (( FAILURES == 0 )) || exit 1
done

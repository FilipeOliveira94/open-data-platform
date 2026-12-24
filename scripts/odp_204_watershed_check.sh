#!/usr/bin/env bash
# ODP-204 live evidence: the watershed marts, their record gate and the shared
# local-day strategy.
#
#   ENV_FILE=<main checkout>/.env COMPOSE_PROJECT_NAME=<project of ODP-203's check> \
#     scripts/odp_204_watershed_check.sh STEP...
#
# Both are required: without them the stack would start on empty volumes, or on
# ODP-203's with other passwords.
#
# Runs on the volumes that scripts/odp_203_alerts_check.sh leaves: ops drops of
# 2026-11-26 to 12-01 in Silver at seed 7 and scale 0.1, telemetry of 25
# November to 2 December (UTC), and Gold never built. The volumes are kept for
# ODP-102. Run the steps in this order:
#
#   batch      Finance drops for the same days, then the first Gold build with
#              the telemetry tables the marts read out of sight: as on a
#              batch-only stack, the marts are empty and the build is green.
#   telemetry  The tables are back: the marts take every local day. 2 December
#              is provisional and not in the record of loaded days. The dbt
#              reconciliation tests pass, and fail on a planted difference.
#   idle       A build with nothing new commits nothing.
#   late       A Silver run that rewrites one hour on each side of a local
#              midnight changes those two local days only; then the backfill of
#              3 December (UTC) changes only the days of the hours it wrote.
#   gauge      The ops drop of 2 December moves a gauge that has an hour with
#              an alert and no reading (planted): the days since the move
#              change, in that gauge's zone only, and 2 December becomes final.
#              This one is a real dbt-build.
#   kill       A MERGE killed in Trino, per mart, and the retry.
#   held       Unchecked, partly missing and missing telemetry Silver.
#   failed     A failed mart leaves the record alone.
#   daily      A full refresh, then each local day deleted and built alone:
#              the same rows. Run it after a change to a model's rule too.
#   refresh    A full refresh over half of the days, then over all of them,
#              with Trino's time and peak memory; equal to the daily builds.
#   final      dbt unit tests and controls, reconciliation, the metric checks
#              and a report of rows and levels.
#
# No live producer, Bronze stream or Airflow scheduler may run. A step does not
# start when it could take / below 15 GB free (exit 3), or after a step with a
# failure. `batch` stops at its first failure up to the Gold build, and does not
# run again once the watershed marts are there. Output is names, dates,
# counts, checksums and times. Logs go to .local/odp-204/.
set -u
cd "$(dirname "${BASH_SOURCE[0]}")/.." || exit 1
OUT=".local/odp-204"
mkdir -p "${OUT}"
: "${ENV_FILE:?path of the .env to load}" "${COMPOSE_PROJECT_NAME:?project whose volumes to use}"
# shellcheck source=scripts/lib/live_check.sh
. scripts/lib/live_check.sh
# After live_check.sh, which loads the env files: this world, not theirs.
export ODP_BIOGUARDIA_SEED=7 ODP_BIOGUARDIA_SCALE=0.1 ODP_TELEMETRY_RATE_SCALE=1
export ODP_BIOGUARDIA_HISTORY_START=2026-11-19

RIVER=bioguardia_watershed.mart_bioguardia_river_gauge_hours
SOIL=bioguardia_watershed.mart_bioguardia_soil_drought
MARTS=("${RIVER}" "${SOIL}")
SELECT=(path:models/bioguardia_watershed)
DAY="${DAY:-2026-11-30}"
# shellcheck source=scripts/lib/telemetry_marts_check.sh
. scripts/lib/telemetry_marts_check.sh
DROPS=(2026-11-26 2026-11-27 2026-11-28 2026-11-29 2026-11-30 2026-12-01)
RECONCILE=path:tests/reconciliation/bioguardia_watershed

need() {  # need <check|same> <its arguments...>: stops the script when it fails
  local before="${FAILURES}"
  "$@"
  (( FAILURES == before )) && return
  log "stopped: the rest needs this"
  exit 1
}
silver() {  # silver <name> <telemetry_silver mode and flags...>
  local name="$1"; shift
  timed "${name}" "${T_RUN[@]}" spark python -m open_data_platform.streaming.telemetry_silver "$@"
}
silver_hours() {  # silver_hours <name> <FROM..TO>: rewrites those hours, then checks them
  silver "$1" run --run-label "odp204-$1-${TAG}" --hours "$2" && silver "$1-check" check
}
medallion() {  # medallion <label> <step...>; stops at the first step that fails
  local label="$1" s; shift
  for s in "$@"; do
    timed "${label}-${s}" "${T_RUN[@]}" spark python -m open_data_platform.lakehouse.medallion_build \
      "${s}" --run-label "odp204-${label}-${TAG}" || return
  done
}
generate() {  # generate <ops|finance> <first day> <last day>
  timed "generate-$1-$2" "${COMPOSE[@]}" --profile sources run --rm -T bioguardia-ops-export \
    export generate --source "$1" --start "$2" --end "$3" --workers 4
}
land() {  # land <ops|finance> <day>
  timed "land-$1-$2" "${COMPOSE[@]}" --profile lakehouse run --rm -T -e ODP_LANDING_BUCKET spark \
    python -m open_data_platform.ingestion.bioguardia.landing land --source "bioguardia_$1" \
    --export-date "$2" --export-version 1 --lookback-days 0 --no-coverage
}
to_gold=(bronze bronze-checks silver silver-scd2 silver-checks stage-quarantine)
gold_marks() { pgq "${CATALOG_DB}" "SELECT count(*) FROM lakehouse_state.pending_layers WHERE layer = 'gold'"; }
rows() { q "SELECT count(*) FROM iceberg.$1 WHERE ${2:-true}"; }
snapshot_of() { tm_snapshots | awk -v m="${1#*.}" '$1 == m { print $2 }'; }
days_with() {  # days_with <schema.table> <condition>: its local days, one per line
  q "SELECT DISTINCT cast(event_day AS varchar) FROM iceberg.$1 WHERE $2 ORDER BY 1"
}
rows_by_day() { awk '{ print $1, $2, $3 " rows" }' <<< "$1" | lines; }

batch() {
  local d
  room 4
  tm_quiet
  # What `make stack-names trino-auth spark-ivy-warm` does, with ENV_FILE's values.
  need check "the container names are free" timed batch-names scripts/stack_names.sh
  need check "Trino secrets" timed batch-trino-auth uv run python -m open_data_platform.trino_auth setup
  need check "services" timed batch-services "${COMPOSE[@]}" --profile lakehouse up -d --wait postgres minio trino
  mkdir -p .local/spark-ivy/{cache,jars,local}
  chmod -R a+rwX .local/spark-ivy 2> /dev/null  # jars of an earlier uid stay readable
  need check "Spark jars" timed batch-jars "${T_RUN[@]}" spark /opt/odp/spark/warm_ivy.sh
  # Before a bucket or a table is written: these are ODP-203's volumes, unused.
  need same "ODP-203's volumes: the telemetry tables are" ready "$(tm_tables_seen)"
  need same "Gold has no watershed mart yet" 0 \
    "$(q "SELECT count(*) FROM iceberg.information_schema.tables WHERE table_schema = 'bioguardia_watershed'")"
  need check "buckets" timed batch-buckets uv run python -c '
import os
from open_data_platform.object_storage import client_from_env, ensure_bucket
client = client_from_env(os.environ)
for name in ("ODP_LANDING_BUCKET", "ODP_EVALUATION_BUCKET", "ODP_RAW_BUCKET", "ODP_WAREHOUSE_BUCKET", "ODP_DBT_ARTIFACTS_BUCKET"):
    ensure_bucket(client, os.environ[name])
'
  need check "finance drops" generate finance "${DROPS[0]}" "${DROPS[-1]}"
  for d in "${DROPS[@]}"; do need check "land finance ${d}" land finance "${d}"; done
  need check "to Silver" medallion batch ensure-catalog "${to_gold[@]}"
  tm_tables_away "${T_TABLES[@]}"
  need same "dbt-build sees no telemetry table" absent "$(tm_tables_seen)"  # an exit puts them back
  check "the first Gold build is green" medallion batch dbt-build
  tm_tables_back
  same "the telemetry tables are back" ready "$(tm_tables_seen)"
  same "the river mart is there and empty" 0 "$(rows "${RIVER}")"
  same "the soil mart is there and empty" 0 "$(rows "${SOIL}")"
  same "the record names the six landed days" "$(printf '%s true\n' "${DROPS[@]}")" "$(tm_record)"
  same "no Gold mark is left" 0 "$(gold_marks)"
}

telemetry() {
  local record before mart column
  tm_need_day
  record="$(tm_record)"
  check "the build with telemetry" tm_build "${TAG}-telemetry"
  tm_days_built "${TAG}-telemetry"
  tm_cost "${TAG}-telemetry"
  before="$(tm_days)"
  rows_by_day "${before}"
  for mart in "${MARTS[@]}"; do
    same "${mart#*.}: the final days are the six of the drops" "$(printf '%s\n' "${DROPS[@]}")" \
      "$(days_with "${mart}" "NOT provisional")"
    same "${mart#*.}: 2 December is there and provisional" 2026-12-02 "$(days_with "${mart}" provisional)"
  done
  same "the record is as before, without 2 December" "${record}" "$(tm_record)"
  check "the dbt reconciliation tests" tm_test "${TAG}-reconcile" "${RECONCILE}"
  # They have to fail on a wrong value: one more alert, one more index point.
  for mart in "${RIVER} high_alerts" "${SOIL} swdi"; do
    column="${mart#* }"; mart="${mart% *}"
    q "UPDATE iceberg.${mart} SET ${column} = ${column} + 1 WHERE event_day = DATE '${DAY}'" > /dev/null
    if tm_test "${TAG}-planted-${column}" "${RECONCILE}"; then
      check "${mart#*.}: a planted ${column} is found" false
    else
      check "${mart#*.}: a planted ${column} is found" grep -qE "FAIL [0-9]+ .*${mart#*.}" "${OUT}/${TAG}-planted-${column}.out"
    fi
    tm_forget
    check "${mart#*.}: the day built again" tm_build "${TAG}-planted-${column}-good"
    same "${mart#*.}: every mart is as before" "${before}" "$(tm_days)"
  done
}

late() {
  local label=odp204-late hours days
  room 4
  tm_quiet
  tm_only_days "a late Silver run over a local midnight" "${RIVER}" $'2026-11-28\n2026-11-29' \
    silver_hours late-hours 2026-11-29T02:00:00+00:00..2026-11-29T04:00:00+00:00
  tm_same_days "a late Silver run over a local midnight" "${SOIL}" $'2026-11-28\n2026-11-29'
  check "the backfill of 3 December" timed late-backfill scripts/telemetry_backfill.sh 2026-12-03 2026-12-03 "${label}"
  hours="iceberg.silver_audit.telemetry_changed_hours WHERE run_label = '${label}-20261203' AND dataset IN ('readings', 'alerts')"
  days="$(q "SELECT DISTINCT cast(cast(event_hour AT TIME ZONE '-03:00' AS date) AS varchar) FROM ${hours} ORDER BY 1")"
  log "    Silver rewrote $(q "SELECT count(DISTINCT event_hour) FROM ${hours}") hours"
  tm_only_days "the backfill of 3 December" "${RIVER}" "${days}" true
  tm_same_days "the backfill of 3 December" "${SOIL}" "${days}"
  same "the days after the last drop are provisional" $'2026-12-02\n2026-12-03' "$(days_with "${RIVER}" provisional)"
}

moved_drop() {  # the drop of 2 December with one gauge moved, to Gold with dbt-build
  generate ops 2026-12-02 2026-12-02 && generate finance 2026-12-02 2026-12-02 \
    && timed gauge-move uv run python scripts/odp_204_move_gauge.py 2026-12-02 \
    && land ops 2026-12-02 && land finance 2026-12-02 \
    && medallion gauge "${to_gold[@]}" dbt-build
}
gauge() {
  local old moved now_final alert_only
  room 4
  tm_quiet
  # An hour of 3 December with a flood alert loses its reading: the sensor was
  # out. That day has no drop, so only the gauge's zone can change it.
  q "DELETE FROM iceberg.silver.bioguardia_telemetry__readings_device_hour WHERE (device_id, event_hour) IN (SELECT min_by(device_id, event_hour), min(event_hour) FROM iceberg.silver.bioguardia_telemetry__alerts WHERE alert_type IN ('water_level_high', 'water_level_critical') AND event_hour >= TIMESTAMP '2026-12-03 03:00:00 UTC')" > /dev/null
  check "the build after the planted outage" tm_build "${TAG}-outage"
  alert_only="$(rows "${RIVER}" "reading_count = 0 AND high_alerts + critical_alerts > 0 AND level_cm_mean IS NULL AND provisional")"
  check "it has ${alert_only} hour with an alert and no level" test "${alert_only:-0}" -gt 0
  old="$(snapshot_of "${RIVER}")"

  tm_only_days "a gauge moved on 2 December" "${RIVER}" $'2026-12-02\n2026-12-03' moved_drop
  # The soil mart takes its zones from Silver: only the landed drop changes it.
  tm_same_days "a gauge moved on 2 December" "${SOIL}" 2026-12-02
  same "no Gold mark is left" 0 "$(gold_marks)"
  now_final="$(tm_record | tail -n 1)"
  same "the record names 2 December" "2026-12-02 true" "${now_final}"
  same "2 December is final" 2026-12-03 "$(days_with "${RIVER}" provisional)"

  moved="FROM iceberg.${RIVER} n JOIN iceberg.${RIVER} FOR VERSION AS OF ${old:-0} o ON o.device_id = n.device_id AND o.hour_start = n.hour_start"
  same "the gauges in another zone are those of the drop" "$(tail -n 1 "${OUT}/gauge-move.out")" \
    "$(q "SELECT count(DISTINCT n.device_id) ${moved} WHERE n.zone_id <> o.zone_id")"
  same "no hour before the move is in another zone" 0 \
    "$(q "SELECT count(*) ${moved} WHERE n.zone_id <> o.zone_id AND n.event_day < DATE '2026-12-02'")"
  same "no gauge moved for a part of its hours since" 0 \
    "$(q "SELECT count(*) FROM (SELECT n.device_id ${moved} WHERE n.event_day >= DATE '2026-12-02' GROUP BY n.device_id HAVING count_if(n.zone_id <> o.zone_id) NOT IN (0, count(*)))")"
  check "the hour with no reading moved too" test \
    "$(q "SELECT count(*) ${moved} WHERE n.zone_id <> o.zone_id AND n.reading_count = 0")" -gt 0
  same "no level and no alert count changed" 0 \
    "$(q "SELECT count(*) ${moved} WHERE (n.reading_count, n.value_count, n.high_alerts, n.critical_alerts) <> (o.reading_count, o.value_count, o.high_alerts, o.critical_alerts) OR n.level_cm_min IS DISTINCT FROM o.level_cm_min OR n.level_cm_mean IS DISTINCT FROM o.level_cm_mean OR n.level_cm_max IS DISTINCT FROM o.level_cm_max")"

  check "Silver gets the planted hour back" silver_hours gauge-restore 2026-12-03T03:00:00+00:00..2026-12-04T00:00:00+00:00
  check "the build after it" tm_build "${TAG}-restored"
  same "no hour of 3 December is without a reading" 0 "$(rows "${RIVER}" "reading_count = 0 AND provisional")"
  check "the dbt reconciliation tests" tm_test "${TAG}-gauge-reconcile" "${RECONCILE}"
}

daily() {
  local DAY before record built
  check "a full refresh" tm_build "${TAG}-whole" --full-refresh
  before="$(tm_days)"; record="$(tm_record)"
  for DAY in $(awk '{ print $2 }' <<< "${before}" | sort -u); do
    tm_forget
    check "${DAY} built alone" tm_build "${TAG}-daily-${DAY}"
    built="$(grep -c ' 1 local days\? to build' <<< "$(tm_days_built "${TAG}-daily-${DAY}")")"
    same "${DAY}: each mart read one day" "${#MARTS[@]}" "${built}"
  done
  same "every mart equals the full refresh" "${before}" "$(tm_days)"
  same "the record is as before" "${record}" "$(tm_record)"
}

final() {
  local unit reconcile mart
  tm_test "${TAG}-unit" test_type:unit,path:models/bioguardia_watershed test_type:unit,path:models/bioguardia_shared \
    test_type:unit,path:models/gold_audit path:tests/controls & unit=$!
  tm_test "${TAG}-reconcile" "${RECONCILE}" path:tests/reconciliation/bioguardia_shared \
    path:tests/reconciliation/gold_audit & reconcile=$!
  check "dbt unit tests and controls" wait "${unit}"
  check "dbt reconciliation tests" wait "${reconcile}"
  sed 's/\x1b\[[0-9;]*m//g' "${OUT}/${TAG}-unit.out" "${OUT}/${TAG}-reconcile.out" | grep -oE "Done\. PASS.*" | lines
  # The metric checks accept empty watershed marts, and pytest ends well when it
  # skips every test (no Trino, no password file). pyproject.toml has one -q; a
  # second one would hide the count.
  for mart in "${MARTS[@]}"; do
    check "${mart#*.} has final rows for the metrics" test "$(rows "${mart}" "NOT provisional")" -gt 0
  done
  check "the metric checks" timed final-metrics uv run pytest -p no:warnings -m integration \
    tests/integration/lakehouse/test_bioguardia_metrics_live.py
  check "the metric checks ran" grep -qE '^[0-9]+ passed' "${OUT}/final-metrics.out"
  tail -n 1 "${OUT}/final-metrics.out" | lines
  tm_totals "$(tm_days)" | lines
  q "SELECT cast(event_day AS varchar) || ' none=' || cast(count_if(drought_level = 'none') AS varchar) || ' mild=' || cast(count_if(drought_level = 'mild') AS varchar) || ' moderate_or_worse=' || cast(count_if(drought_level = 'moderate_or_worse') AS varchar) || ' no level=' || cast(count_if(drought_level IS NULL) AS varchar) FROM iceberg.${SOIL} GROUP BY event_day ORDER BY 1" | lines
  q "SELECT cast(event_day AS varchar) || ' gauges=' || cast(count(DISTINCT device_id) AS varchar) || ' hours=' || cast(count(*) AS varchar) || ' high=' || cast(sum(high_alerts) AS varchar) || ' critical=' || cast(sum(critical_alerts) AS varchar) FROM iceberg.${RIVER} GROUP BY event_day ORDER BY 1" | lines
  q "SELECT 'findings ' || reason || ' ' || cast(count(*) AS varchar) FROM iceberg.bioguardia_watershed.fct_bioguardia_watershed_findings GROUP BY reason ORDER BY 1" | lines
}

(( $# > 0 )) || { echo "usage: $0 batch|telemetry|idle|late|gauge|kill|held|failed|daily|refresh|final ..." >&2; exit 2; }
# A wrong project name would start the stack on empty volumes.
[[ -n "$(docker volume ls -q --filter "label=com.docker.compose.project=${COMPOSE_PROJECT_NAME}")" ]] \
  || { echo "no Docker volume belongs to the project ${COMPOSE_PROJECT_NAME}" >&2; exit 2; }
for name in "$@"; do
  if (( FAILURES > 0 )); then
    log "stopped before ${name}: each step starts from what the one before left"
    break
  fi
  SCENARIO="check-${name}"
  case "${name}" in
    batch | telemetry | late | gauge | daily | final) "${name}" || FAILURES=$((FAILURES + 1)) ;;
    idle) tm_idle ;;
    kill) tm_kill ;;
    held) tm_held ;;
    failed) tm_failed_mart ;;
    refresh) tm_full_refresh ;;
    *) echo "unknown step ${name}" >&2; exit 2 ;;
  esac
done
log "failures: ${FAILURES}"
exit $((FAILURES > 0))

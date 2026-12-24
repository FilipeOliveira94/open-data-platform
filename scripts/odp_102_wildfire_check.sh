#!/usr/bin/env bash
# ODP-102 live evidence: the wildfire marts.
#
#   COMPOSE_PROJECT_NAME=<project> ENV_FILE=<.env of the main checkout> \
#     scripts/odp_102_wildfire_check.sh STEP...
#
# ENV_FILE is loaded, never copied; COMPOSE_PROJECT_NAME wins over the one in it.
#
# Runs on the volumes that scripts/odp_204_watershed_check.sh leaves: ops and
# finance drops of 2026-11-26 to 12-02 (one river gauge moved on 12-02, which no
# wildfire mart reads), telemetry of 25 November to 3 December (UTC), seed 7,
# scale 0.1, the rest of Gold built and none pending. Run the steps in this
# order:
#
#   stack    Trino's secrets, the Spark jars, and PostgreSQL, MinIO and Trino up
#            from this checkout.
#   batch    A first build with the telemetry tables away, as on a batch-only
#            stack; then a build with them back, with its time and memory.
#   tests    The time spines, then the dbt unit and reconciliation tests of the
#            wildfire schema.
#   fires    The marts against the generator's own fires.
#   metrics  The wildfire metrics against hand-written SQL, as the read-only
#            user.
#   idle, kill, refresh, held, failed
#            The shared rounds (scripts/lib/telemetry_marts_check.sh): nothing
#            new, a killed MERGE, a full refresh over half of the days and over
#            all of them with time and memory, the held states, a failed mart.
#   daily    A full refresh, then each local day deleted and built alone: the
#            same rows.
#   version2 A version 2 of 2026-11-30 with corrected hotspots, built by the
#            dbt-build a loader runs, changes the risk mart on that day only, to
#            Silver's new values.
#   gap      2026-12-03 rejected at landing, 12-04 landed: 12-03 joins the risk
#            mart with its sensors and without hotspots.
#   late     One more telemetry day (12-04): only the days whose zone-hours
#            changed are built again, 12-04 for the first time.
#
# version2, gap and late run once, in this order, each on the drops the one
# before left (exit 1 on others). After each, run fires again. No live producer
# may run. No step starts after one with a failure, and one that writes data
# does not start with / near 15 GB free (exit 3). Output is names, dates,
# counts, checksums, memory and times. Logs go to .local/odp-102/.
set -u
(($#)) || { sed -n '2,/^set -u/{/^#/p}' "$0"; exit 2; }
: "${ENV_FILE:?path of the .env to load}" "${COMPOSE_PROJECT_NAME:?project whose volumes to use}"
cd "$(dirname "${BASH_SOURCE[0]}")/.." || exit 1
OUT=".local/odp-102"
mkdir -p "${OUT}"
# shellcheck source=scripts/lib/live_check.sh
. scripts/lib/live_check.sh
# After live_check.sh, which loads the env files: this world, not theirs.
export ODP_BIOGUARDIA_SEED=7 ODP_BIOGUARDIA_SCALE=0.1 ODP_TELEMETRY_RATE_SCALE=1
export ODP_BIOGUARDIA_HISTORY_START=2026-11-19

FIRES=bioguardia_wildfire.mart_bioguardia_fire_detection
RISK=bioguardia_wildfire.mart_bioguardia_zone_fire_risk
FINDINGS=bioguardia_wildfire.fct_bioguardia_wildfire_quality_findings
MARTS=("${FIRES}" "${RISK}")
SELECT=(path:models/bioguardia_wildfire)
declare -A DAY_COLUMN=(["${FIRES}"]=first_signal_day)
DAY="${DAY:-2026-11-29}" # a generated fire starts on it
# shellcheck source=scripts/lib/telemetry_marts_check.sh
. scripts/lib/telemetry_marts_check.sh

need() { # need <check|same> <its arguments...>: stops the script when it fails
  local before="${FAILURES}"
  "$@"
  ((FAILURES == before)) && return
  log "stopped: the rest needs this"
  exit 1
}
medallion() { # medallion <name> <step>
  timed "$1-$2" "${T_RUN[@]}" spark python -m open_data_platform.lakehouse.medallion_build "$2" --run-label "$1-${TAG}"
}
pre_gold() { # pre_gold <name>: a landed drop up to Silver and Type 2
  local s
  for s in bronze bronze-checks silver silver-scd2 silver-checks stage-quarantine; do
    need check "$1: ${s}" medallion "$1" "${s}"
  done
}
land() { # land <name> <date> <version>; the exit code is the landing's
  timed "$1-land-$2-v$3" "${COMPOSE[@]}" --profile lakehouse run --rm -T -e ODP_LANDING_BUCKET spark \
    python -m open_data_platform.ingestion.bioguardia.landing land \
    --source bioguardia_ops --export-date "$2" --export-version "$3" --lookback-days 0 --no-coverage
}
drops_in_force() { # DAY:VERSION,... of the landed ops drops, from the calendar
  q "SELECT array_join(array_agg(cast(export_date AS varchar) || ':' || cast(export_version AS varchar) ORDER BY export_date), ',') FROM iceberg.gold_audit.${T_CALENDAR} WHERE source_id = 'bioguardia_ops' AND drop_landed"
}
expect_drops() { # expect_drops <version of 11-30> [,later drops]: the volumes are this run's, at this step
  need same "the landed drops are those this step starts from" \
    "2026-11-26:1,2026-11-27:1,2026-11-28:1,2026-11-29:1,2026-11-30:$1,2026-12-01:1,2026-12-02:1${2:-}" \
    "$(drops_in_force)"
}
telemetry_to() { # the last UTC day of the backfill in Silver
  q "SELECT cast(max(cast(event_hour AT TIME ZONE 'UTC' AS date)) AS varchar) FROM ${T_SILVER}.bioguardia_telemetry__readings_device_hour"
}
findings() { # rows and an order-free checksum of the findings table
  q "SELECT cast(count(*) AS varchar) || ' ' || coalesce(to_hex(checksum(ROW($(tm_columns "${FINDINGS}")))), '-') FROM iceberg.${FINDINGS}"
}
hour_files() { # one line per local day: the last commit and rows of its zone-hours
  q "SELECT cast(cast(partition.event_hour AT TIME ZONE '-03:00' AS date) AS varchar) || ' ' || cast(max(data_sequence_number) AS varchar) || ' ' || cast(sum(record_count) AS varchar) FROM ${T_SILVER}.\"bioguardia_telemetry__readings_zone_hour\$files\" GROUP BY cast(partition.event_hour AT TIME ZONE '-03:00' AS date) ORDER BY 1"
}

stack() { # not with make: its recipes load .env.example over ENV_FILE's values
  local ivy=.local/spark-ivy
  room 2
  need check "no other checkout's container is in the way" timed stack-names scripts/stack_names.sh
  need check "Trino's secrets" timed stack-secrets uv run python -m open_data_platform.trino_auth setup
  need check "PostgreSQL, MinIO and Trino" timed stack-up "${COMPOSE[@]}" --profile lakehouse up -d --wait postgres minio trino
  mkdir -p "${ivy}/cache" "${ivy}/jars" "${ivy}/local"
  chmod -R a+rwX "${ivy}" 2> /dev/null # jars of an earlier uid stay readable
  need check "the Spark jars" timed stack-jars "${T_RUN[@]}" spark /opt/odp/spark/warm_ivy.sh
}

batch() {
  room 1
  tm_quiet
  need same "the telemetry tables" ready "$(tm_tables_seen)"
  expect_drops 1
  need same "the wildfire marts do not exist yet" 0 \
    "$(q "SELECT count(*) FROM iceberg.information_schema.tables WHERE table_schema = 'bioguardia_wildfire'")"
  tm_tables_away "${T_TABLES[@]}"
  need check "a first build without telemetry" tm_build "${T_TAG}-batch"
  same "every fire has no_sensor_data and no alert" "true" \
    "$(q "SELECT cast(count(*) > 0 AND bool_and(sensor_status = 'no_sensor_data' AND alert_count = 0) AS varchar) FROM iceberg.${FIRES}")"
  same "every risk row is a hotspot row with no ground measure" "true" \
    "$(q "SELECT cast(count(*) > 0 AND bool_and(hotspot_count > 0 AND smoke_ppm_max IS NULL AND smoke_hours_observed = 0) AS varchar) FROM iceberg.${RISK}")"
  tm_totals "$(tm_days)" | lines
  tm_tables_back
  same "the telemetry tables are back" ready "$(tm_tables_seen)"
  check "the next build reads the telemetry" tm_build "${T_TAG}-batch-back"
  tm_days_built "${T_TAG}-batch-back"
  tm_cost "${T_TAG}-batch-back"
  same "some fire has an alert and some zone-day a smoke sensor" "true" \
    "$(q "SELECT cast((SELECT max(alert_count) FROM iceberg.${FIRES}) > 0 AND (SELECT max(smoke_hours_observed) FROM iceberg.${RISK}) > 0 AS varchar)")"
  tm_totals "$(tm_days)" | lines
}

tests() {
  room 1
  check "the time spines" timed "${T_TAG}-spines" "${T_RUN[@]}" spark python -m open_data_platform.lakehouse.dbt_exec build \
    --select bioguardia_time_spine_day bioguardia_time_spine_hour --project-dir /opt/odp/repo/dbt \
    --profiles-dir /opt/odp/repo/dbt --target-path /tmp/dbt-target --log-path /tmp/dbt-logs
  check "dbt unit tests" tm_test "${T_TAG}-unit" test_type:unit,path:models/bioguardia_wildfire test_type:unit,path:models/bioguardia_shared
  check "reconciliation tests" tm_test "${T_TAG}-reconcile" path:tests/reconciliation/bioguardia_wildfire
  q "SELECT 'findings ' || issue_class || ' ' || reason || ' ' || cast(count(*) AS varchar) FROM iceberg.${FINDINGS} GROUP BY issue_class, reason ORDER BY 1" | lines
}

fires() {
  local drops to
  drops="$(drops_in_force)"
  to="$(telemetry_to)"
  log "    drops ${drops}, telemetry to ${to}"
  check "the marts hold the generator's fires" timed "${T_TAG}-fires" \
    uv run python scripts/odp_102_fires_compare.py --drops "${drops}" --telemetry-to "${to}"
  lines < "${OUT}/${T_TAG}-fires.out"
  check "reconciliation tests" tm_test "${T_TAG}-fires-reconcile" path:tests/reconciliation/bioguardia_wildfire
}

metrics() {
  local out="${OUT}/${T_TAG}-metrics.out"
  # pyproject.toml has one -q; a second one would hide the skipped count.
  check "metrics" timed "${T_TAG}-metrics" uv run pytest -p no:warnings -s -m integration \
    tests/integration/lakehouse/test_bioguardia_metrics_live.py \
    -k "fire or alert_lead or validates or every_metric or spines"
  grep -E "groups with a value|NOT VERIFIED|passed|failed" "${out}" | lines
  check "the metric checks ran" grep -qE '^[0-9]+ passed' "${out}"
  check "no metric check was skipped or empty" bash -c "! grep -qE 'skipped|NOT VERIFIED' '${out}'"
}

daily() {
  local DAY before record read days
  check "a full refresh" tm_build "${T_TAG}-whole" --full-refresh
  before="$(tm_days)"
  record="$(tm_record)"
  days="$(awk -v m="${RISK#*.}" '$1 == m { print $2 }' <<< "${before}")"
  need check "the risk mart has days" test -n "${days}"
  need check "every day of a fire is one of them" test -z \
    "$(awk -v m="${FIRES#*.}" '$1 == m { print $2 }' <<< "${before}" | grep -vxF "${days}")"
  for DAY in ${days}; do
    tm_forget
    check "${DAY} built alone" tm_build "${T_TAG}-daily-${DAY}"
    read="$(tm_days_built "${T_TAG}-daily-${DAY}" | grep -oE "${RISK#*.}: [0-9]+")"
    same "${DAY}: the risk mart read one day" "${RISK#*.}: 1" "${read}"
  done
  same "every mart equals the full refresh" "${before}" "$(tm_days)"
  same "the record is as before" "${record}" "$(tm_record)"
}

round() { # round <function>: leaves the findings, which no shared round compares, alone
  local held
  room 1
  held="$(findings)"
  "$1"
  same "the findings table is as before" "${held}" "$(findings)"
}

frp_of() { # frp_of <day> <table> <day column> <power column>: the day's hotspots with a zone
  q "SELECT cast(coalesce(sum($4), 0) AS varchar) FROM iceberg.$2 WHERE $3 = DATE '$1' AND zone_id IS NOT NULL"
}
version2() {
  local day=2026-11-30 before after mart
  room 4
  tm_quiet
  expect_drops 1
  before="$(frp_of "${day}" "${RISK}" event_day hotspot_frp_mw)"
  # The generator schedules no version 2 in these days, and corrects 1 hotspot
  # in 100, so write one that lowers the radiative power of all of them.
  need check "version 2 of ${day}" timed version2-generate uv run python -c '
import os, sys
from datetime import date
from types import SimpleNamespace
from open_data_platform.object_storage import client_from_env
from open_data_platform.simulators.bioguardia.context import DayContext
from open_data_platform.simulators.bioguardia.drop import BucketTarget, generate_drop
from open_data_platform.simulators.bioguardia.world import WorldConfig, build_world
usual = DayContext.correction_stream
DayContext.correction_stream = lambda self, table: (
    SimpleNamespace(random=lambda: 0.0) if table == "fire_hotspots" else usual(self, table)
)
client = client_from_env(os.environ)
generate_drop(
    build_world(WorldConfig.from_env()), "bioguardia_ops", date.fromisoformat(sys.argv[1]), 2,
    BucketTarget(client, os.environ["ODP_LANDING_BUCKET"]),
    BucketTarget(client, os.environ["ODP_EVALUATION_BUCKET"]),
)
' "${day}"
  need check "landed" land version2 "${day}" 2
  pre_gold version2
  tm_only_days "version 2 of ${day}" "${RISK}" "${day}" medallion version2 dbt-build
  # tm_only_days builds once more, so look for the marts in dbt-build's output.
  for mart in "${MARTS[@]}"; do
    check "dbt-build built ${mart#*.}" grep -qE "OK created .*model ${mart//./\\.}[ .]" \
      <(sed 's/\x1b\[[0-9;]*m//g' "${OUT}/version2-dbt-build.out")
  done
  # The day's checksum holds day_build_id, which any new file changes.
  after="$(frp_of "${day}" "${RISK}" event_day hotspot_frp_mw)"
  check "the radiative power of ${day} was above 0" grep -q '[1-9]' <<< "${before}"
  check "it changed" test "${before}" != "${after}"
  same "it is Silver's" "$(frp_of "${day}" silver.bioguardia_ops__fire_hotspots _event_day frp_mw)" "${after}"
  same "the calendar names version 2" "${day}:2" "$(drops_in_force | tr ',' '\n' | grep "^${day}:")"
}

gap() {
  local rc
  room 4
  tm_quiet
  expect_drops 2
  need check "two drops" timed gap-generate "${COMPOSE[@]}" --profile sources run --rm -T bioguardia-ops-export \
    export generate --source ops --start 2026-12-03 --end 2026-12-04 --workers 2
  need check "2026-12-03 loses a file" timed gap-lose uv run python -c '
import os
from open_data_platform.object_storage import client_from_env
client_from_env(os.environ).delete_object(
    Bucket=os.environ["ODP_LANDING_BUCKET"],
    Key="bioguardia_ops/export_date=2026-12-03/export_version=1/zones.csv.gz",
)
'
  land gap 2026-12-03 1
  rc=$?
  need check "it is rejected at landing (rc=${rc})" test "${rc}" = 77
  need check "2026-12-04 landed" land gap 2026-12-04 1
  pre_gold gap
  # 12-04 has no telemetry yet and no generated fire, so it has no risk row.
  tm_only_days "the gap and the day after" "${RISK}" 2026-12-03 true
  same "2026-12-03 has risk rows, none with a landed drop or a hotspot count" "true" \
    "$(q "SELECT cast(count(*) > 0 AND NOT bool_or(ops_drop_landed) AND count(hotspot_count) = 0 AS varchar) FROM iceberg.${RISK} WHERE event_day = DATE '2026-12-03'")"
}

late() {
  local before changed
  room 4
  tm_quiet
  expect_drops 2 ,2026-12-04:1
  before="$(hour_files)"
  need check "one more telemetry day" timed late-backfill scripts/telemetry_backfill.sh 2026-12-04 2026-12-04 odp102
  changed="$(diff <(echo "${before}") <(hour_files) | sed -n 's/^[<>] //p' | cut -d' ' -f1 | sort -u \
    | awk '$1 >= "2026-11-26" && $1 <= "2026-12-04"')"
  log "    days with new zone-hour files: $(tr '\n' ' ' <<< "${changed}")"
  check "2026-12-04 is one of them" grep -qx 2026-12-04 <<< "${changed}"
  tm_only_days "the late telemetry" "${RISK}" "${changed}" true
}

# A wrong project name would start the stack on empty volumes.
[[ -n "$(docker volume ls -q --filter "label=com.docker.compose.project=${COMPOSE_PROJECT_NAME}")" ]] \
  || { echo "no Docker volume belongs to the project ${COMPOSE_PROJECT_NAME}" >&2; exit 2; }
for name in "$@"; do
  if ((FAILURES > 0)); then
    log "stopped before ${name}: each step starts from what the one before left"
    break
  fi
  SCENARIO="${name}"
  case "${name}" in
    stack | batch | tests | fires | metrics | version2 | gap | late) "${name}" ;;
    daily) round daily ;;
    idle) round tm_idle ;;
    kill) round tm_kill ;;
    refresh) round tm_full_refresh ;;
    held) round tm_held ;;
    failed) round tm_failed_mart ;;
    *) echo "unknown step ${name}" >&2; exit 2 ;;
  esac
done
log "failures: ${FAILURES}"
exit $((FAILURES > 0))

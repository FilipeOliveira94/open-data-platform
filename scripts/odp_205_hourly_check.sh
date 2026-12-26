#!/usr/bin/env bash
# ODP-205 live evidence: the hourly refresh of the watershed marts, on the DAG
# watershed_gold_hourly with the live telemetry producer.
#
#   export ENV_FILE=<main checkout>/.env COMPOSE_PROJECT_NAME=odp-205
#   scripts/odp_205_hourly_check.sh setup hourly hour idle open kill   # the day
#   scripts/odp_205_hourly_check.sh resume drop final                  # the day after
#
# Both variables are required. The project is a new one: `setup` needs empty
# volumes, and they are kept afterwards. Run the steps in this order; the script
# stops at the first step with a failure.
#
# It takes two days because Bronze lands a drop only once it is released, and
# "the day"'s drops are released at 02:00 (ops) and 06:00 (finance) local time
# of the day after. So `setup` starts after 06:00 local (09:00 UTC), and `drop`
# after 06:00 local of the next day. The stack may be stopped in between.
#
#   setup   Ops and finance drops of the two days before today, and of the first
#           of their month (canopy_surveys), to Silver. The
#           refresh is skipped: Gold was never built. The first Gold build; the
#           refresh is skipped again: there is no telemetry yet. Then a planted
#           Gold mark, the live producer, the Bronze stream and Airflow.
#   hourly  Two runs that telemetry Silver's Asset starts (up to about 3 hours).
#           New events arrive as provisional; only the two marts change. Prints
#           the time from event to mart and the bytes each run added. Ends with
#           the hourly DAGs paused. The first run follows the unpause at once,
#           so both may fall in one clock hour.
#   hour    One more run after a whole hourly cycle: it brings a newer hour.
#   idle    A run with nothing new commits nothing.
#   open    Skipped, with work left undone, while a batch Silver check and then
#           a telemetry Silver check is open; the next run catches up.
#   kill    A refresh whose MERGE is killed in Trino fails and commits nothing;
#           the next DAG run catches up. Once per mart.
#   resume  Starts the services again, after a stop or another project's stack.
#   drop    The hourly-built rows equal a full refresh. Then the ops drop of
#           the day through transform_lakehouse: three Asset events while it
#           holds the pool wait for it, no two pooled tasks overlap, the day is
#           final and the planted mark is cleared.
#   final   One more telemetry Silver run and refresh after the drop, equal to a
#           full refresh; the dbt reconciliation tests of the marts.
#
# "The day" is today's local (-03:00) date when `setup` ran, kept in
# .local/odp-205/day. A step does not start when it could take / below 15 GB
# free (exit 3). Output is names, dates, counts, checksums and times, never a
# row. Logs go to .local/odp-205/. Edit nothing in the repo while a step runs.
set -u
cd "$(dirname "${BASH_SOURCE[0]}")/.." || exit 1
OUT=".local/odp-205"
mkdir -p "${OUT}"
: "${ENV_FILE:?path of the .env to load}" "${COMPOSE_PROJECT_NAME:?a new Compose project for this check}"
# shellcheck source=scripts/lib/live_check.sh
. scripts/lib/live_check.sh
# After live_check.sh, which loads the env files: this world, not theirs.
export ODP_BIOGUARDIA_SEED=7 ODP_BIOGUARDIA_SCALE=0.1 ODP_TELEMETRY_RATE_SCALE=1

docker info > /dev/null 2>&1 || { echo "Docker does not answer" >&2; exit 2; }
project_volumes() { docker volume ls -q --filter "label=com.docker.compose.project=${COMPOSE_PROJECT_NAME}" | wc -l; }
# A new `setup` starts a new day; one refused over its volumes must not move it.
if [[ "${1:-}" == setup && "$(project_volumes)" == 0 ]]; then date -u -d '-3 hours' +%F > "${OUT}/day"; fi
[[ -s "${OUT}/day" ]] || { echo "no ${OUT}/day: run setup first, on empty volumes" >&2; exit 2; }
DAY="$(cat "${OUT}/day")"
DROPS=("$(date -u -d "${DAY} - 2 day" +%F)" "$(date -u -d "${DAY} - 1 day" +%F)")
# Gold needs canopy_surveys, which only the drop of a month's first day brings.
MONTH_DROP="${DROPS[1]%-*}-01"
ODP_BIOGUARDIA_HISTORY_START="$(date -u -d "${MONTH_DROP} - 7 day" +%F)"
export ODP_BIOGUARDIA_HISTORY_START

RIVER=bioguardia_watershed.mart_bioguardia_river_gauge_hours
SOIL=bioguardia_watershed.mart_bioguardia_soil_drought
MARTS=("${RIVER}" "${SOIL}")
SELECT=("${RIVER#*.}" "${SOIL#*.}")
# shellcheck source=scripts/lib/telemetry_marts_check.sh
. scripts/lib/telemetry_marts_check.sh

WATERSHED=watershed_gold_hourly
TASK=gold_watershed
BRONZE_DAG=telemetry_bronze_hourly
SILVER_DAG=telemetry_silver_hourly
TELEMETRY=("${COMPOSE[@]}" --profile streaming --profile lakehouse --profile telemetry)
STATE=lakehouse_state
PLANTED="layer = 'gold' AND source_id = 'bioguardia_finance' AND dataset = 'fine_payments'"
RECONCILE_TESTS=(path:tests/reconciliation/bioguardia_watershed/mart_bioguardia_river_gauge_hours.sql
  path:tests/reconciliation/bioguardia_watershed/mart_bioguardia_soil_drought.sql)

need() {  # need <check|same> <its arguments...>: stops the script when it fails
  local before="${FAILURES}"
  "$@"
  (( FAILURES == before )) && return
  log "stopped: the rest needs this"
  exit 1
}

released() {  # released <export date>: both of its drops are out (09:00 UTC the day after)
  (( $(date +%s) >= $(date -u -d "$1 + 1 day 09:00" +%s) ))
}
# The helpers reach PostgreSQL by its fixed container name, which another
# checkout's stack may hold: no step writes there unless it is this project's.
own_stack() {
  [[ "$(docker container inspect -f '{{index .Config.Labels "com.docker.compose.project"}} {{.State.Running}}' odp-postgres 2> /dev/null)" == "${COMPOSE_PROJECT_NAME} true" ]]
}
PLANTED_CHECK=""  # the kind of check `open` holds open now
restore_check() {
  [[ -z "${PLANTED_CHECK}" ]] && return
  log "interrupted: closing the planted ${PLANTED_CHECK} check"
  plant "${PLANTED_CHECK}" passed > /dev/null
}
KILLER=""  # the MERGE killer that `kill` runs in the background; it ignores Ctrl-C
clean_up() {
  [[ -z "${KILLER}" ]] || kill "${KILLER}" 2> /dev/null
  restore_check
}
trap clean_up EXIT
trap 'exit 130' INT TERM

# --- Runs -------------------------------------------------------------------

medallion() {  # medallion <label> <step...>; stops at the first step that fails
  local label="$1" s; shift
  for s in "$@"; do
    timed "${label}-${s}" "${T_RUN[@]}" spark python -m open_data_platform.lakehouse.medallion_build \
      "${s}" --run-label "odp205-${label}-${TAG}" || return
  done
}
by_hand() {  # by_hand <name>: the refresh step outside Airflow; 99 when skipped
  timed "$1" "${T_RUN[@]}" spark python -m open_data_platform.lakehouse.medallion_build \
    gold-watershed --run-label "odp205-$1-${TAG}" --skip-exit-code 99
}
by_hand_skips() {  # by_hand_skips <name> <text it has to print>
  local rc
  by_hand "$1"; rc=$?
  check "$1: skipped, because of \"$2\"" test "${rc}" = 99
  check "$1: it says so, and starts no dbt" grep -q "gold-watershed: .*$2.*; no model built" "${OUT}/$1.out"
}
dag_run() {  # dag_run <name> <success|skipped>: one manual run of the DAG
  local run="odp205-$1-${TAG}"
  trigger "${WATERSHED}" "${run}"
  wait_run "${WATERSHED}" "${run}" 1800
  same "$1: the task ended $2" "$2" "$(ti_state "${WATERSHED}" "${run}" "${TASK}" | cut -d' ' -f1)"
  same "$1: the run ended well" success "$(last_state)"
}
generate_land() {  # generate_land <first day> <last day> [flags]: both sources, to Bronze's door
  local first="$1" last="$2" source day; shift 2
  for source in ops finance; do
    timed "generate-${source}-${first}" "${COMPOSE[@]}" --profile sources run --rm -T bioguardia-ops-export \
      export generate --source "${source}" --start "${first}" --end "${last}" --workers 4 "$@" || return
    for (( day = 0; ; day++ )); do
      local d; d="$(date -u -d "${first} + ${day} day" +%F)"
      [[ "${d}" > "${last}" ]] && break
      timed "land-${source}-${d}" "${COMPOSE[@]}" --profile lakehouse run --rm -T -e ODP_LANDING_BUCKET spark \
        python -m open_data_platform.ingestion.bioguardia.landing land --source "bioguardia_${source}" \
        --export-date "${d}" --export-version 1 --lookback-days 0 --no-coverage || return
    done
  done
}
whole() {  # whole <name>: a full refresh of the two marts alone
  timed "$1" "${T_RUN[@]}" spark python -m open_data_platform.lakehouse.dbt_exec build --full-refresh \
    --select "${SELECT[@]}" --exclude tag:reconciliation test_type:unit \
    --project-dir /opt/odp/repo/dbt --profiles-dir /opt/odp/repo/dbt \
    --target-path /tmp/dbt-target --log-path /tmp/dbt-logs
}
active_runs() { afq "SELECT count(*) FROM dag_run WHERE dag_id = '$1' AND state IN ('queued', 'running')"; }
hourly_dags() {  # hourly_dags pause|unpause; a pause waits for what still runs
  local dag waited=0
  for dag in "${BRONZE_DAG}" "${SILVER_DAG}"; do airflow dags "$1" "${dag}" > /dev/null; done
  [[ "$1" == pause ]] || return 0
  while (( waited < 1800 )); do
    [[ "$(active_runs "${BRONZE_DAG}")$(active_runs "${SILVER_DAG}")$(active_runs "${WATERSHED}")" == 000 ]] && return 0
    sleep 10; waited=$((waited + 10))
  done
  return 1
}

# --- State ------------------------------------------------------------------

forget_day() {  # deletes the day from the marts only, so a refresh has work to do
  local mart
  for mart in "${MARTS[@]}"; do
    q "DELETE FROM iceberg.${mart} WHERE event_day = DATE '${DAY}'" > /dev/null
  done
}
mart_snapshots() { tm_snapshots | grep -v "^${T_RECORD#*.} "; }
rows_of_day() { q "SELECT count(*) FROM iceberg.$1 WHERE event_day = DATE '${DAY}' AND ${2:-true}"; }
artifacts() {  # every object of the dbt artifacts bucket, with its ETag
  uv run python -c '
import os
from open_data_platform.object_storage import client_from_env
pages = client_from_env(os.environ).get_paginator("list_objects_v2").paginate(Bucket=os.environ["ODP_DBT_ARTIFACTS_BUCKET"])
for item in (o for page in pages for o in page.get("Contents", ())):
    print("artifact", item["Key"], item["ETag"])
'
}
# What the refresh must leave alone: every Iceberg table but its two marts (the
# telemetry stream writes its own all the time), the Gold and Silver marks, the
# batch checks and the published artifacts.
others() {
  catalog_versions | grep -v telemetry | grep -vE "^(${RIVER}|${SOIL}) "
  pgq "${CATALOG_DB}" "SELECT 'mark', * FROM ${STATE}.pending_layers ORDER BY 2, 3, 4"
  pgq "${CATALOG_DB}" "SELECT 'check', layer, source_id, dataset, status, marked_at, checked_at FROM ${STATE}.layer_checks ORDER BY 2, 3, 4"
  artifacts
}
same_others() {  # same_others <description> <file of others() before>
  others > "${OUT}/others-now.txt"
  log "    compared $(grep -c '^[a-z_]*\.' "$2") tables, $(grep -c '^mark ' "$2") marks, $(grep -c '^check ' "$2") checks, $(grep -c '^artifact ' "$2") artifacts"
  check "$1: every kind of state was compared" test "$(grep -oE '^(bioguardia_shared\.|gold_audit\.|mark |check |artifact )' "$2" | sort -u | wc -l)" = 5
  check "$1: nothing but the two marts changed" diff -q "$2" "${OUT}/others-now.txt"
}
mart_bytes() {  # stored bytes under a mart's location, old snapshots included
  uv run python -c '
import os, sys
from open_data_platform.object_storage import client_from_env
prefix = "gold/" + sys.argv[1].replace(".", "/") + "/"
pages = client_from_env(os.environ).get_paginator("list_objects_v2").paginate(Bucket=os.environ["ODP_WAREHOUSE_BUCKET"], Prefix=prefix)
print(sum(o["Size"] for page in pages for o in page.get("Contents", ())))
' "$1"
}
newest_event() {  # newest reading of a gauge or soil sensor in Silver
  q "SELECT to_iso8601(max(event_time)) FROM iceberg.silver.bioguardia_telemetry__readings WHERE device_type IN ('river_gauge', 'soil_moisture')"
}
committed() { q "SELECT to_iso8601(max(committed_at)) FROM iceberg.${1%.*}.\"${1#*.}\$snapshots\""; }
minutes() { echo $(( ($(date -d "$2" +%s) - $(date -d "$1" +%s)) / 60 )); }  # minutes <from> <to>

# --- Steps ------------------------------------------------------------------

start_stream() { "${TELEMETRY[@]}" up -d kafka kafka-init bioguardia-telemetry telemetry-bronze; }
start_airflow() { "${COMPOSE[@]}" --profile orchestration up -d --wait airflow-apiserver airflow-scheduler airflow-dag-processor; }

setup() {
  room 8
  need same "the project has no volume yet" 0 "$(project_volumes)"
  need check "the drops of ${DROPS[1]} are released (06:00 local)" released "${DROPS[1]}"
  log "    the day is ${DAY}; drops of ${DROPS[*]}"
  # What `make stack-names trino-auth spark-ivy-warm` does, with ENV_FILE's values.
  need check "the container names are free" timed setup-names scripts/stack_names.sh
  need check "Trino secrets" timed setup-trino-auth uv run python -m open_data_platform.trino_auth setup
  need check "services" timed setup-services "${COMPOSE[@]}" --profile lakehouse up -d --wait postgres minio trino
  mkdir -p .local/spark-ivy/{cache,jars,local}
  chmod -R a+rwX .local/spark-ivy 2> /dev/null  # jars of an earlier uid stay readable
  need check "Spark jars" timed setup-jars "${T_RUN[@]}" spark /opt/odp/spark/warm_ivy.sh
  need check "buckets" timed setup-buckets uv run python -c '
import os
from open_data_platform.object_storage import client_from_env, ensure_bucket
client = client_from_env(os.environ)
for name in ("ODP_LANDING_BUCKET", "ODP_EVALUATION_BUCKET", "ODP_RAW_BUCKET", "ODP_WAREHOUSE_BUCKET", "ODP_DBT_ARTIFACTS_BUCKET", "ODP_AIRFLOW_LOG_BUCKET"):
    ensure_bucket(client, os.environ[name])
'
  if [[ "${MONTH_DROP}" < "${DROPS[0]}" ]]; then
    need check "the drop of ${MONTH_DROP}" generate_land "${MONTH_DROP}" "${MONTH_DROP}"
  fi
  need check "drops" generate_land "${DROPS[0]}" "${DROPS[1]}"
  need check "to Silver" medallion setup ensure-catalog bronze bronze-checks silver silver-scd2 silver-checks stage-quarantine
  by_hand_skips before-gold "first Gold build"
  same "no watershed table was created" 0 \
    "$(q "SELECT count(*) FROM iceberg.information_schema.tables WHERE table_schema = 'bioguardia_watershed'")"
  need check "the first Gold build" medallion setup dbt-build
  by_hand_skips before-telemetry "telemetry Silver tables are absent"
  # A pending mark that no refresh may read or complete.
  pgq "${CATALOG_DB}" "INSERT INTO ${STATE}.pending_layers (layer, source_id, dataset, marked_by_run, marked_at) VALUES ('gold', 'bioguardia_finance', 'fine_payments', 'odp205-planted', now())" > /dev/null
  need same "a Gold mark is planted" 1 "$(pgq "${CATALOG_DB}" "SELECT count(*) FROM ${STATE}.pending_layers WHERE ${PLANTED}")"
  need check "the live producer and the Bronze stream" timed setup-stream start_stream
  need check "Airflow" timed setup-airflow start_airflow
  local waited=0
  while (( waited < 300 )) && [[ "$(afq "SELECT count(*) FROM dag WHERE dag_id = '${WATERSHED}'")" != 1 ]]; do sleep 5; waited=$((waited + 5)); done
  same "the DAG is paused at creation" t "$(afq "SELECT is_paused FROM dag WHERE dag_id = '${WATERSHED}'")"
}

hourly_run() {  # hourly_run <1|2> <since> <newest event of the run before>
  local n="$1" run mart state event_before="$3" waited=0 files
  run=""
  while (( waited < 9000 )); do  # a run the Asset started, whose task ran
    run="$(afq "SELECT t.run_id FROM task_instance t JOIN dag_run r USING (dag_id, run_id) WHERE t.dag_id = '${WATERSHED}' AND r.run_type = 'asset_triggered' AND t.state = 'success' AND r.created_at >= '$2' ORDER BY t.end_date LIMIT 1")"
    [[ -n "${run}" ]] && break
    state="$(afq "SELECT count(*) FROM dag_run WHERE dag_id IN ('${BRONZE_DAG}', '${SILVER_DAG}', '${WATERSHED}') AND state = 'failed' AND created_at >= '$2'")"
    [[ "${state}" == 0 ]] || log "    ${state} failed hourly runs so far"
    sleep 30; waited=$((waited + 30))
  done
  need check "run ${n}: the Asset started it and it ran" test -n "${run}"
  show_tis "${WATERSHED}" "${run}"
  step_runs "${run}"
  for mart in "${MARTS[@]}"; do
    same "run ${n}: ${mart#*.}: every row of ${DAY} is provisional" "$(rows_of_day "${mart}")" "$(rows_of_day "${mart}" provisional)"
    check "run ${n}: ${mart#*.} has rows of ${DAY}" test "$(rows_of_day "${mart}")" -gt 0
    files="$(q "SELECT coalesce(element_at(summary, 'added-files-size'), '0') || ' bytes, ' || coalesce(element_at(summary, 'added-records'), '0') || ' rows added' FROM iceberg.${mart%.*}.\"${mart#*.}\$snapshots\" ORDER BY committed_at DESC LIMIT 1")"
    log "    run ${n}: ${mart#*.}: ${files}; $(rows_of_day "${mart}") rows of the day; $(mart_bytes "${mart}") bytes stored"
  done
  LAST_HOUR="$(q "SELECT cast(max(hour_start) AS varchar) FROM iceberg.${RIVER}")"
  LAST_EVENT="$(newest_event)"
  local commit; commit="$(committed "${RIVER}")"
  log "    run ${n}: newest hour ${LAST_HOUR} local; newest event ${LAST_EVENT}; river commit ${commit}"
  log "    run ${n}: the newest event waited $(minutes "${LAST_EVENT}" "${commit}") minutes"
  [[ -z "${event_before}" ]] || log "    run ${n}: the first event after ${event_before} waited about $(minutes "${event_before}" "${commit}") minutes, the longest wait"
  log "    run ${n}: scratch folder of the run: $("${COMPOSE[@]}" exec -T airflow-scheduler du -sk "/opt/odp/work/${run//[^A-Za-z0-9._-]/_}" 2> /dev/null | cut -f1) kB"
}
hourly() {
  room 6
  local since first first_hour first_event created
  same "no refresh ran yet: no row of ${DAY}" 0 "$(rows_of_day "${RIVER}")"
  others > "${OUT}/others-hourly.txt"
  since="$(now)"
  airflow dags unpause "${WATERSHED}" > /dev/null
  hourly_dags unpause
  hourly_run 1 "${since}" ""
  first_hour="${LAST_HOUR}"; first_event="${LAST_EVENT}"
  first="$(mart_snapshots)"
  created="$(now)"
  hourly_run 2 "${created}" "${first_event}"
  same "both marts have a snapshot after run 1" 2 "$(grep -c . <<< "${first}")"
  same "run 2 committed to both marts" 2 "$(mart_snapshots | grep -vxFf <(echo "${first}") | grep -c .)"
  check "run 2 brought newer events (hour ${first_hour}, then ${LAST_HOUR})" test "${LAST_EVENT}" \> "${first_event}"
  need check "the hourly DAGs are paused and idle" hourly_dags pause
  same_others "after two runs" "${OUT}/others-hourly.txt"
  tm_days | awk '{ print $1, $2, $3 " rows" }' | lines
}
hour() {
  local since first_hour first_event
  first_event="$(newest_event)"
  first_hour="$(q "SELECT cast(max(hour_start) AS varchar) FROM iceberg.${RIVER}")"
  others > "${OUT}/others-hour.txt"
  since="$(now)"
  hourly_dags unpause
  hourly_run 3 "${since}" "${first_event}"
  check "run 3 brought a newer hour (${first_hour}, then ${LAST_HOUR})" test "${LAST_HOUR}" \> "${first_hour}"
  need check "the hourly DAGs are paused and idle" hourly_dags pause
  same_others "after run 3" "${OUT}/others-hour.txt"
}

resume() {
  need check "the container names are free" timed resume-names scripts/stack_names.sh
  need check "services" timed resume-services "${COMPOSE[@]}" --profile lakehouse up -d --wait postgres minio trino
  need check "the live producer and the Bronze stream" timed resume-stream start_stream
  need check "Airflow" timed resume-airflow start_airflow
}

quiet() {  # quiet <step>: the steps below compare rows, so telemetry Silver must
  # stand still, and the marts must hold what it wrote since the last refresh
  need check "the hourly DAGs are paused and idle" hourly_dags pause
  dag_run "catch-up-$1" success
}
idle() {
  local before
  quiet idle
  before="$(mart_snapshots)"
  others > "${OUT}/others-idle.txt"
  dag_run idle success
  same "neither mart has a new snapshot" "${before}" "$(mart_snapshots)"
  same_others "idle" "${OUT}/others-idle.txt"
}

BATCH_CHECK="layer = 'silver' AND source_id = 'bioguardia_ops' AND dataset = 'devices'"
TELEMETRY_CHECK="finished_at = (SELECT max(finished_at) FROM ${STATE}.telemetry_silver_runs)"
plant() {  # plant <batch|telemetry> <failed|passed>: prints the rows changed
  if [[ "$1" == batch ]]; then
    pgq "${CATALOG_DB}" "WITH u AS (UPDATE ${STATE}.layer_checks SET status = '$2' WHERE ${BATCH_CHECK} RETURNING 1) SELECT count(*) FROM u"
  else
    pgq "${CATALOG_DB}" "WITH u AS (UPDATE ${STATE}.telemetry_silver_runs SET check_status = '$2' WHERE ${TELEMETRY_CHECK} RETURNING 1) SELECT count(*) FROM u"
  fi
}
planted_status() {  # planted_status <batch|telemetry>
  if [[ "$1" == batch ]]; then
    pgq "${CATALOG_DB}" "SELECT status FROM ${STATE}.layer_checks WHERE ${BATCH_CHECK}"
  else
    pgq "${CATALOG_DB}" "SELECT check_status FROM ${STATE}.telemetry_silver_runs WHERE ${TELEMETRY_CHECK}"
  fi
}
open_checks() {
  local before held kind
  quiet open
  before="$(tm_days)"
  for kind in batch telemetry; do
    # So that closing it again is also restoring it.
    need same "${kind}: the check has passed so far" passed "$(planted_status "${kind}")"
    forget_day
    same "${kind}: ${DAY} is gone from the river mart" 0 "$(rows_of_day "${RIVER}")"
    same "${kind}: ${DAY} is gone from the soil mart" 0 "$(rows_of_day "${SOIL}")"
    held="$(mart_snapshots)"
    PLANTED_CHECK="${kind}"
    same "${kind}: one check is open" 1 "$(plant "${kind}" failed)"
    dag_run "${kind}-open" skipped
    same "${kind}: no mart has a new snapshot" "${held}" "$(mart_snapshots)"
    same "${kind}: the check is closed again" 1 "$(plant "${kind}" passed)"
    PLANTED_CHECK=""
    dag_run "${kind}-closed" success
    same "${kind}: every mart is as before" "${before}" "$(tm_days)"
  done
}

kill_refresh() {
  local before held mart attempt name killed
  quiet kill
  before="$(tm_days)"
  for mart in "${MARTS[@]}"; do
    killed=""
    # One hour of telemetry merges in about 0.1 s, so most kills come late: after
    # the end, or after the commit but before Trino calls the query finished.
    for (( attempt = 1; attempt <= 25; attempt++ )); do
      forget_day
      held="$(mart_snapshots | grep "^${mart#*.} ")"
      name="kill-${mart#*.}-${attempt}"
      uv run python scripts/lib/kill_trino_merge.py "${mart}" > "${OUT}/${name}-killer.out" 2>&1 &
      KILLER=$!
      if by_hand "${name}"; then
        kill "${KILLER}" 2> /dev/null; wait "${KILLER}" 2> /dev/null
        KILLER=""
        log "    attempt ${attempt}: the MERGE was over before the kill"
        continue
      fi
      wait "${KILLER}" && killed=yes
      KILLER=""
      [[ -z "${killed}" || "$(mart_snapshots | grep "^${mart#*.} ")" == "${held}" ]] && break
      killed=""
      log "    attempt ${attempt}: killed after its commit"
      same "${mart#*.}: that commit is whole" "$(grep "^${mart#*.} " <<< "${before}")" "$(tm_days | grep "^${mart#*.} ")"
    done
    check "${mart#*.}: its MERGE was killed before it committed, and the refresh failed" test -n "${killed}"
    lines < "${OUT}/${name}-killer.out"
    same "${mart#*.}: the killed refresh committed nothing to it" "${held}" "$(mart_snapshots | grep "^${mart#*.} ")"
    dag_run "after-kill-${mart#*.}" success
    same "${mart#*.}: the next run brought every mart back" "${before}" "$(tm_days)"
  done
}

asset_events() {  # asset_events <n>: telemetry Silver's Asset, n events through the REST API
  AF_USER="${AIRFLOW_ADMIN_USER:-airflow}" AF_PASSWORD="${AIRFLOW_ADMIN_PASSWORD:-odp}" \
    "${COMPOSE[@]}" exec -T -e AF_USER -e AF_PASSWORD airflow-scheduler python - \
    "$(afq "SELECT id FROM asset WHERE name = 'silver_bioguardia_telemetry'")" "$1" <<'EOF'
import json, os, sys, urllib.request

base = "http://airflow-apiserver:8080"
def post(path, body, token=None):
    headers = {"Content-Type": "application/json"}
    if token:
        headers["Authorization"] = f"Bearer {token}"
    req = urllib.request.Request(base + path, data=json.dumps(body).encode(), headers=headers)
    with urllib.request.urlopen(req) as resp:
        return json.load(resp)
token = post("/auth/token", {"username": os.environ["AF_USER"], "password": os.environ["AF_PASSWORD"]})["access_token"]
for _ in range(int(sys.argv[2])):
    post("/api/v2/assets/events", {"asset_id": int(sys.argv[1]), "extra": {}}, token)
EOF
}
drop() {
  room 6
  local before since run="odp205-drop-${TAG}" waited=0 mart
  need check "the drops of ${DAY} are released (06:00 local of the day after)" released "${DAY}"
  quiet drop
  before="$(tm_days)"
  check "a full refresh" whole whole-before-drop
  same "the hourly-built rows equal the full refresh" "${before}" "$(tm_days)"

  need check "the drop of ${DAY}" generate_land "${DAY}" "${DAY}"
  airflow dags unpause "${TRANSFORM}" > /dev/null
  since="$(now)"
  trigger "${TRANSFORM}" "${run}"
  need check "transform_lakehouse holds the pool" wait_ti "${TRANSFORM}" "${run}" silver running
  need check "three events of the telemetry Asset" asset_events 3
  need check "they start a refresh" test -n "$(wait_new_run "${WATERSHED}" "${since}" 120)"
  sleep 15
  same "it waits while silver runs" "running scheduled" \
    "$(ti_state "${TRANSFORM}" "${run}" silver | cut -d' ' -f1) $(ti_state "${WATERSHED}" "$(newest_run "${WATERSHED}" "${since}")" "${TASK}" | cut -d' ' -f1)"
  wait_run "${TRANSFORM}" "${run}"
  same "the refresh of the drop ended well" success "$(last_state)"
  while (( waited < 1800 )) && [[ "$(active_runs "${WATERSHED}")" != 0 ]]; do sleep 10; waited=$((waited + 10)); done
  airflow dags pause "${TRANSFORM}" > /dev/null
  afq "SELECT dag_id, task_id, state, to_char(start_date AT TIME ZONE 'UTC', 'HH24:MI:SS'), to_char(end_date AT TIME ZONE 'UTC', 'HH24:MI:SS') FROM task_instance WHERE pool = '${LAKEHOUSE_POOL}' AND start_date >= '${since}' ORDER BY start_date" | lines
  check "pooled tasks of both DAGs ran" test "$(afq "SELECT count(DISTINCT dag_id) FROM task_instance WHERE pool = '${LAKEHOUSE_POOL}' AND start_date >= '${since}'")" = 2
  same "no two of them overlapped" 0 \
    "$(afq "SELECT count(*) FROM task_instance a JOIN task_instance b ON a.id < b.id AND a.start_date < b.end_date AND b.start_date < a.end_date WHERE a.pool = '${LAKEHOUSE_POOL}' AND b.pool = '${LAKEHOUSE_POOL}' AND a.start_date >= '${since}' AND b.start_date >= '${since}'")"
  log "    three events made $(runs_since "${WATERSHED}" "${since}") runs"
  same "every event was consumed" 3 \
    "$(afq "SELECT count(DISTINCT e.event_id) FROM dagrun_asset_event e JOIN dag_run r ON r.id = e.dag_run_id WHERE r.dag_id = '${WATERSHED}' AND r.created_at >= '${since}'")"
  check "in one run, or one and its follow-up" test "$(runs_since "${WATERSHED}" "${since}")" -le 2
  same "each of them ended success or skipped" 0 \
    "$(afq "SELECT count(*) FROM dag_run r LEFT JOIN task_instance t USING (dag_id, run_id) WHERE r.dag_id = '${WATERSHED}' AND r.created_at >= '${since}' AND coalesce(t.state, 'none') NOT IN ('success', 'skipped')")"

  for mart in "${MARTS[@]}"; do
    check "${mart#*.} still has rows of ${DAY}" test "$(rows_of_day "${mart}")" -gt 0
    same "${mart#*.}: none of them is provisional" 0 "$(rows_of_day "${mart}" provisional)"
  done
  same "the record names ${DAY}" "${DAY} true" "$(tm_record | tail -n 1)"
  same "dbt_build cleared the planted mark" 0 "$(pgq "${CATALOG_DB}" "SELECT count(*) FROM ${STATE}.pending_layers WHERE ${PLANTED}")"
}

final() {
  local before run="odp205-final-${TAG}" since
  quiet final-before
  # The drop's devices change and the hours since: Silver, then the Asset.
  since="$(now)"
  airflow dags unpause "${SILVER_DAG}" > /dev/null
  trigger "${SILVER_DAG}" "${run}"
  wait_run "${SILVER_DAG}" "${run}" 2400
  need same "telemetry Silver and its checks" success "$(last_state)"
  run="$(wait_new_run "${WATERSHED}" "${since}" 300)"
  need check "its Asset started a refresh" test -n "${run}"
  wait_run "${WATERSHED}" "${run}" 1800
  same "the refresh ran" success "$(ti_state "${WATERSHED}" "${run}" "${TASK}" | cut -d' ' -f1)"
  quiet final-after
  same "no row of ${DAY} is provisional" 0 "$(rows_of_day "${RIVER}" provisional)"
  before="$(tm_days)"
  check "a full refresh" whole whole-final
  same "every mart equals the full refresh" "${before}" "$(tm_days)"
  awk '{ print $1, $2, $3 " rows" }' <<< "${before}" | lines
  check "the dbt reconciliation tests" tm_test final-reconcile "${RECONCILE_TESTS[@]}"
  sed 's/\x1b\[[0-9;]*m//g' "${OUT}/final-reconcile.out" | grep -oE "Done\. PASS.*" | lines
}

LAKEHOUSE_POOL=lakehouse_gold
(( $# > 0 )) || { echo "usage: $0 setup|hourly|hour|idle|open|kill|resume|drop|final ..." >&2; exit 2; }
for name in "$@"; do
  if (( FAILURES > 0 )); then
    log "stopped before ${name}: each step starts from what the one before left"
    break
  fi
  SCENARIO="check-${name}"
  if [[ "${name}" != setup && "${name}" != resume ]]; then
    need check "odp-postgres runs in ${COMPOSE_PROJECT_NAME}" own_stack
  fi
  case "${name}" in
    setup | hourly | hour | idle | resume | drop | final) "${name}" ;;
    open) open_checks ;;
    kill) kill_refresh ;;
    *) echo "unknown step ${name}" >&2; exit 2 ;;
  esac
done
log "failures: ${FAILURES}"
exit $((FAILURES > 0))

#!/usr/bin/env bash
# ODP-217 live evidence: every command of the runbooks runs, most of them
# during the failure they are for.
#
#   COMPOSE_PROJECT_NAME=odp-217 scripts/odp_217_runbook_check.sh \
#     setup landing month trino dbt disk keys stream summary
#   COMPOSE_PROJECT_NAME=odp-217 docker compose --profile '*' stop
#
#   setup    New volumes, services, Airflow, two days of ops drops and one of
#            finance (scale 0.1). One ops file is 10 bytes short.
#   landing  The first two ops days land or fail through Airflow, and the third
#            has no drop. Both days are repaired and landed as the runbooks say.
#   month    The days up to the first of a month, when the last table arrives.
#   trino    A refresh while Trino is stopped, then a sound one.
#   dbt      A refresh with a dbt test that finds a row, then a sound one.
#   disk     The commands about memory and disk.
#   keys     Wrong passwords for MinIO, PostgreSQL and Trino.
#   stream   The telemetry stream starts, stops, and loses messages.
#   summary  Fails when a command of a runbook was not run.
#
# A command is cut out of the Markdown and run as it is, with two differences:
# `make` gets `-o stack-names`, so that no container of another project is
# removed, and an override file renames the containers with fixed names. The
# settings are those of .env.example, and HOME is a folder of this check, so
# the machine's Trino passwords are neither read nor replaced.
# Output is names, counts and states, in .local/odp-217/.
set -u
cd "$(dirname "${BASH_SOURCE[0]}")/.." || exit 1
OUT="${PWD}/.local/odp-217"
[[ "${COMPOSE_PROJECT_NAME:-}" == odp-217 ]] || { echo "COMPOSE_PROJECT_NAME must be odp-217" >&2; exit 2; }
[[ ! -e .env && -z "${ENV_FILE:-}" ]] || { echo "this check runs without a .env" >&2; exit 2; }
mkdir -p "${OUT}/home"
# shellcheck source=scripts/lib/live_check.sh
. scripts/lib/live_check.sh
UV_CACHE_DIR="$(uv cache dir)"; UV_PYTHON_INSTALL_DIR="$(uv python dir)"
DOCKER_CONFIG="${DOCKER_CONFIG:-${HOME}/.docker}"
export UV_CACHE_DIR UV_PYTHON_INSTALL_DIR DOCKER_CONFIG HOME="${OUT}/home"
export COMPOSE_FILE="docker-compose.yml:${OUT}/compose.override.yml"
export COMPOSE_PROJECT_NAME
make() { command make -o stack-names "$@"; }
export -f make
export RUN_ID='' SOURCE=bioguardia_ops DATASET=staff EXPORT_DATE=''
OPS_DAG=ingest_bioguardia_ops
DAY_1=2026-11-26 DAY_2=2026-11-27 DAY_3=2026-11-28
FAILING_TEST=dbt/tests/odp_217_finds_a_row.sql
trap 'rm -f "${FAILING_TEST}"' EXIT

cat > "${OUT}/compose.override.yml" <<YML
services:
  postgres: {container_name: odp-217-postgres}
  minio: {container_name: odp-217-minio}
  kafka: {container_name: odp-217-kafka}
networks:
  default:
    ipam:
      config: [{subnet: "${SUBNET:-10.54.217.0/24}"}]
YML
ALL=(docker compose --profile lakehouse --profile orchestration --profile sources --profile streaming --profile telemetry)
COMPOSE=("${ALL[@]}")  # for the helpers of live_check.sh
pgq() { docker exec odp-217-postgres psql -U "${POSTGRES_USER}" -d "$1" -AtF ' ' -c "$2"; }
quiet() { "$@" >> "${OUT}/commands.txt" 2>&1; }
need() {  # need <description> <command...>: stops the script when it fails
  local before="${FAILURES}"
  check "$@"
  (( FAILURES == before )) || { log "stopped: the rest needs this"; exit 1; }
}
until_true() {  # until_true <seconds> <command...>
  local end=$(( $(date +%s) + $1 )); shift
  until "$@"; do (( $(date +%s) < end )) || return 1; sleep 3; done
}

commands() {  # commands [<file> <heading> <n>]: all as "file|heading|n", or one as text
  python3 - "$@" <<'PY'
import re, sys, textwrap
from pathlib import Path
wanted = tuple(sys.argv[1:])
for path in sorted(Path("docs/runbooks").glob("*.md")):
    for part in re.split(r"^## ", path.read_text(), flags=re.M)[1:]:
        heading = part.splitlines()[0]
        blocks = re.findall(r"^( *)```bash\n(.*?)^\1```$", part, re.M | re.S)
        for n, (_, body) in enumerate(blocks, 1):
            key = (path.stem, heading, str(n))
            if not wanted:
                print("|".join(key))
            elif key == wanted:
                print(textwrap.dedent(body))
PY
}
run() {  # run <file> <heading> <n> <status: 0, or "fails"> [text the output must have]
  local text rc start name="$1|$2|$3"
  text="$(commands "$1" "$2" "$3")"
  [[ -n "${text}" ]] || { check "${name}: there is such a command" false; return; }
  start=$(date +%s)
  bash -c "set -o pipefail; ${text}" > "${OUT}/last.txt" 2>&1 < /dev/null
  rc=$?
  { echo "=== ${SCENARIO} ${name} rc=${rc}"; cat "${OUT}/last.txt"; } >> "${OUT}/output.txt"
  if [[ "$4" == fails ]]; then check "${name}: fails, as it should here" test "${rc}" -ne 0
  else check "${name}: status 0" test "${rc}" -eq 0; fi
  [[ -z "${5:-}" ]] || check "${name}: says '$5'" grep -qE -- "$5" "${OUT}/last.txt"
  log "    $(( $(date +%s) - start )) seconds, $(wc -l < "${OUT}/last.txt") lines"
  echo "${name}" >> "${OUT}/ran.txt"
}

object() {  # object get|cut|put <key>: a landing object, kept in a local file
  uv run python -c '
import os, sys
from pathlib import Path
from open_data_platform.object_storage import client_from_env
action, key, kept = sys.argv[1], sys.argv[2], Path(sys.argv[3])
client, bucket = client_from_env(os.environ), os.environ["ODP_LANDING_BUCKET"]
if action == "cut":
    kept.write_bytes(client.get_object(Bucket=bucket, Key=key)["Body"].read())
client.put_object(Bucket=bucket, Key=key, Body=kept.read_bytes()[: -10 if action == "cut" else None])
' "$1" "$2" "${OUT}/kept.gz"
}
drops() {  # drops <ops|finance> <first day> <last day>
  ODP_BIOGUARDIA_SCALE=0.1 "${ALL[@]}" run --rm -T bioguardia-ops-export \
    export generate --source "$1" --start "$2" --end "$3" --workers 4
}
land_ops() {  # land_ops <day>: without Airflow
  "${ALL[@]}" run --rm -T --no-deps -e ODP_LANDING_BUCKET spark \
    python -m open_data_platform.ingestion.bioguardia.landing land --source bioguardia_ops --export-date "$1"
}
day_run() { afq "SELECT run_id FROM dag_run WHERE dag_id = '${OPS_DAG}' AND logical_date = '$1T03:00:00+00:00'"; }
day_task() {  # day_task <day> <task> <state>
  [[ "$(ti_state "${OPS_DAG}" "$(day_run "$1")" "$2")" == "$3 "* ]]
}
last_run() { afq "SELECT run_id FROM dag_run WHERE dag_id = '$1' ORDER BY queued_at DESC LIMIT 1"; }
refreshed() {  # refreshed <description> <expected state>: waits for the run just triggered
  wait_run "${TRANSFORM}" "$(last_run "${TRANSFORM}")" 2400
  need "$1: $2" test "$(last_state)" = "$2"
}

# --- Steps ------------------------------------------------------------------

setup() {
  need "/ has 25 GB free or more" test "$(df -BG --output=avail / | tail -n 1 | tr -dc 0-9)" -ge 25
  need "the project has no volumes" test -z "$(docker volume ls -q --filter "name=^${COMPOSE_PROJECT_NAME}_")"
  : > "${OUT}/ran.txt"; : > "${OUT}/output.txt"
  need "no target runs stack_names.sh" test "$(make -n telemetry-bronze-up live-refresh telemetry-bronze coverage-report \
    dbt-parse dbt-build live-prune-work telemetry-bronze-stop ARGS=status | grep -c stack_names)" = 0
  need "Trino secrets" quiet make trino-auth
  mkdir -p .local/spark-ivy/{cache,jars,local} data/raw && chmod -R a+rwX .local/spark-ivy 2> /dev/null
  need "services" quiet "${ALL[@]}" up -d --wait postgres minio trino
  need "Spark jars" quiet "${ALL[@]}" run --rm -T --no-deps spark /opt/odp/spark/warm_ivy.sh
  need "buckets" quiet uv run python -c '
import os
from open_data_platform.object_storage import client_from_env, ensure_bucket
for name in ("LANDING", "EVALUATION", "RAW", "WAREHOUSE", "DBT_ARTIFACTS", "AIRFLOW_LOG"):
    ensure_bucket(client_from_env(os.environ), os.environ[f"ODP_{name}_BUCKET"])
'
  need "ops drops" quiet drops ops "${DAY_1}" "${DAY_2}"
  need "finance drop" quiet drops finance "${DAY_1}" "${DAY_1}"
  need "a file of the second day is short" object cut "bioguardia_ops/export_date=${DAY_2}/export_version=1/staff.csv.gz"
  need "the catalog" quiet "${ALL[@]}" run --rm -T --no-deps spark \
    python -m open_data_platform.lakehouse.medallion_build ensure-catalog --run-label odp217-setup
  need "Airflow" quiet "${ALL[@]}" up -d --wait airflow-apiserver airflow-scheduler airflow-dag-processor
  need "the DAGs are there" until_true 300 eval \
    '[[ "$(afq "SELECT count(*) FROM dag WHERE dag_id IN ('"'${OPS_DAG}', '${TRANSFORM}'"')")" == 2 ]]'
}

landing() {
  need "the finance day lands" quiet "${ALL[@]}" run --rm -T --no-deps -e ODP_LANDING_BUCKET spark \
    python -m open_data_platform.ingestion.bioguardia.landing land --source bioguardia_finance --export-date "${DAY_1}"
  airflow dags unpause "${OPS_DAG}" > /dev/null
  need "the second day is rejected" until_true 600 day_task "${DAY_2}" land_drop failed
  EXPORT_DATE="${DAY_2}" RUN_ID="$(day_run "${DAY_2}")"
  until_true 60 eval 'commands README "Find the failure" 2 | bash 2> /dev/null | grep -q input_rejected'
  run README "Find the failure" 2 0 'error_type=input_rejected'
  run source-file-rejected Confirm 1 0 'DIFFERENT staff.csv.gz'
  run contract-mismatch Confirm 1 0 'ok staff schema version'
  need "the file is whole again" object put "bioguardia_ops/export_date=${DAY_2}/export_version=1/staff.csv.gz"
  run source-file-rejected "Next step" 1 0
  need "the second day landed" until_true 900 day_task "${DAY_2}" land_drop success
  run source-file-rejected "Verify the fix" 1 0 "${DAY_2}-v1"

  EXPORT_DATE="${DAY_3}"
  need "the third day is overdue" until_true 300 day_task "${DAY_3}" wait_for_drop failed
  run drop-not-delivered Confirm 1 fails 'status=overdue'
  run drop-not-delivered Confirm 2 0
  run drop-not-delivered Confirm 3 fails "${DAY_3}"
  need "the drop of the third day arrives" quiet drops ops "${DAY_3}" "${DAY_3}"
  run drop-not-delivered Confirm 2 0 '_SUCCESS'
  local manifest="bioguardia_ops/export_date=${DAY_3}/export_version=1/_manifest.json"
  need "its manifest is short" object cut "${manifest}"
  run drop-not-delivered Confirm 1 fails 'step=wait-for-drop .*error_type=input_rejected'
  need "its manifest is whole again" object put "${manifest}"
  run drop-not-delivered "Next step" 1 0
  need "the third day landed" until_true 900 day_task "${DAY_3}" land_drop success
  run drop-not-delivered "Verify the fix" 1 0 "${DAY_3}-v1"
  run contract-mismatch "Next step" 1 0  # nothing failed is left to clear
  airflow dags pause "${OPS_DAG}" > /dev/null
}

month() {
  local day
  need "three more ops drops" quiet drops ops 2026-11-29 2026-12-01
  for day in 2026-11-29 2026-11-30 2026-12-01; do need "${day} lands" quiet land_ops "${day}"; done
}

trino_down() {
  quiet "${ALL[@]}" stop trino
  airflow dags unpause "${TRANSFORM}" > /dev/null
  trigger "${TRANSFORM}" "odp217-trino-down-$(date +%s)"
  refreshed "the refresh without Trino" failed
  RUN_ID="$(last_run "${TRANSFORM}")"
  run README "Find the failure" 1 0 'trino_unavailable'
  run README "Find the failure" 2 0 'error_type=trino_unavailable'
  run service-unavailable Confirm 1 0 'trino .*Exited'
  run service-unavailable Confirm 2 0 'trino trino_unavailable'
  run service-unavailable Confirm 3 fails
  run blocked-by-check Confirm 1 0 'bronze .*failed'
  run blocked-by-check Confirm 2 0 'bronze-checks'
  run blocked-by-check Confirm 3 0 'odp217-trino-down'
  run service-unavailable "Next step" 1 0
  run service-unavailable "Next step" 2 0
  run service-unavailable Confirm 3 0 'RUNNING'
  run service-unavailable "Next step" 3 0
  refreshed "the refresh with Trino" success
  run blocked-by-check Confirm 1 0 '\(0 rows\)'
  DATASET="$(docker compose --profile lakehouse exec -T trino odp-trino --output-format TSV --execute \
    "SELECT dataset FROM iceberg.gold_staging.quarantine_findings GROUP BY 1 ORDER BY count(*) DESC LIMIT 1")"
  run invalid-records Confirm 1 0 'findings'
  run invalid-records Confirm 2 0 "${DAY_1}"
  run invalid-records Confirm 3 0 "${DAY_1}"
  run invalid-records "Next step" 1 0
  refreshed "a refresh with nothing new" success
  run contract-mismatch Confirm 2 0 'silver'
  DATASET=staff
}

dbt_test() {
  airflow dags pause "${TRANSFORM}" > /dev/null
  EXPORT_DATE=2026-12-02
  need "one more day" quiet drops ops "${EXPORT_DATE}" "${EXPORT_DATE}"
  need "it lands" quiet land_ops "${EXPORT_DATE}"
  echo "select count(*) as found from {{ ref('fct_bioguardia_operations_quality_findings') }}" > "${FAILING_TEST}"
  run blocked-by-check "Next step" 2 fails 'error_type=dbt_test_failed'
  RUN_ID="$(pgq "${CATALOG_DB}" "SELECT run_label FROM lakehouse_state.step_runs WHERE step = 'dbt-build' ORDER BY started_at DESC LIMIT 1")"
  run dbt-model-or-test-failed Confirm 1 0 'fail test.*odp_217'
  run dbt-model-or-test-failed Confirm 2 0 'gold'
  run dbt-model-or-test-failed Confirm 3 0
  rm -f "${FAILING_TEST}"
  run dbt-model-or-test-failed "Next step" 2 0
  run dbt-model-or-test-failed "Verify the fix" 1 0 'ran'
  run blocked-by-check "Next step" 2 0
  airflow dags unpause "${TRANSFORM}" > /dev/null
  run dbt-model-or-test-failed "Next step" 1 0
  refreshed "a refresh after dbt" success
  run blocked-by-check "Next step" 1 0
  refreshed "a refresh after the checks" success
  run contract-mismatch "Next step" 2 0
  refreshed "a refresh after a contract" success
}

disk() {
  run memory-or-disk-exhausted Confirm 1 0 '/opt/odp/work'
  run memory-or-disk-exhausted Confirm 2 0 'Local Volumes'
  run memory-or-disk-exhausted Confirm 3 0 'airflow-scheduler.* killed for memory: false'
  run memory-or-disk-exhausted Confirm 4 0 'stored_mb'
  run memory-or-disk-exhausted "Next step" 1 0
  ODP_SPARK_DRIVER_MEMORY=3g run memory-or-disk-exhausted "Next step" 2 0
  check "Airflow has the new value" test "$("${ALL[@]}" exec -T airflow-scheduler sh -c 'echo $ODP_SPARK_DRIVER_MEMORY')" = 3g
  run memory-or-disk-exhausted "Next step" 3 0
  refreshed "a refresh after the restart" success
}

keys() {
  local wrong=k4Vt9mQz7LxR2wBn
  MINIO_ROOT_PASSWORD="${wrong}" run credential-rejected Confirm 1 0 'minio s3_access_denied'
  POSTGRES_PASSWORD="${wrong}" run credential-rejected Confirm 1 0 'postgres postgres_login'
  need "the client's copy of the Trino password is old" quiet "${ALL[@]}" run --rm -T --no-deps --user 0:0 \
    --volume odp-217_odp_trino_client_auth:/copy spark sh -c "echo ${wrong} > /copy/odp.password"
  run credential-rejected Confirm 1 0 'trino trino_login'
  run credential-rejected Confirm 2 0 'airflow-scheduler'
  run credential-rejected "Next step" 1 0
  run credential-rejected "Next step" 2 0
  run credential-rejected "Next step" 3 0
  run credential-rejected Confirm 1 0 'trino ok'
  run credential-rejected "Next step" 4 0
  refreshed "a refresh with the right passwords" success
}

progress() {  # progress <seconds the newest report may be old>
  "${ALL[@]}" exec -T telemetry-bronze sh -c \
    "find /opt/odp/checkpoints/bronze/progress -name '*.json' -newermt '-$1 seconds' 2> /dev/null | grep -q ." 2> /dev/null
}
stream() {
  local topic=bioguardia.telemetry.readings.v1
  run stream-stopped-or-behind "Next step" 1 0
  need "the stream reports" until_true 600 progress 60
  sleep 150  # one more trigger, so that Bronze has a commit
  airflow dags unpause telemetry_bronze_hourly > /dev/null
  run stream-stopped-or-behind "Next step" 6 0
  wait_run telemetry_bronze_hourly "$(last_run telemetry_bronze_hourly)" 600
  need "the hourly report succeeds" test "$(last_state)" = success
  run stream-stopped-or-behind Confirm 3 0 'readings'
  run stream-stopped-or-behind Confirm 4 0 "${topic}:0:"
  run stream-stopped-or-behind "Verify the fix" 1 0 'batch'
  quiet "${ALL[@]}" stop telemetry-bronze
  run stream-stopped-or-behind Confirm 1 0 'telemetry-bronze .*Exited'
  run stream-stopped-or-behind Confirm 2 0 'service_log: stopped'

  run stream-stopped-or-behind "Next step" 1 0
  run stream-stopped-or-behind "Next step" 2 0
  sleep 35  # older than any report from before the restart
  need "the stream reports after the restart" until_true 600 progress 30
  quiet "${ALL[@]}" stop telemetry-bronze

  sleep 60  # the producer goes on, so there are messages that nobody read
  quiet "${ALL[@]}" stop bioguardia-telemetry
  need "unread messages are deleted" "${ALL[@]}" exec -T kafka bash -c "
    echo '{\"version\": 1, \"partitions\": [{\"topic\": \"${topic}\", \"partition\": 0, \"offset\": -1}]}' > /tmp/delete.json
    /opt/kafka/bin/kafka-delete-records.sh --bootstrap-server kafka:9092 --offset-json-file /tmp/delete.json" > /dev/null
  run stream-stopped-or-behind "Next step" 1 0
  need "the service fails" until_true 300 eval \
    '"${ALL[@]}" logs --no-log-prefix telemetry-bronze 2> /dev/null | grep -q error_type=kafka_data_loss'
  run stream-stopped-or-behind "Next step" 3 0
  run stream-stopped-or-behind Confirm 2 0 'error_type=kafka_data_loss'
  run stream-stopped-or-behind "Next step" 4 0
  run stream-stopped-or-behind "Next step" 5 fails 'missing'
  run stream-stopped-or-behind "Next step" 1 0
  need "the stream reports again" until_true 600 progress 60
}

summary() {
  local missing
  need "there is a record of what ran" test -s "${OUT}/ran.txt"
  # README: the variables are set by this script.
  missing="$(commands | grep -v '^README|Names in the commands' | grep -vxFf "${OUT}/ran.txt")"
  check "every command of the runbooks ran: $(commands | wc -l) commands" test -z "${missing}"
  [[ -z "${missing}" ]] || log "    not run: ${missing}"
}

(( $# )) || { sed -n '2,26p' "$0"; exit 2; }
for step in "$@"; do
  SCENARIO="${step}"
  log "== ${step}"
  case "${step}" in
    setup | landing | month | disk | keys | stream | summary) "${step}" ;;
    trino) trino_down ;;
    dbt) dbt_test ;;
    *) echo "unknown step: ${step}" >&2; exit 2 ;;
  esac
  log "== ${step}: ${FAILURES} failed checks"
  (( FAILURES == 0 )) || exit 1
done

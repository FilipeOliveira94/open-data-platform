#!/usr/bin/env bash
# ODP-219 live evidence: the failure line of landing, the hourly telemetry
# steps and the telemetry-bronze service, and of a step that was killed.
#
#   export ENV_FILE=<main checkout>/.env COMPOSE_PROJECT_NAME=odp-219
#   scripts/odp_219_failure_line_check.sh setup landing airflow service values
#   docker compose -p odp-219 stop
#
#   setup    New volumes, services, Airflow, and ops drops of three days.
#   landing  By hand: a drop with a short file; MinIO and PostgreSQL with a wrong
#            password; a landing that succeeds and rejects version 2 of an
#            earlier day, which writes no line but keeps the reason in its log.
#   airflow  A day with no drop, the hourly report with no stream, and Bronze
#            whose process gets SIGKILL. Stops the scheduler after it.
#   service  PostgreSQL with a wrong password (the hourly Silver step too), Kafka
#            stopped, the Spark process killed while the stream runs, and
#            `docker stop`, which writes no line.
#   values   No secret of 8 characters or more is in a line.
#
# Each failure is first shown by something other than the line. A Compose
# override renames the containers with fixed names, so no other project's
# container is touched. Output is names, counts, states and failure lines.
set -u
cd "$(dirname "${BASH_SOURCE[0]}")/.." || exit 1
OUT=".local/odp-219"
: "${ENV_FILE:?path of the .env to load}"
[[ "${COMPOSE_PROJECT_NAME:-}" == odp-219 ]] || { echo "COMPOSE_PROJECT_NAME must be odp-219" >&2; exit 2; }
mkdir -p "${OUT}"
# shellcheck source=scripts/lib/live_check.sh
. scripts/lib/live_check.sh
export ODP_BIOGUARDIA_SEED=7 ODP_BIOGUARDIA_SCALE=0.1 ODP_BIOGUARDIA_HISTORY_START=2026-09-24
WRONG_KEY=k4Vt9mQz7LxR2wBn  # reaches a container, so it reads like any other value
LANDING_DAG=ingest_bioguardia_ops
REPORT_DAG=telemetry_bronze_hourly

cat > "${OUT}/compose.override.yml" <<YML
services:
  postgres: {container_name: odp-219-postgres}
  minio: {container_name: odp-219-minio}
  kafka: {container_name: odp-219-kafka}
networks:
  default:
    ipam:
      config: [{subnet: "${SUBNET:-10.54.219.0/24}"}]
YML
COMPOSE=(docker compose -f docker-compose.yml -f "${OUT}/compose.override.yml"
  --profile lakehouse --profile orchestration --profile sources --profile streaming --profile telemetry)
RUN=("${COMPOSE[@]}" run --rm -T --no-deps)
pgq() { docker exec odp-219-postgres psql -U "${POSTGRES_USER}" -d "$1" -AtF ' ' -c "$2"; }
same() { check "$1: $3" test -n "$2" -a "$2" = "$3"; }  # same <what> <expected> <actual>
need() {  # need <check|same> <its arguments...>: stops the script when it fails
  local before="${FAILURES}"
  "$@"
  (( FAILURES == before )) || { log "stopped: the rest needs this"; exit 1; }
}
timed() {  # timed <name> <command...>; stdout and stderr apart
  local name="$1" start rc; shift
  start=$(date +%s)
  "$@" > "${OUT}/${name}.out" 2> "${OUT}/${name}.err"
  rc=$?
  log "${name}: rc=${rc} seconds=$(( $(date +%s) - start ))"
  return "${rc}"
}
until_true() {  # until_true <seconds> <command...>
  local end=$(( $(date +%s) + $1 )); shift
  until "$@"; do (( $(date +%s) < end )) || return 1; sleep 1; done
}
line_is() {  # line_is <name> <step> <error type> <run id pattern> <line>
  log "    $5"
  printf '%s\n' "$5" >> "${OUT}/lines.txt"
  check "$1: the line names the run, the step and $3" \
    grep -qE "^event=step_failed run_id=\"?$4\"? step=$2 .*error_type=$3 message=\".+\"$" <<< "$5"
}
hand_line() {  # hand_line <name> <step> <error type> <run id pattern>: the last line of stderr
  same "$1: failure lines" 1 "$(cat "${OUT}/$1".{out,err} | grep -c 'event=step_failed')"
  line_is "$1" "$2" "$3" "$4" "$(tail -n 1 "${OUT}/$1.err")"
}
no_line() { same "$1: failure lines" 0 "$(cat "${OUT}/$1".{out,err} | grep -c 'event=step_failed')"; }
airflow_line() {  # airflow_line <name> <run> <task> <step> <error type>
  local file="${OUT}/$1.log.txt"
  until_true 90 eval "task_log '$2' '$3' '${file}' && [[ -s '${file}' ]]"
  same "$1: failure lines" 1 "$(grep -c '^event=step_failed' "${file}")"
  line_is "$1" "$4" "$5" "${2//+/\\+}" "$(grep '^event=step_failed' "${file}")"
}
task_log() {  # task_log <run> <task> <file>: the text of the first try's log in MinIO
  uv run python -c '
import json, os, sys
from open_data_platform.object_storage import client_from_env
run, task = sys.argv[1:]
client, bucket = client_from_env(os.environ), os.environ["ODP_AIRFLOW_LOG_BUCKET"]
for page in client.get_paginator("list_objects_v2").paginate(Bucket=bucket):
    for key in (o["Key"] for o in page.get("Contents", ())):
        if f"run_id={run}/" in key and f"task_id={task}/" in key and "attempt=1.log" in key:
            for text in client.get_object(Bucket=bucket, Key=key)["Body"].read().decode().splitlines():
                print(json.loads(text).get("event", ""))
' "$1" "$2" > "$3"
}
cut_file() {  # cut_file <day> <version>: the first table file of the drop loses its last 10 bytes
  uv run python -c '
import os, sys
from open_data_platform.object_storage import client_from_env
client, bucket = client_from_env(os.environ), os.environ["ODP_LANDING_BUCKET"]
part = f"export_date={sys.argv[1]}/export_version={sys.argv[2]}/"
keys = [o["Key"] for o in client.list_objects_v2(Bucket=bucket)["Contents"]]
key = min(k for k in keys if part in k and k.endswith(".gz"))
body = client.get_object(Bucket=bucket, Key=key)["Body"].read()
client.put_object(Bucket=bucket, Key=key, Body=body[:-10])
print(f"{len(body)} to {len(body) - 10} bytes")
' "$1" "$2"
}

# --- Steps ------------------------------------------------------------------

setup() {
  need check "/ has 25 GB free or more" test "$(df -BG --output=avail / | tail -n 1 | tr -dc 0-9)" -ge 25
  need same "volumes of ${COMPOSE_PROJECT_NAME}" 0 "$(docker volume ls -q --filter "name=^${COMPOSE_PROJECT_NAME}_" | wc -l)"
  : > "${OUT}/lines.txt"
  need check "Trino secrets" timed setup-trino-auth uv run python -m open_data_platform.trino_auth setup
  mkdir -p .local/spark-ivy/{cache,jars,local} data/raw && chmod -R a+rwX .local/spark-ivy 2> /dev/null
  need check "services" timed setup-services "${COMPOSE[@]}" up -d --wait postgres minio kafka
  need check "Spark jars" timed setup-jars "${RUN[@]}" spark /opt/odp/spark/warm_ivy.sh
  need check "buckets" timed setup-buckets uv run python -c '
import os
from open_data_platform.object_storage import client_from_env, ensure_bucket
for name in ("LANDING", "EVALUATION", "RAW", "WAREHOUSE", "DBT_ARTIFACTS", "AIRFLOW_LOG"):
    ensure_bucket(client_from_env(os.environ), os.environ[f"ODP_{name}_BUCKET"])
'
  need check "drops" timed setup-drops "${COMPOSE[@]}" run --rm -T bioguardia-ops-export \
    export generate --source ops --start 2026-10-01 --end 2026-10-03 --workers 4
  need check "the catalog" timed setup-catalog "${RUN[@]}" spark \
    python -m open_data_platform.lakehouse.medallion_build ensure-catalog --run-label odp219-setup
  need check "topics" timed setup-topics "${COMPOSE[@]}" run --rm -T kafka-init
  need check "checkpoint folder" timed setup-checkpoints "${COMPOSE[@]}" run --rm -T stream-checkpoints-init
}

land() {  # land <name> <day> [docker flags...] [-- landing flags...]
  local name="$1" day="$2" docker_flags=(); shift 2
  while (( $# )) && [[ "$1" != -- ]]; do docker_flags+=("$1"); shift; done
  timed "${name}" "${RUN[@]}" -e ODP_LANDING_BUCKET "${docker_flags[@]}" spark \
    python -m open_data_platform.ingestion.bioguardia.landing land --source bioguardia_ops --export-date "${day}" "${@:2}"
}
landing() {
  local hand='make-[0-9TZ]+'
  land first-day 2026-10-01 -- --export-version 1 --lookback-days 0
  same "first-day: exit status" 0 "$?"
  no_line first-day

  need check "a file of 3 October is 10 bytes short" timed cut-1 cut_file 2026-10-03 1
  land short-file 2026-10-03 -- --export-version 1 --lookback-days 0
  same "short-file: exit status" 77 "$?"
  hand_line short-file land-drop input_rejected "${hand}"

  MINIO_ROOT_PASSWORD="${WRONG_KEY}" land s3-key 2026-10-02 -e MINIO_ROOT_PASSWORD
  same "s3-key: exit status" 1 "$?"
  hand_line s3-key land-drop s3_access_denied "${hand}"
  POSTGRES_PASSWORD="${WRONG_KEY}" land pg-key 2026-10-02 -e POSTGRES_PASSWORD
  same "pg-key: exit status" 1 "$?"
  hand_line pg-key land-drop postgres_login "${hand}"

  need check "a file of 1 October, version 2, is 10 bytes short" timed cut-2 cut_file 2026-10-01 2
  land old-version 2026-10-02
  same "old-version: exit status" 0 "$?"
  no_line old-version
  check "old-version: the log has the reason" grep -qhE 'bioguardia_ops 2026-10-01 v2: .+' "${OUT}"/old-version.{out,err}
  log "    $(cat "${OUT}"/old-version.{out,err} | grep -oE 'bioguardia_ops 2026-10-01 v2: .+' | head -n 1)"
}

first_run() {  # first_run <dag>: unpauses it and prints the run the schedule creates
  local since run; since="$(now)"
  airflow dags unpause "$1" > /dev/null
  run="$(wait_new_run "$1" "${since}" 120)"
  airflow dags pause "$1" > /dev/null
  echo "${run}"
}
kill_step() {  # kill_step <medallion step>: SIGKILL for its Python process only
  "${COMPOSE[@]}" exec -T airflow-scheduler sh -c '
for p in /proc/[0-9]*; do
  if tr "\0" " " < "$p/cmdline" 2> /dev/null | grep -q "^python -m open_data_platform.lakehouse.medallion_build $1 "; then
    kill -9 "${p#/proc/}" && exit 0
  fi
done
exit 1' sh "$1"
}
airflow_steps() {
  local run
  need check "Airflow" timed airflow-up "${COMPOSE[@]}" up -d --wait airflow-apiserver airflow-scheduler airflow-dag-processor
  need check "the DAGs are there" until_true 300 eval \
    '[[ "$(afq "SELECT count(*) FROM dag WHERE dag_id IN ('"'${LANDING_DAG}', '${REPORT_DAG}', '${TRANSFORM}'"')")" == 3 ]]'

  run="$(first_run "${LANDING_DAG}")"
  need check "no-drop: run ${run}" test -n "${run}"
  need check "no-drop: the sensor failed" wait_ti "${LANDING_DAG}" "${run}" wait_for_drop failed 180
  airflow_line no-drop "${run}" wait_for_drop wait-for-drop drop_overdue

  "${COMPOSE[@]}" stop telemetry-bronze > /dev/null 2>&1
  need check "no-stream: the stream has reported nothing" timed no-stream-progress "${RUN[@]}" --entrypoint sh \
    stream-checkpoints-init -c 'rm -rf /opt/odp/checkpoints/bronze/progress'
  run="odp219-no-stream__$(now)"
  airflow dags unpause "${REPORT_DAG}" > /dev/null
  trigger "${REPORT_DAG}" "${run}"
  need check "no-stream: the report failed" wait_ti "${REPORT_DAG}" "${run}" landing_report failed 240
  airflow dags pause "${REPORT_DAG}" > /dev/null
  airflow_line no-stream "${run}" landing_report landing-report stream_stale

  run="odp219-killed__$(now)"
  airflow dags unpause "${TRANSFORM}" > /dev/null
  trigger "${TRANSFORM}" "${run}"
  need check "killed: Bronze runs" wait_ti "${TRANSFORM}" "${run}" bronze running 600
  need check "killed: SIGKILL sent" until_true 60 kill_step bronze
  need check "killed: the try failed" wait_ti "${TRANSFORM}" "${run}" bronze up_for_retry 120
  airflow_line killed "${run}" bronze bronze unexpected
  check "killed: the line names the signal" grep -q "killed by signal 9" "${OUT}/lines.txt"
  "${COMPOSE[@]}" stop airflow-scheduler > /dev/null 2>&1  # no retry
}

service_container() { "${COMPOSE[@]}" ps -aq telemetry-bronze; }
service() {
  local started='20[0-9T:-]+Z' id lines
  "${COMPOSE[@]}" rm -sf telemetry-bronze > /dev/null 2>&1  # and the log of an earlier round
  POSTGRES_PASSWORD="${WRONG_KEY}" timed service-pg-key "${RUN[@]}" -e POSTGRES_PASSWORD telemetry-bronze
  check "service-pg-key: it failed" test "$?" -ne 0
  hand_line service-pg-key telemetry-bronze postgres_login "${started}"

  POSTGRES_PASSWORD="${WRONG_KEY}" timed silver-pg-key "${RUN[@]}" -e POSTGRES_PASSWORD spark \
    python -m open_data_platform.streaming.telemetry_silver run --run-label odp219-silver
  same "silver-pg-key: exit status" 1 "$?"
  hand_line silver-pg-key telemetry-silver postgres_login odp219-silver

  "${COMPOSE[@]}" stop kafka > /dev/null 2>&1
  timed service-no-kafka timeout 600 "${RUN[@]}" telemetry-bronze
  check "service-no-kafka: it failed by itself" test "$?" -ne 0 -a "$(grep -c 'event=step_failed' "${OUT}/service-no-kafka.err")" = 1
  hand_line service-no-kafka telemetry-bronze kafka_unavailable "${started}"
  need check "Kafka is back" timed kafka-up "${COMPOSE[@]}" up -d --wait kafka

  need check "the service started" timed service-up "${COMPOSE[@]}" up -d --no-deps telemetry-bronze
  id="$(service_container)"
  need check "its queries report progress" until_true 240 docker exec "${id}" sh -c \
    'find /opt/odp/checkpoints/bronze/progress -name "*.json" -newer /etc/hostname 2> /dev/null | grep -q .'
  need check "its Spark process is killed" docker exec "${id}" sh -c \
    'for p in /proc/[0-9]*; do tr "\0" " " < "$p/cmdline" 2> /dev/null | grep -q "org[.]apache[.]spark[.]deploy[.]SparkSubmit" && kill -9 "${p#/proc/}" && exit 0; done; exit 1'
  need check "Docker started it again" until_true 60 eval '[[ "$(docker inspect -f "{{.RestartCount}} {{.State.Running}}" '"${id}"')" == "1 true" ]]'
  lines="$(docker logs "${id}" 2>&1 | grep 'event=step_failed')"
  same "service-killed: failure lines" 1 "$(grep -c . <<< "${lines}")"
  line_is service-killed telemetry-bronze spark_error "${started}" "${lines}"

  sleep 20  # the second start is under way
  "${COMPOSE[@]}" stop telemetry-bronze > /dev/null 2>&1
  same "service-stopped: failure lines since the kill" 1 "$(docker logs "${id}" 2>&1 | grep -c 'event=step_failed')"
}

values() {
  same "lines collected" 10 "$(grep -c '^event=step_failed' "${OUT}/lines.txt")"
  # Reads the values from the environment and prints names and counts only.
  VALUE_A="${WRONG_KEY}" timed values uv run python -c '
import os, sys
from pathlib import Path
from open_data_platform.secret_env import secret_values
text = Path(sys.argv[1]).read_text()
wanted = {**secret_values(os.environ), "wrong key": os.environ["VALUE_A"]}
found = [name for name, value in wanted.items() if value in text]
print(f"{len(wanted)} values searched, found: {found or None}")
sys.exit(bool(found) or len(wanted) < 2)
' "${OUT}/lines.txt"
  same "no secret and no wrong key in a line" 0 "$?"
  log "    $(tail -n 1 "${OUT}/values.out")"
}

(( $# )) || { sed -n '2,24p' "$0"; exit 2; }
for step in "$@"; do
  SCENARIO="${step}"
  log "== ${step}"
  case "${step}" in
    setup | landing | service | values) "${step}" ;;
    airflow) airflow_steps ;;
    *) echo "unknown step: ${step}" >&2; exit 2 ;;
  esac
  log "== ${step}: ${FAILURES} failed checks"
  (( FAILURES == 0 )) || exit 1
done

#!/usr/bin/env bash
# ODP-54 live evidence: the failure line of medallion_build, on real failures.
#
#   export ENV_FILE=<main checkout>/.env COMPOSE_PROJECT_NAME=odp-54
#   scripts/odp_54_failure_line_check.sh setup keys trino memory compile test sound timeout values
#
# Both variables are required. The project is a new one: `setup` needs empty
# volumes, and they are kept afterwards. Run the steps in this order; the script
# stops at the first step with a failure.
#
#   setup    Services, Airflow, and the ops and finance drops of two days
#            (scale 0.1), landed.
#   keys     By hand: Bronze with a wrong MinIO password, then with a wrong
#            PostgreSQL password. Then Bronze as it should run: no line.
#   trino    Airflow: the Bronze checks while Trino is stopped.
#   memory   By hand: Silver with a Spark driver that has too little memory.
#   compile  By hand: a dbt model that does not compile.
#   test     Airflow: a dbt test that finds a row on the first try; the retry
#            has the sound project and succeeds. This run fills all four places
#            that hold a run id: the line, step_runs, dataset_runs and run.json.
#   sound    Airflow: a run with nothing left to do writes no line, skipped
#            tasks included. The builds by hand and the retry of `test` show the
#            same for steps that work.
#   timeout  Airflow: Bronze of one more day passes a task limit of 40 seconds,
#            so the Airflow wrapper sends SIGTERM. Stops the scheduler after it.
#            Marking the task failed does not reach the step (ODP-221).
#   values   No secret of 8 characters or more, the Trino password included, and
#            neither the wrong key nor the e-mail of `compile`, is in a line or
#            in step_runs. A shorter secret cannot be told from ordinary text;
#            the unit tests cover it.
#
# Each failure is first shown to have taken effect by something other than the
# line. The dbt project and the DAGs that change here are copies in
# .local/odp-54 that a Compose override mounts; the checkout stays as it is.
# Output is names, counts, states and failure lines. Logs go to .local/odp-54/.
set -u
cd "$(dirname "${BASH_SOURCE[0]}")/.." || exit 1
OUT=".local/odp-54"
mkdir -p "${OUT}"
: "${ENV_FILE:?path of the .env to load}" "${COMPOSE_PROJECT_NAME:?a new Compose project for this check}"
# shellcheck source=scripts/lib/live_check.sh
. scripts/lib/live_check.sh
export ODP_BIOGUARDIA_SEED=7 ODP_BIOGUARDIA_SCALE=0.1 ODP_BIOGUARDIA_HISTORY_START=2026-09-24
DAYS=(2026-10-01 2026-10-02)  # canopy_surveys, which Gold needs, comes on the 1st
STATE=lakehouse_state
LAST_DAY=2026-10-03
DBT="${OUT}/dbt"
DAGS="${OUT}/dags"
mkdir -p "${DAGS}" && cp -r airflow/dags/. "${DAGS}/" && chmod -R a+rX "${DAGS}"
MODEL=dim_bioguardia_zones
# These reach the logs, so they read like any other name or value.
EXTRA_TEST=bioguardia_zones_row_limit
TEST_EMAIL=ana.souza@example.com
WRONG_KEY=k4Vt9mQz7LxR2wBn

cat > "${OUT}/compose.override.yml" <<EOF
services:
  spark:
    volumes: ["./${DBT}:/opt/odp/repo/dbt:ro"]
  airflow-scheduler:
    volumes: ["./${DBT}:/opt/odp/repo/dbt:ro", "./${DAGS}:/opt/airflow/dags:ro"]
  airflow-dag-processor:
    volumes: ["./${DAGS}:/opt/airflow/dags:ro"]
# A subnet of its own: Docker's pool can be used up by other projects' networks.
networks:
  default:
    ipam:
      config: [{subnet: "${SUBNET:-10.54.54.0/24}"}]
EOF
COMPOSE=(docker compose -f docker-compose.yml -f "${OUT}/compose.override.yml")
# --no-deps: `keys` gives one container a wrong password through the variable
# that Compose also reads for minio and postgres, and must not recreate them.
RUN=("${COMPOSE[@]}" --profile lakehouse run --rm -T --no-deps)

docker info > /dev/null 2>&1 || { echo "Docker does not answer" >&2; exit 2; }
own_stack() {
  [[ "$(docker container inspect -f '{{index .Config.Labels "com.docker.compose.project"}} {{.State.Running}}' odp-postgres 2> /dev/null)" == "${COMPOSE_PROJECT_NAME} true" ]]
}

timed() {  # timed <name> <command...>; stdout and stderr apart
  local name="$1" start rc; shift
  start=$(date +%s)
  "$@" > "${OUT}/${name}.out" 2> "${OUT}/${name}.err"
  rc=$?
  log "${name}: rc=${rc} seconds=$(( $(date +%s) - start ))"
  return "${rc}"
}
same() { check "$1" test -n "$2" -a "$2" = "$3"; }  # same <what> <expected> <actual>
need() {  # need <check|same> <its arguments...>: stops the script when it fails
  local before="${FAILURES}"
  "$@"
  (( FAILURES == before )) && return
  log "stopped: the rest needs this"
  exit 1
}

# The project as it is in the checkout, in place: containers hold the folder.
sound_dbt() {
  mkdir -p "${DBT}"
  rm -f "${DBT}/tests/${EXTRA_TEST}.sql"
  cp -r dbt/. "${DBT}/"
  chmod -R a+rX "${DBT}"
}

# --- Failure lines ----------------------------------------------------------

by_hand() {  # by_hand <name> <step> [docker flags...]; the run id has ':' and '+'
  local name="$1" step="$2"; shift 2
  timed "${name}" "${RUN[@]}" "$@" spark python -m open_data_platform.lakehouse.medallion_build \
    "${step}" --run-label "$(run_id "${name}")"
}
run_id() { echo "odp54-$1__$(cat "${OUT}/stamp")"; }

message_of() {  # the message of a failure line, decoded
  python3 -c 'import json, sys
print(json.loads(sys.stdin.read().split(" message=", 1)[1]))'
}
recorded() {  # recorded <run id> <step>: type and message of its last failed try
  pgq "${CATALOG_DB}" "SELECT error_type, error_message FROM ${STATE}.step_runs WHERE run_label = '$1' AND step = '$2' AND status = 'failed' ORDER BY started_at DESC LIMIT 1"
}
line_is() {  # line_is <name> <step> <error type> <row|no-row> <line>
  local run line="$5"; run="$(run_id "$1")"
  log "    ${line}"
  printf '%s\n' "${line}" >> "${OUT}/lines.txt"
  check "$1: the line names the run id, the step and ${3}" \
    grep -qE "^event=step_failed run_id=\"${run//+/\\+}\" step=$2 .*error_type=$3 message=\".+\"$" <<< "${line}"
  if [[ "$4" == row ]]; then
    same "$1: step_runs has the same type and message" "$3 $(message_of <<< "${line}")" "$(recorded "${run}" "$2")"
  else
    same "$1: step_runs has no row" 0 "$(pgq "${CATALOG_DB}" "SELECT count(*) FROM ${STATE}.step_runs WHERE run_label = '${run}'")"
  fi
}
hand_line() {  # hand_line <name> <step> <error type> [no-row]
  same "$1: one line" 1 "$(cat "${OUT}/$1".{out,err} | grep -c 'event=step_failed')"
  line_is "$1" "$2" "$3" "${4:-row}" "$(tail -n 1 "${OUT}/$1.err")"
}

task_log() {  # task_log <name> <task> <try>: the text of a task log in MinIO
  uv run python -c '
import json, os, sys
from open_data_platform.object_storage import client_from_env
run, task, attempt = sys.argv[1:4]
client = client_from_env(os.environ)
bucket = os.environ["ODP_AIRFLOW_LOG_BUCKET"]
pages = client.get_paginator("list_objects_v2").paginate(Bucket=bucket)
for key in (o["Key"] for page in pages for o in page.get("Contents", ())):
    if f"run_id={run}/" in key and f"task_id={task}/" in key and f"attempt={attempt}.log" in key:
        for text in client.get_object(Bucket=bucket, Key=key)["Body"].read().decode().splitlines():
            try:
                print(json.loads(text).get("event", ""))
            except ValueError:
                print(text)
' "$(run_id "$1")" "$2" "$3" > "${OUT}/$1-$2-$3.log"
}
airflow_line() {  # airflow_line <name> <task> <step> <error type> [try]
  local file="${OUT}/$1-$2-${5:-1}.log"
  for _ in $(seq 1 12); do  # Airflow uploads the log after the task ended
    task_log "$1" "$2" "${5:-1}"
    [[ -s "${file}" ]] && break
    sleep 5
  done
  same "$1: one line in the Airflow log" 1 "$(grep -c '^event=step_failed' "${file}")"
  line_is "$1" "$3" "$4" row "$(grep '^event=step_failed' "${file}")"
  log "    after it, Airflow's own: $(sed '1,/^event=step_failed/d' "${file}" | cut -c1-90 | tr '\n' '|')"
}
start_run() { trigger "${TRANSFORM}" "$(run_id "$1")"; }
task_is() { same "$1: task $2 is $3" "$3" "$(ti_state "${TRANSFORM}" "$(run_id "$1")" "$2" | cut -d' ' -f1)"; }

# --- Steps ------------------------------------------------------------------

volume_files() {  # in all volumes of the project; a setup that stopped early leaves empty ones
  local volume total=0 n
  for volume in $(docker volume ls -q --filter "label=com.docker.compose.project=${COMPOSE_PROJECT_NAME}"); do
    n="$(docker run --rm --network none -v "${volume}:/v:ro" --entrypoint sh postgres:16.15-bookworm -c 'ls -A /v | wc -l')" || { echo unreadable; return; }
    total=$((total + n))
  done
  echo "${total}"
}
generate_land() {  # generate_land <ops|finance> <first day> <last day>, which may be the same or the next
  local day
  timed "generate-$1-$2" "${COMPOSE[@]}" --profile sources run --rm -T \
    bioguardia-ops-export export generate --source "$1" --start "$2" --end "$3" --workers 4 || return
  for day in $(printf '%s\n' "$2" "$3" | sort -u); do
    timed "land-$1-${day}" "${RUN[@]}" -e ODP_LANDING_BUCKET spark \
      python -m open_data_platform.ingestion.bioguardia.landing land --source "bioguardia_$1" \
      --export-date "${day}" --export-version 1 --lookback-days 0 --no-coverage || return
  done
}
setup() {
  local free source
  free="$(df -BG --output=avail / | tail -n 1 | tr -dc 0-9)"
  need check "/ has room: ${free} GB free, 23 needed" test "${free}" -ge 23
  need same "files in the project's volumes" 0 "$(volume_files)"
  date -u +%Y-%m-%dT%H:%M:%S+00:00 > "${OUT}/stamp"
  : > "${OUT}/lines.txt"
  sound_dbt
  need check "the container names are free" timed setup-names scripts/stack_names.sh
  need check "Trino secrets" timed setup-trino-auth uv run python -m open_data_platform.trino_auth setup
  need check "services" timed setup-services "${COMPOSE[@]}" --profile lakehouse up -d --wait postgres minio trino
  mkdir -p .local/spark-ivy/{cache,jars,local} data/raw
  chmod -R a+rwX .local/spark-ivy 2> /dev/null  # jars of an earlier uid stay readable
  need check "Spark jars" timed setup-jars "${RUN[@]}" spark /opt/odp/spark/warm_ivy.sh
  need check "buckets" timed setup-buckets uv run python -c '
import os
from open_data_platform.object_storage import client_from_env, ensure_bucket
client = client_from_env(os.environ)
for name in ("ODP_LANDING_BUCKET", "ODP_EVALUATION_BUCKET", "ODP_RAW_BUCKET", "ODP_WAREHOUSE_BUCKET", "ODP_DBT_ARTIFACTS_BUCKET", "ODP_AIRFLOW_LOG_BUCKET"):
    ensure_bucket(client, os.environ[name])
'
  for source in ops finance; do
    need check "drops of ${source}" generate_land "${source}" "${DAYS[@]}"
  done
  need check "the catalog" by_hand setup-catalog ensure-catalog
  need check "Airflow" timed setup-airflow "${COMPOSE[@]}" --profile orchestration up -d --wait \
    airflow-apiserver airflow-scheduler airflow-dag-processor
  local waited=0
  while (( waited < 300 )) && [[ "$(afq "SELECT count(*) FROM dag WHERE dag_id = '${TRANSFORM}'")" != 1 ]]; do sleep 5; waited=$((waited + 5)); done
  need check "the transform DAG is unpaused" airflow dags unpause "${TRANSFORM}"
}

keys() {
  # The value reaches the container through the environment, not an argument.
  MINIO_ROOT_PASSWORD="${WRONG_KEY}" timed keys-effect-s3 "${RUN[@]}" -e MINIO_ROOT_PASSWORD spark python -c '
import os
from botocore.exceptions import ClientError
from open_data_platform.object_storage import client_from_env
try:
    client_from_env(os.environ).list_objects_v2(Bucket=os.environ["ODP_RAW_BUCKET"])
except ClientError as exc:
    print(exc.response["Error"]["Code"])
'
  same "MinIO refuses the wrong password" SignatureDoesNotMatch "$(cat "${OUT}/keys-effect-s3.out")"
  MINIO_ROOT_PASSWORD="${WRONG_KEY}" by_hand s3-key bronze -e MINIO_ROOT_PASSWORD
  same "s3-key: exit status" 1 "$?"
  hand_line s3-key bronze s3_access_denied

  POSTGRES_PASSWORD="${WRONG_KEY}" timed keys-effect-pg "${RUN[@]}" -e POSTGRES_PASSWORD spark python -c '
import os, psycopg
try:
    psycopg.connect(host=os.environ["POSTGRES_HOST"], user=os.environ["POSTGRES_USER"], password=os.environ["POSTGRES_PASSWORD"], dbname=os.environ["ICEBERG_CATALOG_DB"])
except psycopg.OperationalError as exc:
    print("refused" if "password authentication failed" in str(exc) else "other")
'
  same "PostgreSQL refuses the wrong password" refused "$(cat "${OUT}/keys-effect-pg.out")"
  POSTGRES_PASSWORD="${WRONG_KEY}" by_hand pg-key bronze -e POSTGRES_PASSWORD
  same "pg-key: exit status" 1 "$?"
  hand_line pg-key bronze postgres_login no-row

  need check "Bronze as it should run" by_hand sound-bronze bronze
  same "sound-bronze: no line" 0 "$(cat "${OUT}"/sound-bronze.{out,err} | grep -c 'event=step_failed')"
}

trino_down() {
  "${COMPOSE[@]}" --profile lakehouse stop trino > /dev/null 2>&1
  need same "Trino is stopped" 0 "$("${COMPOSE[@]}" --profile lakehouse ps --status running --services | grep -c '^trino$')"
  start_run trino-down
  wait_run "${TRANSFORM}" "$(run_id trino-down)" 900
  same "trino-down: still stopped at the end" 0 "$("${COMPOSE[@]}" --profile lakehouse ps --status running --services | grep -c '^trino$')"
  same "trino-down: the run failed" failed "$(last_state)"
  task_is trino-down bronze_checks failed
  airflow_line trino-down bronze_checks bronze-checks trino_unavailable
  need check "Trino is back" timed trino-up "${COMPOSE[@]}" --profile lakehouse up -d --wait trino
  need check "the open Bronze checks pass" by_hand sound-bronze-checks bronze-checks
}

memory() {
  ODP_SPARK_DRIVER_MEMORY="${LOW_MEMORY:-480m}" by_hand low-memory silver -e ODP_SPARK_DRIVER_MEMORY
  same "low-memory: exit status" 1 "$?"
  check "Spark ran out of memory" grep -qE 'OutOfMemoryError|GC overhead limit' "${OUT}"/low-memory.{out,err}
  hand_line low-memory silver spark_out_of_memory
}

spark_processes() {  # Spark JVMs in the scheduler; the image has no pgrep
  "${COMPOSE[@]}" exec -T airflow-scheduler sh -c 'grep -slaE "org[.]apache[.]spark[.]deploy[.]SparkSubmit" /proc/[0-9]*/cmdline | wc -l'
}
time_limit() {
  local run waited=0; run="$(run_id timed-out)"
  need check "a drop of ${LAST_DAY}" generate_land ops "${LAST_DAY}" "${LAST_DAY}"
  sed -i 's/"execution_timeout": timedelta(minutes=30)/"execution_timeout": timedelta(seconds=40)/' "${DAGS}/ingest_common.py"
  need check "timed-out: the task limit is 40 seconds" grep -q '"execution_timeout": timedelta(seconds=40)' "${DAGS}/ingest_common.py"
  need check "timed-out: Airflow has the copy of the DAGs" timed timeout-airflow \
    "${COMPOSE[@]}" --profile orchestration up -d --wait airflow-scheduler airflow-dag-processor
  start_run timed-out
  need check "timed-out: Bronze runs" wait_ti "${TRANSFORM}" "${run}" bronze running 600
  while (( waited < 40 )) && [[ "$(spark_processes)" == 0 ]]; do sleep 1; waited=$((waited + 1)); done
  check "timed-out: Spark ran in it" test "${waited}" -lt 40
  need check "timed-out: the first try failed" wait_ti "${TRANSFORM}" "${run}" bronze up_for_retry 180
  same "timed-out: nothing of the step still runs" 0 "$(spark_processes)"
  airflow_line timed-out bronze bronze terminated
  check "Airflow's reason is the time limit" grep -q -i "timeout" "${OUT}/timed-out-bronze-1.log"
  "${COMPOSE[@]}" --profile orchestration stop airflow-scheduler > /dev/null 2>&1  # no retry
}

compile() {
  local step
  for step in silver silver-scd2 silver-checks stage-quarantine; do
    need check "${step} as it should run" by_hand "sound-${step}" "${step}"
  done
  same "sound steps: no line" 0 "$(cat "${OUT}"/sound-*.{out,err} | grep -c 'event=step_failed')"
  printf '{{ exceptions.raise_compiler_error("%s") }}\n' "${TEST_EMAIL}" >> "$(find "${DBT}/models" -name "${MODEL}.sql")"
  by_hand dbt-compile dbt-build
  same "dbt-compile: exit status" 1 "$?"
  check "dbt says so, with the e-mail" grep -q "${TEST_EMAIL}" "${OUT}"/dbt-compile.{out,err}
  hand_line dbt-compile dbt-build dbt_compile
  check "dbt-compile: the line names the model" grep -q "dataset=${MODEL} " "${OUT}/dbt-compile.err"
  sound_dbt
}

test_fails() {
  local run try1; run="$(run_id dbt-test)"
  echo "select 1 as n from {{ ref('${MODEL}') }} limit 1" > "${DBT}/tests/${EXTRA_TEST}.sql"
  chmod a+r "${DBT}/tests/${EXTRA_TEST}.sql"
  start_run dbt-test
  need check "dbt-test: the first try failed" wait_ti "${TRANSFORM}" "${run}" dbt_build up_for_retry 2400
  sound_dbt  # the retry comes after two minutes
  airflow_line dbt-test dbt_build dbt-build dbt_test_failed
  try1="$(tail -n 1 "${OUT}/lines.txt")"
  check "dbt found the row of the added test" grep -q "FAIL 1 ${EXTRA_TEST}" "${OUT}/dbt-test-dbt_build-1.log"
  check "dbt-test: the line names the model" grep -q " dataset=${MODEL} " <<< "${try1}"
  wait_run "${TRANSFORM}" "${run}" 2400
  same "dbt-test: the retry succeeded" success "$(last_state)"
  task_log dbt-test dbt_build 2
  check "dbt-test: the log of the retry was read" test -s "${OUT}/dbt-test-dbt_build-2.log"
  same "dbt-test: the retry wrote no line" 0 "$(grep -c '^event=step_failed' "${OUT}/dbt-test-dbt_build-2.log")"

  # The four places, each asked for the run id exactly as Airflow has it.
  same "Airflow's run id" "${run}" "$(afq "SELECT run_id FROM dag_run WHERE dag_id = '${TRANSFORM}' AND run_id = '${run}'")"
  same "the line's run id" "${run}" "$(sed -E 's/.* run_id="([^"]+)".*/\1/' <<< "${try1}")"
  same "step_runs: both tries of dbt-build" "failed ran" \
    "$(pgq "${CATALOG_DB}" "SELECT string_agg(status, ' ' ORDER BY started_at) FROM ${STATE}.step_runs WHERE run_label = '${run}' AND step = 'dbt-build'")"
  check "dataset_runs: its Gold models" test \
    "$(pgq "${CATALOG_DB}" "SELECT count(*) FROM ${STATE}.dataset_runs WHERE run_label = '${run}' AND layer = 'gold' AND status = 'ran'")" -gt 0
  same "run.json" "${run}" "$(uv run python -c '
import json, os
from open_data_platform.object_storage import client_from_env
body = client_from_env(os.environ).get_object(Bucket=os.environ["ODP_DBT_ARTIFACTS_BUCKET"], Key="latest/run.json")["Body"]
print(json.load(body)["run_label"])
')"
}

sound() {
  local task lines=0 logs=0; start_run sound
  wait_run "${TRANSFORM}" "$(run_id sound)" 1800
  same "sound: the run succeeded" success "$(last_state)"
  for task in prune_work bronze silver dbt_build record_storage; do
    task_log sound "${task}" 1
    [[ -s "${OUT}/sound-${task}-1.log" ]] && logs=$((logs + 1))
    lines=$((lines + $(grep -c 'event=step_failed' "${OUT}/sound-${task}-1.log")))
  done
  same "sound: logs read" 5 "${logs}"
  same "sound: no line" 0 "${lines}"
}

values() {
  pgq "${CATALOG_DB}" "SELECT error_type, error_message FROM ${STATE}.step_runs WHERE status = 'failed'" > "${OUT}/rows.txt"
  same "lines collected" 7 "$(grep -c '^event=step_failed' "${OUT}/lines.txt")"
  check "$(grep -c . "${OUT}/rows.txt") failed rows in step_runs, 6 or more" test "$(grep -c . "${OUT}/rows.txt")" -ge 6
  # Reads the values from the environment and prints names and counts only.
  VALUE_A="${WRONG_KEY}" VALUE_B="${TEST_EMAIL}" uv run python -c '
import os, sys
from pathlib import Path
from open_data_platform.secret_env import secret_values
text = "".join(Path(name).read_text() for name in sys.argv[1:])
trino = Path(os.environ.get("ODP_TRINO_SECRETS_DIR") or Path.home() / ".config/odp/trino")
wanted = {**secret_values(os.environ), "wrong key": os.environ["VALUE_A"], "e-mail": os.environ["VALUE_B"],
          "Trino password": (trino / "odp/odp.password").read_text().strip()}
assert all(wanted.values())
found = [name for name, value in wanted.items() if value in text]
print(f"{len(wanted)} values searched, found: {found or None}")
sys.exit(bool(found))
' "${OUT}/lines.txt" "${OUT}/rows.txt" > "${OUT}/values.out" 2>&1
  same "no secret, wrong key or e-mail in a line or in step_runs" 0 "$?"
  log "    $(tail -n 1 "${OUT}/values.out")"
}

(( $# )) || { sed -n '2,34p' "$0"; exit 2; }
for step in "$@"; do
  SCENARIO="${step}"
  log "== ${step}"
  need check "/ has 20 GB free or more" test "$(df -BG --output=avail / | tail -n 1 | tr -dc 0-9)" -ge 20
  if [[ "${step}" != setup ]]; then
    need check "the running stack is ${COMPOSE_PROJECT_NAME}" own_stack
    need check "setup ran" test -s "${OUT}/stamp"
  fi
  case "${step}" in
    setup | keys | memory | compile | sound | values) "${step}" ;;
    timeout) time_limit ;;
    trino) trino_down ;;
    test) test_fails ;;
    *) echo "unknown step: ${step}" >&2; exit 2 ;;
  esac
  log "== ${step}: ${FAILURES} failed checks"
  (( FAILURES == 0 )) || exit 1
done

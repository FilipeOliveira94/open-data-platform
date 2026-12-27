#!/usr/bin/env bash
# ODP-221 and ODP-223 live evidence: a stopped task leaves nothing running,
# neither processes nor statements in Trino.
#
#   export ENV_FILE=<main checkout>/.env COMPOSE_PROJECT_NAME=odp-221
#   scripts/odp_221_stop_check.sh copy start silver limit dbt killed dbt_limit
#   docker compose -p odp-221 stop
#
#   copy    New volumes, filled from the ones ODP-54's check left (odp-54,
#           mounted read-only). They have one landed day that is not in Bronze.
#   start   Services and Airflow. Runs that odp-54 left unfinished are failed
#           before the scheduler starts.
#   silver  Marks `silver` failed while its Spark runs, with a reconciliation
#           waiting for the pool slot. The reconciliation is then stopped too.
#   limit   The next run: `silver` passes its time limit. The retry has the
#           usual limit, but its Spark is frozen and its task process killed
#           while a reconciliation waits. The third try must end the run and
#           close its checks.
#   again   For another round: Silver forgets that it applied the landed day.
#
# The next three each make one small Gold dataset pending, and stop
# `dbt_build` while a slow statement of it runs in Trino (ODP-223):
#   dbt        Marked failed, with a reconciliation waiting. A second dbt, run
#              by hand at the same time, must write its table.
#   killed     dbt is killed: the step fails by itself. In the retry the task
#              process is killed: the waiting reconciliation must cancel.
#   dbt_limit  Past the time limit. The retry, with the usual limit, must
#              build everything, the slow table included.
#
# The time limit and the slow models are in copies of airflow/dags/ and dbt/ in
# .local/odp-221, which a Compose override mounts. The override also renames
# the containers with fixed names, so no other project's container is touched.
# Output is names, counts, states and times.
set -u
cd "$(dirname "${BASH_SOURCE[0]}")/.." || exit 1
OUT=".local/odp-221"
: "${ENV_FILE:?path of the .env to load}"
[[ "${COMPOSE_PROJECT_NAME:-}" == odp-221 ]] || { echo "COMPOSE_PROJECT_NAME must be odp-221" >&2; exit 2; }
mkdir -p "${OUT}/dags" "${OUT}/dbt"
# shellcheck source=scripts/lib/live_check.sh
. scripts/lib/live_check.sh
SOURCE=odp-54
STATE=lakehouse_state
LIMIT="${LIMIT:-60}"  # seconds; silver must still run then

cat > "${OUT}/compose.override.yml" <<YML
services:
  postgres: {container_name: odp-221-postgres}
  minio: {container_name: odp-221-minio}
  spark:
    volumes: ["./${OUT}/dbt:/opt/odp/repo/dbt:ro"]
  airflow-scheduler:
    volumes: ["./${OUT}/dbt:/opt/odp/repo/dbt:ro", "./${OUT}/dags:/opt/airflow/dags:ro"]
  airflow-dag-processor:
    volumes: ["./${OUT}/dags:/opt/airflow/dags:ro"]
networks:
  default:
    ipam:
      config: [{subnet: "${SUBNET:-10.54.221.0/24}"}]
YML
COMPOSE=(docker compose -f docker-compose.yml -f "${OUT}/compose.override.yml")
pgq() { docker exec odp-221-postgres psql -U "${POSTGRES_USER}" -d "$1" -AtF ' ' -c "$2"; }
same() { check "$1: $3" test -n "$2" -a "$2" = "$3"; }  # same <what> <expected> <actual>
need() {  # need <check|same> <its arguments...>: stops the script when it fails
  local before="${FAILURES}"
  "$@"
  (( FAILURES == before )) || { log "stopped: the rest needs this"; exit 1; }
}
run_id() { echo "odp221-$1__$(cat "${OUT}/stamp")"; }

# --- Steps ------------------------------------------------------------------

copy() {
  local volume target files
  check "/ has 20 GB free or more" test "$(df -BG --output=avail / | tail -n 1 | tr -dc 0-9)" -ge 20
  same "running containers of ${SOURCE}" 0 "$(docker ps -q --filter "label=com.docker.compose.project=${SOURCE}" | wc -l)"
  need same "volumes of ${COMPOSE_PROJECT_NAME}" 0 "$(docker volume ls -q --filter "name=^${COMPOSE_PROJECT_NAME}_" | wc -l)"
  for volume in airflow_logs lakehouse_work minio_data postgres_data trino_client_auth trino_server_auth; do
    target="${COMPOSE_PROJECT_NAME}_odp_${volume}"
    docker volume create --label "com.docker.compose.project=${COMPOSE_PROJECT_NAME}" \
      --label "com.docker.compose.volume=odp_${volume}" "${target}" > /dev/null
    files="$(docker run --rm --network none -v "${SOURCE}_odp_${volume}:/from:ro" -v "${target}:/to" \
      --entrypoint sh postgres:16.15-bookworm -c 'cp -a /from/. /to/ && diff -rq /from /to > /dev/null && find /to -type f | wc -l')"
    need check "${volume}: ${files:-no} files, equal to the source" test "${files:-0}" -gt 0
  done
  date -u +%Y-%m-%dT%H:%M:%S+00:00 > "${OUT}/stamp"
}

start() {
  cp -r airflow/dags/. "${OUT}/dags/" && cp -r dbt/. "${OUT}/dbt/"
  # Built after a small BioGuardia dimension, so pending when that is; the
  # other one has no parent, so only the dbt run by hand builds it.
  slow_model odp_223_slow "-- depends_on: {{ ref('dim_bioguardia_species') }}"
  slow_model odp_223_other ""
  chmod -R a+rX "${OUT}/dags" "${OUT}/dbt"
  mkdir -p .local/spark-ivy/{cache,jars,local} data/raw && chmod -R a+rwX .local/spark-ivy 2> /dev/null
  need check "services" "${COMPOSE[@]}" --profile lakehouse up -d --wait postgres minio trino 2> "${OUT}/up.err"
  "${COMPOSE[@]}" --profile lakehouse run --rm -T --no-deps spark /opt/odp/spark/warm_ivy.sh > "${OUT}/jars.log" 2>&1
  need check "Spark jars" test "$?" = 0
  need check "Airflow's API" "${COMPOSE[@]}" --profile orchestration up -d --wait airflow-apiserver 2>> "${OUT}/up.err"
  afq "UPDATE task_instance SET state = 'failed' WHERE run_id IN (SELECT run_id FROM dag_run WHERE state IN ('queued', 'running')) AND (state IS NULL OR state NOT IN ('success', 'failed', 'skipped', 'upstream_failed'))" > /dev/null
  afq "UPDATE dag_run SET state = 'failed' WHERE state IN ('queued', 'running')" > /dev/null
  need same "unfinished runs of ${SOURCE}" 0 "$(afq "SELECT count(*) FROM dag_run WHERE state IN ('queued', 'running')")"
  need check "Airflow" "${COMPOSE[@]}" --profile orchestration up -d --wait airflow-scheduler airflow-dag-processor 2>> "${OUT}/up.err"
  need check "the DAGs are unpaused" eval 'airflow dags unpause "${TRANSFORM}" > /dev/null && airflow dags unpause "${RECONCILE}" > /dev/null'
  same "killed_task_cleanup_time" 60 "$(airflow config get-value core killed_task_cleanup_time | tail -n 1 | tr -d '\r')"
}
slow_model() {  # slow_model <name> <first line>: about two minutes in Trino, over no table
  cat > "${OUT}/dbt/models/bioguardia_shared/$1.sql" <<SQL
{{ gold_table_config('bioguardia_shared', '$1') }}
$2
select count(*) as n from unnest(sequence(1, 10000)) as a (x) cross join unnest(sequence(1, 10000)) as b (y) cross join unnest(sequence(1, ${SLOW_FACTOR:-150})) as c (z) where (x * y + z) % 7 = 3
SQL
}

again() {  # only in the state of this project's own copy
  local marked
  date -u +%Y-%m-%dT%H:%M:%S+00:00 > "${OUT}/stamp"  # new run ids
  marked="$(pgq "${CATALOG_DB}" "WITH forgotten AS (
      DELETE FROM ${STATE}.silver_applied_objects
      WHERE dt = (SELECT max(dt) FROM ${STATE}.silver_applied_objects) RETURNING source_id, dataset
    ), marked AS (
      INSERT INTO ${STATE}.pending_layers SELECT DISTINCT 'silver', source_id, dataset, 'odp-221', now() FROM forgotten
      ON CONFLICT DO NOTHING RETURNING dataset
    ) SELECT count(*) FROM marked")"
  need check "${marked} Silver tables are pending" test "${marked:-0}" -gt 5
}

mark_failed() {  # mark_failed <dag> <run id> <task>, through the REST API
  AF_USER="${AIRFLOW_ADMIN_USER:-airflow}" AF_PASSWORD="${AIRFLOW_ADMIN_PASSWORD:-odp}" \
    "${COMPOSE[@]}" exec -T -e AF_USER -e AF_PASSWORD airflow-apiserver python - "$@" <<'PY'
import json, os, sys, urllib.parse, urllib.request
def call(method, path, body, token=""):
    headers = {"Content-Type": "application/json", **({"Authorization": f"Bearer {token}"} if token else {})}
    request = urllib.request.Request("http://localhost:8080" + path, json.dumps(body).encode(), headers, method=method)
    return json.load(urllib.request.urlopen(request))
token = call("POST", "/auth/token", {"username": os.environ["AF_USER"], "password": os.environ["AF_PASSWORD"]})["access_token"]
dag, run, task = map(urllib.parse.quote, sys.argv[1:4])
call("PATCH", f"/api/v2/dags/{dag}/dagRuns/{run}/taskInstances/{task}", {"new_state": "failed"}, token)
PY
}

# Watches the scheduler container from now until the first process of the next
# pooled step, or <seconds>. A step is a session; its processes are found by
# session and, when they left it, by what they run.
watch_steps() {  # watch_steps <step> <run id> <seconds>
  "${COMPOSE[@]}" exec -T airflow-scheduler python - "$@" <<'PY'
import os, re, sys, time
step, run, limit = sys.argv[1], sys.argv[2], float(sys.argv[3])
POOLED = {"bronze", "silver", "silver-scd2", "stage-quarantine", "dbt-build", "dbt-reconcile", "gold-watershed"}
WORK = re.compile(r"SparkSubmit|run_(silver|bronze|spark)\w*\.sh|spark-sql|dbt-venv/bin/[d]bt")
def processes():
    for pid in filter(str.isdigit, os.listdir("/proc")):
        try:
            stat = open(f"/proc/{pid}/stat").read().rsplit(")", 1)[1].split()
            command = open(f"/proc/{pid}/cmdline").read().split("\0")
        except OSError:
            continue
        if stat[0] != "Z":
            yield int(pid), int(stat[3]), command
sessions, most, last, following, started = {}, 0, 0.0, "", 0.0
begin = time.time()
while time.time() - begin < limit and not following:
    now, seen = time.time(), list(processes())
    for pid, sid, command in seen:
        if pid == sid and "open_data_platform.lakehouse.medallion_build" in command:
            at = command.index("open_data_platform.lakehouse.medallion_build")
            label = command[command.index("--run-label") + 1]
            if sid not in sessions:
                sessions[sid] = (command[at + 1], label)
            if command[at + 1] in POOLED and sessions[sid] != (step, run):
                following, started = f"{command[at + 1]} of {label}", now
    old = [pid for pid, sid, command in seen
           if sessions.get(sid) == (step, run) or (sid not in sessions and WORK.search(" ".join(command)))]
    if old:
        most, last = max(most, len(old)), now
    time.sleep(0.1)
clock = lambda t: time.strftime("%H:%M:%S", time.gmtime(t)) + f"{t % 1:.1f}"[1:]
print(f"processes={most} last={clock(last)} next={clock(started) if started else 'none'}"
      f" gap={started - last:.1f} step={following or 'none'}")
PY
}
spark_runs() { [[ -n "$("${COMPOSE[@]}" exec -T airflow-scheduler sh -c 'grep -slaE "org[.]apache[.]spark[.]deploy[.]SparkSubmit" /proc/[0-9]*/cmdline')" ]]; }
until_true() {  # until_true <seconds> <command...>
  local end=$(( $(date +%s) + $1 )); shift
  until "$@"; do (( $(date +%s) < end )) || return 1; sleep 1; done
}

task_log() {  # task_log <run> <task> <try> <file>: the text of a task log in MinIO
  uv run python -c '
import json, os, sys
from open_data_platform.object_storage import client_from_env
run, task, attempt = sys.argv[1:4]
client, bucket = client_from_env(os.environ), os.environ["ODP_AIRFLOW_LOG_BUCKET"]
for page in client.get_paginator("list_objects_v2").paginate(Bucket=bucket):
    for key in (o["Key"] for o in page.get("Contents", ())):
        if f"run_id={run}/" in key and f"task_id={task}/" in key and f"attempt={attempt}.log" in key:
            for text in client.get_object(Bucket=bucket, Key=key)["Body"].read().decode().splitlines():
                print(json.loads(text).get("event", ""))
' "$1" "$2" "$3" > "$4"
}
stopped() {  # stopped <name> <run> <task> <step>: the log and the step_runs row of a stopped step
  local file="${OUT}/$1.log.txt" line
  until_true 90 eval "task_log '$2' '$3' 1 '${file}' && [[ -s '${file}' ]]"
  line="$(grep '^event=step_failed' "${file}")"
  log "    ${line}"
  same "$1: failure lines" 1 "$(grep -c '^event=step_failed' "${file}")"
  check "$1: the line says terminated" grep -q " step=$4 .*error_type=terminated " <<< "${line}"
  same "$1: step_runs" "$(sed -E 's/.*error_type=(\w+) message="(.*)"$/\1 \2/' <<< "${line}")" \
    "$(pgq "${CATALOG_DB}" "SELECT error_type, error_message FROM ${STATE}.step_runs WHERE run_label = '$2' AND step = '$4' ORDER BY started_at LIMIT 1")"
}

# SIGKILL for the parent of the step. The Spark of `silver` is frozen first, so
# that SIGTERM does not end it and the guard needs its SIGKILL. Airflow keeps the
# pool slot while the step holds the output of the task, so the next task need
# not wait.
kill_task_process() {  # kill_task_process <step> <run id>
  "${COMPOSE[@]}" exec -T airflow-scheduler python - "$@" <<'PY'
import os, signal, sys
found, spark = [], []
for pid in filter(str.isdigit, os.listdir("/proc")):
    try:
        command = open(f"/proc/{pid}/cmdline").read().split("\0")
        parent, group, sid = map(int, open(f"/proc/{pid}/stat").read().rsplit(")", 1)[1].split()[1:4])
    except OSError:
        continue
    if int(pid) == sid and "open_data_platform.lakehouse.medallion_build" in command and {*sys.argv[1:3]} <= {*command}:
        found.append((parent, group))
    elif "org.apache.spark.deploy.SparkSubmit" in command:
        spark.append((int(pid), group))
expected = [found[0][1]] if found and sys.argv[1] == "silver" else []
if len(found) != 1 or found[0][0] == 1 or [group for _, group in spark] != expected:
    sys.exit(1)
for pid, _ in spark:
    os.kill(pid, signal.SIGSTOP)
os.kill(found[0][0], signal.SIGKILL)
PY
}
next_waited() {  # next_waited <name>: what the watch saw
  log "    $(cat "${OUT}/$1.watch")"
  check "$1: processes of the step were seen" grep -qE '^processes=([2-9]|[1-9][0-9])' "${OUT}/$1.watch"
  check "$1: the next step started after the last of them ended" grep -qE ' gap=[0-9.]+ step=dbt-reconcile' "${OUT}/$1.watch"
}

reconcile_idle() {  # Unpausing the DAG starts its overdue weekly run.
  need check "no other reconciliation runs" until_true 1200 eval \
    '[[ "$(afq "SELECT count(*) FROM dag_run WHERE dag_id = '"'${RECONCILE}'"' AND state IN ('"'queued', 'running'"')")" == 0 ]]'
}

silver() {
  local run next watched; run="$(run_id silver)"; next="$(run_id reconcile)"
  reconcile_idle
  trigger "${TRANSFORM}" "${run}"
  need check "silver runs" wait_ti "${TRANSFORM}" "${run}" silver running 900
  need check "its Spark runs" until_true 120 spark_runs
  trigger "${RECONCILE}" "${next}"
  need check "the reconciliation waits for the slot" wait_ti "${RECONCILE}" "${next}" dbt_reconcile scheduled 60
  watch_steps silver "${run}" 90 > "${OUT}/silver.watch" &
  watched=$!
  sleep 3
  log "    silver marked failed"
  need check "marked failed" mark_failed "${TRANSFORM}" "${run}" silver
  wait "${watched}"
  next_waited silver
  stopped silver "${run}" silver silver

  need check "dbt runs" until_true 60 "${COMPOSE[@]}" exec -T airflow-scheduler sh -c 'grep -slaE "dbt-venv/bin/[d]bt" /proc/[0-9]*/cmdline > /dev/null'
  need check "the reconciliation is marked failed" mark_failed "${RECONCILE}" "${next}" dbt_reconcile
  stopped reconcile "${next}" dbt_reconcile dbt-reconcile
  same "processes of the reconciliation, dbt included" 0 "$(watch_steps dbt-reconcile "${next}" 1 | sed -E 's/processes=([0-9]+).*/\1/')"
  check "it had waited for the silver step to end (if not, the lock was not exercised: repeat)" \
    grep -q 'waiting for the previous lakehouse_gold step to end' "${OUT}/reconcile.log.txt"
}

limit() {
  local run next watched; run="$(run_id limit)"; next="$(run_id killed)"
  sed -i "s/\"execution_timeout\": timedelta(minutes=30)/\"execution_timeout\": timedelta(seconds=${LIMIT})/" "${OUT}/dags/ingest_common.py"
  need check "the limit is ${LIMIT} seconds" grep -q "timedelta(seconds=${LIMIT})" "${OUT}/dags/ingest_common.py"
  trigger "${TRANSFORM}" "${run}"
  need check "the first try failed" wait_ti "${TRANSFORM}" "${run}" silver up_for_retry 900
  same "processes of the step" 0 "$(watch_steps silver "${run}" 1 | sed -E 's/processes=([0-9]+).*/\1/')"
  cp airflow/dags/ingest_common.py "${OUT}/dags/ingest_common.py"
  stopped limit "${run}" silver silver
  check "Airflow's reason is the time limit" grep -q 'Process timed out' "${OUT}/limit.log.txt"

  need check "the second try runs" wait_ti "${TRANSFORM}" "${run}" silver running 300
  need check "its Spark runs" until_true 120 spark_runs
  trigger "${RECONCILE}" "${next}"
  need check "the reconciliation waits for the slot" wait_ti "${RECONCILE}" "${next}" dbt_reconcile scheduled 60
  watch_steps silver "${run}" 90 > "${OUT}/killed.watch" &
  watched=$!
  sleep 3
  need check "Spark is frozen and the task process is killed" until_true 30 kill_task_process silver "${run}"
  wait "${watched}"
  next_waited killed
  need check "the reconciliation is marked failed" mark_failed "${RECONCILE}" "${next}" dbt_reconcile
  same "stopped silver steps in step_runs" 2 "$(pgq "${CATALOG_DB}" "SELECT count(*) FROM ${STATE}.step_runs WHERE run_label = '${run}' AND step = 'silver' AND error_type = 'terminated'")"

  wait_run "${TRANSFORM}" "${run}" 2400
  same "the run, after two retries of silver" success "$(last_state)"
  same "tries of silver" "success 3" "$(ti_state "${TRANSFORM}" "${run}" silver)"
  same "its checks against Bronze" success "$(ti_state "${TRANSFORM}" "${run}" silver_checks | cut -d' ' -f1)"
  same "open checks" 0 "$(pgq "${CATALOG_DB}" "SELECT count(*) FROM ${STATE}.layer_checks WHERE status <> 'passed'")"
}

# --- dbt and its statements in Trino (ODP-223) --------------------------------

newest() {  # newest <model> <expression>: of the newest statement that builds it
  trino "SELECT $2 FROM system.runtime.queries WHERE source LIKE 'dbt-trino-%' AND query LIKE '/* dbt model.%.$1 odp_step=%' AND query LIKE '%sequence(%' ORDER BY created DESC LIMIT 1"
}
builds() { [[ "$(newest "$1" state)" == RUNNING ]]; }
tables() { trino "SELECT count(*) FROM iceberg.information_schema.tables WHERE table_schema = 'bioguardia_shared' AND table_name LIKE '$1%'"; }
slow_build() {  # slow_build <run>: dbt_build of a new run, up to its slow statement
  local model
  for model in odp_223_slow odp_223_other; do trino "DROP TABLE IF EXISTS iceberg.bioguardia_shared.${model}" > /dev/null; done
  need same "slow tables before" 0 "$(tables odp_223_)"
  pgq "${CATALOG_DB}" "INSERT INTO ${STATE}.pending_layers VALUES ('gold', 'bioguardia_ops', 'species', 'odp-221', now()) ON CONFLICT DO NOTHING" > /dev/null
  trigger "${TRANSFORM}" "$1"
  need check "dbt_build runs" wait_ti "${TRANSFORM}" "$1" dbt_build running 600
}
cancelled() {  # cancelled <name> <log>: by the log of a task, Trino, and the missing table
  check "$1: the wrapper cancelled a statement" grep -qE '^trino_stop: [1-9][0-9]* statements' "${OUT}/$2.log.txt"
  same "$1: the statement in Trino" "FAILED ADMINISTRATIVELY_KILLED" "$(newest odp_223_slow "state || ' ' || coalesce(error_code, '-')")"
  same "$1: tables of the slow model" 0 "$(tables odp_223_slow)"
}
queue_next() {  # queue_next <run>: a reconciliation that waits for the pool slot
  trigger "${RECONCILE}" "$1"
  need check "the reconciliation waits for the slot" wait_ti "${RECONCILE}" "$1" dbt_reconcile scheduled 60
  need check "the slow statement still runs" builds odp_223_slow
}
next_after_statement() {  # next_after_statement <name> <run>: ends the reconciliation too
  local ended began
  next_waited "$1"
  ended="$(newest odp_223_slow 'cast(to_unixtime("end") as decimal(14, 2))')"
  need check "the reconciliation is marked failed" mark_failed "${RECONCILE}" "$2" dbt_reconcile
  stopped "$1-next" "$2" dbt_reconcile dbt-reconcile
  began="$(pgq "${CATALOG_DB}" "SELECT round(extract(epoch FROM started_at), 2) FROM ${STATE}.step_runs WHERE run_label = '$2'")"
  check "$1: the statement ended (${ended}) before the next step began (${began})" \
    awk -v a="${ended:-x}" -v b="${began:-x}" 'BEGIN {exit !(a ~ /^[0-9.]+$/ && b ~ /^[0-9.]+$/ && a + 0 < b + 0)}'
}

dbt() {
  local run next other watched; date -u +%Y-%m-%dT%H:%M:%S+00:00 > "${OUT}/stamp"
  run="$(run_id dbt)"; next="$(run_id dbt-next)"
  reconcile_idle
  slow_build "${run}"
  need check "the slow statement runs" until_true 600 builds odp_223_slow
  "${COMPOSE[@]}" --profile lakehouse run --rm -T --no-deps spark python -m open_data_platform.lakehouse.dbt_exec run \
    --select odp_223_other --project-dir /opt/odp/repo/dbt --profiles-dir /opt/odp/repo/dbt \
    --target-path /tmp/dbt-target --log-path /tmp/dbt-logs > "${OUT}/other.txt" 2>&1 &
  other=$!
  need check "the same statement of another dbt runs" until_true 90 builds odp_223_other
  queue_next "${next}"
  watch_steps dbt-build "${run}" 90 > "${OUT}/dbt.watch" &
  watched=$!
  sleep 2
  need check "marked failed" mark_failed "${TRANSFORM}" "${run}" dbt_build
  wait "${watched}"
  stopped dbt "${run}" dbt_build dbt-build
  cancelled dbt dbt
  next_after_statement dbt "${next}"
  check "the other dbt ended well" wait "${other}"
  same "the statement of the other dbt" FINISHED "$(newest odp_223_other state)"
  same "its table" 1 "$(tables odp_223_other)"
  same "after it, tables of the slow model" 0 "$(tables odp_223_slow)"
}

killed() {
  local run next watched; date -u +%Y-%m-%dT%H:%M:%S+00:00 > "${OUT}/stamp"
  run="$(run_id killed)"; next="$(run_id killed-next)"
  reconcile_idle
  slow_build "${run}"
  need check "the slow statement runs" until_true 600 builds odp_223_slow
  need check "dbt is killed" "${COMPOSE[@]}" exec -T airflow-scheduler sh -c 'kill -9 $(grep -slaE "dbt-venv/bin/[d]bt" /proc/[0-9]*/cmdline | cut -d/ -f3)'
  need check "the first try failed" wait_ti "${TRANSFORM}" "${run}" dbt_build up_for_retry 120
  need check "its log" until_true 90 eval "task_log '${run}' dbt_build 1 '${OUT}/crash.log.txt' && [[ -s '${OUT}/crash.log.txt' ]]"
  cancelled crash crash

  need check "the second try runs" wait_ti "${TRANSFORM}" "${run}" dbt_build running 300
  need check "its slow statement runs" until_true 300 builds odp_223_slow
  queue_next "${next}"
  watch_steps dbt-build "${run}" 120 > "${OUT}/killed.watch" &
  watched=$!
  sleep 2
  need check "the task process is killed" until_true 30 kill_task_process dbt-build "${run}"
  wait "${watched}"
  next_after_statement killed "${next}"
  cancelled killed killed-next
  need check "no third try" mark_failed "${TRANSFORM}" "${run}" dbt_build
}

dbt_limit() {
  local run; date -u +%Y-%m-%dT%H:%M:%S+00:00 > "${OUT}/stamp"
  run="$(run_id dbt-limit)"
  sed -i "s/\"execution_timeout\": timedelta(minutes=30)/\"execution_timeout\": timedelta(seconds=${DBT_LIMIT:-90})/" "${OUT}/dags/ingest_common.py"
  need check "the limit is ${DBT_LIMIT:-90} seconds" grep -q "timedelta(seconds=${DBT_LIMIT:-90})" "${OUT}/dags/ingest_common.py"
  slow_build "${run}"
  need check "the slow statement runs" until_true 300 builds odp_223_slow
  need check "the first try failed" wait_ti "${TRANSFORM}" "${run}" dbt_build up_for_retry 300
  cp airflow/dags/ingest_common.py "${OUT}/dags/ingest_common.py"
  stopped dbt_limit "${run}" dbt_build dbt-build
  check "Airflow's reason is the time limit" grep -q 'Process timed out' "${OUT}/dbt_limit.log.txt"
  cancelled dbt_limit dbt_limit
  wait_run "${TRANSFORM}" "${run}" 1800
  same "the run, after the retry of dbt_build" success "$(last_state)"
  same "tries of dbt_build" "success 2" "$(ti_state "${TRANSFORM}" "${run}" dbt_build)"
  same "the slow statement, left alone" FINISHED "$(newest odp_223_slow state)"
  same "its table" 1 "$(tables odp_223_slow)"
}

(( $# )) || { sed -n '2,33p' "$0"; exit 2; }
for step in "$@"; do
  SCENARIO="${step}"
  log "== ${step}"
  case "${step}" in
    copy | start | silver | limit | again | dbt | killed | dbt_limit) "${step}" ;;
    *) echo "unknown step: ${step}" >&2; exit 2 ;;
  esac
  log "== ${step}: ${FAILURES} failed checks"
  (( FAILURES == 0 )) || exit 1
done

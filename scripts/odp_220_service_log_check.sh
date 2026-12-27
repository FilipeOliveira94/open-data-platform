#!/usr/bin/env bash
# ODP-220 live evidence: the log of telemetry-bronze in MinIO.
#
#   export ENV_FILE=<main checkout>/.env COMPOSE_PROJECT_NAME=odp-220
#   scripts/odp_220_service_log_check.sh setup gone down values stream keep
#   docker compose -p odp-220 stop
#
#   setup   New volumes and services. No Airflow, no Trino.
#   gone    Spark is killed, then `docker stop`, then the container is removed.
#   down    Spark is killed while MinIO is stopped, and the container removed.
#   values  A CPF, an e-mail and a password that Spark and Kafka print.
#   stream  The stream goes on with a bucket name that MinIO refuses, and with
#           no room for the log.
#   keep    The 30-day rule, and MinIO deleting under a rule of the same kind.
#           Meanwhile the size of the log for three triggers of the producer.
#
# A Compose override renames the containers with fixed names, so no other
# project's container is touched. The values are made up. Output is names,
# counts and states.
set -u
cd "$(dirname "${BASH_SOURCE[0]}")/.." || exit 1
OUT=".local/odp-220"
: "${ENV_FILE:?path of the .env to load}"
[[ "${COMPOSE_PROJECT_NAME:-}" == odp-220 ]] || { echo "COMPOSE_PROJECT_NAME must be odp-220" >&2; exit 2; }
mkdir -p "${OUT}"
# shellcheck source=scripts/lib/live_check.sh
. scripts/lib/live_check.sh
export ODP_BIOGUARDIA_SEED=7 ODP_BIOGUARDIA_SCALE=1 ODP_SERVICE_LOG_BUCKET=odp-service-logs
LOGS=/opt/odp/checkpoints/service-logs/telemetry-bronze
STAMP='20[0-9]{2}-[0-9]{2}-[0-9]{2}T[0-9:]{8}\.[0-9]{3}Z'

cat > "${OUT}/compose.override.yml" <<YML
services:
  postgres: {container_name: odp-220-postgres}
  minio: {container_name: odp-220-minio}
  kafka: {container_name: odp-220-kafka}
networks:
  default:
    ipam:
      config: [{subnet: "${SUBNET:-10.54.220.0/24}"}]
YML
cat > "${OUT}/no-room.yml" <<YML
services:
  telemetry-bronze:
    tmpfs: ["/opt/odp/checkpoints/service-logs:size=1m,mode=1777"]
YML
COMPOSE=(docker compose -f docker-compose.yml -f "${OUT}/compose.override.yml"
  --profile lakehouse --profile streaming --profile telemetry)
RUN=("${COMPOSE[@]}" run --rm -T --no-deps)

need() {  # need <description> <command...>: stops the script when it fails
  local before="${FAILURES}"
  check "$@"
  (( FAILURES == before )) || { log "stopped: the rest needs this"; exit 1; }
}
quiet() { "$@" >> "${OUT}/commands.txt" 2>&1; }
until_true() {  # until_true <seconds> <command...>
  local end=$(( $(date +%s) + $1 )); shift
  until "$@"; do (( $(date +%s) < end )) || return 1; sleep 2; done
}
s3() { uv run python scripts/odp_220_bucket.py "$@"; }
fetch() { rm -rf "${OUT}/bucket"; s3 fetch "${OUT}/bucket"; }
container() { "${COMPOSE[@]}" ps -aq telemetry-bronze; }
start_name() { docker exec "$(container)" sh -c "ls ${LOGS} | tail -n 1"; }
in_volume() { "${RUN[@]}" --entrypoint sh stream-checkpoints-init -c "$1" 2> /dev/null; }
progress() { docker exec "$(container)" sh -c 'cat /opt/odp/checkpoints/bronze/progress/*.json 2> /dev/null | cksum'; }
reported() { docker exec "$(container)" sh -c 'find /opt/odp/checkpoints/bronze/progress -name "*.json" -newer /etc/hostname 2> /dev/null | grep -q .'; }
changed() { local new; new="$(progress)" && [[ -n "${new}" && "${new}" != "$1" ]]; }
# A query triggers every 120 seconds.
moves() { until_true 150 changed "$(progress)"; }
up() {  # up [compose flags...]: the service, until its queries report
  quiet "${COMPOSE[@]}" "$@" up -d --no-deps telemetry-bronze && until_true 240 reported
}
remove() {
  quiet "${COMPOSE[@]}" rm -sf telemetry-bronze
  [[ -z "$(container)" ]]
}
kill_spark() {
  docker exec "$(container)" sh -c 'for p in /proc/[0-9]*; do tr "\0" " " < "$p/cmdline" 2> /dev/null | grep -q "org[.]apache[.]spark[.]deploy[.]SparkSubmit" && kill -9 "${p#/proc/}" && exit 0; done; exit 1'
}
restarted() { [[ "$(docker inspect -f '{{.RestartCount}} {{.State.Running}}' "$(container)")" == "1 true" ]]; }
complete() {  # complete <start> <end line>: its last object ends with it
  fetch > /dev/null
  tail -qn 1 "$(find "${OUT}/bucket/telemetry-bronze/$1" -name '*.log' 2> /dev/null | sort | tail -n 1)" 2> /dev/null | grep -qE "^${STAMP} service_log: $2$"
}
failure_lines() {  # failure_lines <folder> <start>: lines of this run in it
  grep -rhE "^${STAMP} event=step_failed run_id=\"$2\" step=telemetry-bronze .*error_type=spark_error" "$1" 2> /dev/null | wc -l
}

setup() {
  need "no volumes of ${COMPOSE_PROJECT_NAME} yet" test -z "$(docker volume ls -q --filter "name=^${COMPOSE_PROJECT_NAME}_")"
  mkdir -p .local/spark-ivy/{cache,jars,local} && chmod -R a+rwX .local/spark-ivy 2> /dev/null
  need "services" quiet "${COMPOSE[@]}" up -d --wait postgres minio kafka
  need "Spark jars" quiet "${RUN[@]}" spark /opt/odp/spark/warm_ivy.sh
  need "buckets" s3 make "${ODP_WAREHOUSE_BUCKET}"
  need "the catalog" quiet "${RUN[@]}" spark python -m open_data_platform.lakehouse.medallion_build ensure-catalog --run-label odp220-setup
  need "topics" quiet "${COMPOSE[@]}" run --rm -T kafka-init
  need "checkpoint folder" quiet "${COMPOSE[@]}" run --rm -T stream-checkpoints-init
}

gone() {
  local killed stopped began first
  need "the service reports progress" up
  killed="$(start_name)"
  need "Spark is killed" kill_spark
  first="$(progress)"
  need "Docker started the service again" until_true 60 restarted
  need "the second start reports progress" until_true 240 changed "${first}"
  stopped="$(start_name)"
  began="$(date +%s)"
  quiet "${COMPOSE[@]}" stop telemetry-bronze
  check "docker stop took $(( $(date +%s) - began )) s, under 10" test $(( $(date +%s) - began )) -lt 10
  check "exit status after docker stop is 143" test "$(docker inspect -f '{{.State.ExitCode}}' "$(container)")" = 143
  need "the container is gone" remove
  check "${killed} is complete in the bucket" complete "${killed}" 'ended with status [1-9][0-9]*'
  check "${killed} has its failure line" test "$(failure_lines "${OUT}/bucket/telemetry-bronze/${killed}" "${killed}")" = 1
  check "${stopped} ends with the stop" complete "${stopped}" stopped
  check "${stopped} has no failure line" test "$(grep -rc 'event=step_failed' "${OUT}/bucket/telemetry-bronze/${stopped}" | awk -F: '{n += $NF} END {print n}')" = 0
}

down() {
  local killed copy="${OUT}/volume.txt"
  need "the service reports progress" up
  killed="$(start_name)"
  need "MinIO is stopped" quiet "${COMPOSE[@]}" stop minio
  need "Spark is killed" kill_spark
  need "Docker started the service again" until_true 60 restarted
  need "the container is gone" remove
  in_volume "cat ${LOGS}/${killed}/*.log" > "${copy}"
  check "the failure line waits on the volume" test "$(failure_lines "${copy}" "${killed}")" = 1
  need "MinIO is back" quiet "${COMPOSE[@]}" up -d --wait minio
  fetch > /dev/null
  check "it is not in the bucket yet" test "$(failure_lines "${OUT}/bucket" "${killed}")" = 0
  need "the service reports progress again" up
  check "the next start uploaded it" until_true 90 complete "${killed}" 'ended with status [1-9][0-9]*'
  check "with its failure line" test "$(failure_lines "${OUT}/bucket" "${killed}")" = 1
  check "and removed it from the volume" test "$(in_volume "ls ${LOGS}/${killed}/*.log 2> /dev/null | wc -l")" = 0
  need "the container is gone" remove
}

values() {
  local cpf=111.444.777-35 email=ana.souza@example.com password=s3rvice-Pa55-word value raw="${OUT}/raw.txt"
  "${RUN[@]}" -e POSTGRES_USER="${cpf} ${email}" telemetry-bronze > "${raw}" 2>&1
  "${RUN[@]}" -e OTHER_PASSWORD="${password}" -e ODP_KAFKA_BOOTSTRAP="${password}:9092" telemetry-bronze >> "${raw}" 2>&1
  need "the bucket's logs" fetch
  in_volume "cat ${LOGS}/*/*.log" > "${OUT}/volume.txt"
  for value in "${cpf}" "${email}" "${password}"; do
    check "a personal or secret value is in docker logs, $(grep -cF -- "${value}" "${raw}") lines" grep -qF -- "${value}" "${raw}"
    check "and not in the bucket or on the volume" test "$(cat "${OUT}/volume.txt" <(cat "${OUT}"/bucket/*/*/*) | grep -cF -- "${value}")" = 0
  done
  check "the masks are there" test "$(cat "${OUT}"/bucket/*/*/* | grep -oE '\[(cpf|email|OTHER_PASSWORD)\]' | sort -u | wc -l)" = 3
  check "no secret of the .env is in the bucket" s3 secrets "${OUT}/bucket"
}

stream() {
  local start
  export ODP_SERVICE_LOG_BUCKET=Not_A_Bucket
  need "a bucket name MinIO refuses: progress" up
  sleep 65  # a second try
  check "the upload does not work, said once" test "$(docker logs "$(container)" 2>&1 | grep -c 'service_log: upload does not work: s3_')" = 1
  check "the stream goes on" moves
  need "the container is gone" remove
  export ODP_SERVICE_LOG_BUCKET=odp-service-logs
  need "no room for the log: progress" up -f "${OUT}/no-room.yml"
  start="$(start_name)"
  check "docker logs says that lines are not kept" grep -q 'service_log: lines are not kept' <(docker logs "$(container)" 2>&1)
  check "the stream goes on" moves
  need "the container is gone" remove
  check "its end line is in the bucket" complete "${start}" stopped
  check "and the count of lines" grep -rqE 'service_log: [0-9]+ lines not kept from ' "${OUT}/bucket/telemetry-bronze/${start}"
}

keep() {
  local start began
  check "every key and line of the bucket has its form" s3 forms
  check "the rule, and the expiry of a real log" s3 rule
  need "an object under a rule with a past date" s3 expire odp-220-scratch
  need "the producer" quiet "${COMPOSE[@]}" up -d --no-deps bioguardia-telemetry
  need "the service reports progress" up
  start="$(start_name)"; began="$(date +%s)"
  check "MinIO deleted it" until_true 300 s3 empty odp-220-scratch
  sleep $(( 370 - ($(date +%s) - began) > 0 ? 370 - ($(date +%s) - began) : 0 ))
  quiet "${COMPOSE[@]}" stop bioguardia-telemetry
  need "the container is gone" remove
  check "${start} is complete" complete "${start}" stopped
  log "    $(cat "${OUT}/bucket/telemetry-bronze/${start}"/*.log | wc -lc | xargs) lines and bytes in $(( $(date +%s) - began )) s, $(cat "${OUT}/bucket/telemetry-bronze/${start}"/*.log | grep -cE 'telemetry_bronze: .* batch ') batches"
  log "    $(grep -rhoE '[0-9]+ Kafka seek messages left out' "${OUT}/bucket/telemetry-bronze/${start}" | paste -sd, -)"
}

(( $# )) || { sed -n '2,20p' "$0"; exit 2; }
for step in "$@"; do
  SCENARIO="${step}"
  log "== ${step}"
  case "${step}" in
    setup | gone | down | values | stream | keep) "${step}" ;;
    *) echo "unknown step: ${step}" >&2; exit 2 ;;
  esac
  log "== ${step}: ${FAILURES} failed checks"
  (( FAILURES == 0 )) || exit 1
done

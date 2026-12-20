#!/usr/bin/env bash
# ODP-98 drills: the telemetry stream to Bronze on the live stack.
#
#   scripts/odp_98_telemetry_drill.sh STEP   (make telemetry-bronze-drill STEP=...)
#
# Needs `make telemetry-bronze-up` (Kafka, the producer and the service).
#
# measure       D1: 20 minutes at each trigger of TRIGGERS (default
#               "60 120 300"): per dataset, batches, rows, p50/p95 batch
#               time (the service log), data files and snapshots added
#               (Trino $snapshots), and the service's CPU and memory.
# verify        Pause the producer, stop the service, drain to the broker's
#               end offsets, then `check --broker-end`: every partition
#               gapless from its first landed offset to the broker end, no
#               duplicate offset. Unpause and start again.
# restart       D2: lock check, stop the service for STOP_MINUTES (10),
#               start, time the catch-up, then verify.
# crash         D3: kill the driver JVM while a readings batch is planned
#               and not committed; Compose restarts the container by itself;
#               count skipped epochs and orphan data files, then verify.
# airflow-down  D4: Airflow stopped for DOWN_MINUTES (15) while the stream
#               runs; Bronze commits keep their interval; then verify.
# edge          D5: edge-case messages on a scratch topic land with the
#               expected fields and byte-identical payloads; records deleted
#               before they are read fail the drain with the named data-loss
#               message; `drain --allow-data-loss` lands the rest and `check`
#               shows the gap. Scratch namespace and topic dropped at the end.
# all           restart, crash, airflow-down, edge.
#
# Prints counts, offsets, batch ids, times and payload hashes of the
# synthetic D5 fixtures only. Output also goes to .local/odp-98/<step>.log.
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.."
STEP="${1:?usage: $0 measure|verify|restart|crash|airflow-down|edge|all}"
OUT=".local/odp-98"
mkdir -p "${OUT}"
exec > >(tee -a "${OUT}/${STEP}.log") 2>&1

set -a
# shellcheck disable=SC1091
[[ -f .env.example ]] && . ./.env.example
# shellcheck disable=SC1091
[[ -f .env ]] && . ./.env
set +a

COMPOSE=(docker compose --profile streaming --profile lakehouse --profile telemetry)
SERVICE=telemetry-bronze
DATASETS=(readings health alerts gateway)
SCRATCH=telemetry_scratch_d5
EDGE_TOPIC=odp.scratch.odp98.edge

log() { echo "[$(date -u +%H:%M:%SZ)] $*"; }
fail() {
  log "FAIL $*"
  exit 1
}

# Whatever step stops: the producer runs, and the service runs on its
# default trigger (measure recreates it with others).
AIRFLOW_STOPPED=0
restore() {
  local status=$?
  "${COMPOSE[@]}" unpause bioguardia-telemetry >/dev/null 2>&1 || true
  if ((status != 0)) || [[ "${STEP}" == measure ]]; then
    "${COMPOSE[@]}" up -d --no-deps --force-recreate "${SERVICE}" >/dev/null 2>&1 || true
  fi
  if ((AIRFLOW_STOPPED)); then
    make --no-print-directory airflow-up >/dev/null 2>&1 || true
  fi
}

trino() {
  "${COMPOSE[@]}" exec -T trino odp-trino --output-format TSV --execute "$1"
}

in_service() { "${COMPOSE[@]}" exec -T "${SERVICE}" sh -c "$1"; }

one_off() {
  # One telemetry_bronze mode in a one-off container; extra docker args first.
  "${COMPOSE[@]}" run --rm -T "$@"
}

progress() { in_service "cat /opt/odp/checkpoints/bronze/progress/$1.json"; }

# Sum over partitions of latest - end, from the progress files.
lag() {
  local total=0 d value
  for d in "${DATASETS[@]}"; do
    value=$(progress "$d" | python3 -c '
import json, sys
p = json.load(sys.stdin)
print(sum(p["latest"].get(k, 0) - v for k, v in p["end"].items()))')
    total=$((total + value))
  done
  echo "${total}"
}

broker_end() {
  local file=$1 d topic
  : >"${file}"
  for d in "${DATASETS[@]}"; do
    topic="bioguardia.telemetry.${d}.v1"
    "${COMPOSE[@]}" exec -T kafka /opt/kafka/bin/kafka-get-offsets.sh \
      --bootstrap-server localhost:9092 --topic "${topic}" --time -1 >>"${file}"
  done
}

wait_running() {
  local i
  for i in $(seq 1 120); do
    [[ "$(docker inspect -f '{{.State.Running}}' "$(service_id)" 2>/dev/null)" == true ]] && return 0
    sleep 5
  done
  fail "${SERVICE} is not running"
}

service_id() { "${COMPOSE[@]}" ps -q "${SERVICE}"; }

verify() {
  local label=$1
  local end="${OUT}/broker-end-${label}.txt" report="${OUT}/check-${label}.txt"
  local status=0
  log "verify ${label}: pause the producer, stop the service, drain to the broker end"
  "${COMPOSE[@]}" pause bioguardia-telemetry
  "${COMPOSE[@]}" stop "${SERVICE}"
  broker_end "${end}"
  log "  broker end offsets: $(awk -F: '{ s[$1] += $3 } END { for (t in s) printf "%s=%d ", t, s[t] }' "${end}")"
  one_off "${SERVICE}" drain | grep -E "telemetry_bronze: (drain|FAIL)" || true
  one_off -v "${PWD}/${end}:/opt/odp/drill/end.txt:ro" "${SERVICE}" check \
    --broker-end /opt/odp/drill/end.txt >"${report}" 2>&1 || status=$?
  grep "telemetry_bronze:" "${report}" || true
  "${COMPOSE[@]}" unpause bioguardia-telemetry
  "${COMPOSE[@]}" up -d --no-deps "${SERVICE}"
  wait_running
  ((status == 0)) && grep -q "check: 0 problems" "${report}" ||
    fail "verify ${label}: check found problems (exit ${status})"
  log "verify ${label}: PASS"
}

snapshots_between() {
  # Per dataset: snapshots, rows and data files committed in [from, to).
  local from=$1 to=$2 d
  for d in "${DATASETS[@]}"; do
    echo "${d} $(trino "SELECT count(*), coalesce(sum(CAST(summary['added-records'] AS bigint)), 0),
      coalesce(sum(CAST(summary['added-data-files'] AS bigint)), 0),
      coalesce(max(date_diff('second', prev, committed_at)), 0)
      FROM (SELECT committed_at, summary, lag(committed_at) OVER (ORDER BY committed_at) AS prev
            FROM iceberg.bronze.\"bioguardia_telemetry__${d}\$snapshots\")
      WHERE committed_at >= from_iso8601_timestamp('${from}')
        AND committed_at < from_iso8601_timestamp('${to}')" | tr '\t' ' ') (snapshots rows files max_gap_s)"
  done
}

measure() {
  local trigger since until
  for trigger in ${TRIGGERS:-60 120 300}; do
    log "D1 trigger ${trigger}s for ${MEASURE_MINUTES:-20} minutes"
    "${COMPOSE[@]}" stop "${SERVICE}"
    ODP_TELEMETRY_TRIGGER_SECONDS=${trigger} "${COMPOSE[@]}" up -d --no-deps "${SERVICE}"
    wait_running
    # Skip the start-up and the first catch-up batch.
    sleep $((2 * trigger + 60))
    since=$(date -u +%Y-%m-%dT%H:%M:%SZ)
    : >"${OUT}/stats-${trigger}.txt"
    for _ in $(seq 1 "${MEASURE_MINUTES:-20}"); do
      docker stats --no-stream --format '{{.CPUPerc}} {{.MemUsage}}' "$(service_id)" >>"${OUT}/stats-${trigger}.txt"
      sleep 60
    done
    until=$(date -u +%Y-%m-%dT%H:%M:%SZ)
    log "  window ${since} to ${until}"
    for d in "${DATASETS[@]}"; do
      docker logs --since "${since}" --until "${until}" "$(service_id)" 2>&1 |
        awk -v d="$d" '$1 == "telemetry_bronze:" && $2 == d && $3 == "batch" { print $7 }' |
        sort -n | awk -v d="$d" '{ a[NR] = $1 } END {
          if (NR == 0) { print "  " d ": no batch with rows"; exit }
          printf "  %s: batches %d, p50 %d ms, p95 %d ms, max %d ms\n", d, NR,
            a[int((NR + 1) / 2)], a[int(NR * 0.95 + 0.999)], a[NR] }'
    done
    snapshots_between "${since}" "${until}" | sed 's/^/  /'
    awk '{ gsub("%", "", $1); c += $1; m = ($2 > m ? $2 : m); n++ } END {
      printf "  service CPU mean %.1f%%, memory max %s (%d samples)\n", c / n, m, n }' \
      "${OUT}/stats-${trigger}.txt"
  done
}

restart() {
  local started caught
  log "D2 lock: a drain on the bronze namespace while the service runs"
  # Output to a file first: with pipefail, `| grep -q` would SIGPIPE the writer.
  one_off "${SERVICE}" drain >"${OUT}/lock.out" 2>&1 || true
  if grep -q "FAIL another process writes namespace bronze" "${OUT}/lock.out"; then
    log "  refused with the named message"
  else
    fail "a second writer was not refused"
  fi
  log "D2 stop the service for ${STOP_MINUTES:-10} minutes"
  "${COMPOSE[@]}" stop "${SERVICE}"
  sleep $((60 * ${STOP_MINUTES:-10}))
  started=$(date +%s)
  "${COMPOSE[@]}" up -d --no-deps "${SERVICE}"
  wait_running
  log "  started; lag right after the first progress: waiting for catch-up"
  sleep 60
  caught=""
  for _ in $(seq 1 120); do
    local now_lag
    now_lag=$(lag 2>/dev/null || echo unknown)
    log "  lag ${now_lag} messages"
    if [[ "${now_lag}" =~ ^[0-9]+$ ]] && ((now_lag < 50000)); then
      caught=$(($(date +%s) - started))
      break
    fi
    sleep 30
  done
  [[ -n "${caught}" ]] || fail "no catch-up within an hour"
  log "  caught up (lag under one trigger of traffic) ${caught} s after the start"
  log "  first batches after the start:"
  docker logs --since "$(date -u -d "@${started}" +%Y-%m-%dT%H:%M:%SZ)" "$(service_id)" 2>&1 |
    grep -E "^telemetry_bronze: (readings|health) batch" | head -4 | sed 's/, end .*//; s/^/    /'
  verify restart
}

crash() {
  local before after dir=/opt/odp/checkpoints/bronze/readings
  before=$(docker inspect -f '{{.RestartCount}}' "$(service_id)")
  log "D3 waiting for a readings batch planned and not committed"
  for _ in $(seq 1 3000); do
    if in_service "o=\$(ls ${dir}/offsets | sort -n | tail -1); [ ! -e ${dir}/commits/\$o ]" 2>/dev/null; then
      in_service 'for p in /proc/[0-9]*; do grep -qa "org.apache.spark.deploy.SparkSubmit" "$p/cmdline" 2>/dev/null && kill -9 "${p#/proc/}"; done' || true
      log "  driver JVM killed with SIGKILL during batch $(in_service "ls ${dir}/offsets | sort -n | tail -1" 2>/dev/null || echo '?')"
      break
    fi
    sleep 0.2
  done
  sleep 20
  wait_running
  after=$(docker inspect -f '{{.RestartCount}}' "$(service_id)")
  log "  Compose restart count ${before} -> ${after}"
  ((after > before)) || fail "the container was not restarted by its policy"
  sleep 240
  log "  Iceberg skipped epochs since the restart: $(docker logs "$(service_id)" 2>&1 | grep -c 'Skipping epoch' || true)"
  orphans
  verify crash
}

orphans() {
  # Data files in the table prefix that no snapshot lists (skipped epochs).
  local d listed live
  for d in "${DATASETS[@]}"; do
    listed=$("${COMPOSE[@]}" run --rm -T --no-deps --entrypoint python "${SERVICE}" -c "
import os
from open_data_platform.object_storage import client_from_env
c = client_from_env(os.environ)
pages = c.get_paginator('list_objects_v2').paginate(
    Bucket=os.environ['ODP_WAREHOUSE_BUCKET'], Prefix='bronze/bioguardia_telemetry/${d}/data/')
print(sum(1 for p in pages for o in p.get('Contents', []) if o['Key'].endswith('.parquet')))")
    live=$(trino "SELECT count(*) FROM iceberg.bronze.\"bioguardia_telemetry__${d}\$files\"")
    log "  ${d}: data files listed ${listed}, referenced ${live}, orphans $((listed - live))"
  done
}

airflow_down() {
  local from to
  log "D4 Airflow up, then stopped for ${DOWN_MINUTES:-15} minutes"
  make --no-print-directory airflow-up >/dev/null
  # By name: stopping the whole profile also stops PostgreSQL and MinIO.
  AIRFLOW_STOPPED=1
  "${COMPOSE[@]}" stop airflow-apiserver airflow-scheduler airflow-dag-processor >/dev/null
  from=$(date -u +%Y-%m-%dT%H:%M:%SZ)
  sleep $((60 * ${DOWN_MINUTES:-15}))
  to=$(date -u +%Y-%m-%dT%H:%M:%SZ)
  log "  Airflow containers running: $(docker ps --format '{{.Names}}' | grep -c airflow || true)"
  log "  Bronze commits while Airflow was down (${from} to ${to}):"
  snapshots_between "${from}" "${to}" | sed 's/^/    /'
  make --no-print-directory airflow-up >/dev/null
  AIRFLOW_STOPPED=0
  verify airflow-down
}

edge() {
  local expected="${OUT}/edge-expected.tsv" actual="${OUT}/edge-actual.tsv" status
  log "D5 scratch topic ${EDGE_TOPIC}, namespace ${SCRATCH}"
  one_off "${SERVICE}" --namespace "${SCRATCH}" drop-scratch | grep "telemetry_bronze:" || true
  "${COMPOSE[@]}" exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
    --delete --topic "${EDGE_TOPIC}" >/dev/null 2>&1 || true
  sleep 5
  "${COMPOSE[@]}" exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
    --create --topic "${EDGE_TOPIC}" --partitions 1 --replication-factor 1 >/dev/null
  "${COMPOSE[@]}" run --rm -T --no-deps --entrypoint python bioguardia-telemetry - \
    "${EDGE_TOPIC}" first <scripts/odp_98_edge_messages.py >"${expected}"
  log "  published $(wc -l <"${expected}") edge cases"
  scratch() {
    one_off "${SERVICE}" --namespace "${SCRATCH}" --datasets readings \
      --topic "readings=${EDGE_TOPIC}" "$@"
  }
  scratch drain | grep -E "telemetry_bronze: (drain|FAIL)"
  trino "SELECT kafka_offset, coalesce(event_id, '-'),
      coalesce(format_datetime(event_time, 'yyyy-MM-dd HH:mm:ss.SSS'), '-'),
      CAST(event_day AS varchar), CAST(CAST(kafka_ts AS date) AS varchar),
      coalesce(to_hex(sha256(payload)), '-'), kafka_key IS NULL
    FROM iceberg.${SCRATCH}.bioguardia_telemetry__readings ORDER BY kafka_offset" >"${actual}"
  python3 - "${expected}" "${actual}" <<'PY'
import sys

def norm_time(value: str) -> str:
    # Trino prints milliseconds always; the fixture omits ".000".
    return value[:-4] if value.endswith(".000") else value

expected = [line.split("\t") for line in open(sys.argv[1]).read().splitlines()]
actual = [line.split("\t") for line in open(sys.argv[2]).read().splitlines()]
bad = 0
if len(actual) != len(expected):
    print(f"  FAIL rows {len(actual)}, expected {len(expected)}")
    sys.exit(1)
for (off, case, ident, time, day, digest, keynull), row in zip(expected, actual):
    a_off, a_id, a_time, a_day, k_day, a_digest, a_keynull = row
    want_day = k_day if day == "kafka" else day
    ok = (
        a_off == off
        and a_id == ident
        and norm_time(a_time) == time
        and a_day == want_day
        and a_digest.lower() == digest
        and a_keynull.lower() == keynull
    )
    bad += not ok
    print(f"  offset {off} {case}: {'ok' if ok else 'MISMATCH'} (event_day {a_day})")
sys.exit(1 if bad else 0)
PY
  log "  every edge case landed as expected"

  log "D5 data loss: 10 more records, records before offset 14 deleted unread"
  "${COMPOSE[@]}" run --rm -T --no-deps --entrypoint python bioguardia-telemetry - \
    "${EDGE_TOPIC}" more <scripts/odp_98_edge_messages.py
  "${COMPOSE[@]}" exec -T kafka sh -c "printf '%s' '{\"partitions\":[{\"topic\":\"${EDGE_TOPIC}\",\"partition\":0,\"offset\":14}],\"version\":1}' >/tmp/odp98-delete.json && /opt/kafka/bin/kafka-delete-records.sh --bootstrap-server localhost:9092 --offset-json-file /tmp/odp98-delete.json" | grep -E "low_watermark|partition" || true
  status=0
  scratch drain >"${OUT}/edge-loss.out" 2>&1 || status=$?
  grep -E "telemetry_bronze: (drain|FAIL)" "${OUT}/edge-loss.out" || true
  ((status == 1)) && grep -q "FAIL data loss on ${EDGE_TOPIC} partition 0" "${OUT}/edge-loss.out" ||
    fail "the drain did not fail with the named data-loss message (exit ${status})"
  log "  rows after the refused drain: $(trino "SELECT count(*) FROM iceberg.${SCRATCH}.bioguardia_telemetry__readings")"
  scratch drain --allow-data-loss | grep -E "telemetry_bronze: (drain|FAIL)"
  scratch check | grep "telemetry_bronze:" || true
  log "  rows after the allowed drain: $(trino "SELECT count(*) FROM iceberg.${SCRATCH}.bioguardia_telemetry__readings")"
  one_off "${SERVICE}" --namespace "${SCRATCH}" drop-scratch | grep "telemetry_bronze:"
  "${COMPOSE[@]}" exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
    --delete --topic "${EDGE_TOPIC}" >/dev/null
  log "D5 PASS; scratch namespace and topic dropped"
}

"${COMPOSE[@]}" up -d --wait trino >/dev/null
[[ -n "$(service_id)" ]] || fail "${SERVICE} is not up: run make telemetry-bronze-up"
case "${STEP}" in
  measure | verify | restart | crash | airflow-down | edge | all) ;;
  *) fail "unknown step ${STEP}" ;;
esac
# Installed after the checks above, so a refused start restarts nothing.
trap restore EXIT

case "${STEP}" in
  measure) measure ;;
  verify) verify manual ;;
  restart) restart ;;
  crash) crash ;;
  airflow-down) airflow_down ;;
  edge) edge ;;
  all)
    restart
    crash
    airflow_down
    edge
    ;;
  *) fail "unknown step ${STEP}" ;;
esac

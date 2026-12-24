#!/usr/bin/env bash
# Backfills past UTC days of BioGuardia telemetry: Kafka, Bronze and Silver
# (ODP-199, docs/architecture/telemetry-backfill.md).
#
#   scripts/telemetry_backfill.sh FROM TO [LABEL]   (make telemetry-backfill)
#
# FROM and TO are UTC days, TO already over. LABEL names the Silver runs
# (default telemetry-backfill): one per piece, LABEL-<last day of the piece>.
# Seed, scale, rate and buffer are the ODP_BIOGUARDIA_* and ODP_TELEMETRY_*
# settings of the shell or .env; this script reads no env file itself.
#
# Works in pieces of ODP_BACKFILL_PIECE_DAYS (default 4, at most 7; more than 4
# needs ODP_SPARK_DRIVER_MEMORY=4g). For each:
#   publish  the days to Kafka, once each
#   drain    Kafka to Bronze (telemetry_bronze drain)
#   check    every partition of Bronze, from offset 0 to the broker's end
#   silver   one telemetry Silver run, then its Trino checks
# It stops at the first failure and names the stage. The same call again
# resumes there; a range already loaded changes nothing.
#
# Needs PostgreSQL, MinIO, Trino and the Iceberg catalog (the make target
# starts them), and neither the live producer nor the Bronze stream service
# running. The caller builds Gold. Prints dates, counts, offsets and durations.
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.."
usage="usage: $0 FROM TO [LABEL]  (UTC days, YYYY-MM-DD)"
FROM="${1:?${usage}}"
TO="${2:?${usage}}"
LABEL="${3:-telemetry-backfill}"
PIECE="${ODP_BACKFILL_PIECE_DAYS:-4}"
COMPOSE=(docker compose --profile streaming --profile lakehouse --profile telemetry)

log() { echo "[$(date -u +%H:%M:%SZ)] telemetry-backfill: $*"; }
fail() {
  log "FAIL $*" >&2
  exit 1
}
epoch() { date -u -d "$1T00:00:00Z" +%s; }

for day in "${FROM}" "${TO}"; do
  [[ "${day}" =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}$ ]] && epoch "${day}" >/dev/null 2>&1 || fail "not a date: ${day}"
done
[[ "${PIECE}" =~ ^[1-7]$ ]] || fail "ODP_BACKFILL_PIECE_DAYS must be 1 to 7"
[[ "${FROM}" > "${TO}" ]] && fail "${TO} is before ${FROM}"
(($(epoch "${TO}") + 86400 <= $(date -u +%s))) || fail "UTC day ${TO} is not over yet"

up="$("${COMPOSE[@]}" ps --status running --status restarting --services)" || fail "docker compose ps"
for service in bioguardia-telemetry telemetry-bronze; do
  grep -qx "${service}" <<<"${up}" && fail "stop ${service} first"
done

# Kafka expires by message timestamp, and these messages are in the past. Every
# command below has to carry both settings: Compose runs kafka-init, which
# applies them to the topics, each time it starts a service that needs it.
hours=$((($(date -u +%s) - $(epoch "${FROM}")) / 3600 + 30 * 24))
export ODP_KAFKA_RETENTION_HOURS=${hours}
export ODP_KAFKA_SEGMENT_HOURS=168

work="$(mktemp -d)"
trap 'rm -rf "${work}"' EXIT
chmod 755 "${work}"

hint=""
stage() { # stage <name> <also accepted exit status> <command...>
  local name="$1" accepted="$2" began status=0
  shift 2
  began=$(date +%s)
  "$@" || status=$?
  [[ "${status}" == 0 || "${status}" == "${accepted}" ]] || fail "${name}: exit ${status}${hint}"
  log "${name}: exit ${status}, $(($(date +%s) - began)) s"
}

broker_end() {
  local topic
  for topic in readings health alerts gateway; do
    "${COMPOSE[@]}" exec -T kafka /opt/kafka/bin/kafka-get-offsets.sh \
      --bootstrap-server localhost:9092 --topic "bioguardia.telemetry.${topic}.v1" --time -1 || return 1
  done >"${work}/end.txt" || return 1
  chmod 644 "${work}/end.txt"
}

trino() { "${COMPOSE[@]}" exec -T trino odp-trino --output-format TSV --execute "$1" | tr -d '"'; }

# On empty topics Bronze has to be empty too. A checkpoint left from earlier
# topics would skip the first new messages, and the rows it left would fill
# their offsets, so that no later check could tell.
empty_bronze() {
  local tables table rows
  broker_end || return 1
  awk -F: '{ n += $3 } END { exit n > 0 }' "${work}/end.txt" || return 0
  tables="$(trino "SELECT table_name FROM iceberg.information_schema.tables WHERE table_schema = 'bronze' AND table_name LIKE 'bioguardia_telemetry__%'")" || return 1
  for table in ${tables}; do
    rows="$(trino "SELECT count(*) FROM iceberg.bronze.${table}")" || return 1
    [[ "${rows}" == 0 ]] || {
      log "the topics are empty and bronze.${table} is not: use fresh volumes" >&2
      return 1
    }
  done
}

silver=("${COMPOSE[@]}" run --rm -T spark python -m open_data_platform.streaming.telemetry_silver)

# Exit 99 also means that Silver waits for an open devices check. Only
# "nothing new" may pass.
silver_run() {
  local status=0
  "${silver[@]}" run --run-label "$1" | tee "${work}/silver.txt" || status=$?
  [[ "${status}" == 99 ]] && ! grep -q "skip: nothing new" "${work}/silver.txt" && return 1
  return "${status}"
}

"${COMPOSE[@]}" up -d --wait kafka
stage "topics" 0 "${COMPOSE[@]}" run --rm -T kafka-init
stage "empty lake or resumed range" 0 empty_bronze
# From here on Kafka holds past days that another retention would delete.
hint=". To resume, make this call before any other that starts Kafka's services: they put back a retention that deletes past days"
first="${FROM}"
while [[ ! "${first}" > "${TO}" ]]; do
  last="$(date -u -d "${first} + $((PIECE - 1)) days" +%F)"
  [[ "${last}" > "${TO}" ]] && last="${TO}"
  log "${first} to ${last}"
  stage "${last} publish" 0 "${COMPOSE[@]}" run --rm -T bioguardia-telemetry \
    telemetry backfill --start "${first}" --end "${last}"
  stage "${last} drain" 0 "${COMPOSE[@]}" run --rm -T telemetry-bronze drain
  stage "${last} offsets" 0 broker_end
  stage "${last} check" 0 "${COMPOSE[@]}" run --rm -T \
    -v "${work}/end.txt:/opt/odp/backfill/end.txt:ro" telemetry-bronze check \
    --broker-end /opt/odp/backfill/end.txt --from-start
  # 99: nothing new, or nothing to check.
  stage "${last} silver" 99 silver_run "${LABEL}-${last//-/}"
  stage "${last} silver-check" 99 "${silver[@]}" check
  first="$(date -u -d "${last} + 1 day" +%F)"
done
log "done: ${FROM} to ${TO}"

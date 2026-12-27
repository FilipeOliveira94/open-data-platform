#!/usr/bin/env bash
# ODP-199 live evidence: a telemetry backfill of 2026-10-29 to 11-01 (UTC).
#
#   scripts/odp_199_backfill_check.sh STEP...
#
# Run the steps in this order, on this checkout's own fresh volumes:
#   drops    Drops of 2026-10-30 to 11-01 at scale 0.1, landed and promoted to
#            Silver and Type 2: R2 needs the counters and the devices.
#   load     The backfill in two pieces of two days. The producer is killed
#            inside the first piece and a Silver run after its readings commit;
#            each time the same call resumes. Then disk use and message counts.
#   compare  Bronze and Silver against the simulator, per device and day
#            (scripts/odp_199_backfill_compare.py), the ODP-99 reference and
#            the planted clock skews.
#   r2       The R2 models (ODP-142): 30 and 31 October are compared, with no
#            unexplained loss, and equal the planted lists, the simulator and
#            Bronze (scripts/odp_142_planted_compare.py).
#   again    The same range and R2 build again: no message sent, every table as
#            before.
#   week     One piece of 7 days, 2 to 8 November, at the default Spark heap;
#            then every day so far against the simulator.
#   live     The live producer starts after the backfill, records the stop on
#            the gateway topic, and is stopped again. Bronze, Silver and R2 take
#            its events, and the two October days stay as they were.
#
# Writes to this checkout's own volumes only. Output is names, dates, counts
# and durations. Logs go to .local/odp-199/.
set -u
cd "$(dirname "${BASH_SOURCE[0]}")/.."
OUT=".local/odp-199"
mkdir -p "${OUT}"
# shellcheck source=scripts/lib/live_check.sh
. scripts/lib/live_check.sh
# After live_check.sh, which loads the env files: this world, not theirs.
export ODP_BIOGUARDIA_SEED=7 ODP_BIOGUARDIA_SCALE=0.1 ODP_TELEMETRY_RATE_SCALE=1
export ODP_BIOGUARDIA_HISTORY_START=2026-10-22 ODP_BACKFILL_PIECE_DAYS=2

FROM=2026-10-29
R2=iceberg.bioguardia_reconciliation.mart_bioguardia_stream_completeness
TO=2026-11-01
WEEK=2026-11-08
RUN=("${COMPOSE[@]}" --profile lakehouse run --rm -T spark)
PROJECT="$("${COMPOSE[@]}" config | sed -n 's/^name: //p')"
ALL=("${COMPOSE[@]}" --profile streaming --profile lakehouse --profile telemetry)

timed() { # timed <name> <command...>; logs rc and seconds
  local name="$1" start rc
  shift
  start=$(date +%s)
  "$@" >"${OUT}/${name}.out" 2>&1
  rc=$?
  log "${name}: rc=${rc} seconds=$(($(date +%s) - start))"
  return "${rc}"
}
backfill() { scripts/telemetry_backfill.sh "${FROM}" "${TO}" odp199; }
r2_build() { # only R2's models: the others of the schema need the finance drops
  r2_dbt "$1" "build --select mart_bioguardia_stream_landed mart_bioguardia_stream_completeness fct_bioguardia_stream_findings --exclude tag:reconciliation test_type:unit"
}
r2_days() {
  q "SELECT cast(utc_date AS varchar) || ' ' || day_status || ' missing=' || coalesce(cast(sum(missing_events) AS varchar), '-') || ' dropped=' || coalesce(cast(sum(device_dropped) AS varchar), '-') || ' unexplained=' || coalesce(cast(sum(unexplained) AS varchar), '-') FROM ${R2} GROUP BY utc_date, day_status ORDER BY 1" \
    | while IFS= read -r line; do log "    ${line}"; done
  check "30 and 31 October are compared: 934 events missing and dropped, none unexplained" \
    test "$(q "SELECT count(DISTINCT utc_date) = 2 AND count_if(day_status <> 'compared') = 0 AND sum(missing_events) = 934 AND sum(device_dropped) = 934 AND sum(unexplained) = 0 FROM ${R2} WHERE utc_date IN (DATE '2026-10-30', DATE '2026-10-31')")" = true
}
show() { grep -E "telemetry-backfill:|telemetry backfill" "${OUT}/$1.out" | while IFS= read -r line; do log "    ${line}"; done; }
q() { trino "$1" </dev/null | tr -d '"'; }
# lines <n> <text>: a query that failed leaves a line out, so count them.
lines() { [[ "$(grep -c . <<<"$2")" == "$1" ]]; }
gateway() { messages | awk -F: '$1 == "bioguardia.telemetry.gateway.v1" {print $3}'; }
messages() { # records per telemetry topic, from the broker: 13 partitions
  local topic
  for topic in readings health alerts gateway; do
    "${ALL[@]}" exec -T kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 \
      --topic "bioguardia.telemetry.${topic}.v1" --time -1 </dev/null
  done
}
tables() { # rows and checksums: 8 Silver tables, 3 Bronze ones, R2
  uv run python scripts/odp_99_telemetry_reference.py --fingerprint
  local topic
  for topic in readings health alerts; do
    q "SELECT '${topic} ' || cast(count(*) AS varchar) || ' ' || to_hex(checksum(ROW(kafka_partition, kafka_offset, payload))) FROM iceberg.bronze.bioguardia_telemetry__${topic}"
  done
  q "SELECT 'r2 ' || cast(count(*) AS varchar) || ' ' || to_hex(checksum(ROW(utc_date, device_id, day_status, missing_events, device_dropped, unexplained))) FROM ${R2}"
}
r2_dbt() { # r2_dbt <name> <dbt arguments>
  timed "$1" "${COMPOSE[@]}" --profile lakehouse run --rm -T --entrypoint bash spark -c \
    "python -m open_data_platform.lakehouse.dbt_exec $2 --project-dir /opt/odp/repo/dbt --profiles-dir /opt/odp/repo/dbt --target-path /tmp/dbt-target --log-path /tmp/dbt-logs"
}

drops() {
  local d s
  check "stack" timed drops-stack make --no-print-directory stack-names trino-auth spark-ivy-warm
  check "services" timed drops-services "${COMPOSE[@]}" --profile lakehouse up -d --wait postgres minio trino
  timed drops-buckets uv run python -c '
import os
from open_data_platform.object_storage import client_from_env, ensure_bucket
client = client_from_env(os.environ)
for name in ("ODP_LANDING_BUCKET", "ODP_EVALUATION_BUCKET", "ODP_RAW_BUCKET", "ODP_WAREHOUSE_BUCKET"):
    ensure_bucket(client, os.environ[name])
'
  check "drops" timed drops-generate "${COMPOSE[@]}" --profile sources run --rm -T bioguardia-ops-export \
    export generate --start 2026-10-30 --end "${TO}" --workers 4
  for d in 2026-10-30 2026-10-31 "${TO}"; do
    check "land ${d}" timed "drops-land-${d}" "${COMPOSE[@]}" --profile lakehouse run --rm -T \
      -e ODP_LANDING_BUCKET spark python -m open_data_platform.ingestion.bioguardia.landing land \
      --source bioguardia_ops --export-date "${d}" --export-version 1 --lookback-days 0 --no-coverage
  done
  for s in ensure-catalog bronze bronze-checks silver silver-scd2 silver-checks stage-quarantine; do
    check "${s}" timed "drops-${s}" "${RUN[@]}" python -m open_data_platform.lakehouse.medallion_build \
      "${s}" --run-label "drops-${TAG}" || return
  done
}
killed() { # killed <name> <compose service> <stage> <pattern in the output> [seconds more]
  local name="$1" service="$2" stage="$3" pattern="$4" more="${5:-0}" job id
  timed "${name}" backfill &
  job=$!
  until grep -qE "${pattern}" "${OUT}/${name}.out" 2>/dev/null; do
    kill -0 "${job}" 2>/dev/null || { check "${name}: reached the kill point" false; return; }
    sleep 1
  done
  sleep "${more}"
  id="$(docker ps -q --filter "label=com.docker.compose.service=${service}" \
    --filter "label=com.docker.compose.project=${PROJECT}" | head -1)"
  docker kill "${id}" >/dev/null
  if wait "${job}"; then check "${name}: the run failed" false; else check "${name}: the run failed" true; fi
  check "${name}: the kill ended ${stage}" \
    grep -qE "telemetry-backfill: FAIL [0-9-]+ ${stage}: exit 137" "${OUT}/${name}.out"
  show "${name}"
}
load() {
  local before
  # The second day of the first piece is being sent when the producer dies.
  killed load-kill-producer bioguardia-telemetry publish "telemetry backfill ${FROM}: sent" 25
  before="$(messages)"
  check "the killed producer left a part of the day" \
    test "$(awk -F: '{n += $3} END {print n}' <<<"${before}")" -gt 2500000
  killed load-kill-silver spark silver "readings: [0-9]+ hours written"
  check "the backfill resumes to the end" timed load-resume backfill
  show load-resume
  messages | while IFS= read -r line; do log "    ${line}"; done
  log "    Kafka: $("${ALL[@]}" exec -T kafka du -sm /var/lib/kafka/data </dev/null | cut -f1) MB"
  q "SELECT table_name FROM iceberg.information_schema.tables WHERE table_schema IN ('bronze', 'silver') AND table_name LIKE 'bioguardia_telemetry__%'" >"${OUT}/names.txt"
  local schema table
  for schema in bronze silver; do
    for table in $(sort -u "${OUT}/names.txt"); do
      q "SELECT '${schema}.${table}: ' || cast(sum(file_size_in_bytes) / 1000000 AS varchar) || ' MB, ' || cast(count(*) AS varchar) || ' files' FROM iceberg.${schema}.\"${table}\$files\"" 2>/dev/null
    done
  done | while IFS= read -r line; do log "    ${line}"; done
}
compare() {
  check "Bronze and Silver equal the simulator" timed compare-model \
    uv run python scripts/odp_199_backfill_compare.py --start "${FROM}" --end "${TO}"
  while IFS= read -r line; do log "    ${line}"; done <"${OUT}/compare-model.out"
  check "the ODP-99 reference and the listed skews" timed compare-reference \
    uv run python scripts/odp_99_telemetry_reference.py
  tail -12 "${OUT}/compare-reference.out" | while IFS= read -r line; do log "    ${line}"; done
}
again() {
  local sent held line
  sent="$(messages)"
  held="$(tables)"
  while IFS= read -r line; do log "    ${line}"; done <<<"${held}"
  check "the same range again" timed again backfill
  show again
  check "the R2 build again" r2_build again-r2
  check "13 partitions and 12 tables were read" eval 'lines 13 "${sent}" && lines 12 "${held}"'
  check "no message was sent" test "${sent}" = "$(messages)"
  check "every table is as before" test "${held}" = "$(tables)"
}
r2() {
  check "R2 build" r2_build r2-build
  r2_days
  check "R2 reconciliation tests" r2_dbt r2-tests \
    "test --select path:tests/reconciliation/bioguardia_reconciliation/fct_bioguardia_stream_findings.sql path:tests/reconciliation/bioguardia_reconciliation/mart_bioguardia_stream_completeness.sql path:tests/reconciliation/bioguardia_reconciliation/mart_bioguardia_stream_landed.sql"
  check "the 3 tests ran" grep -q "PASS=3 .*TOTAL=3" "${OUT}/r2-tests.out"
  planted 2026-10-30 "skipped events, chattering"
  planted 2026-10-31 "skipped events"
}
# planted <day> <classes the day does not hold>: a backfill sends no gateway
# stop, and 30 October has no chattering device. Any other failure counts.
planted() {
  local out="r2-compare-$1"
  timed "${out}" uv run python scripts/odp_142_planted_compare.py --day "$1"
  while IFS= read -r line; do log "    ${line}"; done <"${OUT}/${out}.out"
  check "$1 equals the evaluation lists, the simulator and Bronze" \
    test "$(grep -E '^(FAIL|Traceback)' "${OUT}/${out}.out")" = "FAIL the day holds every class: $2"
}
week() {
  local free
  free="$(df --output=avail -BM / | tail -1 | tr -dc 0-9)"
  check "one piece of 7 days" timed week env ODP_BACKFILL_PIECE_DAYS=7 \
    scripts/telemetry_backfill.sh 2026-11-02 "${WEEK}" odp199
  show week
  grep -E "telemetry_silver: (readings|health): new rows" "${OUT}/week.out" | while IFS= read -r line; do log "    ${line}"; done
  log "    free on /: ${free} MB before, $(df --output=avail -BM / | tail -1 | tr -dc 0-9) MB after"
  check "every day equals the simulator" timed week-model \
    uv run python scripts/odp_199_backfill_compare.py --start "${FROM}" --end "${WEEK}"
  while IFS= read -r line; do log "    ${line}"; done <"${OUT}/week-model.out"
}
live() {
  local before after
  before="$(gateway)"
  check "the live producer starts" timed live-start "${ALL[@]}" up -d --wait bioguardia-telemetry
  "${ALL[@]}" logs --no-log-prefix bioguardia-telemetry | tail -5 | while IFS= read -r line; do log "    ${line}"; done
  after="$(gateway)"
  log "    gateway records: ${before:-unread} before, ${after:-unread} after"
  check "it recorded the stop on the gateway topic" test "${after:-0}" -gt "${before:-999999999}"
  "${ALL[@]}" stop bioguardia-telemetry
  check "Bronze takes the live events" timed live-drain "${ALL[@]}" run --rm -T telemetry-bronze drain
  messages >"${OUT}/live-end.txt"
  check "13 partitions were read" lines 13 "$(<"${OUT}/live-end.txt")"
  check "Bronze is complete across the switch" timed live-check "${ALL[@]}" run --rm -T \
    -v "${PWD}/${OUT}/live-end.txt:/opt/odp/backfill/end.txt:ro" telemetry-bronze check \
    --broker-end /opt/odp/backfill/end.txt --from-start
  check "Silver takes them" timed live-silver "${RUN[@]}" python -m open_data_platform.streaming.telemetry_silver \
    run --run-label "live-${TAG}"
  check "the Silver checks" timed live-silver-check "${RUN[@]}" python -m open_data_platform.streaming.telemetry_silver check
  check "the R2 build after the live start" r2_build live-r2
  r2_days
}

for name in "$@"; do
  SCENARIO="check-${name}"
  case "${name}" in
    drops | load | compare | again | r2 | week | live) "${name}" ;;
    *) echo "unknown step ${name}" >&2; exit 2 ;;
  esac
done
log "failures: ${FAILURES}"
exit $((FAILURES > 0))

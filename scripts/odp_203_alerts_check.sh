#!/usr/bin/env bash
# ODP-203 live evidence: telemetry alerts in Silver.
#
#   ENV_FILE=/path/to/.env scripts/odp_203_alerts_check.sh STEP...
#
# Run the steps in this order, on this checkout's own fresh volumes:
#   drops    Ops drops of 2026-11-26 to 12-01 at scale 0.1, landed and promoted
#            to Silver and Type 2: calibration and R2 need them.
#   before   The backfill of 25 to 28 November (ODP-199) with the Silver code of
#            BASE (default: where this branch left origin/main; set it to the
#            tip of ODP-199's branch while stacked on it), which knows no
#            alerts; then the R2 models. This is a stack from before ODP-203.
#   upgrade  One Silver run with this checkout's code and no new event: it reads
#            every alert once and commits nothing to the readings and health
#            tables. The alerts equal the ODP-99 reference, and R2 built from
#            nothing gives the same three tables as in `before`.
#   kill     The backfill of 29 November to 2 December, its Silver run killed
#            after the alerts quarantine commit; the same call resumes it. Then
#            Silver and Bronze equal the simulator. Its eight days hold 192
#            alerts and none with a skewed clock: only the Spark integration
#            test covers a quarantined alert.
#   rebuild  --full-rebuild gives the same eight tables; then R2 again.
#   timing   Draft queries of the ODP-204 and ODP-102 marts as full builds, over
#            the six local days of the drops and over half of them, projected to
#            one year at scale 1: the build mode (scripts/odp_203_build_mode.py).
#            Beside it, the time of the `upgrade` run, which built alerts alone.
#            The step and its script go when the result is recorded.
#
# A step does not start when it could take / below 15 GB free (exit 3).
#
# Writes to this checkout's own volumes only; no live producer may run. Output
# is names, dates, counts and durations. Logs go to .local/odp-203/.
set -u
cd "$(dirname "${BASH_SOURCE[0]}")/.."
OUT=".local/odp-203"
mkdir -p "${OUT}"
# shellcheck source=scripts/lib/live_check.sh
. scripts/lib/live_check.sh
# A worktree has no .env: ENV_FILE is the path of the one to load.
if [[ -n "${ENV_FILE:-}" ]]; then
  [[ -f "${ENV_FILE}" ]] || { echo "ENV_FILE is not a file" >&2; exit 2; }
  set -a
  # shellcheck disable=SC1090
  . "${ENV_FILE}"
  set +a
fi
# After live_check.sh, which loads the env files: this world, not theirs.
export ODP_BIOGUARDIA_SEED=7 ODP_BIOGUARDIA_SCALE=0.1 ODP_TELEMETRY_RATE_SCALE=1
export ODP_BIOGUARDIA_HISTORY_START=2026-11-19

RUN=("${COMPOSE[@]}" --profile lakehouse run --rm -T spark)
PROJECT="$("${COMPOSE[@]}" config | sed -n 's/^name: //p')"
R2_SCHEMA=iceberg.bioguardia_reconciliation
R2=(mart_bioguardia_stream_landed mart_bioguardia_stream_completeness fct_bioguardia_stream_findings)
OTHERS=(readings_quarantine readings readings_device_hour readings_zone_hour health_quarantine health)

timed() { # timed <name> <command...>; logs rc and seconds
  local name="$1" start rc
  shift
  start=$(date +%s)
  "$@" >"${OUT}/${name}.out" 2>&1
  rc=$?
  log "${name}: rc=${rc} seconds=$(($(date +%s) - start))"
  return "${rc}"
}
q() { trino "$1" </dev/null | tr -d '"'; }
silver() { "${RUN[@]}" python -m open_data_platform.streaming.telemetry_silver "$@"; }
fingerprint() { uv run python scripts/odp_99_telemetry_reference.py --fingerprint "$@"; }
snapshots() { # newest snapshot of each readings and health table
  local t
  for t in "${OTHERS[@]}"; do
    q "SELECT '${t} ' || cast(max_by(snapshot_id, committed_at) AS varchar) FROM iceberg.silver.\"bioguardia_telemetry__${t}\$snapshots\""
  done
}
r2_tables() { # rows and an order-free checksum of each R2 table
  # Without source_state: it names the Silver files, which a rebuild rewrites.
  local t columns
  for t in "${R2[@]}"; do
    columns="$(q "SELECT array_join(array_agg(column_name ORDER BY ordinal_position), ', ') FROM iceberg.information_schema.columns WHERE table_schema = 'bioguardia_reconciliation' AND table_name = '${t}' AND column_name <> 'source_state'")"
    q "SELECT '${t} ' || cast(count(*) AS varchar) || ' ' || coalesce(to_hex(checksum(ROW(${columns}))), '-') FROM ${R2_SCHEMA}.${t}"
  done
}
r2_build() { # r2_build <name> [--full-refresh]
  timed "$1" "${COMPOSE[@]}" --profile lakehouse run --rm -T --entrypoint bash spark -c \
    "python -m open_data_platform.lakehouse.dbt_exec build ${2:-} --select +path:models/bioguardia_reconciliation --exclude tag:reconciliation test_type:unit --project-dir /opt/odp/repo/dbt --profiles-dir /opt/odp/repo/dbt --target-path /tmp/dbt-target --log-path /tmp/dbt-logs"
}
same() { # same <description> <expected> <actual>; an empty side fails
  check "$1" test -n "$2" -a "$2" = "$3"
}
lines() { while IFS= read -r line; do log "    ${line}"; done; }
backfill() { scripts/telemetry_backfill.sh "$1" "$2" odp203; }
verified() { # the reference and the planted skews on the last run
  check "every Silver table equals the ODP-99 reference" timed "$1-reference" \
    uv run python scripts/odp_99_telemetry_reference.py
  # The reference exits 0 when the last run did not read a stream.
  check "the reference compared every stream" test \
    "$(grep -c "NOT compared" "${OUT}/$1-reference.out")" = 0
  tail -n 12 "${OUT}/$1-reference.out" | lines
}
alerts() { # alert events by outcome
  q "SELECT 'alerts accepted ' || cast(count(*) AS varchar) || ', copies ' || cast(sum(_copies) AS varchar) || ', hours ' || cast(count(DISTINCT event_hour) AS varchar) FROM iceberg.silver.bioguardia_telemetry__alerts" | lines
  q "SELECT 'alerts quarantined ' || reason || ' ' || cast(count(*) AS varchar) FROM iceberg.silver.bioguardia_telemetry__alerts_quarantine GROUP BY reason ORDER BY reason" | lines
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
    export generate --start 2026-11-26 --end 2026-12-01 --workers 4
  for d in 2026-11-26 2026-11-27 2026-11-28 2026-11-29 2026-11-30 2026-12-01; do
    check "land ${d}" timed "drops-land-${d}" "${COMPOSE[@]}" --profile lakehouse run --rm -T \
      -e ODP_LANDING_BUCKET spark python -m open_data_platform.ingestion.bioguardia.landing land \
      --source bioguardia_ops --export-date "${d}" --export-version 1 --lookback-days 0 --no-coverage
  done
  for s in ensure-catalog bronze bronze-checks silver silver-scd2 silver-checks stage-quarantine; do
    check "${s}" timed "drops-${s}" "${RUN[@]}" python -m open_data_platform.lakehouse.medallion_build \
      "${s}" --run-label "drops-${TAG}" || return
  done
}
before() {
  local base
  base="$(git rev-parse --verify "${BASE:-$(git merge-base HEAD origin/main)}^{commit}")" || exit 2
  if git grep -q alerts_snapshot_id "${base}" -- src; then
    log "FAIL ${base} already has the alerts stream; set BASE"
    exit 2
  fi
  # R2 and the backfill read what ODP-142 and ODP-199 added to src.
  if ! git grep -q telemetry_silver_started "${base}" -- src ||
    ! git cat-file -e "${base}:scripts/telemetry_backfill.sh" 2>/dev/null; then
    log "FAIL ${base} lacks ODP-142 or ODP-199; set BASE to the tip this branch is stacked on"
    exit 2
  fi
  rm -rf "${OUT}/before" && mkdir -p "${OUT}/before"
  git archive "${base}" src | tar -x -C "${OUT}/before"
  # The spark service with that code. Compose merges volumes by target.
  printf 'services:\n  spark:\n    volumes:\n      - ./%s/before/src:/opt/odp/repo/src:ro\n' "${OUT}" \
    >"${OUT}/before.yml"
  log "    Silver code of ${base}"
  COMPOSE_FILE="docker-compose.yml:${OUT}/before.yml" \
    check "the backfill of 25 to 28 November, without alerts" timed before-load backfill 2026-11-25 2026-11-28
  check "Silver has no alerts table and the state no alerts column" test \
    "$(q "SELECT count(*) FROM iceberg.information_schema.tables WHERE table_schema = 'silver' AND table_name LIKE 'bioguardia_telemetry__alerts%'")" = 0 -a \
    "$(pgq "${CATALOG_DB}" "SELECT count(*) FROM information_schema.columns WHERE table_name = 'telemetry_silver_runs' AND column_name = 'alerts_snapshot_id'")" = 0
  check "R2 build" r2_build before-r2
  fingerprint "${OTHERS[@]}" >"${OUT}/before-silver.txt"
  r2_tables >"${OUT}/before-r2.txt"
  lines <"${OUT}/before-r2.txt"
}
upgrade() {
  local held label="odp203-upgrade-${TAG}" bronze
  held="$(snapshots)"
  check "one run with nothing new but the alerts" timed upgrade-run silver run --run-label "${label}"
  bronze="$(q "SELECT count(*) FROM iceberg.bronze.bioguardia_telemetry__alerts")"
  same "it read the ${bronze} alerts of Bronze and no reading or health event" "${bronze} 0 0" \
    "$(pgq "${CATALOG_DB}" "SELECT result #>> '{streams,alerts,new_rows}', result #>> '{streams,readings,new_rows}', result #>> '{streams,health,new_rows}' FROM lakehouse_state.telemetry_silver_runs WHERE run_label = '${label}'")"
  check "the Trino checks" timed upgrade-check silver check
  tail -n 1 "${OUT}/upgrade-check.out" | lines
  alerts
  verified upgrade
  same "no readings or health table has a new snapshot" "${held}" "$(snapshots)"
  same "the readings and health tables are as before" "$(cat "${OUT}/before-silver.txt")" "$(fingerprint "${OTHERS[@]}")"
  check "R2 built from nothing" r2_build upgrade-r2 --full-refresh
  same "R2 is as before" "$(cat "${OUT}/before-r2.txt")" "$(r2_tables)"
  check "a second run finds nothing new" test "$(silver run --run-label "${label}-again" >"${OUT}/upgrade-again.out" 2>&1; echo $?)" = 99
}
kill_run() {
  local job id runs held="SELECT count(*) FROM lakehouse_state.telemetry_silver_runs"
  runs="$(pgq "${CATALOG_DB}" "${held}")"
  timed kill-load backfill 2026-11-29 2026-12-02 &
  job=$!
  until grep -qE "alerts_quarantine: [0-9]+ hours written" "${OUT}/kill-load.out" 2>/dev/null; do
    kill -0 "${job}" 2>/dev/null || { check "reached the kill point" false; return; }
    sleep 0.2
  done
  id="$(docker ps -q --filter "label=com.docker.compose.service=spark" \
    --filter "label=com.docker.compose.project=${PROJECT}" | head -1)"
  docker kill "${id}" >/dev/null
  if wait "${job}"; then check "the killed run failed" false; else check "the killed run failed" true; fi
  if grep -qE "alerts: [0-9]+ hours written" "${OUT}/kill-load.out"; then
    log "    killed after the alerts commit"
  else
    log "    killed between the alerts quarantine and the alerts commit"
  fi
  same "the killed run was not recorded" "${runs}" "$(pgq "${CATALOG_DB}" "${held}")"
  check "the same call resumes to the end" timed kill-resume backfill 2026-11-29 2026-12-02
  same "one run more is recorded" "$((runs + 1))" "$(pgq "${CATALOG_DB}" "${held}")"
  alerts
  verified kill
  check "Silver and Bronze equal the simulator, alerts included" timed kill-compare \
    uv run python scripts/odp_199_backfill_compare.py --start 2026-11-25 --end 2026-12-02
  lines <"${OUT}/kill-compare.out"
}
rebuild() {
  local held
  held="$(fingerprint)"
  check "R2 build" r2_build rebuild-r2-before
  r2_tables >"${OUT}/rebuild-r2.txt"
  check "a full rebuild" timed rebuild-run silver run --full-rebuild --run-label "odp203-rebuild-${TAG}"
  check "the Trino checks" timed rebuild-check silver check
  same "the $(wc -l <<<"${held}") tables equal the incremental ones" "${held}" "$(fingerprint)"
  lines <<<"${held}"
  verified rebuild
  check "R2 built from nothing" r2_build rebuild-r2 --full-refresh
  same "R2 is as before the rebuild" "$(cat "${OUT}/rebuild-r2.txt")" "$(r2_tables)"
  q "SELECT cast(utc_date AS varchar) || ' ' || day_status || ' missing=' || coalesce(cast(sum(missing_events) AS varchar), '-') || ' unexplained=' || coalesce(cast(sum(unexplained) AS varchar), '-') FROM ${R2_SCHEMA}.mart_bioguardia_stream_completeness GROUP BY utc_date, day_status ORDER BY 1" | lines
}
timing() {
  grep -h "upgrade-run: rc=" "${OUT}/check-upgrade.log" | tail -n 1 | lines
  check "the build-mode measurement" timed timing-marts \
    uv run python scripts/odp_203_build_mode.py --from 2026-11-26 --to 2026-12-01
  lines <"${OUT}/timing-marts.out"
}
room() { # room <GB the step can take>; estimates from ODP-199 and ODP-207
  local free
  free="$(df -BG --output=avail / | tail -n 1 | tr -dc 0-9)"
  log "    / has ${free} GB free; the step can take $1 GB"
  ((free - $1 >= 15)) && return
  log "FAIL not enough disk; stopped before the step"
  exit 3
}

for name in "$@"; do
  SCENARIO="check-${name}"
  case "${name}" in
    before | kill) room 9 ;;
    rebuild) room 7 ;;
    drops | upgrade) room 3 ;;
    timing) room 1 ;;
  esac
  case "${name}" in
    drops | before | upgrade | rebuild | timing) "${name}" ;;
    kill) kill_run ;;
    *)
      echo "unknown step ${name}" >&2
      exit 2
      ;;
  esac
done
log "failures: ${FAILURES}"
exit $((FAILURES > 0))

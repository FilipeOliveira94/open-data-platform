# Live rounds of the Gold marts that read telemetry Silver (ODP-204, ODP-102).
# Source it after scripts/lib/live_check.sh, with these set by the caller:
#
#   MARTS=(schema.table ...)      every mart of the issue that reads telemetry
#   SELECT=(selector ...)         dbt selectors of the issue's own models
#   declare -A DAY_COLUMN=([schema.table]=column)   only where the local day is
#                                 not event_day
#
# Each round is one function, and takes DAY, a landed ops export day with rows
# in every mart. A round leaves the tables as it found them.
#
#   tm_idle          a build with nothing new commits to no mart and not to the
#                    record of loaded days
#   tm_only_days     a change to the inputs changes only the days it names
#   tm_kill          a MERGE killed in Trino leaves its mart alone; the retry
#                    gives the same rows
#   tm_full_refresh  a full refresh equals the table built day by day; before it
#                    one over half of the days, for the growth of time and memory
#   tm_held          unchecked, partly missing and missing telemetry Silver
#                    leave the marts and the record alone; the next good build
#                    catches up
#   tm_failed_mart   a failed mart leaves the record alone
#
# To show that a held or failed build leaves something undone, a round first
# deletes DAY from the marts and from the record: a build that worked would put
# it back. Output is names, dates, counts, checksums and times, never a row.
# shellcheck shell=bash

T_SILVER=iceberg.silver
T_TABLES=(readings_device_hour readings_zone_hour alerts)
T_CALENDAR=gold_bioguardia_export_days
T_RECORD=bioguardia_shared.mart_bioguardia_export_days
T_RUN=("${COMPOSE[@]}" --profile lakehouse run --rm -T)
T_TAG="${TAG:?source scripts/lib/live_check.sh first}"
: "${MARTS[0]:?set MARTS}" "${SELECT[0]:?set SELECT}"
declare -gA DAY_COLUMN  # keeps what the caller put in it

timed() {  # timed <name> <command...>; logs rc and seconds
  local name="$1" start rc; shift
  start=$(date +%s)
  "$@" > "${OUT}/${name}.out" 2>&1
  rc=$?
  log "${name}: rc=${rc} seconds=$(( $(date +%s) - start ))"
  return "${rc}"
}
q() { trino "$1" < /dev/null | tr -d '"'; }
lines() { while IFS= read -r line; do log "    ${line}"; done; }
same() {  # same <description> <expected> <actual>; an empty side fails
  check "$1" test -n "$2" -a "$2" = "$3"
}
room() {  # room <GB the step can take>: stops before / has less than 15 GB free
  local free
  free="$(df -BG --output=avail / | tail -n 1 | tr -dc 0-9)"
  log "    / has ${free} GB free; the step can take $1 GB"
  (( free - $1 >= 15 )) && return
  log "FAIL not enough disk; stopped before the step"
  exit 3
}
tm_need_day() {
  [[ "${DAY:-}" =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}$ ]] || { log "FAIL set DAY=YYYY-MM-DD"; exit 2; }
}
tm_quiet() {  # stops the script while a service that writes these tables runs
  local running
  running="$("${COMPOSE[@]}" --profile '*' ps --status running --services | grep -E '^(telemetry-bronze|airflow-scheduler)$' | tr '\n' ' ')"
  [[ -z "${running}" ]] || { log "FAIL stop ${running}first"; exit 2; }
}

# --- Tables ---------------------------------------------------------------

tm_day_column() { echo "${DAY_COLUMN[$1]:-event_day}"; }
tm_columns() {  # tm_columns <schema.table>
  q "SELECT array_join(array_agg(column_name ORDER BY ordinal_position), ', ') FROM iceberg.information_schema.columns WHERE table_schema = '${1%.*}' AND table_name = '${1#*.}'" \
    | sed -E 's/([a-z0-9_]+)/"\1"/g'
}
tm_days() {  # one line per mart and local day: rows and an order-free checksum
  local mart day
  for mart in "${MARTS[@]}"; do
    day="$(tm_day_column "${mart}")"
    q "SELECT '${mart#*.} ' || cast(\"${day}\" AS varchar) || ' ' || cast(count(*) AS varchar) || ' ' || to_hex(checksum(ROW($(tm_columns "${mart}")))) FROM iceberg.${mart} GROUP BY \"${day}\" ORDER BY \"${day}\""
  done
}
tm_totals() { awk '{ days[$1]++; rows[$1] += $3 } END { for (m in days) print m, days[m] " days", rows[m] " rows" }' <<< "$1" | sort; }
tm_record() { q "SELECT cast(export_date AS varchar) || ' ' || cast(drop_landed AS varchar) FROM iceberg.${T_RECORD} WHERE source_id = 'bioguardia_ops' ORDER BY export_date"; }
tm_snapshots() {  # the current snapshot of every mart and of the record
  local t
  for t in "${MARTS[@]}" "${T_RECORD}"; do
    q "SELECT '${t#*.} ' || cast(snapshot_id AS varchar) FROM iceberg.${t%.*}.\"${t#*.}\$refs\" WHERE name = 'main'"
  done
}
tm_forget() {  # deletes DAY from the marts, and from the record
  local mart
  for mart in "${MARTS[@]}"; do
    q "DELETE FROM iceberg.${mart} WHERE \"$(tm_day_column "${mart}")\" = DATE '${DAY}'" > /dev/null
  done
  q "DELETE FROM iceberg.${T_RECORD} WHERE export_date = DATE '${DAY}'" > /dev/null
}
tm_forgotten() {  # tm_forgotten <description> <days before>: DAY was there, and is gone
  local mart had
  for mart in "${MARTS[@]}"; do
    had="$(awk -v m="${mart#*.}" -v d="${DAY}" '$1 == m && $2 == d { print $3 }' <<< "$2")"
    check "$1: ${mart#*.} had ${had:-0} rows of ${DAY}, and has none" test "${had:-0}" -gt 0 -a \
      "$(q "SELECT count(*) FROM iceberg.${mart} WHERE \"$(tm_day_column "${mart}")\" = DATE '${DAY}'")" = 0
  done
}

# --- Builds ---------------------------------------------------------------

# tm_build <name> [dbt flags]: the calendar, the issue's models with their
# tests, then the record. PROJECT_DIR is another dbt project to build.
tm_build() {
  local name="$1"; shift
  TM_SINCE="$(now)"
  timed "${name}" "${T_RUN[@]}" -v "${PWD}/${PROJECT_DIR:-dbt}:/opt/odp/repo/dbt:ro" spark \
    python -m open_data_platform.lakehouse.dbt_exec build "$@" \
    --select "${T_CALENDAR}" "${SELECT[@]}" "${T_RECORD#*.}" \
    --exclude tag:reconciliation test_type:unit \
    --project-dir /opt/odp/repo/dbt --profiles-dir /opt/odp/repo/dbt \
    --target-path /tmp/dbt-target --log-path /tmp/dbt-logs
}
tm_test() {  # tm_test <name> <selectors...>: dbt tests alone; fails when none ran
  local name="$1"; shift
  timed "${name}" "${T_RUN[@]}" spark python -m open_data_platform.lakehouse.dbt_exec test --select "$@" \
    --project-dir /opt/odp/repo/dbt --profiles-dir /opt/odp/repo/dbt \
    --target-path "/tmp/${name}" --log-path "/tmp/${name}-logs" \
    && grep -qE "PASS=[1-9]" "${OUT}/${name}.out"
}
tm_model_times() {  # tm_model_times <name>: seconds of each model of a build
  sed 's/\x1b\[[0-9;]*m//g' "${OUT}/$1.out" | grep -oE "OK created .* in [0-9.]+s" | lines
}
tm_days_built() {  # tm_days_built <name>: what each mart said it had to build
  sed 's/\x1b\[[0-9;]*m//g' "${OUT}/$1.out" | grep -oE "[a-z_]+: [0-9]+ local days to build" | sort -u | lines
}
tm_cost() {  # tm_cost <name>: time and peak memory of the queries that wrote each mart in the last build
  uv run python scripts/lib/trino_query_cost.py "${TM_SINCE}" "${MARTS[@]}" > "${OUT}/$1-cost.out" 2>&1
  check "$1: Trino's figures for every mart" test $? = 0
  lines < "${OUT}/$1-cost.out"
}
tm_tables_seen() {  # what dbt-build passes to dbt: ready, partial or absent
  "${T_RUN[@]}" spark python -c 'import os; from open_data_platform.lakehouse.medallion_build import telemetry_mart_tables; print("tables", telemetry_mart_tables(os.environ))' \
    2> /dev/null | sed -n 's/^tables //p'
}

# --- Rounds ---------------------------------------------------------------

tm_idle() {
  local before
  before="$(tm_snapshots)"
  check "a build with nothing new" tm_build "${T_TAG}-idle"
  tm_days_built "${T_TAG}-idle"
  same "no mart and not the record has a new snapshot" "${before}" "$(tm_snapshots)"
}

# tm_only_days <description> <schema.table> <days, one per line> <command...>:
# runs the command, builds, and compares the days of one mart. The other marts
# are logged. Every named day has to change, so a command that did nothing fails.
tm_only_days() {
  local what="$1" mart="${2#*.}" expected="$3" before after changed; shift 3
  before="$(tm_days)"
  check "${what}: the change" "$@"
  check "${what}: the build" tm_build "${T_TAG}-days"
  tm_days_built "${T_TAG}-days"
  after="$(tm_days)"
  changed="$(diff <(sort <<< "${before}") <(sort <<< "${after}") | sed -n 's/^[<>] //p' | cut -d' ' -f1,2 | sort -u)"
  lines <<< "${changed:-no day changed}"
  TM_CHANGED="${changed}"
  tm_same_days "${what}" "${mart}" "${expected}"
}
tm_same_days() {  # tm_same_days <description> <table> <days, one per line>: of the last tm_only_days
  same "$1: ${2#*.} changed on $(tr '\n' ' ' <<< "$3")and on no other day" \
    "$(sort -u <<< "$3")" "$(awk -v m="${2#*.}" '$1 == m { print $2 }' <<< "${TM_CHANGED}")"
}

tm_kill() {
  tm_need_day; tm_quiet
  local before record mart held killer attempt name killed
  before="$(tm_days)"; record="$(tm_record)"
  for mart in "${MARTS[@]}"; do
    killed=""
    for attempt in 1 2 3 4 5; do
      tm_forget
      held="$(tm_snapshots)"
      name="${T_TAG}-kill-${mart#*.}-${attempt}"
      uv run python scripts/lib/kill_trino_merge.py "${mart}" > "${OUT}/${name}-killer.out" 2>&1 &
      killer=$!
      if tm_build "${name}"; then
        kill "${killer}" 2> /dev/null; wait "${killer}" 2> /dev/null
        log "    attempt ${attempt}: the MERGE was over before the kill"
        continue
      fi
      wait "${killer}" && killed=yes
      break
    done
    check "${mart#*.}: its MERGE was killed while it ran" test -n "${killed}"
    lines < "${OUT}/${name}-killer.out"
    same "${mart#*.}: no commit from the killed build, in it or in the record" \
      "$(grep -E "^(${mart#*.}|${T_RECORD#*.}) " <<< "${held}")" \
      "$(tm_snapshots | grep -E "^(${mart#*.}|${T_RECORD#*.}) ")"
    check "${mart#*.}: the same build again" tm_build "${name}-retry"
    same "${mart#*.}: every mart is as before" "${before}" "$(tm_days)"
    same "${mart#*.}: the record is as before" "${record}" "$(tm_record)"
  done
}

tm_full_refresh() {
  local before record half
  before="$(tm_days)"; record="$(tm_record)"
  # First over about half of the days, to see how time and memory grow.
  half="$(awk '{ print $2 }' <<< "${before}" | sort -u | awk '{ d[NR] = $1 } END { print d[int((NR + 1) / 2)] }')"
  rm -rf "${OUT}/half"; cp -R dbt "${OUT}/half"
  sed -i "s/^    where p.event_day >= b.first_day\$/& and p.event_day <= date '${half}'/" "${OUT}/half/macros/gold_local_days.sql"
  check "a copy of the project stops at ${half}" test "$(diff dbt/macros/gold_local_days.sql "${OUT}/half/macros/gold_local_days.sql" | grep -c "^>")" = 1
  if PROJECT_DIR="${OUT}/half" tm_build "${T_TAG}-half" --full-refresh; then
    tm_days_built "${T_TAG}-half"
    tm_cost "${T_TAG}-half"
  else
    check "a full refresh up to ${half}" false
  fi
  check "a full refresh" tm_build "${T_TAG}-refresh" --full-refresh
  tm_days_built "${T_TAG}-refresh"
  tm_cost "${T_TAG}-refresh"
  tm_model_times "${T_TAG}-refresh"
  tm_totals "${before}" | lines
  same "every mart equals the one built day by day" "${before}" "$(tm_days)"
  same "the record is as before" "${record}" "$(tm_record)"
}

tm_tables_back() {  # undoes tm_tables_away; safe to call twice
  local t
  for t in "${T_TABLES[@]}"; do
    [[ "$(q "SELECT count(*) FROM iceberg.information_schema.tables WHERE table_schema = 'silver' AND table_name = 'bioguardia_telemetry__${t}_away'")" == 1 ]] \
      && q "ALTER TABLE ${T_SILVER}.bioguardia_telemetry__${t}_away RENAME TO ${T_SILVER}.bioguardia_telemetry__${t}" > /dev/null
  done
}
tm_tables_away() {  # tm_tables_away <table...>
  local t
  trap tm_tables_back EXIT
  for t in "$@"; do
    q "ALTER TABLE ${T_SILVER}.bioguardia_telemetry__${t} RENAME TO ${T_SILVER}.bioguardia_telemetry__${t}_away" > /dev/null
  done
}
tm_held() {
  tm_need_day; tm_quiet
  local before record held state
  before="$(tm_days)"; record="$(tm_record)"
  same "the telemetry tables" ready "$(tm_tables_seen)"
  for state in unchecked partial absent; do
    tm_forget
    tm_forgotten "${state}" "${before}"
    held="$(tm_snapshots)"
    case "${state}" in
      unchecked) check "${state}: the build is green" tm_build "${T_TAG}-${state}" --vars '{"bioguardia_stream_checked": false}' ;;
      partial) tm_tables_away alerts ;;
      absent) tm_tables_away "${T_TABLES[@]}" ;;
    esac
    if [[ "${state}" != unchecked ]]; then
      same "${state}: dbt-build sees it" "${state}" "$(tm_tables_seen)"
      check "${state}: the build is green" tm_build "${T_TAG}-${state}"
      tm_tables_back
      same "${state}: the telemetry tables are back" ready "$(tm_tables_seen)"
    fi
    same "${state}: no mart and not the record has a new snapshot" "${held}" "$(tm_snapshots)"
    check "${state}: the next good build" tm_build "${T_TAG}-${state}-good"
    same "${state}: then every mart is as before" "${before}" "$(tm_days)"
    same "${state}: then the record names ${DAY} again" "${record}" "$(tm_record)"
  done
}

tm_failed_mart() {
  tm_need_day
  local before record held mart file
  before="$(tm_days)"; record="$(tm_record)"
  for mart in "${MARTS[@]}"; do
    tm_forget
    tm_forgotten "${mart#*.}" "${before}"
    held="$(tm_snapshots | grep "^${T_RECORD#*.} ")"
    rm -rf "${OUT}/broken"; cp -R dbt "${OUT}/broken"
    file="$(find dbt/models -name "${mart#*.}.sql")"
    { echo '{% if execute %}{{ exceptions.raise_compiler_error("this model does not compile") }}{% endif %}'; cat "${file}"; } \
      > "${OUT}/broken/${file#dbt/}"
    if PROJECT_DIR="${OUT}/broken" tm_build "${T_TAG}-model-${mart#*.}"; then
      check "${mart#*.}: the build failed" false
    else
      check "${mart#*.}: the build failed in it" grep -q "this model does not compile" "${OUT}/${T_TAG}-model-${mart#*.}.out"
    fi
    same "${mart#*.}: the record has no new snapshot" "${held}" "$(tm_snapshots | grep "^${T_RECORD#*.} ")"
    check "${mart#*.}: the next good build" tm_build "${T_TAG}-model-${mart#*.}-good"
    same "${mart#*.}: then every mart is as before" "${before}" "$(tm_days)"
    same "${mart#*.}: then the record names ${DAY} again" "${record}" "$(tm_record)"
  done
}

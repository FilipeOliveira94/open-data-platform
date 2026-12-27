#!/usr/bin/env bash
# ODP-201 live evidence: mart_bioguardia_export_days, the record of loaded
# days, never names a day before every model behind a BioGuardia metric has it.
#
#   scripts/odp_201_loaded_days_check.sh seed|upgrade|land|refresh|fail|fail-test|good|final
#
# On this checkout's stack, fresh volumes, seed 7, scale 0.1. Run them in order.
#
# seed      Lands 10-01 to 10-03 and builds Gold with the dbt project of BASE
#           (main before ODP-201).
# upgrade   A build that reaches a reader of gold_bioguardia_export_days before
#           that table exists fails and leaves the record alone; the command in
#           docs/architecture/gold-layer.md fixes it, and the same build (one
#           Silver table pending) then passes.
# land      Lands 10-04 and 10-06; 10-05 loses a file and is rejected.
# refresh   Bronze to stage-quarantine: the days are in Silver, Gold is pending.
# fail      One Gold build per model behind a metric with that model failing.
#           The record must not change.
# fail-test The same with every model built and a failing test on a mart.
# good      The good build, with the record polled while it runs.
# final     No metric model newer than the record, nothing new, the read-only
#           user's access, the dbt reconciliation and unit tests, and the
#           ODP-140 metric check.
#
# The record is read as governed-metrics-mcp through iceberg_readonly. Output
# is names, days, counts and times. Logs go to .local/odp-201/.
set -u
cd "$(dirname "${BASH_SOURCE[0]}")/.." || exit 1
OUT=".local/odp-201"
mkdir -p "${OUT}"
SCENARIO="${1:-}"
# shellcheck source=scripts/lib/live_check.sh
. scripts/lib/live_check.sh
export ODP_BIOGUARDIA_SEED=7 ODP_BIOGUARDIA_SCALE=0.1 ODP_BIOGUARDIA_HISTORY_START=2026-09-30
BASE="${BASE:-62e44c2}"
RECORD=mart_bioguardia_export_days
CALENDAR=gold_bioguardia_export_days
RUN=("${COMPOSE[@]}" --profile lakehouse run --rm -T)
LAND=("${COMPOSE[@]}" --profile lakehouse run --rm -T -e ODP_LANDING_BUCKET spark)
OLD_DAYS="2026-10-01,2026-10-02,2026-10-03"
NEW_DAYS="${OLD_DAYS},2026-10-04,2026-10-05 gap,2026-10-06"
DAYS_SQL="SELECT array_join(array_agg(cast(export_date AS varchar) || if(drop_landed, '', ' gap') ORDER BY export_date), ',')"

timed() {  # timed <name> <command...>; logs rc and seconds
  local name="$1" start rc; shift
  start=$(date +%s)
  "$@" > "${OUT}/${name}.out" 2>&1
  rc=$?
  log "${name}: rc=${rc} seconds=$(( $(date +%s) - start ))"
  return "${rc}"
}
step() {  # step <label> <medallion step>, on this checkout's dbt project
  timed "$1-$2" "${RUN[@]}" spark python -m open_data_platform.lakehouse.medallion_build "$2" --run-label "$1"
}
build_with() {  # build_with <label> <dbt project>: dbt-build on another project
  timed "$1-dbt-build" "${RUN[@]}" -v "${PWD}/$2:/opt/odp/repo/dbt:ro" spark \
    python -m open_data_platform.lakehouse.medallion_build dbt-build --run-label "$1"
}
land() {  # land <date> <source>
  timed "land-$1-$2" "${LAND[@]}" python -m open_data_platform.ingestion.bioguardia.landing \
    land --source "$2" --export-date "$1" --export-version 1 --lookback-days 0 --no-coverage
}
pre_gold() {  # pre_gold <label>
  local s
  for s in bronze bronze-checks silver silver-scd2 silver-checks stage-quarantine; do
    step "$1" "${s}" || { FAILURES=$((FAILURES + 1)); return 1; }
  done
}
q() { trino "$1" < /dev/null | tr -d '"'; }
marks() { pgq "${CATALOG_DB}" "SELECT count(*) FROM lakehouse_state.pending_layers WHERE layer = 'gold'"; }
calendar() { q "${DAYS_SQL} FROM iceberg.gold_audit.${CALENDAR} WHERE source_id = 'bioguardia_ops'"; }
snapshot() { q "SELECT snapshot_id FROM iceberg.bioguardia_shared.\"${RECORD}\$snapshots\" ORDER BY committed_at DESC LIMIT 1"; }
# One value as governed-metrics-mcp; with a file as $2, polls until the file
# exists and prints "<UTC time> <value>" on each change.
readonly_user() {
  uv run python -c '
import os, sys, time
from datetime import UTC, datetime
from pathlib import Path
from open_data_platform import trino_auth
from open_data_platform.lakehouse.medallion_build import trino_scalar
client = trino_auth.secrets_dir(os.environ) / trino_auth.MCP_CLIENT
env = {
    "ODP_TRINO_HOST": "localhost",
    "ODP_TRINO_PORT": os.environ.get("ODP_TRINO_HTTPS_HOST_PORT") or "8443",
    "ODP_TRINO_USER": trino_auth.MCP_USER,
    "ODP_TRINO_PASSWORD_FILE": str(client / "password"),
    "ODP_TRINO_CA_FILE": str(client / "trino-cert.pem"),
    "ODP_TRINO_QUERY_TIMEOUT": "60",
}
if len(sys.argv) < 3:
    print(trino_scalar(sys.argv[1], env))
    raise SystemExit
last = None
while not Path(sys.argv[2]).exists():
    value = trino_scalar(sys.argv[1], env)
    if value != last:
        print(f"{datetime.now(UTC):%H:%M:%S.%f} {value}", flush=True)
        last = value
    time.sleep(0.2)
' "$@"
}
RECORD_SQL="${DAYS_SQL} FROM iceberg_readonly.bioguardia_shared.${RECORD} WHERE source_id = 'bioguardia_ops'"
record() { readonly_user "${RECORD_SQL}"; }
# The models behind a semantic model, the record itself left out.
metric_models() {
  grep -rhoE "model: ref\('[a-z_]+'\)" dbt/models/bioguardia_*/semantic.yml \
    | sed -E "s/.*'(.*)'.*/\1/" | grep -vx "${RECORD}" | sort -u
}

seed() {
  uv run python -c '
import os
from open_data_platform.object_storage import client_from_env, ensure_bucket
client = client_from_env(os.environ)
for name in ("ODP_LANDING_BUCKET", "ODP_EVALUATION_BUCKET", "ODP_RAW_BUCKET", "ODP_WAREHOUSE_BUCKET", "ODP_DBT_ARTIFACTS_BUCKET"):
    ensure_bucket(client, os.environ[name])
'
  timed generate uv run python -m open_data_platform.simulators.bioguardia \
    export generate --start 2026-10-01 --end 2026-10-06 --source all --workers 4 || return 1
  local d
  for d in 2026-10-01 2026-10-02 2026-10-03; do land "${d}" bioguardia_ops; land "${d}" bioguardia_finance; done
  step seed ensure-catalog
  pre_gold seed || return 1
  base_project
  check "seed: Gold builds on ${BASE}" build_with seed "${OUT}/base/dbt"
}
base_project() {
  rm -rf "${OUT}/base"; mkdir -p "${OUT}/base"
  git archive "${BASE}" dbt | tar -x -C "${OUT}/base"
}

upgrade() {
  local before command
  # A stack built on BASE: no calendar table, the record written by BASE.
  q "DROP TABLE IF EXISTS iceberg.gold_audit.${CALENDAR}" > /dev/null
  base_project
  timed upgrade-base-record "${RUN[@]}" -v "${PWD}/${OUT}/base/dbt:/opt/odp/repo/dbt:ro" spark \
    python -m open_data_platform.lakehouse.dbt_exec run --select "${RECORD}" --project-dir /opt/odp/repo/dbt \
    --profiles-dir /opt/odp/repo/dbt --target-path /tmp/dbt-target --log-path /tmp/dbt-logs || return 1
  check "upgrade: the record names ${OLD_DAYS}" test "$(record)" = "${OLD_DAYS}"
  check "upgrade: no Gold mark is pending" test "$(marks)" = 0
  pgq "${CATALOG_DB}" "INSERT INTO lakehouse_state.pending_layers VALUES ('gold', 'bioguardia_ops', 'incidents', 'odp-201', now())" > /dev/null
  before="$(snapshot)"
  step upgrade1 dbt-build
  check "upgrade: a build of incidents without the new table fails on it" \
    grep -qE "gold_audit.${CALENDAR}' does not exist" "${OUT}/upgrade1-dbt-build.out"
  check "upgrade: the record is untouched and the mark stays" test -n "${before}" -a "$(snapshot) $(marks)" = "${before} 1"
  command="$(grep -m1 "dbt_exec run --select ${CALENDAR}" docs/architecture/gold-layer.md)"
  check "upgrade: the documented command runs" timed upgrade-command bash -c "${command:-false}"
  check "upgrade: the same build passes" step upgrade2 dbt-build
  check "upgrade: it selected the incidents table alone" \
    grep -q "building source:silver.bioguardia_ops__incidents+\$" "${OUT}/upgrade2-dbt-build.out"
  check "upgrade: the record was rebuilt with the same days, no mark left" \
    test "$([[ "$(snapshot)" != "${before}" ]] && record) $(marks)" = "${OLD_DAYS} 0"
}

land_days() {
  uv run python -c '
import os
from open_data_platform.object_storage import client_from_env
client_from_env(os.environ).delete_object(
    Bucket=os.environ["ODP_LANDING_BUCKET"],
    Key="bioguardia_ops/export_date=2026-10-05/export_version=1/zones.csv.gz",
)
'
  land 2026-10-04 bioguardia_ops & land 2026-10-06 bioguardia_ops & wait
  local d rc
  land 2026-10-05 bioguardia_ops; rc=$?
  check "land: 10-05 without its zones file is rejected (rc=${rc})" test "${rc}" = 77
  for d in 2026-10-04 2026-10-05 2026-10-06; do land "${d}" bioguardia_finance; done
}

project_failing_at() {  # project_failing_at <model>
  local file
  rm -rf "${OUT}/broken"; cp -r dbt "${OUT}/broken"
  file="$(find "${OUT}/broken/models" -name "$1.sql")"
  { echo '{% if execute %}{{ exceptions.raise_compiler_error("this model does not compile") }}{% endif %}'; cat "dbt/${file#"${OUT}/broken/"}"; } > "${file}"
}
still_old() {  # still_old <label> <record snapshot before>
  check "$1: the build knew the new days, and none left Gold's marks" \
    test "$(calendar)" = "${NEW_DAYS}" -a "$(marks)" -gt 0
  check "$1: the record still names ${OLD_DAYS} only" test -n "$2" -a "$(record) $(snapshot)" = "${OLD_DAYS} $2"
}
fail() {
  local before model n=0
  before="$(snapshot)"
  for model in $(metric_models); do
    n=$((n + 1))
    project_failing_at "${model}"
    build_with "fail-${model}" "${OUT}/broken"
    check "${model}: the build failed in it" grep -q "in model ${model} " "${OUT}/fail-${model}-dbt-build.out"
    still_old "${model}" "${before}"
  done
  check "fail: every model behind a metric was tried (${n})" test "${n}" -ge 12
}
fail_test() {
  local before
  before="$(snapshot)"
  rm -rf "${OUT}/broken"; cp -r dbt "${OUT}/broken"
  echo "select 1 as found from (select count(*) as n from {{ ref('mart_bioguardia_planting_survival') }}) as t" \
    > "${OUT}/broken/tests/odp_201_row_limit.sql"
  build_with fail-test "${OUT}/broken"
  check "failing test on planting survival: the test failed" grep -q "FAIL 1 odp_201_row_limit" "${OUT}/fail-test-dbt-build.out"
  still_old "failing test on planting survival" "${before}"
}

good() {
  local pid
  rm -f "${OUT}/poll.stop"
  readonly_user "${RECORD_SQL}" "${OUT}/poll.stop" > "${OUT}/poll.out" 2>&1 &
  pid=$!
  check "good: the build passes" step good dbt-build
  touch "${OUT}/poll.stop"; wait "${pid}"
  log "    the record as polled (UTC): $(tr '\n' ';' < "${OUT}/poll.out")"
  check "good: a reader saw the old days, then the new ones, nothing between" \
    test "$(sed 's/^[^ ]* //' "${OUT}/poll.out")" = "${OLD_DAYS}"$'\n'"${NEW_DAYS}"
  check "good: no mark left" test "$(marks)" = 0
}
commit_order() {
  local sql="" model schema last
  for model in $(metric_models); do
    schema="$(basename "$(dirname "$(find dbt/models -name "${model}.sql")")")"
    sql+="${sql:+ UNION ALL }SELECT max(committed_at) AS c FROM iceberg.${schema}.\"${model}\$snapshots\""
  done
  last="$(q "SELECT format_datetime(max(m.c),'HH:mm:ss.SSS') || ' ' || format_datetime(r.c, 'HH:mm:ss.SSS') || ' ' || cast(max(m.c) < r.c AS varchar) || ' ' || cast(count(*) AS varchar) FROM (${sql}) AS m CROSS JOIN (SELECT max(committed_at) AS c FROM iceberg.bioguardia_shared.\"${RECORD}\$snapshots\") AS r GROUP BY r.c" | sed 's/  */ /g')"
  log "    last commit of a metric model, of the record, in order, models: ${last}"
  check "final: no model behind a metric was committed after the record" \
    test "${last##* }" = "$(metric_models | wc -l)" -a "$(cut -d' ' -f3 <<< "${last}")" = true
}

BG_DOMAINS=(bioguardia_shared bioguardia_biodiversity bioguardia_operations bioguardia_restoration bioguardia_reconciliation gold_audit)
dbt_tests() {  # dbt_tests <name> <selectors...>
  local name="$1"; shift
  timed "${name}" "${RUN[@]}" spark python -m open_data_platform.lakehouse.dbt_exec test --select "$@" \
    --project-dir /opt/odp/repo/dbt --profiles-dir /opt/odp/repo/dbt --target-path "/tmp/${name}" --log-path "/tmp/${name}-logs"
}
final() {
  local before refused
  commit_order
  before="$(snapshot)"
  step final dbt-build
  check "final: a build with nothing new is skipped, the record untouched" \
    test -n "${before}" -a "$(grep -c "Gold is not pending" "${OUT}/final-dbt-build.out") $(snapshot)" = "1 ${before}"
  refused="$(readonly_user "SELECT count(*) FROM iceberg_readonly.gold_audit.${CALENDAR}" 2>&1 | tail -n 1)"
  check "final: the read-only user is refused on gold_audit" grep -qiE "denied|does not exist|PERMISSION" <<< "${refused}"
  log "    ${refused:0:160}"
  dbt_tests reconciliation "${BG_DOMAINS[@]/#/path:tests/reconciliation/}" & local r=$!
  dbt_tests unit "${BG_DOMAINS[@]/#/test_type:unit,path:models/}" & local u=$!
  check "final: dbt reconciliation tests pass" wait "${r}"
  check "final: dbt unit tests pass" wait "${u}"
  check "final: the ODP-140 metric check passes" timed metrics uv run pytest -q -m integration \
    tests/integration/lakehouse/test_bioguardia_metrics_live.py
}

case "${SCENARIO}" in
  seed|upgrade|fail|good|final) "${SCENARIO}" || FAILURES=$((FAILURES + 1)) ;;
  land) land_days ;;
  refresh) pre_gold days ;;
  fail-test) fail_test ;;
  *) echo "usage: $0 seed|upgrade|land|refresh|fail|fail-test|good|final" >&2; exit 2 ;;
esac
log "${SCENARIO}: ${FAILURES} failed"
exit $(( FAILURES > 0 ))

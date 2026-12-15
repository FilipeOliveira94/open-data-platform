#!/usr/bin/env bash
# ODP-157 live evidence: BioGuardia restoration and incident Gold (full
# tables) on this checkout's stack.
#
#   scripts/odp_157_gold_check.sh all|generate|rounds|scale1
#
# generate  Drops at scale 0.1, seed 7, history from 2026-08-01, for the
#           dates the rounds land (not consecutive: the skipped dates show as
#           gaps in mart_bioguardia_export_days, which Gold never fills).
# rounds    Lands drops, then bronze, bronze-checks, silver, silver-checks,
#           stage-quarantine and dbt-build, and checks Gold after each round:
#             r1 09-30, 10-01 (first build; 10-01 carries September's
#                canopy surveys)
#             r2 10-20, 10-21 (late soil results and corrections restate
#                earlier months)
#             r3 nothing new: dbt-build skips, then a forced build of the
#                BioGuardia models gives the same rows
#             r4 11-01 with its canopy file removed, so landing rejects it;
#                11-02 lands. October has no surveys and no fill
#             r5 11-03 with the dbt build killed once it starts a new model,
#                then the same build again; plus a failing CREATE OR REPLACE
#                on a scratch copy, which must leave the copy as it was
# scale1    One scale-1 drop (11-04): dbt durations of the new models.
# recheck   Rebuilds the BioGuardia models over the loaded Silver and runs
#           the unit tests and the round checks (after a model change).
#
# Checks per round: each new mart against an independent reference over
# Silver (doubles at 6 decimals, money and survivors exact), the dbt
# reconciliation tests of the BioGuardia models, and no forbidden column in
# the built tables (gold_boundary runs inside dbt-build). The dbt unit tests
# run after r1. Output is names, counts and durations, never row values.
# Logs go to .local/odp-157/.
set -u
cd "$(dirname "${BASH_SOURCE[0]}")/.."
OUT=".local/odp-157"
mkdir -p "${OUT}"
# shellcheck source=scripts/lib/live_check.sh
. scripts/lib/live_check.sh

export ODP_BIOGUARDIA_SEED=7
export ODP_BIOGUARDIA_SCALE="${SCALE:-0.1}"
export ODP_BIOGUARDIA_HISTORY_START=2026-08-01
RUN=("${COMPOSE[@]}" --profile lakehouse run --rm -T spark)
LAND=("${COMPOSE[@]}" --profile lakehouse run --rm -T -e ODP_LANDING_BUCKET spark)
S="iceberg.silver"
R="iceberg.bioguardia_restoration"
O="iceberg.bioguardia_operations"
K="iceberg.odp157_check"
NEW=(
  "bioguardia_restoration.mart_bioguardia_planting_survival"
  "bioguardia_restoration.mart_bioguardia_carbon_stock"
  "bioguardia_restoration.fct_bioguardia_restoration_quality_findings"
  "bioguardia_operations.mart_bioguardia_incident_lifecycle"
  "bioguardia_operations.mart_bioguardia_enforcement_outcomes"
  "bioguardia_operations.fct_bioguardia_operations_quality_findings"
)

timed() {  # timed <name> <command...>; logs rc and seconds
  local name="$1"; shift
  local start rc
  start=$(date +%s)
  "$@" > "${OUT}/${name}.out" 2>&1
  rc=$?
  log "${name}: rc=${rc} seconds=$(( $(date +%s) - start ))"
  return "${rc}"
}
step() {  # step <label> <medallion step> [flags...]
  local label="$1" name="$2"; shift 2
  timed "${label}-${name}" "${RUN[@]}" python -m open_data_platform.lakehouse.medallion_build \
    "${name}" --run-label "${label}" "$@"
}
land() {  # land <date> <version>
  local d="$1" v="$2"
  timed "land-${d}-v${v}-ops" "${LAND[@]}" python -m open_data_platform.ingestion.bioguardia.landing \
    land --source bioguardia_ops --export-date "${d}" --export-version "${v}" \
    --lookback-days 0 --no-coverage || return 1
  [[ "${v}" == 1 ]] || return 0
  # The finance drop may carry a planted file defect (seed 7: 11-02 has a
  # truncated fine_payments): landing rejects it (77) and the date is a gap.
  timed "land-${d}-v1-finance" "${LAND[@]}" python -m open_data_platform.ingestion.bioguardia.landing \
    land --source bioguardia_finance --export-date "${d}" --export-version 1 \
    --lookback-days 0 --no-coverage
  local rc=$?
  [[ "${rc}" == 77 ]] && { log "  finance ${d} rejected at landing (planted defect): a gap"; return 0; }
  return "${rc}"
}
# dbt on the BioGuardia Gold models only: this stack holds no other Silver.
BG_MODELS="path:models/bioguardia_shared path:models/bioguardia_biodiversity path:models/bioguardia_operations path:models/bioguardia_restoration path:models/gold_audit"
BG_TESTS="path:tests/reconciliation/bioguardia_shared path:tests/reconciliation/bioguardia_biodiversity path:tests/reconciliation/bioguardia_operations path:tests/reconciliation/bioguardia_restoration path:tests/reconciliation/gold_audit"
dbt_bg() {  # dbt_bg <label> build|reconcile|unit
  local label="$1" action="$2" args
  case "${action}" in
    build) args="build --select ${BG_MODELS} --exclude tag:reconciliation test_type:unit" ;;
    reconcile) args="test --select ${BG_TESTS}" ;;
    unit) args="test --select $(for m in ${BG_MODELS}; do printf 'test_type:unit,%s ' "${m}"; done)" ;;
  esac
  timed "${label}-dbt-${action}" "${COMPOSE[@]}" --profile lakehouse run --rm -T --entrypoint bash spark -c \
    "python -m open_data_platform.lakehouse.dbt_exec ${args} --project-dir /opt/odp/repo/dbt --profiles-dir /opt/odp/repo/dbt --target-path /tmp/dbt-target --log-path /tmp/dbt-logs"
}
refresh() {  # refresh <label>: medallion steps through Gold
  local s
  for s in bronze bronze-checks silver silver-checks stage-quarantine dbt-build; do
    step "$1" "${s}" || { log "FAIL $1 ${s}"; FAILURES=$((FAILURES + 1)); return 1; }
  done
}
q() { trino "$1" < /dev/null | tr -d '"'; }

# A comparison: "<mismatched rows>\t<reference rows>" for two queries.
compare() {  # compare <name> <mart query> <reference query> [min rows, default 1]
  local name="$1" mart="$2" ref="$3" min="${4:-1}" row
  row="$(q "WITH m AS (${mart}), r AS (${ref}) SELECT (SELECT count(*) FROM (SELECT * FROM m EXCEPT ALL SELECT * FROM r)) + (SELECT count(*) FROM (SELECT * FROM r EXCEPT ALL SELECT * FROM m)), (SELECT count(*) FROM r)")"
  local bad="${row%%$'\t'*}" rows="${row##*$'\t'}"
  check "${LABEL}: ${name} equals its reference (${rows} rows, ${bad} differ)" \
    test -n "${rows}" -a "${bad:-x}" = 0 -a "${rows:-0}" -ge "${min}"
}

# References, written apart from the models: soil analytes through
# json_extract_scalar instead of a cast to rows, the latest version by a join
# on max(result_version), the checks unpivoted by UNION ALL.
SURVIVAL_MART="SELECT zone_id, species_id, planted_month, check_day, lots_planted, seedlings_planted, lots_checked, seedlings_checked, cast(surviving_seedlings * 100 AS decimal(38, 4)), round(survival_pct, 6) FROM ${R}.mart_bioguardia_planting_survival"
SURVIVAL_REF="WITH l AS (SELECT coalesce(zone_id, 'unknown') z, coalesce(species_id, 'unknown') s, cast(date_trunc('month', _event_day) AS date) m, seedlings_count n, survival_pct_30d p30, survival_pct_90d p90, survival_pct_365d p365 FROM ${S}.bioguardia_ops__planting_lots WHERE _event_day IS NOT NULL), c AS (SELECT z, s, m, 30 d, n, p30 p FROM l UNION ALL SELECT z, s, m, 90, n, p90 FROM l UNION ALL SELECT z, s, m, 365, n, p365 FROM l) SELECT z, s, m, d, count(*), sum(n), count_if(n > 0 AND p IS NOT NULL), coalesce(sum(n) FILTER (WHERE n > 0 AND p IS NOT NULL), 0), cast(sum(n * p) FILTER (WHERE n > 0 AND p IS NOT NULL) AS decimal(38, 4)), round(cast(sum(n * p) FILTER (WHERE n > 0 AND p IS NOT NULL) AS double) / cast(sum(n) FILTER (WHERE n > 0 AND p IS NOT NULL) AS double), 6) FROM c GROUP BY 1, 2, 3, 4"
CARBON_COLS="zone_id, month_start, surveys, survey_drop_landed, round(agb_carbon_density_mg_ha, 6), soil_samples, soil_samples_measured, round(soil_carbon_density_mg_ha, 6), zone_area_ha, round(total_carbon_stock_mg, 4)"
CARBON_REF="WITH v AS (SELECT sample_id, max(result_version) rv FROM ${S}.bioguardia_ops__soil_lab_results GROUP BY 1), x AS (SELECT r.sample_id, coalesce(r.zone_id, 'unknown') z, cast(date_trunc('month', r._event_day) AS date) m, a.j FROM ${S}.bioguardia_ops__soil_lab_results r JOIN v ON v.sample_id = r.sample_id AND v.rv = r.result_version LEFT JOIN unnest(coalesce(try(cast(json_parse(r.analytes) AS array(json))), cast(ARRAY[] AS array(json)))) a (j) ON true WHERE r._event_day IS NOT NULL), smp AS (SELECT sample_id, z, m, max(try_cast(json_extract_scalar(j, '$.value') AS decimal(18, 6))) FILTER (WHERE json_extract_scalar(j, '$.analyte') = 'organic_carbon') oc, max(try_cast(json_extract_scalar(j, '$.value') AS decimal(18, 6))) FILTER (WHERE json_extract_scalar(j, '$.analyte') = 'bulk_density') bd FROM x GROUP BY 1, 2, 3), soil AS (SELECT z, m, count(*) n, count(oc * bd) nm, avg(cast(oc * bd * 30 AS double)) sd FROM smp GROUP BY 1, 2), cnp AS (SELECT coalesce(zone_id, 'unknown') z, cast(date_trunc('month', _event_day) AS date) m, count(*) n, avg(cast(agb_mg_ha AS double)) * 0.47 ad FROM ${S}.bioguardia_ops__canopy_surveys WHERE _event_day IS NOT NULL GROUP BY 1, 2), j AS (SELECT coalesce(c.z, s.z) z, coalesce(c.m, s.m) m, coalesce(c.n, 0) ns, c.ad, coalesce(s.n, 0) n, coalesce(s.nm, 0) nm, s.sd FROM cnp c FULL JOIN soil s ON s.z = c.z AND s.m = c.m) SELECT j.z, j.m, j.ns, coalesce((SELECT bool_or(drop_landed) FROM iceberg.bioguardia_shared.mart_bioguardia_export_days e WHERE e.source_id = 'bioguardia_ops' AND e.export_date = j.m + INTERVAL '1' MONTH), false), round(j.ad, 6), j.n, j.nm, round(j.sd, 6), zn.area_ha, round((j.ad + j.sd) * cast(zn.area_ha AS double), 4) FROM j LEFT JOIN ${S}.bioguardia_ops__zones zn ON zn.zone_id = j.z"
INCIDENT_COLS="incident_id, reserve_id, zone_id, incident_type, severity, reported_by_type, reported_day, status, is_resolved, round(hours_to_resolution, 6), round(hours_to_current_status, 6)"
INCIDENT_REF="SELECT incident_id, reserve_id, zone_id, coalesce(incident_type, 'unknown'), severity, reported_by_type, _event_day, status, coalesce(status IN ('closed', 'dismissed'), false), round(CASE WHEN status IN ('closed', 'dismissed') THEN (to_unixtime(status_changed_at) - to_unixtime(reported_at)) / 3600 END, 6), round((to_unixtime(status_changed_at) - to_unixtime(reported_at)) / 3600, 6) FROM ${S}.bioguardia_ops__incidents"
ENFORCEMENT_REF="SELECT coalesce(i.reserve_id, 'unknown'), cast(date_trunc('month', n._event_day) AS date), coalesce(n.infraction_type, 'unknown'), coalesce(n.offender_type, 'unknown'), coalesce(n.status, 'unknown'), count(*), sum(n.fine_amount_brl) FROM ${S}.bioguardia_ops__infraction_notices n LEFT JOIN ${S}.bioguardia_ops__incidents i ON i.incident_id = n.incident_id WHERE n._event_day IS NOT NULL GROUP BY 1, 2, 3, 4, 5"

report() {  # report <label>
  LABEL="$1"
  log "== ${LABEL}"
  compare "planting survival" "${SURVIVAL_MART}" "${SURVIVAL_REF}"
  compare "carbon stock" "SELECT ${CARBON_COLS} FROM ${R}.mart_bioguardia_carbon_stock" "${CARBON_REF}"
  compare "incident lifecycle" "SELECT ${INCIDENT_COLS} FROM ${O}.mart_bioguardia_incident_lifecycle" "${INCIDENT_REF}"
  compare "enforcement outcomes (exact BRL)" "SELECT * FROM ${O}.mart_bioguardia_enforcement_outcomes" "${ENFORCEMENT_REF}"
  local forbidden
  forbidden="$(q "SELECT count(*) FROM iceberg.information_schema.columns WHERE table_schema IN ('bioguardia_restoration', 'bioguardia_operations') AND (column_name IN ('notes', 'patrol_id', 'offender_name', 'offender_document', 'source_device_id', 'analytes') OR regexp_like(column_name, '(^|_)(lat|lon|staff_id|citizen_id|document)$'))")"
  check "${LABEL}: no personal or free-text column in the operations and restoration schemas (${forbidden})" test "${forbidden}" = 0
  check "${LABEL}: dbt reconciliation tests pass" dbt_bg "${LABEL}" reconcile
  log "    personal data in Silver (never in Gold): incidents with notes $(q "SELECT count(*) FROM ${S}.bioguardia_ops__incidents WHERE notes IS NOT NULL"), with a reporter id $(q "SELECT count(*) FROM ${S}.bioguardia_ops__incidents WHERE reporter_staff_id IS NOT NULL OR reporter_citizen_id IS NOT NULL"), notices with an offender document $(q "SELECT count(*) FROM ${S}.bioguardia_ops__infraction_notices WHERE offender_document IS NOT NULL")"
  log "    rows: $(for t in "${NEW[@]}"; do printf '%s=%s ' "${t#*.}" "$(q "SELECT count(*) FROM iceberg.${t}")"; done)"
  log "    findings: $(q "SELECT array_join(array_agg(reason || '=' || cast(n AS varchar)), ' ') FROM (SELECT reason, count(*) n FROM (SELECT reason FROM ${R}.fct_bioguardia_restoration_quality_findings UNION ALL SELECT reason FROM ${O}.fct_bioguardia_operations_quality_findings) GROUP BY 1 ORDER BY 1)")"
  # dbt colors its log lines; strip the escapes before matching.
  log "    dbt seconds: $(sed -E 's/\x1b\[[0-9;]*m//g' "${OUT}/${LABEL}-dbt-build.out" 2>/dev/null | grep -oE "OK created sql table model [a-z_]+\.(mart_bioguardia_(planting_survival|carbon_stock|incident_lifecycle|enforcement_outcomes)|fct_bioguardia_(restoration|operations)_quality_findings) .* in [0-9.]+s" | sed -E 's/OK created sql table model [a-z_]+\.([a-z_]+).*\(([0-9_]+) rows\).* in ([0-9.]+)s/\1 \2 rows \3 s/' | tr '\n' ';')"
}

# Copies of the new tables, to compare a later build with.
save() {  # save <tag>
  local t
  q "CREATE SCHEMA IF NOT EXISTS ${K}" > /dev/null
  for t in "${NEW[@]}"; do
    q "CREATE OR REPLACE TABLE ${K}.${1}_${t#*.} AS SELECT * FROM iceberg.${t}" > /dev/null
  done
}
same_as_saved() {  # same_as_saved <tag> <what>
  local t
  for t in "${NEW[@]}"; do
    # A findings table can be empty at scale 0.1; equal and empty passes.
    compare "${2}: ${t#*.}" "SELECT * FROM iceberg.${t}" "SELECT * FROM ${K}.${1}_${t#*.}" 0
  done
}

generate_dates() {  # generate_dates <start> <end>
  timed "generate-$1-$2" uv run python -m open_data_platform.simulators.bioguardia \
    export generate --start "$1" --end "$2" --source all --workers 4 \
    || { log "FAIL generate $1..$2"; FAILURES=$((FAILURES + 1)); }
}

generate() {
  SCENARIO=generate
  uv run python -c '
import os
from open_data_platform.object_storage import client_from_env, ensure_bucket
client = client_from_env(os.environ)
for name in ("ODP_LANDING_BUCKET", "ODP_EVALUATION_BUCKET", "ODP_RAW_BUCKET", "ODP_WAREHOUSE_BUCKET"):
    ensure_bucket(client, os.environ[name])
'
  generate_dates 2026-09-30 2026-10-01
  generate_dates 2026-10-20 2026-10-21
  generate_dates 2026-11-01 2026-11-03
}

round() {  # round <label> <date:version>...
  local label="$1" item; shift
  for item in "$@"; do land "${item%%:*}" "${item##*:}" || { log "FAIL land ${item}"; FAILURES=$((FAILURES + 1)); }; done
  refresh "${label}" && report "${label}"
}

restate_round() {  # r2: late lab results restate earlier months
  q "CREATE SCHEMA IF NOT EXISTS ${K}" > /dev/null
  q "CREATE OR REPLACE TABLE ${K}.r1_carbon AS SELECT * FROM ${R}.mart_bioguardia_carbon_stock" > /dev/null
  round r2 2026-10-20:1 2026-10-21:1
  local changed
  changed="$(q "SELECT count(*) FROM ${R}.mart_bioguardia_carbon_stock c JOIN ${K}.r1_carbon p ON p.zone_id = c.zone_id AND p.month_start = c.month_start WHERE c.month_start < DATE '2026-10-01' AND (c.soil_samples <> p.soil_samples OR c.soil_carbon_density_mg_ha IS DISTINCT FROM p.soil_carbon_density_mg_ha)")"
  log "  r2: zone-months before October whose soil carbon changed after r1: ${changed}; corrections (result_version 2) in Silver: $(q "SELECT count(*) FROM ${S}.bioguardia_ops__soil_lab_results WHERE result_version > 1")"
  check "r2: late lab results restated earlier months (${changed})" test "${changed:-0}" -gt 0
}

noop_round() {  # r3: nothing new, then a forced build gives the same rows
  save r3
  refresh r3
  check "r3: dbt-build skips with nothing new" grep -q "Gold is not pending" "${OUT}/r3-dbt-build.out"
  dbt_bg r3b build || { FAILURES=$((FAILURES + 1)); return 1; }
  LABEL=r3b
  same_as_saved r3 "forced rebuild with nothing new"
}

gap_round() {  # r4: 11-01 rejected at landing (canopy file removed), 11-02 lands
  local rc
  uv run python -c '
import os
from open_data_platform.object_storage import client_from_env
client_from_env(os.environ).delete_object(
    Bucket=os.environ["ODP_LANDING_BUCKET"],
    Key="bioguardia_ops/export_date=2026-11-01/export_version=1/canopy_surveys.csv.gz",
)
'
  "${LAND[@]}" python -m open_data_platform.ingestion.bioguardia.landing \
    land --source bioguardia_ops --export-date 2026-11-01 --export-version 1 --lookback-days 0 --no-coverage \
    > "${OUT}/land-2026-11-01-v1-ops.out" 2>&1
  rc=$?
  check "r4: 11-01 (canopy file removed) is rejected at landing: rc=${rc}" test "${rc}" -eq 77
  round r4 2026-11-02:1
  check "r4: 11-01 shows as a gap" test "$(q "SELECT count(*) FROM iceberg.bioguardia_shared.mart_bioguardia_export_days WHERE source_id = 'bioguardia_ops' AND export_date = DATE '2026-11-01' AND NOT drop_landed")" = 1
  check "r4: October has no survey and no above-ground carbon (nothing filled)" test "$(q "SELECT count(*) FROM ${R}.mart_bioguardia_carbon_stock WHERE month_start = DATE '2026-10-01' AND (surveys > 0 OR survey_drop_landed OR agb_carbon_density_mg_ha IS NOT NULL)")" = 0
  check "r4: September keeps its surveys (10-01 landed)" test "$(q "SELECT count(*) FROM ${R}.mart_bioguardia_carbon_stock WHERE month_start = DATE '2026-09-01' AND surveys > 0 AND survey_drop_landed")" -gt 0
}

kill_round() {  # r5: kill the dbt build once it starts a new model, then retry
  local label=r5 pid waited=0 t readable=0
  land 2026-11-03 1
  for s in bronze bronze-checks silver silver-checks stage-quarantine; do step "${label}" "${s}" || return 1; done
  save r5
  "${RUN[@]}" python -m open_data_platform.lakehouse.medallion_build dbt-build --run-label "${label}" \
    > "${OUT}/${label}-killed-dbt-build.out" 2>&1 &
  pid=$!
  until grep -qE "START sql table model bioguardia_(restoration|operations)\.(mart_bioguardia_(planting_survival|carbon_stock|incident_lifecycle|enforcement_outcomes))" "${OUT}/${label}-killed-dbt-build.out"; do
    sleep 0.2; waited=$((waited + 1)); (( waited > 4500 )) && break
    kill -0 "${pid}" 2>/dev/null || break
  done
  docker ps --filter "label=com.docker.compose.service=spark" --format '{{.Names}}' | grep -- '-run-' | xargs -r docker kill > /dev/null
  q "SELECT query_id FROM system.runtime.queries WHERE state IN ('RUNNING', 'QUEUED', 'PLANNING') AND regexp_like(query, 'bioguardia_(restoration|operations)')" \
    | while read -r qid; do [[ -n "${qid}" ]] && q "CALL system.runtime.kill_query(query_id => '${qid}', message => 'odp-157 drill')" > /dev/null; done
  wait "${pid}"
  log "  killed the dbt build after $(grep -oE "START sql table model [a-z_.]+" "${OUT}/${label}-killed-dbt-build.out" | tail -n 1)"
  for t in "${NEW[@]}"; do q "SELECT count(*) FROM iceberg.${t}" | grep -qE '^[0-9]+$' && readable=$((readable + 1)); done
  check "r5: every new table is readable after the kill (${readable} of ${#NEW[@]})" test "${readable}" = "${#NEW[@]}"
  check "r5: the Gold marks stay pending after the kill" test "$(pgq "${CATALOG_DB}" "SELECT count(*) FROM lakehouse_state.pending_layers WHERE layer = 'gold'")" -gt 0
  step "${label}" dbt-build || { FAILURES=$((FAILURES + 1)); return 1; }
  report "${label}"
  # A CREATE OR REPLACE that fails during execution (what dbt-trino runs
  # for a table with on_table_exists: replace) leaves the table as it was.
  q "CREATE OR REPLACE TABLE ${K}.probe AS SELECT * FROM ${R}.mart_bioguardia_carbon_stock" > /dev/null
  q "CREATE OR REPLACE TABLE ${K}.probe AS SELECT zone_id, month_start, CASE WHEN surveys >= 0 THEN cast(fail('odp-157 drill') AS bigint) END AS surveys FROM ${R}.mart_bioguardia_carbon_stock" > /dev/null
  LABEL="${label}"
  compare "a failed CREATE OR REPLACE left the probe table unchanged" \
    "SELECT * FROM ${K}.probe" "SELECT * FROM ${R}.mart_bioguardia_carbon_stock"
}

scale1() {
  SCENARIO=scale1
  ODP_BIOGUARDIA_SCALE=1 timed generate-scale1 uv run python -m open_data_platform.simulators.bioguardia \
    export generate --start 2026-11-04 --end 2026-11-04 --source all --workers 4 || return 1
  round r6 2026-11-04:1
}

rounds() {
  SCENARIO=rounds
  round r1 2026-09-30:1 2026-10-01:1
  check "r1: dbt unit tests of the BioGuardia models pass" dbt_bg r1 unit
  restate_round
  noop_round
  gap_round
  kill_round
}

# After a model change: rebuild the BioGuardia models over the Silver already
# loaded, then the unit tests and every check of a round.
recheck() {
  SCENARIO=recheck
  dbt_bg r7 build || { FAILURES=$((FAILURES + 1)); return 1; }
  check "r7: dbt unit tests of the BioGuardia models pass" dbt_bg r7 unit
  report r7
}

case "${1:-}" in
  generate) generate ;;
  rounds) rounds ;;
  scale1) scale1 ;;
  recheck) recheck ;;
  all) generate; rounds; scale1 ;;
  *) echo "usage: $0 all|generate|rounds|scale1|recheck" >&2; exit 2 ;;
esac
log "failures: ${FAILURES}"
exit $(( FAILURES > 0 ))

#!/usr/bin/env bash
# ODP-103 live evidence: incremental BioGuardia Gold on this checkout's stack.
#
#   scripts/odp_103_gold_check.sh all|generate|rounds|notices|scale1|rebuild
#
# generate  Drops 2026-10-01..14 at scale 0.1, seed 7 (10-01 has a version 2;
#           10-12 is a defect day with a missing file).
# rounds    Lands drops, then bronze, bronze-checks, silver, silver-checks,
#           stage-quarantine and dbt-build, and checks Gold after each round:
#             r1 10-01 (first build) | r2 10-02..10-05 (into the next week)
#             r3 10-01 v2, late (rebuilds the week of 09-28)
#             r4 nothing new, then a forced dbt build of the BioGuardia
#                models with nothing pending: no incremental mart may get a
#                new snapshot
#             r5 10-06..10-11 | r6 10-12 rejected at landing, 10-13 lands:
#                10-12 is a gap, the week of 10-12 has days_landed 1
#             r7 10-14 with the dbt build killed during the species MERGE
#                (client and Trino query), then the same build again
# notices   n1 10-15..10-21 at scale 0.1 (ODP-138): incidents opened by alerts
#           get their infraction notices (1 to 15 days later).
# scale1    One scale-1 drop (10-22): incremental dbt durations.
# rebuild   Saves the incremental marts, drops them and the applied log,
#           rebuilds every BioGuardia model from Silver, and compares
#           (full-build time).
#
# Checks per round: each mart against a reference over Silver (zone-free
# totals for the device-based marts, exact for export days and patrol
# coverage), diversity against species activity, nothing left pending, the
# dbt reconciliation tests of the BioGuardia models (the boundary and column
# tests run inside dbt-build). The dbt unit tests run after r1 and r7. Output
# is names, counts and durations, never row values.
# ODP-138 adds the alert response mart to each round's compares, an r4 check
# that a forced build gives the same rows, and an r6 check that pending
# alerts across the 10-12 gap carry it.
# ODP-175: each round runs silver-scd2 (as live-refresh does), and the three
# device marts are compared exactly, zone included, with a reference that
# reads the devices Type 2 table another way (the latest version started
# before the next local midnight, alive at it). r5 first runs without
# silver-scd2: the device marts must fail their guard, commit nothing and
# stay pending; then the step runs and the round passes. Each round logs the
# device-days whose as-of zone differs from the current Silver zone, and
# rebuild checks there are some (positive control) and that the rebuilt
# device marts equal the incremental ones with 0 rows different.
# Logs go to .local/odp-103/.
set -u
cd "$(dirname "${BASH_SOURCE[0]}")/.."
OUT=".local/odp-103"
mkdir -p "${OUT}"
# shellcheck source=scripts/lib/live_check.sh
. scripts/lib/live_check.sh

export ODP_BIOGUARDIA_SEED=7
export ODP_BIOGUARDIA_SCALE="${SCALE:-0.1}"
export ODP_BIOGUARDIA_SCHEMA_V2_FROM=2026-10-04
export ODP_BIOGUARDIA_HISTORY_START=2026-09-24
RUN=("${COMPOSE[@]}" --profile lakehouse run --rm -T spark)
LAND=("${COMPOSE[@]}" --profile lakehouse run --rm -T -e ODP_LANDING_BUCKET spark)
S="iceberg.silver"
B="iceberg.bioguardia_biodiversity"
O="iceberg.bioguardia_operations"
H="iceberg.bioguardia_shared"
INCREMENTAL=(
  "bioguardia_biodiversity.mart_bioguardia_species_activity"
  "bioguardia_biodiversity.mart_bioguardia_zone_diversity"
  "bioguardia_biodiversity.mart_bioguardia_camera_effort"
  "bioguardia_biodiversity.mart_bioguardia_camera_occupancy"
  "bioguardia_operations.mart_bioguardia_patrol_coverage"
)
DEVICE_MARTS=(mart_bioguardia_species_activity mart_bioguardia_zone_diversity mart_bioguardia_camera_effort mart_bioguardia_camera_occupancy)
# The refresh steps before Gold, in live-refresh's order (ODP-96).
PRE_GOLD=(bronze bronze-checks silver silver-scd2 silver-checks stage-quarantine)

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
  timed "land-${d}-v1-finance" "${LAND[@]}" python -m open_data_platform.ingestion.bioguardia.landing \
    land --source bioguardia_finance --export-date "${d}" --export-version 1 \
    --lookback-days 0 --no-coverage
}
# dbt on the BioGuardia Gold models only: this stack holds no other Silver, so
# a forced build of every model (dbt-build --full-rebuild) would fail on the
# other domains. Same flags as medallion_build's build and test commands.
BG_MODELS="path:models/bioguardia_shared path:models/bioguardia_biodiversity path:models/bioguardia_operations path:models/gold_audit"
BG_TESTS="path:tests/reconciliation/bioguardia_shared path:tests/reconciliation/bioguardia_biodiversity path:tests/reconciliation/bioguardia_operations path:tests/reconciliation/gold_audit"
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
  for s in "${PRE_GOLD[@]}" dbt-build; do
    step "$1" "${s}" || { log "FAIL $1 ${s}"; FAILURES=$((FAILURES + 1)); return 1; }
  done
}
q() { trino "$1" < /dev/null | tr -d '"'; }

# ODP-175: CTE z (device_id, d, zone_id) for the device-days of CTE $1
# (device_id, d): the as-of zone at the end of the local day, read another
# way than the bioguardia_device_as_of macro. The version that started last
# before the next local midnight holds the day's end when it is still open
# then; NULL when the device has no version then.
zone_at() {
  echo "z AS (SELECT de.device_id, de.d, CASE WHEN count(v.valid_from) > 0 AND coalesce(max_by(v.valid_to, v.valid_from) >= de.e, true) THEN max_by(v.zone_id, v.valid_from) END AS zone_id FROM (SELECT device_id, d, from_iso8601_timestamp(cast(d + INTERVAL '1' DAY AS varchar) || 'T00:00:00-03:00') AS e FROM $1) de LEFT JOIN ${S}.bioguardia_ops__devices_scd2 v ON v.device_id = de.device_id AND v.valid_from < de.e GROUP BY de.device_id, de.d, de.e)"
}
CAMERA_ANIMALS="${S}.bioguardia_ops__camera_trap_images i CROSS JOIN unnest(cast(json_parse(i.detections) AS array(row(label varchar, species_id varchar, \"count\" bigint)))) x (label, species_id, n) WHERE NOT i.is_human AND i._event_day IS NOT NULL AND x.label = 'animal' AND x.species_id IS NOT NULL"
# Device-days of the device marts' inputs (CTE dd).
DEVICE_DAYS="dd AS (SELECT device_id, _event_day AS d FROM ${S}.bioguardia_ops__acoustic_detections WHERE _event_day IS NOT NULL AND device_id IS NOT NULL UNION SELECT device_id, _event_day FROM ${S}.bioguardia_ops__camera_trap_images WHERE _event_day IS NOT NULL AND device_id IS NOT NULL)"

# Snapshot id of each device mart, one line.
device_snapshots() {
  local t out=""
  for t in "${DEVICE_MARTS[@]}"; do
    out+="$(q "SELECT snapshot_id FROM ${B}.\"${t}\$snapshots\" ORDER BY committed_at DESC LIMIT 1") "
  done
  echo "${out}"
}

# Snapshot id of every incremental mart, one line.
snapshots() {
  local t out=""
  for t in "${INCREMENTAL[@]}"; do
    out+="$(q "SELECT snapshot_id FROM iceberg.${t%%.*}.\"${t#*.}\$snapshots\" ORDER BY committed_at DESC LIMIT 1") "
  done
  echo "${out}"
}

# A comparison: "<mismatched rows>\t<reference rows>" for two queries.
compare() {  # compare <name> <mart query> <reference query>
  local name="$1" mart="$2" ref="$3" row
  row="$(q "WITH m AS (${mart}), r AS (${ref}) SELECT (SELECT count(*) FROM (SELECT * FROM m EXCEPT ALL SELECT * FROM r)) + (SELECT count(*) FROM (SELECT * FROM r EXCEPT ALL SELECT * FROM m)), (SELECT count(*) FROM r)")"
  local bad="${row%%$'\t'*}" rows="${row##*$'\t'}"
  check "${LABEL}: ${name} equals its reference (${rows} rows, ${bad} differ)" \
    test -n "${rows}" -a "${bad:-x}" = 0 -a "${rows:-0}" -gt 0
}

report() {  # report <label>
  LABEL="$1"
  log "== ${LABEL}"
  compare "export days" \
    "SELECT source_id, export_date, drop_landed, rows_landed FROM ${H}.mart_bioguardia_export_days" \
    "WITH m AS (SELECT 'bioguardia_ops' s, export_date d, \"rows\" n FROM ${S}.bioguardia_ops__export_manifest UNION ALL SELECT 'bioguardia_finance', export_date, \"rows\" FROM ${S}.bioguardia_finance__export_manifest), l AS (SELECT s, d, sum(n) n FROM m GROUP BY 1, 2), b AS (SELECT s, min(d) lo, max(d) hi FROM l GROUP BY 1) SELECT b.s, x.d, l.d IS NOT NULL, coalesce(l.n, 0) FROM b CROSS JOIN unnest(sequence(b.lo, b.hi)) x (d) LEFT JOIN l ON l.s = b.s AND l.d = x.d"
  compare "patrol coverage" \
    "SELECT zone_id, hour_start, patrol_count, fix_count FROM ${O}.mart_bioguardia_patrol_coverage" \
    "SELECT coalesce(p.zone_id, 'unknown'), cast(date_trunc('hour', t.recorded_at AT TIME ZONE '-03:00') AS timestamp(6)), count(DISTINCT t.patrol_id), count(*) FROM ${S}.bioguardia_ops__patrol_track_points t LEFT JOIN ${S}.bioguardia_ops__patrols p ON p.patrol_id = t.patrol_id WHERE t._event_day IS NOT NULL GROUP BY 1, 2"
  compare "acoustic activity per week and species (zone-free)" \
    "SELECT week_start, species_id, sum(detection_count) FROM ${B}.mart_bioguardia_species_activity WHERE method = 'acoustic' GROUP BY 1, 2" \
    "SELECT cast(date_trunc('week', _event_day) AS date), species_id, count(*) FROM ${S}.bioguardia_ops__acoustic_detections WHERE sound_class = 'species' AND species_id IS NOT NULL AND _event_day IS NOT NULL GROUP BY 1, 2"
  compare "camera activity per week and species (zone-free)" \
    "SELECT week_start, species_id, sum(detection_count), sum(individual_count) FROM ${B}.mart_bioguardia_species_activity WHERE method = 'camera_trap' GROUP BY 1, 2" \
    "SELECT cast(date_trunc('week', i._event_day) AS date), d.species_id, count(DISTINCT i.image_id), sum(d.n) FROM ${S}.bioguardia_ops__camera_trap_images i CROSS JOIN unnest(cast(json_parse(i.detections) AS array(row(label varchar, species_id varchar, \"count\" bigint)))) d (label, species_id, n) WHERE NOT i.is_human AND i._event_day IS NOT NULL AND d.label = 'animal' AND d.species_id IS NOT NULL GROUP BY 1, 2"
  compare "camera effort per week (zone-free)" \
    "SELECT week_start, sum(camera_days_active), sum(image_count) FROM ${B}.mart_bioguardia_camera_effort GROUP BY 1" \
    "SELECT cast(date_trunc('week', _event_day) AS date), count(DISTINCT cast(_event_day AS varchar) || '|' || device_id), count(*) FROM ${S}.bioguardia_ops__camera_trap_images WHERE NOT is_human AND _event_day IS NOT NULL GROUP BY 1"
  # ODP-175: the device marts, zone included, against the as-of reference.
  compare "acoustic activity per zone (as-of zone)" \
    "SELECT zone_id, week_start, species_id, detection_count, device_count, active_days FROM ${B}.mart_bioguardia_species_activity WHERE method = 'acoustic'" \
    "WITH a AS (SELECT _event_day AS d, device_id, species_id FROM ${S}.bioguardia_ops__acoustic_detections WHERE sound_class = 'species' AND species_id IS NOT NULL AND _event_day IS NOT NULL), days AS (SELECT DISTINCT device_id, d FROM a), $(zone_at days) SELECT coalesce(z.zone_id, 'unknown'), cast(date_trunc('week', a.d) AS date), a.species_id, count(*), count(DISTINCT a.device_id), count(DISTINCT a.d) FROM a LEFT JOIN z ON z.device_id = a.device_id AND z.d = a.d GROUP BY 1, 2, 3"
  compare "camera activity per zone (as-of zone)" \
    "SELECT zone_id, week_start, species_id, detection_count, individual_count, device_count, active_days FROM ${B}.mart_bioguardia_species_activity WHERE method = 'camera_trap'" \
    "WITH c AS (SELECT i._event_day AS d, i.device_id, i.image_id, x.species_id, x.n FROM ${CAMERA_ANIMALS}), days AS (SELECT DISTINCT device_id, d FROM c), $(zone_at days) SELECT coalesce(z.zone_id, 'unknown'), cast(date_trunc('week', c.d) AS date), c.species_id, count(DISTINCT c.image_id), sum(c.n), count(DISTINCT c.device_id), count(DISTINCT c.d) FROM c LEFT JOIN z ON z.device_id = c.device_id AND z.d = c.d GROUP BY 1, 2, 3"
  compare "camera effort per zone (as-of zone)" \
    "SELECT zone_id, week_start, camera_days_active, cameras_active, image_count, blank_image_count FROM ${B}.mart_bioguardia_camera_effort" \
    "WITH c AS (SELECT _event_day AS d, device_id, is_blank FROM ${S}.bioguardia_ops__camera_trap_images WHERE NOT is_human AND _event_day IS NOT NULL), days AS (SELECT DISTINCT device_id, d FROM c), $(zone_at days) SELECT coalesce(z.zone_id, 'unknown'), cast(date_trunc('week', c.d) AS date), count(DISTINCT cast(c.d AS varchar) || '|' || c.device_id), count(DISTINCT c.device_id), count(*), count_if(c.is_blank) FROM c LEFT JOIN z ON z.device_id = c.device_id AND z.d = c.d GROUP BY 1, 2"
  compare "camera occupancy per zone (as-of zone)" \
    "SELECT zone_id, week_start, species_id, camera_days_detected FROM ${B}.mart_bioguardia_camera_occupancy" \
    "WITH c AS (SELECT DISTINCT i._event_day AS d, i.device_id, x.species_id FROM ${CAMERA_ANIMALS} AND i.device_id IS NOT NULL), days AS (SELECT DISTINCT device_id, d FROM c), $(zone_at days) SELECT coalesce(z.zone_id, 'unknown'), cast(date_trunc('week', c.d) AS date), c.species_id, count(*) FROM c LEFT JOIN z ON z.device_id = c.device_id AND z.d = c.d GROUP BY 1, 2, 3"
  log "    device-days: $(q "WITH ${DEVICE_DAYS}, $(zone_at dd) SELECT 'total=' || cast(count(*) AS varchar) || ' as_of_zone_differs_from_current=' || cast(count_if(z.zone_id <> s.zone_id) AS varchar) || ' no_version=' || cast(count_if(z.zone_id IS NULL) AS varchar) || ' not_in_current_devices=' || cast(count_if(s.device_id IS NULL) AS varchar) FROM z LEFT JOIN ${S}.bioguardia_ops__devices s ON s.device_id = z.device_id"); devices Type 2 rows $(q "SELECT count(*) FROM ${S}.bioguardia_ops__devices_scd2")"
  compare "diversity against species activity" \
    "SELECT zone_id, week_start, method, species_richness, round(shannon_index, 9) FROM ${B}.mart_bioguardia_zone_diversity" \
    "WITH a AS (SELECT zone_id, week_start, method, detection_count c, sum(detection_count) OVER (PARTITION BY zone_id, week_start, method) t FROM ${B}.mart_bioguardia_species_activity) SELECT zone_id, week_start, method, count(*), round(0.0 - sum(cast(c AS double) / t * ln(cast(c AS double) / t)), 9) FROM a GROUP BY 1, 2, 3"
  compare "occupancy against effort" \
    "SELECT zone_id, week_start, camera_days_active FROM ${B}.mart_bioguardia_camera_occupancy" \
    "SELECT o.zone_id, o.week_start, e.camera_days_active FROM ${B}.mart_bioguardia_camera_occupancy o JOIN ${B}.mart_bioguardia_camera_effort e ON e.zone_id = o.zone_id AND e.week_start = o.week_start"
  # ODP-138: links, durations (seconds for the hour column) and gap days, with
  # the last landed date taken from the manifest, not from export days.
  compare "alert response" \
    "SELECT alert_id, validation_status, incident_id, incident_reported_at IS NOT NULL, notice_id, days_to_validation, cast(round(hours_validation_to_incident * 3600) AS bigint), days_incident_to_notice, days_to_notice, export_gap_days FROM ${O}.mart_bioguardia_alert_response" \
    "WITH f AS (SELECT export_date d FROM ${H}.mart_bioguardia_export_days WHERE source_id = 'bioguardia_ops' AND NOT drop_landed), a AS (SELECT x.*, coalesce(date(x.validated_at AT TIME ZONE '-03:00'), (SELECT max(export_date) FROM ${S}.bioguardia_ops__export_manifest)) e FROM ${S}.bioguardia_ops__deforestation_alerts x), g AS (SELECT a.alert_id, count_if(f.d BETWEEN a.detected_on AND a.e) n FROM a CROSS JOIN f GROUP BY 1) SELECT a.alert_id, a.validation_status, a.linked_incident_id, i.incident_id IS NOT NULL, n.notice_id, date_diff('day', a.detected_on, date(a.validated_at AT TIME ZONE '-03:00')), date_diff('second', a.validated_at, i.reported_at), date_diff('day', date(i.reported_at AT TIME ZONE '-03:00'), n.issued_on), date_diff('day', a.detected_on, n.issued_on), coalesce(g.n, 0) FROM a LEFT JOIN ${S}.bioguardia_ops__incidents i ON i.incident_id = a.linked_incident_id LEFT JOIN ${S}.bioguardia_ops__infraction_notices n ON n.incident_id = a.linked_incident_id LEFT JOIN g ON g.alert_id = a.alert_id"
  log "    alert response: $(q "SELECT 'alerts=' || cast(count(*) AS varchar) || ' pending=' || cast(count_if(validation_status = 'pending') AS varchar) || ' with_incident=' || cast(count(incident_reported_at) AS varchar) || ' with_notice=' || cast(count(notice_id) AS varchar) || ' pending_with_gap=' || cast(count_if(validation_status = 'pending' AND export_gap_days > 0) AS varchar) || ' incident_unknown=' || cast(count_if(incident_id IS NOT NULL AND incident_reported_at IS NULL) AS varchar) FROM ${O}.mart_bioguardia_alert_response")"
  local pending
  pending="$(q "SELECT count(*) FROM iceberg.silver_audit.changed_days c JOIN (VALUES $(printf "('%s'),"  "${INCREMENTAL[@]##*.}" | sed 's/,$//')) m (model_name) ON true WHERE (c.source_id, c.dataset) IN (('bioguardia_ops', 'acoustic_detections'), ('bioguardia_ops', 'camera_trap_images'), ('bioguardia_ops', 'patrol_track_points'), ('bioguardia_ops', 'export_manifest')) AND NOT EXISTS (SELECT 1 FROM iceberg.gold_audit.gold_applied_changes a WHERE a.model_name = m.model_name AND a.run_label = c.run_label AND a.source_id = c.source_id AND a.dataset = c.dataset AND a.scope = c.scope AND a.event_day IS NOT DISTINCT FROM c.event_day) AND (c.dataset <> 'export_manifest' OR m.model_name IN ('mart_bioguardia_zone_diversity', 'mart_bioguardia_camera_effort')) AND (m.model_name <> 'mart_bioguardia_patrol_coverage' OR c.dataset = 'patrol_track_points') AND (m.model_name NOT IN ('mart_bioguardia_camera_effort', 'mart_bioguardia_camera_occupancy') OR c.dataset IN ('camera_trap_images', 'export_manifest')) AND (m.model_name <> 'mart_bioguardia_species_activity' OR c.dataset IN ('acoustic_detections', 'camera_trap_images')) AND (m.model_name <> 'mart_bioguardia_zone_diversity' OR c.dataset <> 'patrol_track_points')")"
  check "${LABEL}: no changed day left unapplied (${pending})" test "${pending}" = 0
  check "${LABEL}: dbt reconciliation tests pass" dbt_bg "${LABEL}" reconcile
  log "    people in Silver (never in Gold): human_voice $(q "SELECT count(*) FROM ${S}.bioguardia_ops__acoustic_detections WHERE sound_class = 'human_voice'"), is_human images $(q "SELECT count(*) FROM ${S}.bioguardia_ops__camera_trap_images WHERE is_human")"
  log "    rows: $(for t in "${INCREMENTAL[@]}"; do printf '%s=%s ' "${t#*.}" "$(q "SELECT count(*) FROM iceberg.${t}")"; done)"
  log "    dbt models built and seconds: $(grep -E "OK created|OK (inserted|merged)|of [0-9]+ OK" "${OUT}/${LABEL}-dbt-build.out" 2>/dev/null | grep -cE "bioguardia|gold_pending") lines; $(grep -oE "mart_bioguardia_[a-z_]+ .*\[[A-Z]+ [^]]* in [0-9.]+s\]" "${OUT}/${LABEL}-dbt-build.out" 2>/dev/null | sed -E 's/ \.+ / /' | tr '\n' ';')"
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
  timed generate uv run python -m open_data_platform.simulators.bioguardia \
    export generate --start 2026-10-01 --end 2026-10-14 --source all --workers 4 \
    || { log "FAIL generate"; FAILURES=$((FAILURES + 1)); }
}

round() {  # round <label> <date:version>...
  local label="$1" item; shift
  for item in "$@"; do land "${item%%:*}" "${item##*:}" || { log "FAIL land ${item}"; FAILURES=$((FAILURES + 1)); }; done
  refresh "${label}" && report "${label}"
}

noop_round() {  # r4: nothing new, then a forced build with nothing pending
  local before after
  before="$(snapshots)"
  # ODP-138: the alert response is a full table; a forced build must give
  # the same rows.
  q "CREATE SCHEMA IF NOT EXISTS iceberg.odp103_check" > /dev/null
  q "CREATE OR REPLACE TABLE iceberg.odp103_check.alert_response_r4 AS SELECT * FROM ${O}.mart_bioguardia_alert_response" > /dev/null
  refresh r4
  check "r4: dbt-build skips with nothing new" grep -q "Gold is not pending" "${OUT}/r4-dbt-build.out"
  dbt_bg r4b build || { FAILURES=$((FAILURES + 1)); return 1; }
  after="$(snapshots)"
  check "r4: a forced build with nothing pending commits to no incremental mart" test "${before}" = "${after}"
  LABEL=r4b compare "alert response, forced build against the build before" \
    "SELECT * FROM ${O}.mart_bioguardia_alert_response" "SELECT * FROM iceberg.odp103_check.alert_response_r4"
  report r4b
}

guard_round() {  # r5 (ODP-175): six days with silver-scd2 skipped, then run
  local label=r5 d rc before after
  for d in 06 07 08 09 10 11; do
    land "2026-10-${d}" 1 || { log "FAIL land 2026-10-${d}"; FAILURES=$((FAILURES + 1)); }
  done
  for s in "${PRE_GOLD[@]}"; do
    [[ "${s}" == silver-scd2 ]] && continue
    step r5g "${s}" || { FAILURES=$((FAILURES + 1)); return 1; }
  done
  before="$(device_snapshots)"
  step r5g dbt-build
  rc=$?
  after="$(device_snapshots)"
  check "r5: dbt-build fails while the devices Type 2 table lags Silver (rc=${rc})" test "${rc}" -ne 0
  check "r5: the failure is the device marts' guard" grep -q "has not applied the latest devices execution" "${OUT}/r5g-dbt-build.out"
  check "r5: no device mart committed" test "${before}" = "${after}"
  check "r5: the Gold marks stay pending" test "$(pgq "${CATALOG_DB}" "SELECT count(*) FROM lakehouse_state.pending_layers WHERE layer = 'gold'")" -gt 0
  for s in silver-scd2 silver-checks dbt-build; do
    step "${label}" "${s}" || { log "FAIL ${label} ${s}"; FAILURES=$((FAILURES + 1)); return 1; }
  done
  report "${label}"
}

gap_round() {  # r6: 10-12 rejected at landing, 10-13 lands
  local rc
  "${LAND[@]}" python -m open_data_platform.ingestion.bioguardia.landing \
    land --source bioguardia_ops --export-date 2026-10-12 --export-version 1 --lookback-days 0 --no-coverage \
    > "${OUT}/land-2026-10-12-v1-ops.out" 2>&1
  rc=$?
  check "r6: 10-12 (missing file) is rejected at landing: rc=${rc}" test "${rc}" -eq 77
  round r6 2026-10-13:1
  check "r6: 10-12 shows as a gap" test "$(q "SELECT count(*) FROM ${H}.mart_bioguardia_export_days WHERE source_id = 'bioguardia_ops' AND export_date = DATE '2026-10-12' AND NOT drop_landed AND rows_landed = 0")" = 1
  check "r6: the week of 10-12 has one landed day" test "$(q "SELECT count(*) FROM ${B}.mart_bioguardia_zone_diversity WHERE week_start = DATE '2026-10-12' AND days_landed <> 1")" = 0
  # ODP-138: alerts validated on 10-12 stay pending, marked by the gap, never
  # filled (the round's compare already matches them to Silver).
  check "r6: pending alerts across 10-12 carry a gap day" test "$(q "SELECT count(*) FROM ${O}.mart_bioguardia_alert_response WHERE validation_status = 'pending' AND export_gap_days > 0 AND detected_on <= DATE '2026-10-12'")" -gt 0
}

kill_round() {  # r7: kill the dbt build during the species MERGE, then retry
  local label=r7 pid waited=0 qid before after
  land 2026-10-14 1
  for s in "${PRE_GOLD[@]}"; do step "${label}" "${s}" || return 1; done
  before="$(q "SELECT snapshot_id FROM ${B}.\"mart_bioguardia_species_activity\$snapshots\" ORDER BY committed_at DESC LIMIT 1")"
  "${RUN[@]}" python -m open_data_platform.lakehouse.medallion_build dbt-build --run-label "${label}" \
    > "${OUT}/${label}-killed-dbt-build.out" 2>&1 &
  pid=$!
  until qid="$(q "SELECT query_id FROM system.runtime.queries WHERE state = 'RUNNING' AND query LIKE '%merge into \"iceberg\".\"bioguardia_biodiversity\".\"mart_bioguardia_species_activity\"%' LIMIT 1")"; [[ -n "${qid}" ]]; do
    sleep 1; waited=$((waited + 1)); (( waited > 900 )) && break
    kill -0 "${pid}" 2>/dev/null || break
  done
  docker ps --filter "label=com.docker.compose.service=spark" --format '{{.Names}}' | grep -- '-run-' | xargs -r docker kill > /dev/null
  [[ -n "${qid}" ]] && q "CALL system.runtime.kill_query(query_id => '${qid}', message => 'odp-103 drill')" > /dev/null
  wait "${pid}"
  after="$(q "SELECT snapshot_id FROM ${B}.\"mart_bioguardia_species_activity\$snapshots\" ORDER BY committed_at DESC LIMIT 1")"
  log "  killed dbt build after ${waited}s with the species MERGE running (query found: ${qid:+yes}); species activity committed: $([[ "${before}" == "${after}" ]] && echo no || echo yes)"
  check "r7: the Gold marks stay pending after the kill" test "$(pgq "${CATALOG_DB}" "SELECT count(*) FROM lakehouse_state.pending_layers WHERE layer = 'gold'")" -gt 0
  step "${label}" dbt-build || { FAILURES=$((FAILURES + 1)); return 1; }
  report "${label}"
}

notices() {  # ODP-138: a week more at scale 0.1, so alert incidents get notices
  SCENARIO=notices
  timed generate-notices uv run python -m open_data_platform.simulators.bioguardia \
    export generate --start 2026-10-15 --end 2026-10-21 --source all --workers 4 || return 1
  round n1 2026-10-15:1 2026-10-16:1 2026-10-17:1 2026-10-18:1 2026-10-19:1 2026-10-20:1 2026-10-21:1
  check "n1: alerts link to infraction notices" test "$(q "SELECT count(notice_id) FROM ${O}.mart_bioguardia_alert_response")" -gt 0
}

scale1() {
  SCENARIO=scale1
  ODP_BIOGUARDIA_SCALE=1 timed generate-scale1 uv run python -m open_data_platform.simulators.bioguardia \
    export generate --start 2026-10-22 --end 2026-10-22 --source all --workers 4 || return 1
  round r8 2026-10-22:1
}

rebuild() {  # save the incremental marts, rebuild every model from Silver, compare
  SCENARIO=rebuild
  local t name
  q "CREATE SCHEMA IF NOT EXISTS iceberg.odp103_check" > /dev/null
  for t in "${INCREMENTAL[@]}"; do
    name="${t#*.}"
    q "DROP TABLE IF EXISTS iceberg.odp103_check.${name}" > /dev/null
    q "CREATE TABLE iceberg.odp103_check.${name} AS SELECT * FROM iceberg.${t}" > /dev/null
    q "DROP TABLE iceberg.${t}" > /dev/null
  done
  q "DELETE FROM iceberg.gold_audit.gold_applied_changes" > /dev/null
  dbt_bg r9 build || { FAILURES=$((FAILURES + 1)); return 1; }
  LABEL=r9
  compare "patrol coverage, rebuilt against incremental" \
    "SELECT * FROM ${O}.mart_bioguardia_patrol_coverage" "SELECT * FROM iceberg.odp103_check.mart_bioguardia_patrol_coverage"
  # Device-based marts (ODP-175): each device-day takes its as-of zone, so the
  # rebuild equals the incremental marts row for row, zone included, after
  # devices moved (the scale-1 drop of r8 reassigns zones). Shannon is
  # compared at the 9 decimals the model rounds to.
  local cols moved
  moved="$(q "WITH ${DEVICE_DAYS}, $(zone_at dd) SELECT count_if(z.zone_id <> s.zone_id) FROM z JOIN ${S}.bioguardia_ops__devices s ON s.device_id = z.device_id")"
  check "r9: device-days whose as-of zone differs from the current zone exist (${moved})" test "${moved:-0}" -gt 0
  for name in "${DEVICE_MARTS[@]}"; do
    cols="*"
    [[ "${name}" == mart_bioguardia_zone_diversity ]] && cols="zone_id, week_start, method, species_richness, detection_count, round(shannon_index, 9) AS shannon_index, days_landed"
    LABEL=r9 compare "${name}, rebuilt against incremental" \
      "SELECT ${cols} FROM ${B}.${name}" "SELECT ${cols} FROM iceberg.odp103_check.${name}"
  done
  report r9
}

rounds() {
  SCENARIO=rounds
  round r1 2026-10-01:1
  check "r1: dbt unit tests of the BioGuardia models pass" dbt_bg r1 unit
  round r2 2026-10-02:1 2026-10-03:1 2026-10-04:1 2026-10-05:1
  round r3 2026-10-01:2
  noop_round
  guard_round
  gap_round
  kill_round
  check "dbt unit tests of the BioGuardia models pass" dbt_bg r7 unit
}

case "${1:-}" in
  generate) generate ;;
  rounds) rounds ;;
  scale1) scale1 ;;
  rebuild) rebuild ;;
  notices) notices ;;
  all) generate; rounds; notices; scale1; rebuild ;;
  *) echo "usage: $0 all|generate|rounds|notices|scale1|rebuild" >&2; exit 2 ;;
esac
log "failures: ${FAILURES}"
exit $(( FAILURES > 0 ))

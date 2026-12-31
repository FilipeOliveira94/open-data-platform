"""BioGuardia metrics against the live Gold marts (ODP-140).

Each check compiles a metric from the governed YAML with MetricFlow
(``mf query --explain``, run as odp through ``dbt_exec --mf`` in the spark
container), maps its catalog from ``iceberg`` to ``iceberg_readonly`` the way
governed-metrics-mcp must (the semantic manifest names ``iceberg``), and
compares its result with a hand-written aggregate of the mart. Both run as
the read-only ``governed-metrics-mcp`` user over HTTPS (docs/architecture/
trino-access.md), and the comparison runs inside Trino: only counts, a total
per check and one period's dates leave it, never a row. The carbon stock SQL
also runs over planted zone-months, whose values do come back.

Needs ``make trino-auth``, the lakehouse profile, BioGuardia Gold built, the
runtime image with dbt-metricflow (``make runtime-build``) and the time
spines built (docs/architecture/semantic-layer.md, "Checks").

    uv run pytest -m integration -s \
        tests/integration/lakehouse/test_bioguardia_metrics_live.py
"""

from __future__ import annotations

import csv
import io
import os
import re
import subprocess
from dataclasses import dataclass, replace
from decimal import Decimal
from pathlib import Path

import pytest

from open_data_platform import trino_auth
from open_data_platform.lakehouse.medallion_build import trino_scalar
from open_data_platform.lakehouse.semantic_layer import load_layer

MODELS = Path(__file__).resolve().parents[3] / "dbt" / "models"

pytestmark = pytest.mark.integration

RO = "iceberg_readonly"
ROOT = trino_auth.secrets_dir(os.environ)
MCP_DIR = ROOT / trino_auth.MCP_CLIENT
PORT = os.environ.get("ODP_TRINO_HTTPS_HOST_PORT", "").strip() or "8443"
SPARK = ["docker", "compose", "--profile", "lakehouse", "run", "--rm", "-T", "spark"]
DBT_EXEC = ["python", "-m", "open_data_platform.lakehouse.dbt_exec"]
# Relative tolerance for double results (sums in another order); decimals and
# integers compare exactly.
DOUBLE_TOLERANCE = 1e-9
SPINE_START, SPINE_END = "2015-01-01", "2035-12-31"

BIO = f"{RO}.bioguardia_biodiversity"
OPS = f"{RO}.bioguardia_operations"
RES = f"{RO}.bioguardia_restoration"
SHARED = f"{RO}.bioguardia_shared"
WATER = f"{RO}.bioguardia_watershed"
GAUGES = f"{WATER}.mart_bioguardia_river_gauge_hours"
DROUGHT = f"{WATER}.mart_bioguardia_soil_drought"
NO_TELEMETRY = "a stack without telemetry Silver has empty watershed marts"
ACTIVITY = f"{BIO}.mart_bioguardia_species_activity"
DIVERSITY = f"{BIO}.mart_bioguardia_zone_diversity"
EFFORT = f"{BIO}.mart_bioguardia_camera_effort"
OCCUPANCY = f"{BIO}.mart_bioguardia_camera_occupancy"
PATROL = f"{OPS}.mart_bioguardia_patrol_coverage"
ALERTS = f"{OPS}.mart_bioguardia_alert_response"
INCIDENTS = f"{OPS}.mart_bioguardia_incident_lifecycle"
NOTICES = f"{OPS}.mart_bioguardia_enforcement_outcomes"
SURVIVAL = f"{RES}.mart_bioguardia_planting_survival"
CARBON = f"{RES}.mart_bioguardia_carbon_stock"
EXPORTS = f"{SHARED}.mart_bioguardia_export_days"
ZONES = f"{SHARED}.dim_bioguardia_zones"
SPECIES = f"{SHARED}.dim_bioguardia_species"
FIRES = f"{RO}.bioguardia_wildfire.mart_bioguardia_fire_detection"
FIRE_RISK = f"{RO}.bioguardia_wildfire.mart_bioguardia_zone_fire_risk"


@dataclass(frozen=True)
class Check:
    """One metric, grouped as ``group_by``, against a reference aggregate.

    ``reference`` selects the same columns in the same order: the group-by
    values, then the value. ``exact`` is false for double results.
    ``sparse`` names why the data may hold no value for the metric; such a
    check then only proves both sides are NULL, and says so.
    """

    mart: str
    metric: str
    group_by: tuple[str, ...]
    reference: str
    exact: bool = True
    sparse: str = ""


CHECKS = (
    Check(
        "species_activity",
        "bioguardia_acoustic_detections",
        ("metric_time__week",),
        "select week_start, sum(detection_count) "
        f"from {ACTIVITY} where method = 'acoustic' group by 1",
    ),
    Check(
        "zone_diversity",
        "bioguardia_mean_weekly_shannon_index",
        ("metric_time__week", "zone", "zone_diversity__method"),
        f"select week_start, zone_id, method, shannon_index from {DIVERSITY}",
        exact=False,
    ),
    Check(
        "camera_effort",
        "bioguardia_camera_images",
        ("metric_time__month",),
        f"select cast(date_trunc('month', week_start) as date), sum(image_count) "
        f"from {EFFORT} group by 1",
    ),
    Check(
        "camera_occupancy",
        "bioguardia_naive_occupancy",
        ("metric_time__week", "zone", "species"),
        f"select week_start, zone_id, species_id, naive_occupancy from {OCCUPANCY}",
        exact=False,
    ),
    Check(
        "patrol_coverage",
        "bioguardia_patrol_minutes",
        ("metric_time__day",),
        "select cast(hour_start as date), sum(patrol_minutes) "
        f"from {PATROL} group by 1",
        exact=False,
    ),
    Check(
        "export_days",
        "bioguardia_export_rows_landed",
        ("metric_time__day", "export_day__source_id"),
        f"select export_date, source_id, sum(rows_landed) from {EXPORTS} group by 1, 2",
    ),
    Check(
        "alert_response",
        "bioguardia_confirmed_deforestation_alerts",
        ("metric_time__month",),
        f"select cast(date_trunc('month', detected_on) as date), count(*) "
        f"from {ALERTS} where validation_status = 'confirmed' group by 1",
    ),
    Check(
        "incident_lifecycle",
        "bioguardia_mean_hours_to_resolution",
        ("metric_time__month", "incident__incident_type"),
        "select cast(date_trunc('month', reported_day) as date), incident_type, "
        f"avg(hours_to_resolution) from {INCIDENTS} group by 1, 2",
        exact=False,
    ),
    Check(
        "enforcement_outcomes",
        "bioguardia_fines_brl",
        ("metric_time__month", "enforcement_outcome__reserve_id"),
        f"select issued_month, reserve_id, sum(fine_amount_brl) "
        f"from {NOTICES} group by 1, 2",
    ),
    Check(
        "planting_survival",
        "bioguardia_seedling_survival_90d",
        ("metric_time__month", "zone", "species"),
        f"select planted_month, zone_id, species_id, survival_pct / 100 "
        f"from {SURVIVAL} where check_day = 90",
        exact=False,
    ),
    Check(
        "carbon_stock",
        "bioguardia_total_carbon_stock_mg",
        ("metric_time__month",),
        # A month with no measured zone has no group (ODP-190).
        f"select month_start, sum(total_carbon_stock_mg) from {CARBON} "
        "where total_carbon_stock_mg is not null group by 1",
        exact=False,
    ),
    Check(
        "fire_detection",
        "bioguardia_fires",
        ("metric_time__day", "zone__reserve_id", "fire__first_detected_by"),
        "select f.first_signal_day, z.reserve_id, f.first_detected_by, count(*) "
        f"from {FIRES} as f left join {ZONES} as z on f.zone_id = z.zone_id "
        "group by 1, 2, 3",
    ),
    Check(
        "fire_detection lead over the report",
        "bioguardia_mean_alert_lead_over_report_minutes",
        ("fire__sensor_status",),
        f"select sensor_status, avg(alert_lead_minutes_over_report) from {FIRES} "
        "group by 1",
        exact=False,
        sparse="no fire has both a ground alert and a report",
    ),
    Check(
        "fire_detection lead over the hotspot",
        "bioguardia_mean_alert_lead_over_hotspot_minutes",
        (),
        f"select avg(alert_lead_minutes_over_hotspot) from {FIRES}",
        exact=False,
        sparse="no fire has both a ground alert and a hotspot",
    ),
    Check(
        "zone_fire_risk",
        "bioguardia_high_fire_risk_zone_days",
        ("metric_time__day", "zone"),
        f"select event_day, zone_id, count(*) from {FIRE_RISK} "
        "where fire_risk_level in ('high', 'very_high', 'extreme') group by 1, 2",
        sparse="no zone-day has two fire signals",
    ),
)


def _latest_measured_sum(column: str, where: str = "true") -> str:
    """Sum over zones of ``column`` at each zone's latest non-NULL month."""
    rows = f"from {CARBON} where {column} is not null and {where}"
    return (
        f"select sum(c.{column}) from {CARBON} as c join "
        f"(select zone_id, max(month_start) as m {rows} group by 1) as l "
        "on c.zone_id = l.zone_id and c.month_start = l.m"
    )


# A metric checked against another mart's own column, a roll-up past the mart
# grain, and slices through the zone and species dimensions (a join fan-out
# would double a sum).
EXTRA_CHECKS = (
    Check(
        "zone_diversity richness",
        "bioguardia_species_richness",
        ("metric_time__week", "zone", "species_activity__method"),
        f"select week_start, zone_id, method, species_richness from {DIVERSITY}",
    ),
    Check(
        "camera_effort blank rate by zone",
        "bioguardia_blank_image_rate",
        ("zone",),
        f"select zone_id, cast(sum(blank_image_count) as double) / sum(image_count) "
        f"from {EFFORT} group by 1",
        exact=False,
    ),
    Check(
        "alerts by zone reserve",
        "bioguardia_deforestation_alerts",
        ("zone__reserve_id",),
        f"select z.reserve_id, count(*) from {ALERTS} as a "
        f"left join {ZONES} as z on a.zone_id = z.zone_id group by 1",
    ),
    Check(
        "detections by taxon group",
        "bioguardia_camera_trap_detections",
        ("species__taxon_group",),
        f"select s.taxon_group, sum(a.detection_count) from {ACTIVITY} as a "
        f"left join {SPECIES} as s on a.species_id = s.species_id "
        "where a.method = 'camera_trap' group by 1",
    ),
    Check(
        "carbon stock latest measured month per zone",
        "bioguardia_total_carbon_stock_mg",
        (),
        _latest_measured_sum("total_carbon_stock_mg"),
        exact=False,
    ),
)


def _survival(check_day: int) -> str:
    return (
        "select cast(sum(surviving_seedlings) as double) "
        f"/ nullif(sum(seedlings_checked), 0) from {SURVIVAL} "
        f"where check_day = {check_day}"
    )


# Every other metric, each against its own aggregate, so no published metric
# is left to validate-configs alone.
COVERAGE_CHECKS = (
    Check(
        "camera_trap individuals",
        "bioguardia_camera_trap_individuals",
        ("metric_time__week",),
        "select week_start, sum(individual_count) "
        f"from {ACTIVITY} where method = 'camera_trap' group by 1",
    ),
    Check(
        "mean weekly shannon overall",
        "bioguardia_mean_weekly_shannon_index",
        (),
        f"select avg(shannon_index) from {DIVERSITY}",
        exact=False,
    ),
    Check(
        "camera-days active by week",
        "bioguardia_camera_days_active",
        ("metric_time__week",),
        f"select week_start, sum(camera_days_active) from {EFFORT} group by 1",
    ),
    Check(
        "blank images",
        "bioguardia_blank_camera_images",
        (),
        f"select sum(blank_image_count) from {EFFORT}",
    ),
    Check(
        "occupancy camera-days detected by species",
        "bioguardia_occupancy_camera_days_detected",
        ("species",),
        f"select species_id, sum(camera_days_detected) from {OCCUPANCY} group by 1",
    ),
    Check(
        "occupancy camera-days active by species",
        "bioguardia_occupancy_camera_days_active",
        ("species",),
        f"select species_id, sum(camera_days_active) from {OCCUPANCY} group by 1",
    ),
    Check(
        "patrol fixes by zone",
        "bioguardia_patrol_fixes",
        ("zone",),
        f"select zone_id, sum(fix_count) from {PATROL} group by 1",
    ),
    Check(
        "patrolled zone-hours by zone",
        "bioguardia_patrolled_zone_hours",
        ("zone",),
        f"select zone_id, count(*) from {PATROL} group by 1",
    ),
    Check(
        "export days landed by source",
        "bioguardia_export_days_landed",
        ("export_day__source_id",),
        "select source_id, sum(case when drop_landed then 1 else 0 end) "
        f"from {EXPORTS} group by 1",
    ),
    Check(
        "alert area by month",
        "bioguardia_deforestation_alert_area_ha",
        ("metric_time__month",),
        "select cast(date_trunc('month', detected_on) as date), sum(area_ha) "
        f"from {ALERTS} group by 1",
    ),
    Check(
        "mean days to validation by status",
        "bioguardia_mean_days_to_validation",
        ("alert__validation_status",),
        f"select validation_status, avg(days_to_validation) from {ALERTS} group by 1",
        exact=False,
    ),
    Check(
        "mean days to notice",
        "bioguardia_mean_days_to_notice",
        (),
        f"select avg(days_to_notice) from {ALERTS}",
        exact=False,
        sparse="an alert has a notice only once its incident got one, weeks later",
    ),
    Check(
        "incidents by status",
        "bioguardia_incidents",
        ("incident__status",),
        f"select status, count(*) from {INCIDENTS} group by 1",
    ),
    Check(
        "resolved incidents by month",
        "bioguardia_resolved_incidents",
        ("metric_time__month",),
        "select cast(date_trunc('month', reported_day) as date), "
        f"sum(case when is_resolved then 1 else 0 end) from {INCIDENTS} group by 1",
    ),
    Check(
        "incident area",
        "bioguardia_incident_area_ha",
        (),
        f"select sum(estimated_area_ha) from {INCIDENTS}",
    ),
    Check(
        "notices by status",
        "bioguardia_infraction_notices",
        ("enforcement_outcome__status",),
        f"select status, sum(notices) from {NOTICES} group by 1",
    ),
    Check(
        "seedlings checked by check_day",
        "bioguardia_seedlings_checked",
        ("planting_survival__check_day",),
        f"select check_day, sum(seedlings_checked) from {SURVIVAL} group by 1",
    ),
    Check(
        "surviving seedlings by check_day",
        "bioguardia_surviving_seedlings",
        ("planting_survival__check_day",),
        f"select check_day, sum(surviving_seedlings) from {SURVIVAL} group by 1",
    ),
    Check(
        "survival 30d",
        "bioguardia_seedling_survival_30d",
        (),
        _survival(30),
        exact=False,
    ),
    Check(
        "survival 365d",
        "bioguardia_seedling_survival_365d",
        (),
        _survival(365),
        exact=False,
    ),
    Check(
        "agb carbon stock latest measured month per zone",
        "bioguardia_agb_carbon_stock_mg",
        (),
        _latest_measured_sum("agb_carbon_stock_mg"),
        exact=False,
    ),
    Check(
        "soil carbon stock latest measured month per zone",
        "bioguardia_soil_carbon_stock_mg",
        (),
        _latest_measured_sum("soil_carbon_stock_mg"),
        exact=False,
    ),
    Check(
        "canopy surveys",
        "bioguardia_canopy_surveys",
        (),
        f"select sum(surveys) from {CARBON}",
    ),
    Check(
        "soil samples",
        "bioguardia_soil_samples",
        (),
        f"select sum(soil_samples) from {CARBON}",
    ),
    Check(
        "river_gauge_hours",
        "bioguardia_max_river_level_cm",
        ("metric_time__day", "zone"),
        "select cast(hour_start as date), zone_id, max(level_cm_max) "
        f"from {GAUGES} where not provisional group by 1, 2",
        sparse=NO_TELEMETRY,
    ),
    Check(
        "flood alerts by gauge",
        "bioguardia_flood_alerts",
        ("river_gauge_hour__device_id",),
        "select device_id, sum(high_alerts) + sum(critical_alerts) "
        f"from {GAUGES} where not provisional group by 1",
        sparse=NO_TELEMETRY,
    ),
    Check(
        "soil_drought",
        "bioguardia_drought_zone_days",
        ("metric_time__day", "zone__reserve_id"),
        "select d.event_day, z.reserve_id, "
        "count_if(d.drought_level = 'moderate_or_worse') "
        f"from {DROUGHT} as d left join {ZONES} as z on d.zone_id = z.zone_id "
        "where not d.provisional group by 1, 2",
        sparse=NO_TELEMETRY,
    ),
)

ALL_CHECKS = CHECKS + EXTRA_CHECKS + COVERAGE_CHECKS

TIME_COLUMNS = (
    (ACTIVITY, "week_start", "week"),
    (DIVERSITY, "week_start", "week"),
    (EFFORT, "week_start", "week"),
    (OCCUPANCY, "week_start", "week"),
    (PATROL, "hour_start", "hour"),
    (EXPORTS, "export_date", "day"),
    (FIRES, "first_signal_day", "day"),
    (FIRE_RISK, "event_day", "day"),
    (ALERTS, "detected_on", "day"),
    (INCIDENTS, "reported_day", "day"),
    (NOTICES, "issued_month", "month"),
    (SURVIVAL, "planted_month", "month"),
    (CARBON, "month_start", "month"),
    (GAUGES, "hour_start", "hour"),
    (DROUGHT, "event_day", "day"),
)


def _mcp_env() -> dict[str, str]:
    return {
        "ODP_TRINO_HOST": "localhost",
        "ODP_TRINO_PORT": PORT,
        "ODP_TRINO_USER": trino_auth.MCP_USER,
        "ODP_TRINO_PASSWORD_FILE": str(MCP_DIR / "password"),
        "ODP_TRINO_CA_FILE": str(MCP_DIR / "trino-cert.pem"),
        "ODP_TRINO_QUERY_TIMEOUT": "300",
    }


def _mcp(sql: str) -> str:
    return trino_scalar(sql, _mcp_env())


def _mf(*args: str) -> str:
    """stdout of ``mf <args>`` in the spark container; fails on a non-zero exit."""
    done = subprocess.run(
        [*SPARK, *DBT_EXEC, "--mf", *args],
        capture_output=True,
        text=True,
        check=False,
    )
    if done.returncode != 0:
        tail = "\n".join(done.stdout.splitlines()[-15:])
        pytest.fail(f"mf {args[0]} exited {done.returncode}:\n{tail}")
    return done.stdout


def compiled_sql(
    metric: str,
    group_by: tuple[str, ...],
    period: tuple[str, str] | None = None,
) -> str:
    """MetricFlow's SQL for the metric, on the read-only catalog.

    ``period`` is the first and last day (ISO) of the time range.
    """
    args = ["query", "--explain", "--quiet", "--metrics", metric]
    if group_by:
        args += ["--group-by", ",".join(group_by)]
    if period:
        args += ["--start-time", period[0], "--end-time", period[1]]
    out = _mf(*args)
    start = re.search(r"^\s*(SELECT|WITH)\b", out, re.MULTILINE | re.IGNORECASE)
    assert start, f"no SQL in mf output for {metric}"
    sql = out[start.start() :].strip().rstrip(";")
    # MetricFlow writes "iceberg"."<schema>"."<table>".
    catalog = re.compile(r'"iceberg"\.|\biceberg\.')
    assert catalog.search(sql), f"{metric}: compiled SQL names no iceberg table"
    mapped = catalog.sub(f'"{RO}".', sql)
    assert not re.search(r'"?\b(?!iceberg_readonly\b)\w+"?\."\w+"\."\w+"', mapped), (
        f"{metric}: compiled SQL names a table outside {RO}"
    )
    return mapped


def _differences(check: Check, sql: str) -> tuple[int, int, str]:
    """(rows that differ, reference rows, reference total) for one check."""
    keys = [f"k{i}" for i in range(len(check.group_by))]
    mf_cols = ", ".join(
        [
            *(f'"{g}" as k{i}' for i, g in enumerate(check.group_by)),
            f'"{check.metric}" as v',
        ]
    )
    ref_cols = ", ".join([*keys, "v"])
    occupancy = check.metric == "bioguardia_naive_occupancy"
    mf_value, ref_value = ("mf_v", "ref_v") if occupancy else ("m.v", "r.v")
    if check.exact:
        same = f"{mf_value} is not distinct from {ref_value}"
    else:
        same = (
            f"({mf_value} is null and {ref_value} is null) or "
            f"abs({mf_value} - {ref_value}) <= {DOUBLE_TOLERANCE} * "
            f"greatest(abs({mf_value}), abs({ref_value}), 1e-12)"
        )
    if occupancy:
        key_cols = ", ".join(keys)
        # GROUP BY pairs NULL keys without Trino's nested-loop full join.
        # Count input rows separately from values so NULL still means present.
        # Each side must supply exactly one row per week, zone and species.
        pairing = f"""
          tagged as (
            select {key_cols}, v, true as from_mf from mf
            union all
            select {key_cols}, v, false as from_mf from ref
          ),
          paired as (
            select case when count_if(from_mf) = 1 then 1 end as in_mf,
                   case when count_if(not from_mf) = 1 then 1 end as in_ref,
                   max(v) filter (where from_mf) as mf_v,
                   max(v) filter (where not from_mf) as ref_v
            from tagged
            group by {key_cols}
          ),
          joined as (
            select in_mf, in_ref, coalesce({same}, false) as same from paired
          )
        """
    else:
        on = " and ".join(f"m.{k} is not distinct from r.{k}" for k in keys) or "true"
        pairing = f"""
          joined as (
            select m.present as in_mf, r.present as in_ref,
                   coalesce({same}, false) as same
            from mf as m full outer join ref as r on {on}
          )
        """
    # A group on one side only counts as a difference, even with a NULL value.
    query = f"""
        with mf as (select {mf_cols}, 1 as present from ({sql})),
        ref_raw ({ref_cols}) as ({check.reference}),
        ref as (select *, 1 as present from ref_raw),
        {pairing}
        select cast(count_if(in_mf is null or in_ref is null or not same) as varchar)
               || '|' || cast((select count(v) from ref) as varchar)
               || '|' || coalesce(cast((select sum(v) from ref) as varchar), 'null')
        from joined
    """
    differing, rows, total = _mcp(query).split("|")
    return int(differing), int(rows), total


def test_every_metric_has_a_value_check() -> None:
    assert {c.metric for c in ALL_CHECKS} == set(load_layer(MODELS).metrics)


@pytest.fixture(scope="module", autouse=True)
def stack() -> None:
    if not (MCP_DIR / "password").is_file():
        pytest.skip("no Trino secrets: run make trino-auth")
    try:
        _mcp("select 1")
    except Exception as exc:  # noqa: BLE001 - any failure means no live stack
        pytest.skip(
            f"Trino is not reachable as {trino_auth.MCP_USER}: {type(exc).__name__}"
        )


def test_mf_validates_the_semantic_layer_against_the_warehouse() -> None:
    # Six stages: semantics, then semantic models, dimensions, entities,
    # measures and metrics against Trino; each reports its error count.
    out = _mf("validate-configs")
    counts = re.findall(r"\(ERRORS: (\d+), FUTURE_ERRORS: (\d+)", out)
    assert len(counts) == 6, out[-2000:]
    assert all(errors == future == "0" for errors, future in counts)


@pytest.mark.parametrize("check", ALL_CHECKS, ids=lambda c: c.metric)
def test_metric_matches_a_direct_aggregate_of_the_mart(check: Check) -> None:
    differing, rows, total = _differences(
        check, compiled_sql(check.metric, check.group_by)
    )
    print(
        f"\n{check.mart}: {check.metric} by {','.join(check.group_by) or 'all'}: "
        f"{rows} groups with a value, reference total {total}, differing {differing}"
    )
    assert differing == 0
    # Groups with a non-NULL value: an empty or all-NULL reference proves nothing.
    if rows == 0 and check.sparse:
        print(
            f"NOT VERIFIED BY VALUE: {check.metric}: "
            f"no value in the data ({check.sparse})"
        )
        return
    assert rows > 0, f"{check.mart}: the reference has no value"


@pytest.mark.parametrize(
    ("metric_rows", "reference_rows", "expected"),
    [
        ("(1, null, 3, 0.5)", "(1, null, 3, 0.5)", (0, 1, 0.5)),
        ("(1, null, 3, 0.25)", "(1, null, 3, 0.5)", (1, 1, 0.5)),
        ("(1, 2, 3, 0.5000000001)", "(1, 2, 3, 0.5)", (0, 1, 0.5)),
        ("(1, 2, 3, null)", "(1, 2, 3, null)", (0, 0, None)),
        ("(1, 2, 3, 0.5)", "(1, 2, 3, null)", (1, 0, None)),
        ("(1, null, 3, null), (1, 2, 3, 0.5)", "(1, 2, 3, 0.5)", (1, 1, 0.5)),
        ("(1, 2, 3, 0.5)", "(1, 2, 3, 0.5), (1, null, 3, null)", (1, 1, 0.5)),
        ("(1, 2, 3, 0.5), (1, 2, 3, 0.5)", "(1, 2, 3, 0.5)", (1, 1, 0.5)),
    ],
    ids=[
        "same-null-key",
        "wrong-value-at-null-key",
        "within-tolerance",
        "both-values-null",
        "one-value-null",
        "metric-only-null",
        "reference-only-null",
        "duplicate-metric-group",
    ],
)
def test_naive_occupancy_comparison_on_planted_groups(
    metric_rows: str, reference_rows: str, expected: tuple[int, int, float | None]
) -> None:
    check = next(c for c in CHECKS if c.metric == "bioguardia_naive_occupancy")
    metric = (
        'with planted ("metric_time__week", zone, species, v) '
        f'as (values {metric_rows}) select "metric_time__week", zone, species, '
        f"cast(v as double) as {check.metric} from planted"
    )
    reference = (
        "with planted (week_start, zone_id, species_id, v) "
        f"as (values {reference_rows}) select week_start, zone_id, species_id, "
        "cast(v as double) from planted"
    )
    differing, rows, total = _differences(replace(check, reference=reference), metric)
    assert (differing, rows, None if total == "null" else float(total)) == expected


# --- carbon stock at the latest measured month (ODP-190) -------------------

CARBON_COLUMNS = {
    "bioguardia_agb_carbon_stock_mg": "agb_carbon_stock_mg",
    "bioguardia_soil_carbon_stock_mg": "soil_carbon_stock_mg",
    "bioguardia_total_carbon_stock_mg": "total_carbon_stock_mg",
}

# Planted zone-months: zone, month, above-ground, soil, total, surveys.
# z1's survey and z2's soil sample are missing in their latest months, z3 is
# never measured, z4 is measured in its latest month.
PLANTED_CARBON = """(values
    ('z1', date '2026-08-01', 10.0, 1.0, 11.0, 1),
    ('z1', date '2026-09-01', 20.0, 2.0, 22.0, 1),
    ('z1', date '2026-10-01', null, 4.0, null, 0),
    ('z2', date '2026-08-01', 100.0, 8.0, 108.0, 1),
    ('z2', date '2026-09-01', 200.0, null, null, 1),
    ('z2', date '2026-10-01', null, null, null, 0),
    ('z3', date '2026-09-01', null, null, null, 1),
    ('z4', date '2026-09-01', 500.0, 32.0, 532.0, 1),
    ('z4', date '2026-10-01', 1000.0, 16.0, 1016.0, 1)
  ) as planted (zone_id, month_start, agb_carbon_stock_mg, soil_carbon_stock_mg,
                total_carbon_stock_mg, surveys)"""
CARBON_RELATION = f'"{RO}"."bioguardia_restoration"."mart_bioguardia_carbon_stock"'


def _planted(
    metrics: str, group_by: str = "", period: tuple[str, str] | None = None
) -> str:
    """``group=value/value`` pairs of the metrics over the planted zone-months."""
    sql = compiled_sql(metrics, (group_by,) if group_by else (), period)
    assert CARBON_RELATION in sql
    sql = sql.replace(CARBON_RELATION, f"(select * from {PLANTED_CARBON})")
    assert "iceberg" not in sql
    key = f'cast("{group_by}" as varchar)' if group_by else "'all'"
    values = " || '/' || ".join(
        f"coalesce(cast(cast(\"{m}\" as bigint) as varchar), 'null')"
        for m in metrics.split(",")
    )
    return _mcp(
        f"select array_join(array_agg(k || '=' || v order by k), ';') "
        f"from (select {key} as k, {values} as v from ({sql}))"
    )


@pytest.mark.parametrize(
    ("metric", "expected", "from_september"),
    [
        # z1 at September, z2 at September, z4 at October.
        ("bioguardia_agb_carbon_stock_mg", 20 + 200 + 1000, 20 + 200 + 1000),
        # z1 at October, z2 at August: out of a period that starts in September.
        ("bioguardia_soil_carbon_stock_mg", 4 + 8 + 16, 4 + 16),
        # z1 at September, z2 at August: not above-ground plus soil.
        ("bioguardia_total_carbon_stock_mg", 22 + 108 + 1016, 22 + 1016),
    ],
)
def test_carbon_stock_takes_the_latest_measured_month_of_planted_zones(
    metric: str, expected: int, from_september: int
) -> None:
    assert _planted(metric) == f"all={expected}"
    period = ("2026-09-01", "2026-10-31")
    assert _planted(metric, period=period) == f"all={from_september}"


@pytest.mark.parametrize(
    ("metric", "august", "september", "october"),
    [
        ("bioguardia_agb_carbon_stock_mg", 110, 720, 1000),
        ("bioguardia_soil_carbon_stock_mg", 9, 34, 20),
        ("bioguardia_total_carbon_stock_mg", 119, 554, 1016),
    ],
)
def test_carbon_stock_by_month_keeps_each_months_own_values(
    metric: str, august: int, september: int, october: int
) -> None:
    pairs = [p.split("=") for p in _planted(metric, "metric_time__month").split(";")]
    # The key may print as a date or a timestamp: keep its YYYY-MM.
    assert [(k[:7], v) for k, v in pairs] == [
        ("2026-08", str(august)),
        ("2026-09", str(september)),
        ("2026-10", str(october)),
    ]


def test_a_zone_without_a_measured_month_shows_beside_the_surveys_metric() -> None:
    metric = "bioguardia_total_carbon_stock_mg"
    assert _planted(metric, "zone") == "z1=22;z2=108;z4=1016"
    beside = _planted(f"{metric},bioguardia_canopy_surveys", "zone")
    assert beside == "z1=22/2;z2=108/2;z3=null/1;z4=1016/2"


@pytest.mark.parametrize("metric", sorted(CARBON_COLUMNS))
def test_carbon_stock_over_a_period_that_ends_in_an_unmeasured_month(
    metric: str,
) -> None:
    column = CARBON_COLUMNS[metric]
    # The latest month where a zone has a row without the value, with the value
    # one month earlier.
    case = _mcp(
        "select coalesce((select cast(p.month_start as varchar) || '|' || "
        "cast(last_day_of_month(c.month_start) as varchar) || '|' || "
        "cast(count(*) as varchar) "
        f"from {CARBON} as c join {CARBON} as p on p.zone_id = c.zone_id "
        "and p.month_start = date_add('month', -1, c.month_start) "
        f"where c.{column} is null and p.{column} is not null "
        "group by c.month_start, p.month_start "
        "order by c.month_start desc limit 1), '')"
    )
    if not case:
        pytest.skip(f"no zone is unmeasured the month after a value of {column}")
    start, end, zones = case.split("|")
    where = f"month_start between date '{start}' and date '{end}'"
    check = Check(
        "carbon_stock",
        metric,
        (),
        _latest_measured_sum(column, where),
        exact=False,
    )
    differing, rows, total = _differences(check, compiled_sql(metric, (), (start, end)))
    print(
        f"\ncarbon_stock: {metric} {start} to {end}: {zones} zones unmeasured in "
        f"the last month, reference total {total}, differing {differing}"
    )
    assert (differing, rows) == (0, 1)


def test_one_metric_runs_end_to_end_through_mf() -> None:
    # mf executes the query itself (as odp), not only compiles it.
    out = _mf(
        "query", "--quiet", "--metrics", "bioguardia_fines_brl", "--csv", "/dev/stdout"
    )
    rows = list(csv.reader(io.StringIO(out[out.index("bioguardia_fines_brl") :])))
    assert rows[0] == ["bioguardia_fines_brl"]
    expected = _mcp(f"select sum(fine_amount_brl) from {NOTICES}")
    print(f"\nmf query bioguardia_fines_brl = {rows[1][0]}; direct sum = {expected}")
    assert Decimal(rows[1][0]) == Decimal(expected)


@pytest.mark.parametrize(("table", "column", "unit"), TIME_COLUMNS)
def test_time_columns_sit_on_their_grain_inside_the_spine(
    table: str, column: str, unit: str
) -> None:
    misaligned = _mcp(
        f"select count(*) from {table} where {column} <> date_trunc('{unit}', {column})"
    )
    outside = _mcp(
        f"select count(*) from {table} where {column} < date '{SPINE_START}' "
        f"or {column} >= date_add('day', 1, date '{SPINE_END}')"
    )
    # NULL times compare as unknown above; the column must hold values at all.
    present = _mcp(f"select count({column}) from {table}")
    assert (misaligned, outside) == ("0", "0")
    if present == "0" and table in (GAUGES, DROUGHT):
        print(f"\nNOT VERIFIED BY VALUE: {table}.{column}: {NO_TELEMETRY}")
        return
    assert int(present) > 0


def test_the_time_spines_are_built_and_complete() -> None:
    days = _mcp(f"select count(*) from {SHARED}.bioguardia_time_spine_day")
    hours = _mcp(f"select count(*) from {SHARED}.bioguardia_time_spine_hour")
    expected_days = _mcp(
        f"select date_diff('day', date '{SPINE_START}', date '{SPINE_END}') + 1"
    )
    assert days == expected_days
    assert int(hours) == 24 * int(expected_days)

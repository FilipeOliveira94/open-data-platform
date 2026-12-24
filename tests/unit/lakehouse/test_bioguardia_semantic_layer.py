"""The BioGuardia semantic layer stays inside the Gold boundary (ODP-140).

``governed-metrics-mcp`` answers from these metrics, so each one is a published
number: the list is fixed here, every column a semantic model or metric reads
must be a declared, allowed column of its model, and every metric carries a
description and its grain. Values against the live marts:
``tests/integration/lakehouse/test_bioguardia_metrics_live.py``.
"""

from __future__ import annotations

import re
from pathlib import Path

import pytest
import yaml

from open_data_platform.lakehouse.gold_boundary import (
    Boundary,
    ModelColumns,
    declared_models,
    load_boundary,
)
from open_data_platform.lakehouse.semantic_layer import (
    LOADED_DAYS,
    LOADED_DAYS_CALENDAR,
    filter_references,
    identifiers,
    layer_problems,
    load_layer,
    loaded_days_problems,
    metric_marts,
    model_refs,
    parse_documents,
    semantic_files,
)

ROOT = Path(__file__).resolve().parents[3]
DBT = ROOT / "dbt"
MODELS = DBT / "models"

EXPECTED_METRICS = frozenset(
    {
        # mart_bioguardia_species_activity
        "bioguardia_acoustic_detections",
        "bioguardia_camera_trap_detections",
        "bioguardia_camera_trap_individuals",
        "bioguardia_species_richness",
        # mart_bioguardia_zone_diversity
        "bioguardia_mean_weekly_shannon_index",
        # mart_bioguardia_camera_effort
        "bioguardia_camera_days_active",
        "bioguardia_camera_images",
        "bioguardia_blank_camera_images",
        "bioguardia_blank_image_rate",
        # mart_bioguardia_camera_occupancy
        "bioguardia_occupancy_camera_days_detected",
        "bioguardia_occupancy_camera_days_active",
        "bioguardia_naive_occupancy",
        # mart_bioguardia_patrol_coverage
        "bioguardia_patrol_fixes",
        "bioguardia_patrol_minutes",
        "bioguardia_patrolled_zone_hours",
        # mart_bioguardia_export_days
        "bioguardia_export_days_landed",
        "bioguardia_export_rows_landed",
        # mart_bioguardia_alert_response
        "bioguardia_deforestation_alerts",
        "bioguardia_confirmed_deforestation_alerts",
        "bioguardia_deforestation_alert_area_ha",
        "bioguardia_mean_days_to_validation",
        "bioguardia_mean_days_to_notice",
        # mart_bioguardia_incident_lifecycle
        "bioguardia_incidents",
        "bioguardia_resolved_incidents",
        "bioguardia_mean_hours_to_resolution",
        "bioguardia_incident_area_ha",
        # mart_bioguardia_enforcement_outcomes
        "bioguardia_infraction_notices",
        "bioguardia_fines_brl",
        # mart_bioguardia_planting_survival
        "bioguardia_seedlings_checked",
        "bioguardia_surviving_seedlings",
        "bioguardia_seedling_survival_30d",
        "bioguardia_seedling_survival_90d",
        "bioguardia_seedling_survival_365d",
        # mart_bioguardia_carbon_stock
        "bioguardia_agb_carbon_stock_mg",
        "bioguardia_soil_carbon_stock_mg",
        "bioguardia_total_carbon_stock_mg",
        "bioguardia_canopy_surveys",
        "bioguardia_soil_samples",
        # mart_bioguardia_river_gauge_hours
        "bioguardia_max_river_level_cm",
        "bioguardia_flood_alerts",
        # mart_bioguardia_soil_drought
        "bioguardia_drought_zone_days",
        # mart_bioguardia_fire_detection
        "bioguardia_fires",
        "bioguardia_mean_alert_lead_over_report_minutes",
        "bioguardia_mean_alert_lead_over_hotspot_minutes",
        # mart_bioguardia_zone_fire_risk
        "bioguardia_high_fire_risk_zone_days",
    }
)

# The mart's time column and its grain: metric_time buckets by it, so a wrong
# granularity moves rows into the wrong bucket.
TIME_GRAINS = {
    "mart_bioguardia_species_activity": ("week_start", "week"),
    "mart_bioguardia_zone_diversity": ("week_start", "week"),
    "mart_bioguardia_camera_effort": ("week_start", "week"),
    "mart_bioguardia_camera_occupancy": ("week_start", "week"),
    "mart_bioguardia_patrol_coverage": ("hour_start", "hour"),
    "mart_bioguardia_export_days": ("export_date", "day"),
    "mart_bioguardia_alert_response": ("detected_on", "day"),
    "mart_bioguardia_incident_lifecycle": ("reported_day", "day"),
    "mart_bioguardia_enforcement_outcomes": ("issued_month", "month"),
    "mart_bioguardia_planting_survival": ("planted_month", "month"),
    "mart_bioguardia_carbon_stock": ("month_start", "month"),
    "mart_bioguardia_river_gauge_hours": ("hour_start", "hour"),
    "mart_bioguardia_soil_drought": ("event_day", "day"),
    "mart_bioguardia_fire_detection": ("first_signal_day", "day"),
    "mart_bioguardia_zone_fire_risk": ("event_day", "day"),
}

CARBON_STOCK_METRICS = frozenset(
    {
        "bioguardia_agb_carbon_stock_mg",
        "bioguardia_soil_carbon_stock_mg",
        "bioguardia_total_carbon_stock_mg",
    }
)

# Metrics a consumer could misread; their text must say how they aggregate.
REQUIRED_PHRASES = {
    "bioguardia_mean_weekly_shannon_index": "mean of weekly per-zone-method values",
    "bioguardia_agb_carbon_stock_mg": "latest measured month per zone",
    "bioguardia_soil_carbon_stock_mg": "latest measured month per zone",
    "bioguardia_total_carbon_stock_mg": "latest measured month per zone",
    "bioguardia_seedlings_checked": "check_day",
    "bioguardia_surviving_seedlings": "check_day",
    "bioguardia_occupancy_camera_days_active": "species",
    "bioguardia_naive_occupancy": "species",
}


@pytest.fixture(scope="module")
def boundary() -> Boundary:
    return load_boundary(DBT)


@pytest.fixture(scope="module")
def declared() -> dict[str, ModelColumns]:
    return declared_models(MODELS)


# --- the repository -------------------------------------------------------


def test_the_metrics_are_the_expected_list() -> None:
    assert set(load_layer(MODELS).metrics) == EXPECTED_METRICS


def test_the_semantic_layer_has_no_problem(
    boundary: Boundary, declared: dict[str, ModelColumns]
) -> None:
    layer = load_layer(MODELS)
    assert layer_problems(layer, declared, boundary, metric_marts(MODELS)) == []


def test_every_metric_mart_is_listed_with_its_time_grain() -> None:
    assert metric_marts(MODELS) == set(TIME_GRAINS)


def test_each_mart_aggregates_on_its_time_column_at_its_grain() -> None:
    layer = load_layer(MODELS)
    by_model = {m.model: m for m in layer.semantic_models.values()}
    for mart, (column, grain) in TIME_GRAINS.items():
        model = by_model[mart]
        assert model.agg_time_dimension == column, mart
        assert model.time_granularity[column] == grain, mart


def test_metrics_that_could_be_misread_say_how_they_aggregate() -> None:
    metrics = load_layer(MODELS).metrics
    for name, phrase in REQUIRED_PHRASES.items():
        text = f"{metrics[name].description} {metrics[name].grain}"
        assert phrase in text, name


def test_every_semi_additive_metric_skips_unmeasured_periods() -> None:
    # non_additive_dimension picks each zone's latest row, NULL or not (ODP-190):
    # the metric must filter on "<its measure's column> is not null".
    models: list[dict] = []
    metrics: list[dict] = []
    for path in semantic_files(MODELS):
        document = yaml.safe_load(path.read_text(encoding="utf-8"))
        models += document.get("semantic_models") or []
        metrics += document.get("metrics") or []
    wanted: dict[str, str] = {}  # semi-additive measure -> filter it needs
    for model in models:
        names = {d.get("expr"): d["name"] for d in model.get("dimensions") or ()}
        for measure in model.get("measures") or ():
            if "non_additive_dimension" in measure:
                assert measure["non_additive_dimension"] == {
                    "name": "month_start",
                    "window_choice": "max",
                    "window_groupings": ["zone"],
                }, measure["name"]
                flag = names.get(f"{measure['expr']} is not null")
                reference = f"{model['primary_entity']}__{flag}"
                wanted[measure["name"]] = f"{{{{ Dimension('{reference}') }}}} = true"
    checked = set()
    for metric in metrics:
        measure = metric["type_params"].get("measure")
        if measure in wanted:
            found = (metric.get("filter") or "").strip()
            assert found == wanted[measure], metric["name"]
            checked.add(metric["name"])
    assert checked == CARBON_STOCK_METRICS


@pytest.mark.parametrize("name", sorted(CARBON_STOCK_METRICS))
def test_carbon_stock_metrics_state_the_measured_month_rule(name: str) -> None:
    metric = load_layer(MODELS).metrics[name]
    for phrase in (
        "latest measured month per zone",
        "no age limit",
    ):
        assert phrase in metric.description, phrase
        assert phrase in metric.grain, phrase
    assert "no measured month in the period adds nothing" in metric.description
    assert "need not add up to the total" in metric.grain


def test_every_metric_of_a_mart_with_provisional_days_leaves_them_out(
    declared: dict[str, ModelColumns],
) -> None:
    # ODP-204: a provisional day may be unfinished, and the record of loaded
    # days never names it.
    models: list[dict] = []
    metrics: list[dict] = []
    for path in semantic_files(MODELS):
        document = yaml.safe_load(path.read_text(encoding="utf-8"))
        models += document.get("semantic_models") or []
        metrics += document.get("metrics") or []
    wanted: dict[str, str] = {}  # measure -> the filter its metrics need
    for model in models:
        [mart] = model_refs("{{ " + model["model"] + " }}")
        if "provisional" in declared[mart].declared:
            entity = model["primary_entity"]
            for measure in model["measures"]:
                wanted[measure["name"]] = (
                    f"{{{{ Dimension('{entity}__provisional') }}}} = false"
                )
    checked = set()
    for metric in metrics:
        measure = metric["type_params"].get("measure")
        if measure in wanted:
            terms = re.split(r"\s+and\s+", (metric.get("filter") or "").strip())
            assert wanted[measure] in terms, metric["name"]
            assert "rovisional days" in metric["description"], metric["name"]
            checked.add(measure)
    assert checked == set(wanted)
    assert {
        "river_gauge_max_level_cm",
        "river_gauge_flood_alerts",
        "soil_drought_zone_days",
    } <= checked


def test_only_the_zones_dimension_reads_the_zone_code() -> None:
    # Two zones may share a code (ODP-200): a mart that groups by it adds them.
    readers = {
        path.stem
        for path in MODELS.rglob("*.sql")
        if "zone_code" in re.sub(r"--[^\n]*", "", path.read_text(encoding="utf-8"))
    }
    assert readers == {"dim_bioguardia_zones"}


# --- the record of loaded days (ODP-201) -----------------------------------


def _refs(name: str) -> set[str]:
    [path] = MODELS.rglob(f"{name}.sql")
    return model_refs(path.read_text(encoding="utf-8"))


def test_the_loaded_days_record_waits_for_every_model_behind_a_metric() -> None:
    assert loaded_days_problems(load_layer(MODELS), _refs(LOADED_DAYS)) == []


def test_the_as_of_metric_reads_the_loaded_days_record() -> None:
    layer = load_layer(MODELS)
    [measure] = layer.metrics["bioguardia_export_days_landed"].measures
    [model] = [m for m in layer.semantic_models.values() if measure in m.measures]
    assert model.model == LOADED_DAYS


def test_no_model_reads_the_loaded_days_record() -> None:
    # A build writes it last: a model that needs the days reads the calendar.
    readers = {
        path.stem
        for path in MODELS.rglob("*.sql")
        if LOADED_DAYS in model_refs(path.read_text(encoding="utf-8"))
    }
    assert readers == set()


def test_a_model_behind_a_metric_that_the_record_does_not_wait_for_is_caught() -> None:
    layer = _layer(_semantic())
    assert loaded_days_problems(layer, {LOADED_DAYS_CALENDAR}) == [
        "mart_x: behind a metric, but mart_bioguardia_export_days does not wait for it"
    ]


def test_a_record_that_waits_for_a_model_behind_no_metric_is_caught() -> None:
    refs = {LOADED_DAYS_CALENDAR, "mart_x", "fct_y"}
    assert loaded_days_problems(_layer(_semantic()), refs) == [
        "fct_y: mart_bioguardia_export_days waits for it, but no metric reads it"
    ]


def test_a_record_that_does_not_read_the_calendar_is_caught() -> None:
    assert loaded_days_problems(_layer(_semantic()), {"mart_x"}) == [
        "mart_bioguardia_export_days does not read gold_bioguardia_export_days"
    ]


def test_model_refs_reads_code_and_depends_on_lines_only() -> None:
    sql = (
        "-- depends_on: {{ ref('a') }}\n"
        "-- see ref('b')\n"
        "{# -- depends_on: {{ ref('c') }} #}\n"
        'select 1 from {{ ref("d") }}\n'
        "{% set e = ref('e') %}{{ keys_differ('f', ref('g')) }}\n"
    )
    assert model_refs(sql) == {"a", "d", "e", "g"}


def test_reconciliation_marts_need_no_semantic_model() -> None:
    assert not any(
        "reconciliation" in m or "export_control" in m for m in metric_marts(MODELS)
    )


# --- the checks, with planted problems ------------------------------------

MART = ModelColumns(
    name="mart_x",
    declared=("zone_id", "week_start", "detection_count", "status", "patrol_id"),
    exact=True,
    boundary_tested=True,
)


def _layer(semantic: dict, metrics: list[dict] | None = None) -> object:
    return parse_documents([{"semantic_models": [semantic], "metrics": metrics or []}])


def _semantic(**overrides: object) -> dict:
    base: dict = {
        "name": "sm_x",
        "description": "A mart.",
        "model": "ref('mart_x')",
        "primary_entity": "x",
        "defaults": {"agg_time_dimension": "week_start"},
        "entities": [{"name": "zone", "type": "foreign", "expr": "zone_id"}],
        "dimensions": [
            {
                "name": "week_start",
                "type": "time",
                "type_params": {"time_granularity": "week"},
            },
            {"name": "status", "type": "categorical"},
        ],
        "measures": [{"name": "x_detections", "agg": "sum", "expr": "detection_count"}],
    }
    base.update(overrides)
    return base


def _metric(**overrides: object) -> dict:
    base: dict = {
        "name": "m_x",
        "description": "Detections.",
        "type": "simple",
        "type_params": {"measure": "x_detections"},
        "config": {"meta": {"grain": "zone, week"}},
    }
    base.update(overrides)
    return base


def _problems(
    layer: object, boundary: Boundary, marts: set[str] | None = None
) -> list[str]:
    return layer_problems(layer, {"mart_x": MART}, boundary, marts or {"mart_x"})  # type: ignore[arg-type]


def test_a_clean_semantic_model_has_no_problem(boundary: Boundary) -> None:
    assert _problems(_layer(_semantic(), [_metric()]), boundary) == []


@pytest.mark.parametrize(
    ("part", "semantic"),
    [
        (
            "measure",
            {
                "measures": [
                    {"name": "x_m", "agg": "count_distinct", "expr": "patrol_id"}
                ]
            },
        ),
        (
            "measure",
            {
                "measures": [
                    {
                        "name": "x_m",
                        "agg": "sum",
                        "expr": "case when patrol_id is null then 0 else 1 end",
                    }
                ]
            },
        ),
        (
            "dimension",
            {
                "dimensions": [
                    {
                        "name": "week_start",
                        "type": "time",
                        "type_params": {"time_granularity": "week"},
                    },
                    {"name": "patrol_id", "type": "categorical"},
                ]
            },
        ),
        (
            "entity",
            {"entities": [{"name": "patrol", "type": "foreign", "expr": "patrol_id"}]},
        ),
    ],
)
def test_a_forbidden_column_in_any_part_is_caught(
    boundary: Boundary, part: str, semantic: dict
) -> None:
    problems = _problems(_layer(_semantic(**semantic)), boundary)
    assert any(
        f"{part}" in p and "forbidden column patrol_id" in p for p in problems
    ), problems


def test_a_forbidden_column_in_a_metric_filter_is_caught(boundary: Boundary) -> None:
    semantic = _semantic(
        dimensions=[
            {
                "name": "week_start",
                "type": "time",
                "type_params": {"time_granularity": "week"},
            },
            {"name": "patrol", "type": "categorical", "expr": "patrol_id"},
        ]
    )
    metric = _metric(filter="{{ Dimension('x__patrol') }} = 'p'")
    problems = _problems(_layer(semantic, [metric]), boundary)
    assert "metric m_x: filter uses forbidden column patrol_id" in problems


def test_an_undeclared_column_is_caught(boundary: Boundary) -> None:
    semantic = _semantic(
        measures=[{"name": "x_m", "agg": "sum", "expr": "cast(secret_value as double)"}]
    )
    problems = _problems(_layer(semantic), boundary)
    assert any("uses secret_value, not a declared column" in p for p in problems), (
        problems
    )


def test_a_filter_with_a_bare_column_is_caught(boundary: Boundary) -> None:
    problems = _problems(
        _layer(_semantic(), [_metric(filter="patrol_id = 'p'")]), boundary
    )
    assert "metric m_x: filter word patrol_id outside a Dimension call" in problems


def test_a_filter_on_an_unknown_dimension_is_caught(boundary: Boundary) -> None:
    metric = _metric(filter="{{ Dimension('x__nope') }} = 1")
    problems = _problems(_layer(_semantic(), [metric]), boundary)
    assert "metric m_x: filter dimension x__nope does not resolve" in problems


def test_a_metric_without_description_or_grain_is_caught(boundary: Boundary) -> None:
    metric = _metric(description=" ", config={})
    problems = _problems(_layer(_semantic(), [metric]), boundary)
    assert "metric m_x: no description" in problems
    assert "metric m_x: no config.meta.grain" in problems


def test_a_semantic_model_without_description_is_caught(boundary: Boundary) -> None:
    problems = _problems(_layer(_semantic(description="")), boundary)
    assert "semantic model sm_x: no description" in problems


def test_unresolved_references_are_caught(boundary: Boundary) -> None:
    metrics = [
        _metric(type_params={"measure": "nope"}),
        _metric(
            name="r",
            type="ratio",
            type_params={"numerator": "m_x", "denominator": "gone"},
        ),
    ]
    problems = _problems(_layer(_semantic(), metrics), boundary)
    assert "metric m_x: measure nope is not defined" in problems
    assert "metric r: input metric gone is not defined" in problems


def test_a_metric_type_the_check_does_not_read_is_refused(boundary: Boundary) -> None:
    metric = _metric(
        name="d",
        type="derived",
        type_params={"expr": "patrol_id * 2", "metrics": ["m_x"]},
    )
    problems = _problems(_layer(_semantic(), [_metric(), metric]), boundary)
    assert "metric d: type derived is not checked here" in problems


def test_a_mart_without_semantic_model_is_caught(boundary: Boundary) -> None:
    problems = _problems(_layer(_semantic()), boundary, {"mart_x", "mart_y"})
    assert "mart_y: no semantic model" in problems


def test_a_semantic_model_on_a_non_gold_model_is_caught(boundary: Boundary) -> None:
    problems = _problems(_layer(_semantic(model="ref('silver_thing')")), boundary)
    assert (
        "semantic model sm_x: silver_thing is not a BioGuardia Gold model" in problems
    )


def test_a_time_dimension_without_granularity_is_caught(boundary: Boundary) -> None:
    semantic = _semantic(dimensions=[{"name": "week_start", "type": "time"}])
    problems = _problems(_layer(semantic), boundary)
    assert any(
        "time dimension week_start without time_granularity" in p for p in problems
    )


def test_a_bad_non_additive_dimension_is_caught(boundary: Boundary) -> None:
    measure = {
        "name": "x_m",
        "agg": "sum",
        "expr": "detection_count",
        "non_additive_dimension": {
            "name": "status",
            "window_choice": "max",
            "window_groupings": ["reserve"],
        },
    }
    problems = _problems(_layer(_semantic(measures=[measure])), boundary)
    assert any("non_additive_dimension is not a time dimension" in p for p in problems)
    assert any("window grouping reserve is not an entity" in p for p in problems)


def test_identifiers_skip_literals_numbers_and_sql_words() -> None:
    assert identifiers("case when drop_landed then 1 else 0 end") == ["drop_landed"]
    assert identifiers("status = 'zone_id' and 2 > 1") == ["status"]


def test_filter_calls_are_read() -> None:
    refs, problems = filter_references(
        "{{ Dimension('a__b') }} = 90 "
        "and {{ TimeDimension('a__t', 'day') }} is not null"
    )
    assert refs == [("Dimension", "a__b"), ("TimeDimension", "a__t")]
    assert problems == []


def test_the_semantic_files_are_plain_yaml() -> None:
    # dbt reads them with Jinja in filters only; a YAML anchor or tag would
    # hide a column from this check.
    for path in MODELS.glob("bioguardia_*/semantic.yml"):
        text = path.read_text(encoding="utf-8")
        assert "&" not in text.replace("&&", "") and "!!" not in text, path.name
        assert yaml.safe_load(text)

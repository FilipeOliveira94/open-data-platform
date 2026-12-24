"""Wildfire Gold (ODP-102): what the dbt unit tests cannot see.

The SQL itself runs on Trino (dbt unit tests, reconciliation, the live check).
These checks tie it to the generator's alert types and to the shared rules.
"""

from __future__ import annotations

import importlib.util
import re
import sys
from pathlib import Path
from types import ModuleType, SimpleNamespace

import pytest
import yaml
from dbt_macros import Dbt, Relation, node

ROOT = Path(__file__).resolve().parents[3]
DBT = ROOT / "dbt"
MACROS = (DBT / "macros" / "bioguardia_wildfire.sql").read_text(encoding="utf-8")
FOLDER = DBT / "models" / "bioguardia_wildfire"
MODELS = {p.stem: p.read_text(encoding="utf-8") for p in FOLDER.glob("*.sql")}
FLEET = ROOT / "src/open_data_platform/simulators/bioguardia/fleet.py"


def _code(sql: str) -> str:
    """SQL without its `--` and Jinja comments."""
    return re.sub(r"--[^\n]*", "", re.sub(r"\{#.*?#\}", "", sql, flags=re.S))


def test_the_folder_holds_the_two_marts_and_their_findings() -> None:
    assert set(MODELS) == {
        "mart_bioguardia_fire_detection",
        "mart_bioguardia_zone_fire_risk",
        "fct_bioguardia_wildfire_quality_findings",
    }


def test_alerts_take_the_as_of_zone_behind_the_scd2_guard() -> None:
    assert "bioguardia_device_as_of('d', 'x', 'event_day')" in MACROS
    assert "cross join {{ bioguardia_devices_scd2_ready() }} as ready" in MACROS
    assert "where ready.ok" in MACROS


def test_the_fire_alert_types_are_the_ones_a_generated_fire_raises() -> None:
    (listed,) = re.findall(r"alert_type in \(([^)]*)\)", MACROS)
    types = set(re.findall(r"'(\w+)'", listed))
    assert types == {"smoke_alarm", "heat_spike"}
    fleet = FLEET.read_text(encoding="utf-8")
    assert all(f'"{name}"' in fleet for name in types)


@pytest.mark.parametrize("name", sorted(MODELS))
def test_a_telemetry_table_reaches_a_model_only_through_the_macros(name: str) -> None:
    # The table can be absent or unchecked; the macros ask before they name it.
    code = _code(MODELS[name])
    reads = re.findall(r"(\w+)\(source\('silver_telemetry_marts'", code)
    assert len(reads) == code.count("silver_telemetry_marts") > 0
    assert set(reads) <= {"bioguardia_fire_alerts", "bioguardia_fire_weather_hours"}
    assert MACROS.count("{%- if bioguardia_telemetry_readable() %}") == 2


@pytest.mark.parametrize("name", sorted(MODELS))
def test_a_model_uses_zone_ids_never_codes(name: str) -> None:
    assert "zone_code" not in _code(MODELS[name])  # A code can repeat (ODP-200).


@pytest.mark.parametrize("name", sorted(MODELS))
def test_a_model_reads_a_batch_table_so_every_ops_drop_builds_it(name: str) -> None:
    # Telemetry Silver opens no Gold mark (ODP-199).
    assert "source('silver', 'bioguardia_ops__fire_hotspots')" in _code(MODELS[name])


@pytest.mark.parametrize("name", sorted(MODELS))
def test_a_model_reads_the_calendar_never_the_record(name: str) -> None:
    assert "ref('gold_bioguardia_export_days')" in _code(MODELS[name])
    assert "ref('mart_bioguardia_export_days')" not in MODELS[name]


def test_a_held_build_writes_nothing_and_another_replaces_the_whole_table() -> None:
    target = {"target_relation": Relation("gold", "mart")}
    source = {"temp_relation": Relation("gold", "mart__dbt_tmp")}
    columns = [
        SimpleNamespace(name=name, data_type="varchar")
        for name in ("fire_id", "zone_id")
    ]
    arguments = {**target, **source, "unique_key": ["fire_id"], "dest_columns": columns}
    model = SimpleNamespace(**node(telemetry_evidence="true"))
    unchecked = {
        "bioguardia_stream_checked": False,
        "bioguardia_telemetry_tables": "ready",
    }
    held = Dbt(dbt_vars=unchecked, model=model)
    assert "merge" not in str(held.get_incremental_replace_table_sql(arguments))
    good = Dbt(dbt_vars={"bioguardia_telemetry_tables": "ready"}, model=model)
    merge = str(good.get_incremental_replace_table_sql(arguments))
    assert merge.count("merge into") == 1
    assert re.search(r"where true\s+and not exists \(", merge)


def test_the_limits_are_the_approved_ones() -> None:
    project = yaml.safe_load((DBT / "dbt_project.yml").read_text(encoding="utf-8"))
    limits = {k: v for k, v in project["vars"].items() if "bioguardia_fire_" in k}
    # Filipe, 2026-12-23. A change moves published risk levels and fires.
    assert limits == {
        "bioguardia_fire_gap_hours": 10,
        "bioguardia_fire_smoke_ppm": 100,
        "bioguardia_fire_heat_c": 35,
        "bioguardia_fire_wind_ms": 8,
    }


# --- live-check helpers ------------------------------------------------------


def _script(path: str) -> ModuleType:
    spec = importlib.util.spec_from_file_location(Path(path).stem, ROOT / path)
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module  # dataclasses look their module up
    spec.loader.exec_module(module)
    return module


def test_the_fires_comparator_names_days_and_fields_never_a_zone() -> None:
    compare = _script("scripts/odp_102_fires_compare.py")
    noon = 1795878000  # 2026-11-28 12:00 local
    fire = ("PLANTED-ZONE", (noon, noon + 60, None), (2, 1, 0))
    assert compare.differences([fire], [fire]) == []
    late = ("PLANTED-ZONE", (noon + 1, noon + 60, None), (1, 1, 0))
    assert compare.differences([fire], [late]) == [
        "2026-11-28: a fire differs in first_alert_at, alert_count"
    ]
    # A fire split in two, and one with no row.
    assert len(compare.differences([fire], [late, late])) == 2
    [missing] = compare.differences([fire], [])
    [extra] = compare.differences([], [fire])
    assert "has no row" in missing
    assert "no generated fire" in extra
    assert "PLANTED" not in missing + extra


def test_the_build_cost_reads_the_statements_that_write_one_table() -> None:
    cost = _script("scripts/lib/trino_build_cost.py")
    sql = cost.writes_sql("gold.mart", "2026-12-23T10:00:00Z")
    named = re.findall(r"strpos\(query, '([^']+)'\) > 0", sql)
    assert named == ['"gold"."mart"', '"gold"."mart__dbt_tmp']
    # An incremental build reads Silver in the first statement, not the MERGE.
    for statement in (
        '/* {"app": "dbt"} */\n  create table "iceberg"."gold"."mart__dbt_tmp" as (',
        '/* {"app": "dbt"} */\n  create table "iceberg"."gold"."mart" as (',
        'create or replace table "iceberg"."gold"."mart" as (',
        'MERGE INTO "iceberg"."gold"."mart" as dbt_internal_dest',
    ):
        assert re.match(cost.WRITES, statement), statement
        assert any(name in statement for name in named), statement
    assert not re.match(cost.WRITES, 'select 1 from "gold"."mart"')
    for table, since in (
        ("gold.mart' or 'a", "2026-12-23T10:00:00Z"),
        ("gold.mart", "2026-12-23T10:00:00"),
        ("gold.mart", "now') or ('"),
    ):
        with pytest.raises(ValueError, match="schema.table|time zone|isoformat"):
            cost.writes_sql(table, since)


def test_the_build_cost_prints_no_query_text() -> None:
    cost = _script("scripts/lib/trino_build_cost.py")
    line = cost.summary(
        {
            "query": "PLANTED-SQL",
            "updateType": "CREATE TABLE",
            "state": "FINISHED",
            "queryStats": {
                "elapsedTime": "1.50s",
                "peakUserMemoryReservation": "10B",
                "peakTotalMemoryReservation": "20B",
                "physicalInputPositions": 7,
            },
        }
    )
    assert line == (
        "CREATE_TABLE FINISHED elapsed=1.50s peak_user_memory=10B "
        "peak_total_memory=20B input_rows=7"
    )

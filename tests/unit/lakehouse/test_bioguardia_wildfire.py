"""Wildfire Gold (ODP-102): what the dbt unit tests cannot see.

The SQL itself runs on Trino (dbt unit tests, reconciliation, the live check).
These checks tie it to the generator's alert types and to the shared rules.
"""

from __future__ import annotations

import re
from pathlib import Path

import pytest
import yaml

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
def test_a_model_uses_zone_ids_and_no_telemetry_table_directly(name: str) -> None:
    # A zone code can repeat (ODP-200), and a telemetry table can be absent or
    # unchecked: only the macros that ask first may name one.
    code = _code(MODELS[name])
    assert "zone_code" not in code
    assert "silver_telemetry" not in code


@pytest.mark.parametrize("name", sorted(MODELS))
def test_a_model_reads_a_batch_table_so_every_ops_drop_builds_it(name: str) -> None:
    # Telemetry Silver opens no Gold mark (ODP-199).
    assert "source('silver', 'bioguardia_ops__fire_hotspots')" in _code(MODELS[name])


@pytest.mark.parametrize("name", sorted(MODELS))
def test_a_model_reads_the_calendar_never_the_record(name: str) -> None:
    assert "ref('gold_bioguardia_export_days')" in _code(MODELS[name])
    assert "ref('mart_bioguardia_export_days')" not in MODELS[name]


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

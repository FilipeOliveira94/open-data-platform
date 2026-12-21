"""The device marts take the as-of zone of the devices Type 2 table (ODP-175).

The SQL runs only on Trino (dbt unit tests, the guard control and the live
check). These checks pin the macro's predicate, its offset and its input
rule, and keep every device mart on it and on its guard.
"""

from __future__ import annotations

import re
from datetime import timedelta
from pathlib import Path
from types import SimpleNamespace

import pytest

from open_data_platform.lakehouse.silver import drops, scd2

# jinja2 ships with the airflow group (dbt renders the same macros on Trino).
jinja2 = pytest.importorskip("jinja2", reason="uv group 'airflow' is not installed")

ROOT = Path(__file__).resolve().parents[3]
MACROS = ROOT / "dbt" / "macros" / "bioguardia.sql"
MODELS = ROOT / "dbt" / "models"
DEVICE_MARTS = (
    "mart_bioguardia_species_activity",
    "mart_bioguardia_camera_effort",
    "mart_bioguardia_camera_occupancy",
)
_SNAPSHOT = re.compile(r"source\('silver',\s*'bioguardia_ops__devices'\)")


class _CompilerError(Exception):
    pass


def _raise(message: str) -> None:
    raise _CompilerError(message)


def _render(call: str) -> str:
    env = jinja2.Environment(undefined=jinja2.StrictUndefined)
    env.globals.update(
        modules=SimpleNamespace(re=re),
        exceptions=SimpleNamespace(raise_compiler_error=_raise),
    )
    # The macro definitions render as blank lines before the call's output.
    return env.from_string(MACROS.read_text(encoding="utf-8") + call).render().strip()


def _model(name: str) -> str:
    (path,) = MODELS.rglob(f"{name}.sql")
    return path.read_text(encoding="utf-8")


def test_the_predicate_is_the_version_at_the_end_of_the_local_day() -> None:
    midnight = (
        "with_timezone(cast(x.event_day + interval '1' day as timestamp(6)), '-03:00')"
    )
    assert _render("{{ bioguardia_device_as_of('d', 'x', 'event_day') }}") == (
        f"d.device_id = x.device_id AND d.valid_from < {midnight} "
        f"AND (d.valid_to IS NULL OR d.valid_to >= {midnight})"
    )


def test_the_day_ends_at_the_offset_of_event_days_and_type_2_windows() -> None:
    rendered = _render("{{ bioguardia_device_as_of('d', 'x', 'event_day') }}")
    assert rendered.count(f"'{drops.LOCAL_OFFSET}'") == 2
    assert scd2.LOCAL.utcoffset(None) == timedelta(hours=-3)
    assert drops.LOCAL_OFFSET == "-03:00"


@pytest.mark.parametrize(
    "args",
    [
        ("d", "x", "event_day; drop table t"),
        ("d", "x'", "event_day"),
        ("D", "x", "event_day"),
        ("d", "x", ""),
    ],
)
def test_the_predicate_takes_identifiers_only(args: tuple[str, str, str]) -> None:
    call = "{{ bioguardia_device_as_of(%r, %r, %r) }}" % args  # noqa: UP031
    with pytest.raises(_CompilerError, match="lower-case identifiers"):
        _render(call)


def test_no_bioguardia_model_reads_the_devices_snapshot() -> None:
    """A zone never comes from the snapshot; a depends_on line may name it.

    The biodiversity findings keep it as a selection parent for the devices
    quarantine sidecars (ODP-147).
    """
    for path in MODELS.glob("bioguardia_*/*.sql"):
        for line in path.read_text(encoding="utf-8").splitlines():
            if _SNAPSHOT.search(line):
                assert line.startswith("-- depends_on: "), (path.name, line)


@pytest.mark.parametrize("name", DEVICE_MARTS)
def test_every_device_mart_joins_the_as_of_version_behind_its_guard(
    name: str,
) -> None:
    text = _model(name)
    assert "source('silver_scd2', 'bioguardia_ops__devices_scd2')" in text
    assert "bioguardia_device_as_of('d', 'x', 'event_day')" in text
    assert "cross join {{ bioguardia_devices_scd2_ready() }} as ready" in text
    assert "where ready.ok" in text


def test_the_guard_message_names_tables_only() -> None:
    text = MACROS.read_text(encoding="utf-8")
    (message,) = re.findall(r"fail\('([^']*)'\)", text)
    assert "{{" not in message
    assert "silver.bioguardia_ops__devices_scd2" in message


def test_the_guard_watermark_counts_the_table_written_executions() -> None:
    """ODP-173's watermark: audit `applied` rows and `_written_execution`."""
    text = MACROS.read_text(encoding="utf-8")
    call = re.search(r"bioguardia_devices_scd2_behind\((.*?)\) \}\}", text, re.S)
    assert call is not None
    sources = re.findall(r"source\('(\w+)', '(\w+)'\)", call.group(1))
    assert sources == [
        ("silver", "bioguardia_ops__export_manifest"),
        ("silver_audit", "scd2_applied"),
        ("silver_scd2", "bioguardia_ops__devices_scd2"),
    ]
    assert "select distinct _written_execution" in text

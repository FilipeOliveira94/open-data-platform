"""The ODP-99 live reference compares every hour exactly once."""

from __future__ import annotations

import importlib.util
import sqlite3
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[3]
LOW = datetime(2026, 12, 21, 5, tzinfo=UTC)


@pytest.fixture(scope="module")
def reference():
    name = "odp_99_telemetry_reference"
    path = ROOT / "scripts" / f"{name}.py"
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module  # dataclasses look their module up
    try:
        spec.loader.exec_module(module)
        yield module
    finally:
        del sys.modules[name]


def _times_selected(reference, parts, hour: str | None) -> int:
    """In how many slices the hour is: the slices' own SQL, on SQLite with
    ISO text for timestamps."""
    db = sqlite3.connect(":memory:")
    db.create_function("from_iso8601_timestamp", 1, lambda text: text)
    db.execute("CREATE TABLE t (h TEXT)")
    db.execute("INSERT INTO t VALUES (?)", (hour,))
    total = 0
    for part in parts:
        where = reference._hours("h", part).replace(
            "TIMESTAMP '2001-01-01 00:00:00 UTC'", "'2001-01-01T00:00:00+00:00'"
        )
        total += db.execute(f"SELECT count(*) FROM t WHERE {where}").fetchone()[0]
    return total


@pytest.mark.parametrize("held", [0, 7, 8, 28])
@pytest.mark.parametrize("size", [1, 8, 48])
def test_every_hour_is_in_exactly_one_slice(reference, held, size):
    parts = reference.slices(None, LOW, LOW + timedelta(hours=held), size)
    hours: list[str | None] = [None, "2000-01-01T00:00:00+00:00"]
    # Hours outside the held range too: the ends are open.
    hours += [(LOW + timedelta(hours=h)).isoformat() for h in range(-30, held + 30)]
    assert {h: _times_selected(reference, parts, h) for h in hours} == dict.fromkeys(
        hours, 1
    )


def test_from_drops_only_the_hours_before_it(reference):
    since = (LOW + timedelta(hours=3)).isoformat()
    parts = reference.slices(since, LOW, LOW + timedelta(hours=28), 8)
    assert _times_selected(reference, parts, None) == 1
    assert _times_selected(reference, parts, "2000-01-01T00:00:00+00:00") == 1
    for hour in range(40):
        got = _times_selected(
            reference, parts, (LOW + timedelta(hours=hour)).isoformat()
        )
        assert got == (hour >= 3)


def test_every_silver_table_is_compared_at_its_own_snapshot(reference):
    snapshots = {"readings": 11, "health": 12, "alerts": 14, "devices": 13}
    part = reference.slices(None, LOW, LOW, 8)[0]
    found = dict(reference.checks(snapshots, part))
    assert set(found) == set(reference.r.COLUMNS)
    for stream, snapshot in (("readings", 11), ("health", 12), ("alerts", 14)):
        bronze = f"{reference.r.bronze_table(stream)} FOR VERSION AS OF {snapshot}"
        assert bronze in found[stream]
        assert bronze in found[f"{stream}_quarantine"]
    # A run from before ODP-203 read no alerts: the rest is still compared.
    before = dict(reference.checks(snapshots | {"alerts": None}, part))
    assert set(found) - set(before) == {"alerts", "alerts_quarantine"}


def test_rows_without_event_time_do_not_count_as_a_difference(reference):
    """A side may be a UNION ALL, which binds like EXCEPT ALL."""
    sql = reference._both_ways("SELECT 1 UNION ALL SELECT 2", "SELECT 2")
    assert "((SELECT 1 UNION ALL SELECT 2) EXCEPT ALL (SELECT 2))" in sql
    assert "((SELECT 2) EXCEPT ALL (SELECT 1 UNION ALL SELECT 2))" in sql

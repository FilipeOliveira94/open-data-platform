"""The ODP-203 build-mode measurement picks the mode by Filipe's rule.

Throwaway, like the script it tests: deleted once the measurement is recorded.
"""

from __future__ import annotations

import importlib.util
import re
import sys
from datetime import date
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[3]
FIRST, LAST = date(2026, 11, 26), date(2026, 12, 1)


@pytest.fixture(scope="module")
def script():
    name = "odp_203_build_mode"
    spec = importlib.util.spec_from_file_location(name, ROOT / "scripts" / f"{name}.py")
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module  # dataclasses look their module up
    try:
        spec.loader.exec_module(module)
        yield module
    finally:
        del sys.modules[name]


def test_the_projection_recovers_a_known_cost(script):
    # 2 s to start plus 0.01 s per day at scale 0.1: 3,650 such days in a year.
    one = script.Round(all_days=2.06, half=2.03)
    assert script.project(one, 6, 3, 0.1) == pytest.approx(2 + 36.5)


def test_a_cost_that_does_not_grow_has_no_projection(script):
    assert script.project(script.Round(2.0, 2.0), 6, 3, 0.1) is None
    assert script.project(script.Round(1.9, 2.0), 6, 3, 0.1) is None


@pytest.mark.parametrize(
    ("projections", "expected"),
    [
        ([61.0, 90.0], "incremental"),
        ([20.0, 61.0], "incremental"),  # both sides
        ([60.0], "incremental"),  # close
        ([20.0, 48.1], "incremental"),  # one round close
        ([20.0, None], "incremental"),  # noise
        ([], "incremental"),  # missing
        ([20.0, 48.0], "whole"),
    ],
)
def test_the_mode_is_whole_only_when_clearly_below_the_limit(
    script, projections, expected
):
    assert script.mode(projections)[0] == expected


def test_a_busy_machine_never_gives_whole(script):
    # Load on the half range alone makes a round look cheaper than it is.
    quiet = script.project(script.Round(all_days=2.06, half=2.03), 6, 3, 0.1)
    loaded = script.project(script.Round(all_days=2.06, half=2.05), 6, 3, 0.1)
    assert loaded < quiet
    assert script.mode([20.0, 30.0], busy=True)[0] == "incremental"


@pytest.fixture
def now(script, monkeypatch):
    """A clock that only a sleep moves."""
    now = [0.0]
    monkeypatch.setattr(script.clock, "monotonic", lambda: now[0])
    monkeypatch.setattr(script.clock, "sleep", lambda s: now.__setitem__(0, now[0] + s))
    return now


def test_the_wait_for_a_quiet_machine_ends(script, monkeypatch, now):
    monkeypatch.setattr(script, "load", lambda: 1000.0)
    assert script.wait_for_quiet(60) == 1000.0
    assert now[0] == 60
    monkeypatch.setattr(script, "load", lambda: 0.0)
    assert script.wait_for_quiet(60) == 0.0
    assert now[0] == 60


def test_every_mart_reads_whole_local_days(script):
    for mart in script.MARTS:
        sql = script.select(mart, FIRST, LAST)
        assert "TIMESTAMP '2026-11-26 03:00:00 UTC'" in sql
        assert "event_hour < TIMESTAMP '2026-12-02 03:00:00 UTC'" in sql
        assert "{" not in sql
    assert "BETWEEN DATE '2026-11-26' AND DATE '2026-12-01'" in script.select(
        "zone_fire_risk", FIRST, LAST
    )


class FakeTrino:
    """Answers the script's statements; ``rows`` is what each table holds and
    ``lost`` how many builds Trino no longer lists."""

    def __init__(self, rows: int = 10, lost: int = 0) -> None:
        self.rows, self.lost, self.sent = rows, lost, []

    def __call__(self, sql: str) -> list[list[str]]:
        answers = []
        for one in sql.split(";\n"):
            self.sent.append(one)
            if rows := re.match(r"SELECT 'rows', '(\w+)', '(\d+)'", one):
                answers.append(["rows", *rows.groups(), str(self.rows)])
            elif "system.runtime.queries" in one:
                run = re.search(r"odp203-\w+", one)[0]
                # What split_part reads from the text of each build.
                tags = [
                    s.split("/")[2:4]
                    for s in self.sent
                    if s.startswith("CREATE TABLE") and run in s
                ]
                answers += [["ms", *tag, "1500"] for tag in tags[self.lost :]]
            else:
                answers.append([f"{one[:12]}: 9 rows"])  # as the CLI prints
        return answers


@pytest.fixture
def env(script, monkeypatch):
    monkeypatch.setattr(script, "load", lambda: 0.0)
    monkeypatch.setenv("ODP_BIOGUARDIA_SCALE", "0.1")
    monkeypatch.setenv("ODP_WAREHOUSE_BUCKET", "warehouse")


ARGS = ["--from", str(FIRST), "--to", str(LAST), "--rounds", "2"]


def test_a_run_builds_both_ranges_and_leaves_nothing(script, env, monkeypatch, capsys):
    fake = FakeTrino()
    monkeypatch.setattr(script, "trino", fake)
    assert script.main(ARGS) == 0
    builds = [s for s in fake.sent if s.startswith("CREATE TABLE")]
    assert len(builds) == 3 * 2 * 3  # warm-up and two rounds, two ranges, three marts
    assert sum("< TIMESTAMP '2026-11-29 03:00:00 UTC'" in s for s in builds) == 9
    assert fake.sent[-1].startswith("DROP SCHEMA")
    # The same time for both ranges is noise, so the safe mode.
    out = capsys.readouterr().out
    assert "build mode: incremental" in out and "not reliable" not in out


@pytest.mark.parametrize(
    ("other_job", "reliable", "last"),
    [
        (False, True, "load 0.0 before, 1000.0 right after, 0.0 settled"),
        (True, False, "load 0.0 before, 1000.0 right after, 1000.0 settled"),
    ],
)
def test_only_load_that_outlives_a_round_makes_it_busy(
    script, env, monkeypatch, capsys, now, other_job, reliable, last
):
    """Each round leaves a high load that lasts a minute; another job starts in
    the last round and stays."""
    ended = [-1000.0]
    builds = [0]
    fake = FakeTrino()

    def trino(sql):
        builds[0] += sql.startswith("CREATE TABLE")
        ended[0] = now[0]
        return fake(sql)

    def load():
        ours = builds[0] and now[0] - ended[0] < 60
        return 1000.0 if ours or (other_job and builds[0] == 3) else 0.0

    monkeypatch.setattr(script, "trino", trino)
    monkeypatch.setattr(script, "load", load)
    assert script.main(ARGS) == 0
    out = capsys.readouterr().out
    assert f"round 2: {last}" in out
    assert ("not reliable" not in out) is reliable


@pytest.mark.parametrize(
    ("fake", "message"),
    [(FakeTrino(rows=0), "no rows"), (FakeTrino(lost=1), "gave no")],
)
def test_a_build_without_rows_or_time_stops_the_run_and_cleans_up(
    script, env, monkeypatch, fake, message
):
    monkeypatch.setattr(script, "trino", fake)
    with pytest.raises(SystemExit, match=message):
        script.main(ARGS)
    assert fake.sent[-1].startswith("DROP SCHEMA")

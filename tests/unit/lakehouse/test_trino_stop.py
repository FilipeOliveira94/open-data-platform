"""The statements of stopped steps are cancelled, and no others (ODP-223)."""

from __future__ import annotations

import re
import sqlite3
from pathlib import Path

import pytest
import yaml

from open_data_platform.lakehouse import trino_stop
from open_data_platform.lakehouse.medallion_build import (
    MedallionBuildError,
    TrinoQueryError,
)

TOKEN = "0123456789abcdef0123456789abcdef"
OLDER = "a" * 32
OTHER = "f" * 32
DBT = "dbt-trino-1.10.0"


def _comment(token: str) -> str:
    return f"/* dbt model.x.m odp_step={token} */ create table t as select 1"


class FakeTrino:
    """``system.runtime`` in SQLite, so the statement's own filter decides."""

    def __init__(self, *queries: tuple[str, str, str, str | None, str]) -> None:
        self.db = sqlite3.connect(":memory:")
        self.db.create_function("strpos", 2, lambda text, part: text.find(part) + 1)
        self.db.execute("CREATE TABLE queries (query_id, state, user, source, query)")
        self.db.executemany("INSERT INTO queries VALUES (?, ?, ?, ?, ?)", queries)
        self.db.execute("CREATE TABLE tasks (query_id, state)")
        self.killed: list[str] = []
        self.polls = 0
        self.tasks_end = 0  # the poll by which every task has ended
        self.late: dict[int, tuple[str, str, str, str, str]] = {}
        self.refuses = False
        self.now = 0.0

    def __call__(self, sql: str) -> str:
        if found := re.search(r"kill_query\(query_id => '(\w+)'", sql):
            if self.refuses:
                raise TrinoQueryError("NOT_SUPPORTED", "USER_ERROR", 13)
            self.killed.append(found[1])
            self.db.execute(
                "UPDATE queries SET state = 'FAILED' WHERE query_id = ?", found.groups()
            )
            return ""
        if "system.runtime.tasks" not in sql:
            self.polls += 1
            if late := self.late.get(self.polls):
                self.db.execute("INSERT INTO queries VALUES (?, ?, ?, ?, ?)", late)
            if self.polls == self.tasks_end:
                self.db.execute("UPDATE tasks SET state = 'ABORTED'")
        sql = sql.replace("system.runtime.", "").replace("current_user", "'odp'")
        sql = sql.replace(
            "array_join(array_agg(query_id), ',')", "group_concat(query_id)"
        )
        [answer] = self.db.execute(sql).fetchone()
        return str(answer)

    def cancel(self, *tokens: str) -> int:
        def sleep(seconds: float) -> None:
            self.now += seconds

        return trino_stop.cancel_statements(
            tokens or (TOKEN,), self, clock=lambda: self.now, sleep=sleep
        )


def test_only_the_running_statements_of_the_step_are_cancelled() -> None:
    trino = FakeTrino(
        ("q_mine", "RUNNING", "odp", DBT, _comment(TOKEN)),
        ("q_queued", "QUEUED", "odp", DBT, _comment(TOKEN)),
        ("q_done", "FINISHED", "odp", DBT, _comment(TOKEN)),
        ("q_failed", "FAILED", "odp", DBT, _comment(TOKEN)),
        ("q_other_step", "RUNNING", "odp", DBT, _comment(OTHER)),
        ("q_by_hand", "RUNNING", "odp", DBT, _comment("")),
        ("q_no_comment", "RUNNING", "odp", "trino-cli", "create table t as select 1"),
        # A person who looks for the step's queries, or trino_stop itself.
        ("q_reads_token", "RUNNING", "odp", "trino-cli", f"x odp_step={TOKEN}"),
        ("q_no_source", "RUNNING", "odp", None, f"x odp_step={TOKEN}"),
        ("q_other_user", "RUNNING", "mcp", DBT, _comment(TOKEN)),
    )
    assert trino.cancel() == 2
    assert sorted(trino.killed) == ["q_mine", "q_queued"]


def test_the_filters_hold_for_each_of_several_steps() -> None:
    trino = FakeTrino(
        ("q_mine", "RUNNING", "odp", DBT, _comment(TOKEN)),
        ("q_older", "RUNNING", "odp", DBT, _comment(OLDER)),
        ("q_done", "FINISHED", "odp", DBT, _comment(OLDER)),
        ("q_other_step", "RUNNING", "odp", DBT, _comment(OTHER)),
        ("q_other_user", "RUNNING", "mcp", DBT, _comment(OLDER)),
        ("q_other_client", "RUNNING", "odp", "trino-cli", _comment(OLDER)),
    )
    assert trino.cancel(TOKEN, OLDER) == 2
    assert sorted(trino.killed) == ["q_mine", "q_older"]


def test_nothing_to_cancel() -> None:
    trino = FakeTrino()
    assert trino.cancel() == 0
    assert trino.polls == trino_stop.QUIET_POLLS


def test_a_statement_that_shows_up_late_is_cancelled() -> None:
    trino = FakeTrino()
    late = ("q_late", "QUEUED", "odp", DBT, _comment(TOKEN))
    trino.late = {trino_stop.QUIET_POLLS: late}
    assert trino.cancel() == 1
    assert trino.killed == ["q_late"]


@pytest.mark.parametrize("state", ["RUNNING", "FAILED"])
def test_it_waits_for_the_tasks_of_a_cancelled_statement(state) -> None:
    """``FAILED``: an attempt before this one cancelled it."""
    trino = FakeTrino(("q_mine", state, "odp", DBT, _comment(TOKEN)))
    trino.db.execute("INSERT INTO tasks VALUES ('q_mine', 'FAILING')")
    trino.tasks_end = 7
    assert trino.cancel() == (state == "RUNNING")
    assert trino.polls == 7 + trino_stop.QUIET_POLLS - 1


def test_ended_tasks_and_those_of_other_statements_do_not_hold_it_up() -> None:
    trino = FakeTrino(
        ("q_mine", "FAILED", "odp", DBT, _comment(TOKEN)),
        ("q_other_step", "RUNNING", "odp", DBT, _comment(OTHER)),
    )
    ended = ("FINISHED", "CANCELED", "ABORTED", "FAILED")
    trino.db.executemany(
        "INSERT INTO tasks VALUES (?, ?)",
        [("q_other_step", "RUNNING"), *(("q_mine", state) for state in ended)],
    )
    assert trino.cancel() == 0
    assert trino.polls == trino_stop.QUIET_POLLS


def test_a_statement_that_does_not_end_is_an_error() -> None:
    trino = FakeTrino(("q_mine", "RUNNING", "odp", DBT, _comment(TOKEN)))
    trino.refuses = True
    with pytest.raises(MedallionBuildError, match="did not end in 25 seconds"):
        trino.cancel()


@pytest.mark.parametrize("token", ["", "%", "0123", f"{TOKEN}' OR 1=1 --"])
@pytest.mark.parametrize("before", [(), (TOKEN,)])
def test_a_malformed_token_reaches_no_statement(token: str, before) -> None:
    trino = FakeTrino(("q", "RUNNING", "odp", DBT, _comment("")))
    with pytest.raises(MedallionBuildError, match="does not hold step tokens"):
        trino.cancel(*before, token)
    assert trino.polls == 0


@pytest.mark.parametrize("fails", [False, True])
def test_exit_status_and_limit_of_each_request(monkeypatch, capsys, fails) -> None:
    seen: list[tuple[str, bool]] = []

    def scalar(sql: str, env) -> str:
        seen.append((env["ODP_TRINO_QUERY_TIMEOUT"], TOKEN in sql and OLDER in sql))
        if fails:
            raise MedallionBuildError("trino request failed: URLError")
        return "0" if "count(*)" in sql else ""

    monkeypatch.setattr(trino_stop, "trino_scalar", scalar)
    monkeypatch.setattr(trino_stop, "POLL_SECONDS", 0.0)
    assert trino_stop.main({"ODP_STEP_TOKEN": f"{OLDER} {TOKEN}"}) == int(fails)
    assert set(seen) == {("25", True)}
    out, err = capsys.readouterr()
    assert ("trino request failed" in err) is fails
    assert ("0 statements" in out) is not fails


def test_no_token_is_an_error(capsys) -> None:
    assert trino_stop.main({}) == 1
    assert "does not hold step tokens" in capsys.readouterr().err


def test_dbt_marks_every_query_with_the_token_the_module_looks_for() -> None:
    project = yaml.safe_load(
        (Path(__file__).parents[3] / "dbt" / "dbt_project.yml").read_text("utf-8")
    )
    assert project["query-comment"].endswith(
        f"odp_step={{{{ env_var('{trino_stop.STEP_TOKEN_ENV}', '') }}}}"
    )
    assert f"odp_step={TOKEN}" in trino_stop._running_sql([TOKEN])

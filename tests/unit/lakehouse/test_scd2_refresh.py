"""The SCD Type 2 step in the refresh: gate, checks opened, checks (ODP-96).

The gate plans each table with the job's own ``plan_table`` from what Trino
reads, so a case per input shape pins that it skips Spark only when the job
would apply nothing. The step and check tests run ``medallion_build`` with
the in-memory registry, a fake Trino and a recording runner. All values are
synthetic.
"""

from __future__ import annotations

import re
from collections.abc import Callable, Mapping, Sequence
from pathlib import Path

import pytest

from open_data_platform.lakehouse import medallion_build
from open_data_platform.lakehouse.promotion_registry import (
    BRONZE,
    SILVER,
    InMemoryPromotionRegistry,
    PromotedObject,
)
from open_data_platform.lakehouse.refresh import open_checks_summary
from open_data_platform.lakehouse.silver.scd2 import SOURCE_ID, SPECS, Execution
from open_data_platform.lakehouse.silver.scd2_checks import (
    TableState,
    check_dataset,
    check_entity,
    state_statements,
    table_checks,
    table_plan,
)

V1 = "2026-10-01-v1"
D2 = "2026-10-02-v1"
D3 = "2026-10-03-v1"
ENV = {"ODP_WAREHOUSE_BUCKET": "odp-warehouse", "ODP_SPARK_DIR": "/spark"}


def _state(applied: Sequence[str] = (), written: Sequence[str] = (), commits: int = 1):
    return TableState(tuple(applied), tuple(written), commits)


# -- the gate: one case per input shape --------------------------------------


@pytest.mark.parametrize(
    ("in_force", "state", "steps", "behind"),
    [
        pytest.param([V1], _state([V1], [V1]), [], [], id="nothing-past-watermark"),
        pytest.param([V1, D2], _state([V1], [V1]), [D2], [], id="new-execution"),
        pytest.param(
            ["2026-10-01-v2"],
            _state([V1], [V1]),
            ["2026-10-01-v2"],
            [],
            id="v2-of-date",
        ),
        pytest.param(
            ["2026-10-01-v3", D2],
            _state([V1], [V1]),
            ["2026-10-01-v3", D2],
            [],
            id="v3-then-next-date",
        ),
        pytest.param(
            ["2026-10-01-v2", D2, D3],
            _state([V1, D2, D3], [D3]),
            [],
            ["2026-10-01-v2"],
            id="late-v2-behind",
        ),
        pytest.param(
            ["2026-10-01-v10"],
            _state(["2026-10-01-v2"], ["2026-10-01-v2"]),
            ["2026-10-01-v10"],
            [],
            id="v10-after-v2",
        ),
        pytest.param(
            ["2026-10-01-v10"],
            _state(["2026-10-01-v10"], ["2026-10-01-v2", "2026-10-01-v10"]),
            [],
            [],
            id="v10-applied-is-not-text-max",
        ),
        pytest.param(
            [V1, D2], _state([], [D2]), [], [V1], id="retry-after-commit-without-audit"
        ),
        pytest.param(
            [V1, D2], _state([V1, D2], [], commits=0), [V1, D2], [], id="no-commit"
        ),
        pytest.param([V1], _state(), [V1], [], id="first-run"),
        pytest.param([], _state(), [], [], id="nothing-in-force"),
    ],
)
def test_gate_plans_like_the_job(
    in_force: list[str], state: TableState, steps: list[str], behind: list[str]
) -> None:
    plan = table_plan(in_force, state)
    assert [s.execution.id for s in plan.steps] == steps
    assert [e.id for e in plan.behind] == behind


def test_an_allowed_empty_first_snapshot_keeps_the_gate_open() -> None:
    # The job audited the empty snapshot but committed nothing (ODP-174):
    # the gate runs it again, and the job needs the flag again.
    plan = table_plan([V1], _state([V1], [], commits=0))
    assert [s.execution.id for s in plan.steps] == [V1]


def test_state_text_is_parsed_and_checked() -> None:
    assert TableState.from_text("", "", "") == TableState((), (), 0)
    assert TableState.from_text(f"{D2},{V1}", V1, "3") == TableState((V1, D2), (V1,), 3)
    with pytest.raises(ValueError, match="execution id"):
        TableState.from_text("2026-10-01", "", "1")


def test_check_identities_name_the_five_tables_only() -> None:
    assert check_dataset("devices") == "devices_scd2"
    assert check_entity(SOURCE_ID, "devices_scd2") == "devices"
    assert check_entity(SOURCE_ID, "patrols_scd2") is None
    assert check_entity("bioguardia_finance", "devices_scd2") is None
    assert check_entity(SOURCE_ID, "devices") is None
    with pytest.raises(ValueError, match="not an SCD2 table"):
        check_dataset("patrols")


# -- statements ----------------------------------------------------------------


def test_is_current_is_checked_at_the_end_of_the_watermark_date() -> None:
    checks = table_checks(SPECS["devices"], Execution.parse(V1))
    # 2026-10-01 ends at 00:00 -03:00 on 10-02, which is 03:00 UTC.
    instant = "TIMESTAMP '2026-10-02 03:00:00.000000 UTC'"
    assert sum(instant in sql for _e, sql in checks) == 1
    assert all(expected == "0" for expected, _sql in checks)
    empty = table_checks(SPECS["devices"], None)
    assert any("IS DISTINCT FROM false" in sql for _e, sql in empty)


def test_open_versions_are_compared_on_the_tracked_columns_only() -> None:
    checks = [sql for _e, sql in table_checks(SPECS["staff"], Execution.parse(V1))]
    compared = [sql for sql in checks if "EXCEPT" in sql]
    assert len(compared) == 2
    for sql in compared:
        assert "iceberg.silver.bioguardia_ops__staff_scd2" in sql
        assert re.search(r"iceberg\.silver\.bioguardia_ops__staff\b(?!_)", sql)
        for column in ("team_code", "assigned_reserve_id", "role", "status"):
            assert column in sql
        for pii in ("full_name", "cpf", "email", "phone", "birth_date"):
            assert pii not in sql


def test_statements_carry_no_row_value() -> None:
    """Section 8: the only literals are the source, dataset, outcome and an instant."""
    literal = re.compile(r"'((?:[^']|'')*)'")
    allowed_static = {SOURCE_ID, "applied", ","}
    instant = re.compile(r"\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}\.\d{6} UTC")
    for dataset, spec in SPECS.items():
        statements = [*state_statements(spec)]
        statements += [sql for _e, sql in table_checks(spec, Execution.parse(D3))]
        for sql in statements:
            for value in literal.findall(sql):
                assert value in allowed_static | {dataset} or instant.fullmatch(
                    value
                ), (
                    dataset,
                    value,
                )


# -- the step ------------------------------------------------------------------


def _key(dataset: str, execution: str) -> str:
    return (
        f"raw/bioguardia_ops/{dataset}/dt={execution[:10]}/"
        f"execution_id={execution}/{dataset}.json"
    )


def _registry(*executions: str, checked: bool = True) -> InMemoryPromotionRegistry:
    """Every ops snapshot table and the manifest promoted for ``executions``."""
    registry = InMemoryPromotionRegistry()
    for dataset in ("export_manifest", *SPECS):
        registry.record_promotion(
            SOURCE_ID,
            dataset,
            [PromotedObject(_key(dataset, e), "etag", 1) for e in executions],
            run_label="unit",
            replace_dataset=False,
        )
        if checked:
            marked = registry.open_checks(BRONZE)[(SOURCE_ID, dataset)].marked_at
            registry.record_check(
                BRONZE, (SOURCE_ID, dataset), marked, passed=True, run_label="unit"
            )
    return registry


class FakeTrino:
    """Answers the gate's state statements per table; ``0`` to checks."""

    def __init__(
        self, states: Mapping[str, TableState], fail: frozenset[str] = frozenset()
    ):
        self.answers: dict[str, str] = {}
        self.fail: set[str] = set()
        self.statements: list[str] = []
        for dataset, state in states.items():
            applied, written, commits = state_statements(SPECS[dataset])
            self.answers[applied] = ",".join(state.applied)
            self.answers[written] = ",".join(state.written)
            self.answers[commits] = str(state.commits)
            if dataset in fail:
                self.fail.update((applied, written, commits))

    def __call__(self, statement: str, _env: Mapping[str, str]) -> str:
        self.statements.append(statement)
        if statement in self.fail:
            raise medallion_build.TrinoQueryError("TABLE_NOT_FOUND", "USER_ERROR", 1)
        if statement in self.answers:
            return self.answers[statement]
        return "0"


def _all(state: TableState) -> dict[str, TableState]:
    return dict.fromkeys(SPECS, state)


Runner = Callable[[Sequence[str], Mapping[str, str]], int]


def _step(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    registry: InMemoryPromotionRegistry,
    trino: FakeTrino,
    *,
    status: int = 0,
    full_rebuild: bool = False,
    seen: Callable[[], None] | None = None,
) -> tuple[bool, list[Sequence[str]]]:
    calls: list[Sequence[str]] = []

    def run(command: Sequence[str], _env: Mapping[str, str]) -> int:
        calls.append(command)
        if seen is not None:
            seen()
        return status

    monkeypatch.setattr(medallion_build, "ensure_catalog_database", lambda _env: None)
    monkeypatch.setattr(medallion_build, "trino_scalar", trino)
    ran = medallion_build.run_step(
        "silver-scd2",
        tmp_path / "run",
        ENV,
        run,
        full_rebuild=full_rebuild,
        registry=registry,
    )
    return ran, calls


def _scd2_open(registry: InMemoryPromotionRegistry) -> set[str]:
    return {
        dataset
        for (source, dataset) in registry.open_checks(SILVER)
        if check_entity(source, dataset) is not None
    }


def test_up_to_date_tables_start_no_spark_and_skip(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    registry = _registry(V1, D2)
    trino = FakeTrino(_all(_state([V1, D2], [D2])))
    ran, calls = _step(tmp_path, monkeypatch, registry, trino)
    assert ran is False and calls == []
    assert _scd2_open(registry) == set()


def test_one_waiting_table_runs_the_job_after_opening_every_check(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    registry = _registry(V1, D2)
    states = _all(_state([V1, D2], [D2])) | {"staff": _state([V1], [V1])}
    opened: list[set[str]] = []
    ran, calls = _step(
        tmp_path,
        monkeypatch,
        registry,
        FakeTrino(states),
        seen=lambda: opened.append(_scd2_open(registry)),
    )
    assert ran is True and len(calls) == 1
    assert calls[0][:3] == ["bash", "/spark/run_spark_kafka.sh", "scd2_job.py"]
    assert opened == [{check_dataset(d) for d in SPECS}]


def test_a_failed_job_leaves_every_check_open(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    registry = _registry(V1, D2)
    trino = FakeTrino(_all(_state([V1], [V1])))
    with pytest.raises(medallion_build.MedallionBuildError, match="status 137"):
        _step(tmp_path, monkeypatch, registry, trino, status=137)
    assert _scd2_open(registry) == {check_dataset(d) for d in SPECS}
    # An open check holds Gold, as every open Silver check does.
    assert any("devices_scd2" in held for held in open_checks_summary(registry))


def test_a_table_trino_cannot_read_runs_the_job(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    registry = _registry(V1)
    trino = FakeTrino(_all(_state([V1], [V1])), fail=frozenset({"zones"}))
    ran, calls = _step(tmp_path, monkeypatch, registry, trino)
    assert ran is True and len(calls) == 1


def test_a_full_rebuild_skips_the_gate(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    registry = _registry(V1)
    trino = FakeTrino(_all(_state([V1], [V1])))
    ran, calls = _step(tmp_path, monkeypatch, registry, trino, full_rebuild=True)
    assert ran is True and len(calls) == 1
    assert trino.statements == []


def test_an_open_silver_check_opens_its_scd2_check_and_runs_the_checks(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    registry = _registry(V1)
    registry.complete(
        SILVER, (SOURCE_ID, "devices"), None, run_label="u", mark_next=None
    )
    trino = FakeTrino(_all(_state([V1], [V1])))
    ran, calls = _step(tmp_path, monkeypatch, registry, trino)
    # No Spark, but "ran": the check task must run for the open Silver check.
    assert ran is True and calls == []
    assert _scd2_open(registry) == {"devices_scd2"}


def test_nothing_in_force_with_an_open_silver_check_still_runs(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    registry = InMemoryPromotionRegistry()
    registry.complete(SILVER, ("olist", "orders"), None, run_label="u", mark_next=None)
    ran, calls = _step(tmp_path, monkeypatch, registry, FakeTrino({}))
    assert ran is True and calls == []
    ran, calls = _step(
        tmp_path, monkeypatch, InMemoryPromotionRegistry(), FakeTrino({})
    )
    assert ran is False and calls == []


@pytest.mark.parametrize("dataset", ["devices", "export_manifest"])
def test_an_open_bronze_check_blocks_the_step(
    dataset: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    registry = _registry(V1)
    registry.record_promotion(
        SOURCE_ID,
        dataset,
        [PromotedObject(_key(dataset, D2), "etag", 1)],
        run_label="unit",
        replace_dataset=False,
    )
    with pytest.raises(
        medallion_build.MedallionBuildError, match="blocked.*" + dataset
    ):
        _step(tmp_path, monkeypatch, registry, FakeTrino(_all(_state())))
    assert _scd2_open(registry) == set()


# -- silver-checks ---------------------------------------------------------------


def _check_step(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    registry: InMemoryPromotionRegistry,
    trino: FakeTrino,
) -> bool:
    monkeypatch.setattr(medallion_build, "trino_scalar", trino)
    return medallion_build.run_step(
        "silver-checks", tmp_path / "checks", ENV, lambda _c, _e: 0, registry=registry
    )


def test_scd2_checks_pass_on_an_up_to_date_table(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    registry = _registry(V1, D2)
    registry.mark_check(SILVER, (SOURCE_ID, "zones_scd2"), run_label="u")
    trino = FakeTrino({"zones": _state([V1, D2], [D2])})
    assert _check_step(tmp_path, monkeypatch, registry, trino) is True
    assert _scd2_open(registry) == set()
    checked = [s for s in trino.statements if "bioguardia_ops__zones_scd2" in s]
    assert any("2026-10-03 03:00:00.000000 UTC" in s for s in checked)


def test_a_table_behind_fails_its_check_and_stays_open(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    registry = _registry(V1, D2)
    for dataset in ("zones_scd2", "staff_scd2"):
        registry.mark_check(SILVER, (SOURCE_ID, dataset), run_label="u")
    trino = FakeTrino({"zones": _state([V1], [V1]), "staff": _state([V1, D2], [D2])})
    with pytest.raises(medallion_build.MedallionBuildError, match="zones_scd2"):
        _check_step(tmp_path, monkeypatch, registry, trino)
    assert {d: c.status for (_s, d), c in registry.open_checks(SILVER).items()} == {
        "zones_scd2": "failed"
    }


def test_an_unreadable_state_fails_its_check_and_the_others_still_run(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    registry = _registry(V1, D2)
    for dataset in ("zones_scd2", "staff_scd2"):
        registry.mark_check(SILVER, (SOURCE_ID, dataset), run_label="u")
    trino = FakeTrino(
        {"zones": _state([V1, D2], [D2]), "staff": _state([V1, D2], [D2])}
    )
    applied = state_statements(SPECS["zones"])[0]
    trino.answers[applied] = "not-an-execution"
    with pytest.raises(medallion_build.MedallionBuildError, match="zones_scd2"):
        _check_step(tmp_path, monkeypatch, registry, trino)
    assert {d: c.status for (_s, d), c in registry.open_checks(SILVER).items()} == {
        "zones_scd2": "failed"
    }


def test_a_failed_count_fails_the_check(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    registry = _registry(V1)
    registry.mark_check(SILVER, (SOURCE_ID, "species_scd2"), run_label="u")
    trino = FakeTrino({"species": _state([V1], [V1])})
    overlap = next(
        sql
        for _e, sql in table_checks(SPECS["species"], Execution.parse(V1))
        if "lead(" in sql
    )
    trino.answers[overlap] = "2"
    with pytest.raises(medallion_build.MedallionBuildError, match="species_scd2"):
        _check_step(tmp_path, monkeypatch, registry, trino)

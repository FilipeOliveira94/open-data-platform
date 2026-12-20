"""The SCD Type 2 writer without Spark (ODP-174).

The property tests prove that what the Spark job sends to the driver (the
driver keys, their first-step rows and the later deltas) is enough: applying
the run to those keys, then writing the ``MERGE`` rows over the stored table,
equals applying every key, on ODP-173's random histories (all five tables,
every cut point). The job's glue runs against a recording fake Spark for the
section 8 check and the guards. All values are synthetic.
"""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest
from scd2_histories import at, random_history

from open_data_platform.lakehouse import medallion_build
from open_data_platform.lakehouse.promotion_registry import (
    InMemoryPromotionRegistry,
    PromotedObject,
)
from open_data_platform.lakehouse.silver.scd2 import (
    SPECS,
    UPDATED_AT,
    Execution,
    Scd2Spec,
    Step,
    Version,
    apply_history,
    plan_executions,
)
from open_data_platform.lakehouse.silver.scd2_spark import (
    JobPlan,
    TableInput,
    build_plan,
    run_table,
)
from open_data_platform.lakehouse.silver.scd2_writer import (
    DELETE,
    Scd2WriteError,
    TableSql,
    apply_run,
    delete_row,
    driver_keys,
    from_micros,
    plan_table,
    run_input,
    to_row,
    write_rows,
    write_schema,
)

ALL_SPECS = sorted(SPECS)
SEEDS = range(150)
PLANTED = "PLANTED-5d1e8b"


def _table(
    state: Mapping[str, Sequence[Version]],
) -> dict[tuple[str, datetime], Version]:
    return {(v.key, v.valid_from): v for vs in state.values() for v in vs}


def _merge(
    table: dict[tuple[str, datetime], Version],
    upserts: Sequence[Version],
    deletes: Sequence[tuple[str, datetime]],
) -> dict[tuple[str, datetime], Version]:
    """What the ``MERGE`` on ``(key, valid_from)`` does to the table."""
    out = dict(table)
    for key, valid_from in deletes:
        assert (key, valid_from) in out, "a delete must match a stored version"
        del out[(key, valid_from)]
    for version in upserts:
        out[(version.key, version.valid_from)] = version
    return out


# -- the driver rule --------------------------------------------------------


@pytest.mark.parametrize("dataset", ALL_SPECS)
def test_driver_keys_and_deltas_equal_applying_every_key(dataset: str) -> None:
    """At every cut, a run over the driver keys writes the full result.

    The stored table is the history up to the cut; the run applies the rest
    in one batch, as the job does. ``updated_at`` and ``_written_execution``
    are compared too.
    """
    spec = SPECS[dataset]
    narrowed = 0
    for seed in SEEDS:
        history = random_history(seed, spec)
        for cut in range(len(history)):
            stored = apply_history(spec, history[:cut])
            run = history[cut:]
            expected = _table(apply_history(spec, run, stored))
            data = run_input(spec, stored, run)
            new, rewritten = apply_run(spec, [s for s, _ in run], data)
            upserts, deletes = write_rows(
                {k: v for k, v in stored.items() if k in data.keys}, new
            )
            assert _merge(_table(stored), upserts, deletes) == expected, (seed, cut)
            assert len(rewritten) == len(run)
            every = set(stored) | {k for _s, rows in run for k in rows}
            narrowed += len(every - driver_keys(spec, stored, run))
    assert narrowed > 0, "the rule never left a key out: it narrows nothing"


@pytest.mark.parametrize("dataset", ALL_SPECS)
def test_retry_after_commit_without_audit_writes_nothing(dataset: str) -> None:
    """The watermark from ``_written_execution`` alone re-applies no change."""
    spec = SPECS[dataset]
    for seed in SEEDS:
        history = random_history(seed, spec)
        ids = [step.execution.id for step, _ in history]
        cut = len(history) // 2
        committed = apply_history(spec, history)
        written = {v.written_execution for vs in committed.values() for v in vs}
        plan = plan_table(ids, applied=ids[:cut], written=written)
        retry = [(s, rows) for s, rows in history if s in plan.steps]
        if not retry:
            continue
        data = run_input(spec, committed, retry)
        new, _ = apply_run(spec, [s for s, _ in retry], data)
        old = {k: v for k, v in committed.items() if k in data.keys}
        assert write_rows(old, new) == ([], []), seed


def test_a_pending_version_turns_current_without_a_change() -> None:
    """The boundary rule sends an unchanged key whose future move starts now."""
    spec = SPECS["staff"]
    row = {
        "staff_id": "STF-1",
        "assigned_reserve_id": "RSV-2",
        "team_code": "T2",
        "assignment_effective_from": date(2026, 10, 3),
        "role": "ranger",
        "status": "active",
        UPDATED_AT: at("2026-09-30", 9),
    }
    other = {**row, "staff_id": "STF-2", "assignment_effective_from": date(2026, 9, 1)}
    first, second = plan_executions(["2026-10-01-v1", "2026-10-02-v1"]).steps
    snapshot = {"STF-1": row, "STF-2": other}
    stored = apply_history(spec, [(first, snapshot)])
    # Pending: 10-03 00:00 is after the end of 10-01; the end of 10-02 reaches it.
    assert not any(v.is_current for v in stored["STF-1"])
    run = [(second, snapshot)]
    assert driver_keys(spec, stored, run) == {"STF-1"}
    new, rewritten = apply_run(spec, [second], run_input(spec, stored, run))
    assert [v.is_current for v in new["STF-1"]] == [True]
    assert rewritten == [1]


# -- the plan ---------------------------------------------------------------


def test_watermark_parses_execution_ids_instead_of_sorting_text() -> None:
    ids = [f"2026-10-01-v{n}" for n in (2, 10)] + ["2026-10-02-v1"]
    plan = plan_table(ids, written=["2026-10-01-v2", "2026-10-01-v10"])
    assert plan.watermark == Execution.parse("2026-10-01-v10")
    assert [s.execution.id for s in plan.steps] == ["2026-10-02-v1"]


def test_full_rebuild_ignores_the_watermark() -> None:
    ids = ["2026-10-01-v1", "2026-10-02-v1"]
    plan = plan_table(ids, applied=ids, written=ids, full_rebuild=True)
    assert [s.execution.id for s in plan.steps] == ids


# -- rows and statements ----------------------------------------------------


def test_write_rows_match_the_write_schema() -> None:
    spec = SPECS["devices"]
    sql = TableSql(spec, "bioguardia_ops", "odp-warehouse", _types())
    width = len(write_schema(sql.columns).split(", "))
    version = Version(
        "D1", (None,) * len(spec.tracked), None, at("2026-10-01"), None, True, "x"
    )
    assert len(to_row(version)) == width
    removed = delete_row(spec, "D1", at("2026-10-01"))
    assert len(removed) == width
    assert removed[0] == "D1" and removed[-1] == DELETE
    assert removed[len(spec.tracked) + 2] == at("2026-10-01")  # valid_from


def test_unix_micros_become_aware_instants() -> None:
    moment = datetime(2026, 10, 1, 3, tzinfo=UTC)
    micros = (moment - datetime(1970, 1, 1, tzinfo=UTC)) // timedelta(microseconds=1)
    assert from_micros(micros) == moment
    assert from_micros(micros).tzinfo is not None  # type: ignore[union-attr]
    assert from_micros(micros) == at("2026-10-01")
    assert from_micros(None) is None


def test_statements_take_identifiers_only() -> None:
    with pytest.raises(ValueError, match="identifier"):
        TableSql(SPECS["zones"], "bad-name", "odp-warehouse", _types())
    with pytest.raises(ValueError, match="bucket"):
        TableSql(SPECS["zones"], "bioguardia_ops", "s3://x", _types())
    with pytest.raises(ValueError, match="Silver has no column"):
        TableSql(SPECS["zones"], "bioguardia_ops", "odp-warehouse", {})


def test_window_bounds_are_instants_of_export_dates() -> None:
    sql = TableSql(SPECS["zones"], "bioguardia_ops", "odp-warehouse", _types())
    steps = plan_executions(["2026-10-01-v1", "2026-10-02-v1"]).steps
    later = sql.key_views(steps[1:])[3]
    start = (at("2026-10-02") - datetime(1970, 1, 1, tzinfo=UTC)) // timedelta(
        microseconds=1
    )
    assert f"> TIMESTAMP_MICROS({start})" in later
    first = sql.key_views(steps[:1])[3]
    assert " > TIMESTAMP_MICROS(" not in first  # no window start: every version


# -- the job against a fake Spark ------------------------------------------


def _types() -> dict[str, str]:
    from open_data_platform.contracts.load import load_lakehouse_contracts
    from open_data_platform.lakehouse.silver.bioguardia_ops import POLICIES
    from open_data_platform.lakehouse.silver.drops import drop_output_columns

    out: dict[str, str] = {}
    for contract in load_lakehouse_contracts():
        if contract.source_id == "bioguardia_ops" and contract.dataset in SPECS:
            columns = drop_output_columns(contract, POLICIES[contract.dataset])
            out |= {c.name: c.iceberg_type for c in columns}
    return out


class _Row:
    def __init__(self, data: Mapping[str, Any]) -> None:
        self.data = dict(data)

    def asDict(self) -> dict[str, Any]:  # noqa: N802
        return dict(self.data)

    def __getitem__(self, index: int) -> Any:
        return list(self.data.values())[index]


class _Result:
    def __init__(self, rows: Sequence[Mapping[str, Any]]) -> None:
        self.rows = rows

    def collect(self) -> list[_Row]:
        return [_Row(r) for r in self.rows]


class _Frame:
    def __init__(self, spark: FakeSpark, rows: list[tuple], schema: str) -> None:
        self.spark, self.rows, self.schema = spark, rows, schema

    def createOrReplaceTempView(self, name: str) -> None:  # noqa: N802
        self.spark.views[name] = self.rows


class FakeSpark:
    """Records statements and DataFrames; answers the job's collects."""

    def __init__(self, answers: Mapping[str, Sequence[Mapping[str, Any]]]) -> None:
        self.answers = answers
        self.statements: list[str] = []
        self.views: dict[str, list[tuple]] = {}

    def sql(self, text: str) -> _Result:
        self.statements.append(text)
        for marker, rows in self.answers.items():
            if marker in text and text.startswith("SELECT"):
                return _Result(rows)
        return _Result([])

    def createDataFrame(self, rows: list[tuple], schema: str) -> _Frame:  # noqa: N802
        return _Frame(self, rows, schema)


def _micros(moment: datetime) -> int:
    return (moment - datetime(1970, 1, 1, tzinfo=UTC)) // timedelta(microseconds=1)


def _device_row() -> dict[str, Any]:
    return {
        "device_id": "SMK-000001",
        "calibration_offset": Decimal("0.5"),
        "calibration_gain": Decimal("1.0"),
        "calibrated_at": _micros(at("2026-09-10", 10)),
        "status": "active",
        "status_changed_at": _micros(at("2026-09-01", 8)),
        "decommissioned_on": None,
        "zone_id": "ZON-000001",
        "reserve_id": "RSV-0001",
        "lat": Decimal("-23.0"),
        "lon": Decimal("-45.0"),
        "device_type": "smoke_heat",
        "model": "M1",
        "installed_on": date(2026, 1, 5),
        "firmware_version": PLANTED,
        "power_source": None,
        UPDATED_AT: _micros(at("2026-09-30", 11)),
    }


def _plan(**changes: Any) -> JobPlan:
    key = (
        "raw/bioguardia_ops/devices/dt=2026-10-01/"
        "execution_id=2026-10-01-v1/devices.csv.gz"
    )
    table = TableInput("devices", ("2026-10-01-v1",), {"2026-10-01-v1": key})
    return JobPlan(
        **{
            "run_label": "unit",
            "source_id": "bioguardia_ops",
            "warehouse_bucket": "odp-warehouse",
            "tables": (table,),
            **changes,
        }
    )


def _answers(rows: int = 1) -> dict[str, list[dict[str, Any]]]:
    return {
        "COUNT(r.`device_id`)": [{"execution_id": "2026-10-01-v1", "row_count": rows}],
        "AS first_keys": [
            {"first_keys": 1, "delta_keys": 0, "boundary_keys": 0, "driver_keys": 1}
        ],
        "FROM `scd2_snap` s JOIN": [_device_row()],
    }


def test_a_planted_value_reaches_spark_only_as_data() -> None:
    """AGENTS.md section 8: no statement, plan file or output line holds it."""
    spark = FakeSpark(_answers())
    lines: list[str] = []
    result = run_table(spark, _plan(), _plan().tables[0], lines.append)
    assert result["commit"] is True and result["versions_written"] == 1
    assert spark.statements, "the job ran no statement"
    assert not [s for s in spark.statements if PLANTED in s]
    assert any(PLANTED in str(row) for row in spark.views["scd2_write"])
    assert not [line for line in lines if PLANTED in line]
    assert PLANTED not in _plan().to_json()
    merge = next(s for s in spark.statements if s.startswith("MERGE INTO silver."))
    assert "`bioguardia_ops__devices_scd2`" in merge
    audit = spark.views["scd2_audit_rows"]
    assert [(r[3], r[4], r[5]) for r in audit] == [("2026-10-01-v1", "applied", 1)]


def test_an_empty_snapshot_fails_before_any_write() -> None:
    spark = FakeSpark(_answers(rows=0))
    with pytest.raises(ValueError, match="no row for 2026-10-01-v1") as info:
        run_table(spark, _plan(), _plan().tables[0], lambda _l: None)
    assert "--allow-volume-drop bioguardia_ops.devices" in str(info.value)
    assert not [
        s
        for s in spark.statements
        if s.startswith(("MERGE", "CREATE OR REPLACE TABLE"))
    ]
    assert "scd2_write" not in spark.views and "scd2_audit_rows" not in spark.views


def test_an_allowed_empty_snapshot_is_applied() -> None:
    answers = _answers(rows=0)
    answers["FROM `scd2_snap` s JOIN"] = []
    answers["AS first_keys"] = [
        {"first_keys": 0, "delta_keys": 0, "boundary_keys": 0, "driver_keys": 0}
    ]
    spark = FakeSpark(answers)
    plan = _plan(allow_empty=frozenset({"devices"}))
    result = run_table(spark, plan, plan.tables[0], lambda _l: None)
    assert result["commit"] is False  # nothing stored, nothing to close


def test_an_execution_without_its_bronze_object_fails() -> None:
    plan = _plan()
    table = TableInput("devices", ("2026-10-01-v1",), {})
    spark = FakeSpark(_answers())
    with pytest.raises(ValueError, match="without a Bronze object: 2026-10-01-v1"):
        run_table(spark, plan, table, lambda _l: None)
    assert not [s for s in spark.statements if s.startswith("MERGE")]


def test_nothing_past_the_watermark_writes_nothing() -> None:
    answers = _answers()
    answers["SELECT DISTINCT `_written_execution`"] = [
        {"_written_execution": "2026-10-01-v1"}
    ]
    spark = FakeSpark(answers)
    result = run_table(spark, _plan(), _plan().tables[0], lambda _l: None)
    assert result["steps"] == [] and "commit" not in result
    assert not [s for s in spark.statements if s.startswith("MERGE")]


def test_a_table_without_a_commit_ignores_the_audit_watermark() -> None:
    """A dropped table, or one whose only runs wrote nothing, is re-applied."""
    answers = _answers()
    answers["SELECT DISTINCT execution_id"] = [{"execution_id": "2026-10-01-v1"}]
    answers["AS commits"] = [{"commits": 0}]
    spark = FakeSpark(answers)
    result = run_table(spark, _plan(), _plan().tables[0], lambda _l: None)
    assert result["audit_ignored"] is True
    assert result["steps"] == ["2026-10-01-v1"] and result["commit"] is True
    assert [s for s in spark.statements if s.startswith("MERGE INTO silver.")]


def test_a_table_with_a_commit_keeps_the_audit_watermark() -> None:
    """A table emptied by its own runs has commits: the audit holds."""
    answers = _answers()
    answers["SELECT DISTINCT execution_id"] = [{"execution_id": "2026-10-01-v1"}]
    answers["AS commits"] = [{"commits": 2}]
    spark = FakeSpark(answers)
    result = run_table(spark, _plan(), _plan().tables[0], lambda _l: None)
    assert result["audit_ignored"] is False
    assert result["steps"] == [] and result["watermark"] == "2026-10-01-v1"


def test_a_rebuild_is_one_create_or_replace() -> None:
    spark = FakeSpark(_answers())
    plan = _plan(full_rebuild=True)
    run_table(spark, plan, plan.tables[0], lambda _l: None)
    writes = [
        s
        for s in spark.statements
        if s.startswith(("MERGE INTO silver.", "CREATE OR REPLACE TABLE"))
    ]
    assert len(writes) == 1 and writes[0].startswith("CREATE OR REPLACE TABLE")
    assert not [
        s for s in spark.statements if "CREATE TABLE IF NOT EXISTS silver." in s
    ]


# -- the plan file and the medallion step -----------------------------------


def _registry(*datasets: str) -> InMemoryPromotionRegistry:
    registry = InMemoryPromotionRegistry()
    for dataset in ("export_manifest", *datasets):
        key = (
            f"raw/bioguardia_ops/{dataset}/dt=2026-10-01/"
            f"execution_id=2026-10-01-v1/{dataset}.json"
        )
        registry.record_promotion(
            "bioguardia_ops",
            dataset,
            [PromotedObject(key, "etag", 1)],
            run_label="unit",
            replace_dataset=False,
        )
        # The step waits for the Bronze check (ODP-96).
        marked = registry.open_checks("bronze")[("bioguardia_ops", dataset)].marked_at
        registry.record_check(
            "bronze", ("bioguardia_ops", dataset), marked, passed=True, run_label="u"
        )
    return registry


def test_plan_file_keeps_an_execution_without_its_object() -> None:
    plan = build_plan(
        _registry("devices").promoted, run_label="r", warehouse_bucket="b1b"
    )
    by = {t.dataset: t for t in plan.tables}
    assert by["devices"].objects == {
        "2026-10-01-v1": "raw/bioguardia_ops/devices/dt=2026-10-01/"
        "execution_id=2026-10-01-v1/devices.json"
    }
    assert by["staff"].in_force == ("2026-10-01-v1",) and not by["staff"].objects
    assert JobPlan.from_json(plan.to_json()) == plan


def test_medallion_step_writes_the_plan_and_runs_the_job(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    calls: list[Sequence[str]] = []

    def record(command: Sequence[str], _env: Mapping[str, str]) -> int:
        calls.append(command)
        return 0

    env = {"ODP_WAREHOUSE_BUCKET": "odp-warehouse", "ODP_SPARK_DIR": "/spark"}
    monkeypatch.setattr(medallion_build, "ensure_catalog_database", lambda _env: None)
    # The gate reads empty tables: every table waits (ODP-96).
    monkeypatch.setattr(medallion_build, "trino_scalar", lambda _sql, _env: "")
    ran = medallion_build.run_step(
        "silver-scd2",
        tmp_path / "run",
        env,
        record,
        registry=_registry(*SPECS),
        allow_volume_drop=frozenset({("bioguardia_ops", "zones")}),
    )
    idle = medallion_build.run_step(
        "silver-scd2",
        tmp_path / "idle",
        env,
        record,
        registry=InMemoryPromotionRegistry(),
    )
    assert ran is True and idle is False
    assert len(calls) == 1
    assert calls[0][:3] == ["bash", "/spark/run_spark_kafka.sh", "scd2_job.py"]
    plan = json.loads(Path(calls[0][-1]).read_text(encoding="utf-8"))
    assert plan["allow_empty"] == ["zones"]
    assert [t["dataset"] for t in plan["tables"]] == list(SPECS)


def test_medallion_step_reports_a_plan_error_in_one_line(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from open_data_platform.lakehouse.silver import scd2_spark

    def refuse(*_args: Any, **_kwargs: Any) -> None:
        raise Scd2WriteError("devices: two Bronze objects for 2026-10-01-v1")

    monkeypatch.setattr(medallion_build, "ensure_catalog_database", lambda _env: None)
    monkeypatch.setattr(scd2_spark, "build_plan", refuse)
    with pytest.raises(medallion_build.MedallionBuildError, match="two Bronze"):
        medallion_build.run_step(
            "silver-scd2",
            tmp_path / "run",
            {"ODP_WAREHOUSE_BUCKET": "odp-warehouse"},
            lambda _c, _e: 0,
            registry=_registry(*SPECS),
        )


def test_job_plan_rejects_a_table_that_is_not_scd2() -> None:
    text = _plan().to_json().replace('"devices"', '"patrols"', 1)
    with pytest.raises(ValueError, match="not an SCD2 table"):
        JobPlan.from_json(text)


def test_steps_follow_the_planner_windows() -> None:
    steps: list[Step] = list(plan_executions(["2026-10-01-v1", "2026-10-01-v2"]).steps)
    assert steps[1].window_start is None  # a version 2 shares its date's window
    spec: Scd2Spec = SPECS["zones"]
    assert (
        TableSql(spec, "bioguardia_ops", "odp-warehouse", _types())
        .steps_view(steps)
        .endswith(
            "('2026-10-01-v1', 0), ('2026-10-01-v2', 1) AS steps(execution_id, step_no)"
        )
    )

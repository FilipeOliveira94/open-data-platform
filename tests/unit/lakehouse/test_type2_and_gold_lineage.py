"""Lineage of the Type 2, quarantine and dbt steps (ODP-57), through
``medallion_build``.

The Spark job and dbt are stubs that leave the files the real ones leave. The
manifest has the shape of dbt 1.12's: ids, parents, an ephemeral model, SQL.
"""

# The fixtures come from the lineage tests of Bronze and Silver.
# ruff: noqa: F811

from __future__ import annotations

import functools
import json
import re
from collections.abc import Mapping, Sequence
from datetime import datetime
from pathlib import Path

import pytest
import yaml
from test_bronze_drops import generated, landed, raw  # noqa: F401
from test_quarantine_stage import FULL_COLUMNS
from test_scd2_refresh import D2, V1, FakeTrino, _all, _registry, _state
from test_table_lineage import (  # noqa: F401
    ALL,
    CPF,
    EMAIL,
    OPS,
    PASSWORD,
    RAW,
    SKIPPED,
    TRINO,
    Names,
    Platform,
    _failed,
    _refuse,
    _table,
    platform,
)

from open_data_platform.contracts import load
from open_data_platform.lakehouse import medallion_build, refresh
from open_data_platform.lakehouse.promotion_registry import BRONZE, GOLD, SILVER
from open_data_platform.lakehouse.quarantine_stage import StageIO
from open_data_platform.lakehouse.quarantine_state import InMemoryQuarantineState
from open_data_platform.lakehouse.silver.scd2 import SPECS
from open_data_platform.lakehouse.silver.scd2_spark import JobPlan
from open_data_platform.lakehouse.silver.scd2_writer import TableSql

REPO = Path(__file__).resolve().parents[3]
NOTHING: tuple[Names, Names] = (set(), set())
FINDINGS = {(TRINO, "iceberg.gold_staging.quarantine_findings")}
QUARANTINE = "gold_staging.quarantine_findings"


class Child:
    """The process a step starts: the Spark job or dbt."""

    def __init__(self) -> None:
        self.status = 0
        self.commands: list[Sequence[str]] = []
        self.sql = ""
        self.results: list[dict] | None = None
        self.manifest = json.dumps(MANIFEST)

    def __call__(self, command: Sequence[str], env: Mapping[str, str]) -> int:
        self.commands.append(command)
        if "ODP_SPARK_SQL" in env:
            self.sql = Path(env["ODP_SPARK_SQL"]).read_text("utf-8")
        if "--target-path" in command and self.results is not None:
            target = Path(command[command.index("--target-path") + 1])
            target.mkdir(parents=True, exist_ok=True)
            (target / "manifest.json").write_text(self.manifest, "utf-8")
            args = {"which": command[1], "vars": {"planted": f"{CPF} {EMAIL}"}}
            whole = {"metadata": {}, "args": args, "results": self.results}
            (target / "run_results.json").write_text(json.dumps(whole), "utf-8")
        return self.status


@pytest.fixture
def child(platform: Platform, monkeypatch) -> Child:
    one = Child()
    platform.state = InMemoryQuarantineState()  # type: ignore[attr-defined]
    io = StageIO(platform.s3, platform.state, lambda: FULL_COLUMNS)  # type: ignore
    step = functools.partial(
        medallion_build.run_step, run_command=one, quarantine_io=io
    )
    monkeypatch.setattr(medallion_build, "run_step", step)
    return one


# --- The Type 2 tables --------------------------------------------------------------


@pytest.fixture
def two_waiting(platform: Platform, monkeypatch) -> set[str]:
    """Two of the five tables have an execution to apply."""
    platform.registry = _registry(V1, D2)
    behind = dict.fromkeys(("staff", "zones"), _state([V1], [V1]))
    states = _all(_state([V1, D2], [D2])) | behind
    monkeypatch.setattr(medallion_build, "trino_scalar", FakeTrino(states))
    return set(behind)


def _type2(datasets: set[str]) -> dict[str, tuple[Names, Names]]:
    return {
        f"{OPS}.{d}_scd2": (
            {_table("bronze", (OPS, d))},
            {_table("silver", (OPS, f"{d}_scd2"))},
        )
        for d in datasets
    }


def test_type2_names_the_tables_that_were_waiting(platform, child, two_waiting) -> None:
    assert platform.step("silver-scd2") == (0, "", {})
    ends = platform.ends()
    assert ends.pop("") == ("COMPLETE", *NOTHING)
    names = _type2(two_waiting)
    assert ends == {name: ("COMPLETE", *sides) for name, sides in names.items()}
    # The names are the ones of the job's own statements.
    plan = JobPlan.from_json(Path(child.commands[0][-1]).read_text("utf-8"))
    for dataset in two_waiting:
        spec = SPECS[dataset]
        types = dict.fromkeys(spec.read_columns, "STRING")
        written = TableSql(spec, plan.source_id, "odp-warehouse", types).target
        [output] = names[f"{OPS}.{dataset}_scd2"][1]
        assert output[1] == "iceberg." + written.replace("`", "")


def test_a_failed_type2_job_names_every_table_that_was_waiting(
    platform, child, two_waiting
) -> None:
    child.status = 1
    status, _, line = platform.step("silver-scd2")
    assert (status, line["error_type"], line["source_id"]) == (1, "spark_error", OPS)
    ends, names = platform.ends(), _type2(two_waiting)
    kind, inputs, outputs = ends.pop("")
    assert ends == {name: ("FAIL", *sides) for name, sides in names.items()}
    assert kind == "FAIL"
    assert inputs == set.union(*(read for read, _ in names.values()))
    assert outputs == set.union(*(wrote for _, wrote in names.values()))


def test_type2_with_nothing_to_apply_or_blocked(platform, child, monkeypatch) -> None:
    platform.registry = _registry(V1)
    trino = FakeTrino(_all(_state([V1], [V1])))
    monkeypatch.setattr(medallion_build, "trino_scalar", trino)
    assert platform.step("silver-scd2")[0] == SKIPPED
    assert platform.ends() == {"": ("COMPLETE", *NOTHING)}
    platform.forget_events()
    platform.registry.mark_check(BRONZE, (OPS, "zones"), run_label="u")
    assert platform.step("silver-scd2")[2]["error_type"] == "blocked_by_check"
    zones = {_table("bronze", (OPS, "zones"))}
    assert platform.ends() == {"": ("FAIL", zones, set())}
    assert child.commands == []


# --- The quarantine table -----------------------------------------------------------


@pytest.fixture
def pending(platform: Platform) -> Platform:
    """Gold waits, and every check has passed."""
    platform.registry.complete(
        SILVER, (OPS, "incidents"), None, run_label="s", mark_next=GOLD
    )
    platform.pass_checks(SILVER)
    return platform


def _sidecars(platform: Platform) -> Names:
    """By folder, as the landing left them."""
    keys = [key for bucket, key in platform.s3.objects if bucket == RAW]
    return {
        (f"s3://{RAW}", key.rsplit("/", 1)[0])
        for key in keys
        if key.startswith("quarantine/")
    }


def test_quarantine_reads_the_sidecars_the_landing_wrote(pending, child) -> None:
    assert pending.step("stage-quarantine") == (0, "", {})
    ends = pending.ends()
    assert ends.pop("") == ("COMPLETE", *NOTHING)
    assert len(_sidecars(pending)) > 3
    assert ends == {QUARANTINE: ("COMPLETE", _sidecars(pending), FINDINGS)}
    # Every table that the script writes is an output.
    written = re.findall(r"(?:REPLACE TABLE|MERGE INTO) (\S+)", child.sql)
    assert {(TRINO, f"iceberg.{t.replace('`', '')}") for t in written} == FINDINGS
    # Again, with nothing new: Gold still waits, and no table is written.
    pending.forget_events()
    assert pending.step("stage-quarantine")[0] == 0
    assert pending.ends() == {"": ("COMPLETE", *NOTHING)}


@pytest.mark.parametrize("problem", ["listing", "sidecar", "spark", "registry"])
def test_a_failure_of_the_quarantine_table(
    pending, child, monkeypatch, problem: str
) -> None:
    """Before the sidecars are listed only the table is known."""
    if problem == "listing":
        monkeypatch.setattr(pending.s3, "list_objects_v2", _refuse)
    elif problem == "sidecar":
        keys = [k for b, k in pending.s3.objects if k.startswith("quarantine/")]
        pending.s3.objects[(RAW, keys[0])]["Body"] = f"{CPF} {EMAIL}".encode()
    elif problem == "spark":
        child.status = 1
    else:
        monkeypatch.setattr(pending.state, "record", _refuse)
    read = set() if problem == "listing" else _sidecars(pending)
    status, _, line = pending.step("stage-quarantine")
    assert (status, line["step"]) == (1, "stage-quarantine")
    failed = ("FAIL", read, FINDINGS)
    assert pending.ends() == {"": failed, QUARANTINE: failed}


@pytest.mark.parametrize("step", ["stage-quarantine", "dbt-build"])
def test_a_gold_step_blocked_by_open_checks_names_their_tables(
    pending, child, step: str
) -> None:
    pending.registry.mark_check(BRONZE, (OPS, "zones"), run_label="u")
    pending.registry.mark_check(SILVER, (OPS, "zones_scd2"), run_label="u")
    assert pending.step(step)[2]["error_type"] == "blocked_by_check"
    held = {_table("bronze", (OPS, "zones")), _table("silver", (OPS, "zones_scd2"))}
    assert pending.ends() == {"": ("FAIL", held, set())}


# --- dbt ----------------------------------------------------------------------------


def _node(schema: str, name: str, materialized: str) -> dict:
    """The fields of a model that can hold a text of ours."""
    sql = f"SELECT '{CPF} {EMAIL}'"
    return {
        "database": "iceberg",
        "schema": schema,
        "name": name,
        "alias": name,
        "unique_id": f"model.odp.{name}",
        "config": {"materialized": materialized, "meta": {"owner": EMAIL}},
        "description": f"{CPF} {EMAIL}",
        "tags": [EMAIL],
        "meta": {"owner": EMAIL},
        "columns": {EMAIL: {"name": EMAIL, "description": CPF}},
        "raw_code": sql,
        "compiled_code": sql,
    }


def _source(schema: str, name: str) -> dict:
    return {"database": "iceberg", "schema": schema, "name": name, "identifier": name}


MANIFEST = {
    "metadata": {
        "dbt_schema_version": "https://schemas.getdbt.com/dbt/manifest/v12.json"
    },
    "nodes": {
        "model.odp.dim_zones": _node("shared", "dim_zones", "table"),
        "model.odp.int_records": _node("internal", "int_records", "ephemeral"),
        "model.odp.mart_records": _node("reserves", "mart_records", "incremental"),
        "test.odp.not_null_dim_zones.1a": {"compiled_code": f"SELECT '{CPF}'"},
        "test.odp.reconcile_records": {"compiled_code": f"SELECT '{EMAIL}'"},
        "test.odp.control": {},
    },
    "sources": {
        "source.odp.bronze.zones": _source("bronze", f"{OPS}__zones"),
        "source.odp.silver.zones": _source("silver", f"{OPS}__zones"),
        "source.odp.silver_audit.changed_days": _source("silver_audit", "changed_days"),
    },
    "unit_tests": {"unit_test.odp.int_records.keeps_nulls": {}},
    "parent_map": {
        "model.odp.dim_zones": ["source.odp.silver.zones"],
        "model.odp.int_records": [
            "source.odp.bronze.zones",
            "source.odp.silver_audit.changed_days",
        ],
        "model.odp.mart_records": ["model.odp.dim_zones", "model.odp.int_records"],
        "test.odp.not_null_dim_zones.1a": ["model.odp.dim_zones"],
        "test.odp.reconcile_records": [
            "model.odp.mart_records",
            "model.odp.int_records",
        ],
        "test.odp.control": [],
        "unit_test.odp.int_records.keeps_nulls": ["model.odp.int_records"],
    },
}
BRONZE_ZONES, SILVER_ZONES = (_table(x, (OPS, "zones")) for x in ("bronze", "silver"))
DIM = (TRINO, "iceberg.shared.dim_zones")
MART = (TRINO, "iceberg.reserves.mart_records")
ZONES_RUN: tuple[Names, Names] = ({SILVER_ZONES}, {DIM})
MART_RUN: tuple[Names, Names] = ({DIM, BRONZE_ZONES}, {MART})
BUILT = {
    "shared.dim_zones": ("COMPLETE", *ZONES_RUN),
    "reserves.mart_records": ("COMPLETE", *MART_RUN),
}


def _result(node: str, status: str = "success") -> dict:
    """dbt gives no times for a model that failed."""
    times = {"started_at": "2026-12-07T03:00:00Z", "completed_at": "2026-12-07T03:01Z"}
    failed = status in {"error", "fail"}
    return {
        "unique_id": f"model.odp.{node}" if "." not in node else node,
        "status": status,
        "timing": [] if failed else [{"name": "execute", **times}],
        "message": f"Database Error in x\n  '{CPF} {EMAIL}'" if failed else "MERGE",
        "compiled_code": f"SELECT '{CPF} {EMAIL}'",
        "failures": 1 if status == "fail" else None,
    }


@pytest.fixture
def dbt(pending: Platform, child: Child, monkeypatch) -> Child:
    """``dbt-build`` and ``gold-watershed`` can start; dbt builds two models."""
    for name, value in {
        "_gold_select": lambda *_a, **_k: None,
        "telemetry_checked": lambda _env: True,
        "telemetry_mart_tables": lambda _env: "ready",
        "_publish_dbt_artifacts": lambda *_: None,
        "_prune_dbt_artifacts": lambda *_: None,
        "_watershed_held": lambda *_: "",
    }.items():
        monkeypatch.setattr(medallion_build, name, value)
    child.results = [
        _result("dim_zones"),
        _result("test.odp.not_null_dim_zones.1a", "pass"),
        _result("mart_records"),
    ]
    return child


@pytest.mark.parametrize("step", ["dbt-build", "gold-watershed"])
def test_dbt_names_each_model_with_the_tables_it_reads(platform, dbt, step) -> None:
    """The ephemeral model is no table: its reader has the tables behind it. The
    audit table of the Silver writes is in no event."""
    assert platform.step(step) == (0, "", {})
    ends = platform.ends()
    assert ends.pop("") == ("COMPLETE", *NOTHING)
    assert ends == BUILT
    times = [
        datetime.fromisoformat(event["eventTime"]).minute
        for event in platform.events()
        if event["run"]["facets"]["odp_run"]["dataset"]
    ]
    assert times == [0, 1, 0, 1], "dbt's times, not when the events were made"


def test_a_failed_model_names_what_it_read_and_its_table(platform, dbt) -> None:
    dbt.status, dbt.results = (
        1,
        [_result("dim_zones"), _result("mart_records", "error")],
    )
    finished = _failed(platform, "dbt-build", ("reserves", "mart_records"))
    assert finished == {"shared.dim_zones"}
    assert platform.ends()[""] == ("FAIL", *MART_RUN)


def test_a_model_that_dbt_skipped_has_no_event(platform, dbt) -> None:
    skipped = _result("mart_records", "skipped")
    dbt.status, dbt.results = 1, [_result("dim_zones", "error"), skipped]
    assert "lineage:" not in platform.step("dbt-build")[1]
    failed = ("FAIL", *ZONES_RUN)
    assert platform.ends() == {"": failed, "shared.dim_zones": failed}


@pytest.mark.parametrize(
    ("step", "node", "read"),
    [
        ("dbt-build", "test.odp.not_null_dim_zones.1a", {DIM}),
        ("gold-watershed", "test.odp.not_null_dim_zones.1a", {DIM}),
        ("dbt-reconcile", "test.odp.reconcile_records", {MART, BRONZE_ZONES}),
        ("dbt-unit", "unit_test.odp.int_records.keeps_nulls", {BRONZE_ZONES}),
        ("dbt-unit", "test.odp.control", set()),
    ],
)
def test_a_failed_test_names_the_tables_it_reads(platform, dbt, step, node, read):
    built = [_result("dim_zones")] if step in {"dbt-build", "gold-watershed"} else []
    dbt.status, dbt.results = 1, [*built, _result(node, "fail")]
    status, _, line = platform.step(step)
    assert (status, line["error_type"]) == (1, "dbt_test_failed")
    ends = platform.ends()
    assert ends.pop("") == ("FAIL", read, set())
    assert ends == ({"shared.dim_zones": BUILT["shared.dim_zones"]} if built else {})


def test_a_failed_model_and_a_failed_test_are_both_named(platform, dbt) -> None:
    failed = [_result("mart_records", "error"), _result("dim_zones", "error")]
    dbt.status, dbt.results = (
        1,
        [*failed, _result("test.odp.reconcile_records", "fail")],
    )
    assert platform.step("dbt-build")[0] == 1
    read = {DIM, BRONZE_ZONES, SILVER_ZONES, MART}
    assert platform.ends()[""] == ("FAIL", read, {DIM, MART})


@pytest.mark.parametrize("problem", ["publishing", "registry"])
def test_a_failure_after_a_good_build_is_about_no_table(
    platform, dbt, monkeypatch, problem: str
) -> None:
    owner, name = {
        "publishing": (medallion_build, "_publish_dbt_artifacts"),
        "registry": (refresh, "complete_gold"),
    }[problem]
    monkeypatch.setattr(owner, name, _refuse)
    assert platform.step("dbt-build")[2]["error_type"] == "postgres_login"
    assert platform.ends() == {**BUILT, "": ("FAIL", *NOTHING)}


@pytest.mark.parametrize("status", [2, -9])
def test_dbt_that_stops_without_results_names_nothing(platform, dbt, status) -> None:
    """Not the results of the attempt before it either."""
    assert platform.step("dbt-build")[0] == 0
    platform.forget_events()
    platform.registry.complete(
        SILVER, (OPS, "incidents"), None, run_label="s", mark_next=GOLD
    )
    platform.pass_checks(SILVER)
    dbt.status, dbt.results = status, None
    assert platform.step("dbt-build")[2]["error_type"] == "dbt_error"
    assert platform.ends() == {"": ("FAIL", *NOTHING)}


@pytest.mark.parametrize("problem", ["status", "manifest"])
def test_files_of_dbt_that_lineage_cannot_read_change_nothing(
    platform, dbt, problem: str
) -> None:
    """An unknown status costs one model its events, a bad manifest all."""
    if problem == "status":
        dbt.results[-1]["status"] = "reused"
    else:
        dbt.manifest = "{"
    status, err, line = platform.step("dbt-build")
    assert (status, line) == (0, {})
    ends = platform.ends()
    assert ends.pop("") == ("COMPLETE", *NOTHING)
    if problem == "status":
        assert err == "lineage: 1 of 2 dbt models have no events: unknown status\n"
        assert ends == {"shared.dim_zones": BUILT["shared.dim_zones"]}
    else:
        assert err == "lineage: events missing after dbt_ended: JSONDecodeError\n"
        assert ends == {}


def test_what_dbt_reads_is_what_the_steps_write() -> None:
    """The names of the Bronze and Silver sources, but for the telemetry steps."""
    text = (REPO / "dbt/models/sources.yml").read_text("utf-8")
    read = {
        f"{source['schema']}.{table.get('identifier', table['name'])}"
        for source in yaml.safe_load(text)["sources"]
        for table in source["tables"]
        if source["schema"] in {"bronze", "silver"}
        and "telemetry" not in source["name"]
    }
    wrote = {f"bronze.{c.source_id}__{c.dataset}" for c in ALL}
    contracts = load.load_lakehouse_contracts()
    wrote |= {f"silver.{c.source_id}__{c.dataset}" for c in contracts}
    wrote |= {f"silver.{OPS}__{dataset}_scd2" for dataset in SPECS}
    assert len(read) > 40 and read <= wrote


def test_no_planted_value_of_dbt_reaches_an_event(platform, dbt, monkeypatch) -> None:
    """In SQL, descriptions, tags, columns, ``--vars``, error texts, a sidecar and
    the environment."""
    monkeypatch.setenv("PLAIN_SETTING", "planted-plain-setting")
    dbt.status = 1
    dbt.results += [
        _result("mart_records", "error"),
        _result("test.odp.reconcile_records", "fail"),
    ]
    assert platform.step("dbt-build")[0] == 1
    [target] = platform.work.glob("*/dbt-target")
    left = "".join(path.read_text("utf-8") for path in target.iterdir())
    assert left.count(CPF) > 10 and left.count(EMAIL) > 10
    keys = [k for b, k in platform.s3.objects if k.startswith("quarantine/")]
    platform.s3.objects[(RAW, keys[0])]["Body"] = f"{CPF} {EMAIL}".encode()
    assert platform.step("stage-quarantine")[0] == 1
    text = json.dumps(platform.events())
    assert text.count('"FAIL"') == 4
    planted = (CPF, EMAIL, PASSWORD, "planted-plain-setting", "SELECT")
    assert [value for value in planted if value in text] == []

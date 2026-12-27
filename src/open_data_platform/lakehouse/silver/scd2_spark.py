"""The ``silver-scd2`` PySpark job (ODP-174).

Writes ``silver.<source>__<entity>_scd2`` for the five BioGuardia snapshot
dimensions from their Bronze executions. ``medallion_build silver-scd2``
writes the plan file (executions in force and their Bronze objects, from
the promotion registry) and runs this job through ``run_spark_kafka.sh``
(``docker/spark/scd2_job.py``).

Per table, in order: read the watermark (the table's ``_written_execution``
and the ``applied`` audit rows), plan the steps, read their Bronze rows
through Silver's typed and ranked SQL, find the driver keys in Spark,
collect only those keys' versions and rows, apply the steps with the
ODP-173 rules, and write one ``MERGE`` (or one ``CREATE OR REPLACE`` for a
rebuild): one Iceberg commit. Then the audit rows. A table with nothing to
apply is not written.

Rows enter Spark only through ``createDataFrame`` and leave through
``collect``; every statement comes from :class:`scd2_writer.TableSql`, which
renders names, paths, execution ids and instants only (AGENTS.md section 8).
Output is counts and durations as JSON lines, never a row value.
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from open_data_platform.lakehouse.silver.common import SilverError
from open_data_platform.lakehouse.silver.drops import (
    drop_output_columns,
    render_snapshot_history_sql,
)
from open_data_platform.lakehouse.silver.scd2 import (
    SOURCE_ID,
    SPECS,
    Execution,
    Scd2Error,
    Scd2Spec,
    Version,
)
from open_data_platform.lakehouse.silver.scd2_writer import (
    APPLIED,
    AUDIT_COLUMNS,
    AUDIT_ROWS,
    BEHIND,
    PRESENT,
    ROWS,
    SNAP,
    STEP,
    WRITE,
    RunInput,
    Scd2WriteError,
    TableSql,
    apply_run,
    ddl_schema,
    delete_row,
    from_micros,
    plan_table,
    require_run_label,
    to_row,
    version_of,
    write_rows,
    write_schema,
)

Say = Callable[[str], None]


@dataclass(frozen=True, slots=True)
class TableInput:
    """One table of the plan file: executions in force and their objects."""

    dataset: str
    in_force: tuple[str, ...]
    objects: Mapping[str, str]


@dataclass(frozen=True, slots=True)
class JobPlan:
    """The plan file ``medallion_build silver-scd2`` writes."""

    run_label: str
    source_id: str
    warehouse_bucket: str
    tables: tuple[TableInput, ...]
    full_rebuild: bool = False
    allow_empty: frozenset[str] = field(default_factory=frozenset)

    def to_json(self) -> str:
        return json.dumps(
            {
                "run_label": self.run_label,
                "source_id": self.source_id,
                "warehouse_bucket": self.warehouse_bucket,
                "full_rebuild": self.full_rebuild,
                "allow_empty": sorted(self.allow_empty),
                "tables": [
                    {
                        "dataset": t.dataset,
                        "in_force": list(t.in_force),
                        "objects": dict(sorted(t.objects.items())),
                    }
                    for t in self.tables
                ],
            },
            indent=2,
        )

    @classmethod
    def from_json(cls, text: str) -> JobPlan:
        try:
            data = json.loads(text)
            tables = tuple(
                TableInput(
                    str(t["dataset"]),
                    tuple(str(e) for e in t["in_force"]),
                    {str(k): str(v) for k, v in t["objects"].items()},
                )
                for t in data["tables"]
            )
            plan = cls(
                run_label=require_run_label(str(data["run_label"])),
                source_id=str(data["source_id"]),
                warehouse_bucket=str(data["warehouse_bucket"]),
                tables=tables,
                full_rebuild=bool(data.get("full_rebuild", False)),
                allow_empty=frozenset(str(d) for d in data.get("allow_empty", ())),
            )
        except (KeyError, TypeError, ValueError) as exc:
            msg = f"plan file is not a silver-scd2 plan ({type(exc).__name__})"
            raise Scd2WriteError(msg) from None
        for table in plan.tables:
            if table.dataset not in SPECS:
                msg = f"plan names {table.dataset}, not an SCD2 table"
                raise Scd2WriteError(msg)
            for execution in (*table.in_force, *table.objects):
                Execution.parse(execution)
        return plan


def executions_in_force(
    promoted: Callable[[str, str], Mapping[str, str]], source_id: str = SOURCE_ID
) -> tuple[str, ...]:
    """The whole executions no higher version supersedes, sorted as text."""
    from open_data_platform.lakehouse.silver.drop_plan import in_force, whole_drops
    from open_data_platform.lakehouse.silver.drops import MANIFEST_DATASET

    manifest = promoted(source_id, MANIFEST_DATASET)
    return tuple(sorted(in_force(whole_drops(source_id, manifest))))


def build_plan(
    promoted: Callable[[str, str], Mapping[str, str]],
    *,
    run_label: str,
    warehouse_bucket: str,
    full_rebuild: bool = False,
    allow_empty: frozenset[str] = frozenset(),
    source_id: str = SOURCE_ID,
) -> JobPlan:
    """The plan file of a run, from the promotion registry's ``promoted``.

    Each table gets the whole executions in force (``whole_drops``,
    ``in_force``) and its Bronze object for each, by execution. An
    execution in force whose object this table lacks stays in ``in_force``
    without an object, so the job fails on it instead of skipping a day.
    """
    from open_data_platform.lakehouse.silver.drop_plan import objects_in_force
    from open_data_platform.lakehouse.silver.drops import (
        MANIFEST_DATASET,
        object_execution,
    )

    manifest = promoted(source_id, MANIFEST_DATASET)
    force = executions_in_force(promoted, source_id)
    tables = []
    for dataset in SPECS:
        contract, _policy = _contract_and_policy(source_id, dataset)
        keys = objects_in_force(contract, promoted(source_id, dataset), manifest)
        objects: dict[str, str] = {}
        for key in keys:
            execution = object_execution(contract, key)[1]
            if execution in objects:
                msg = f"{dataset}: two Bronze objects for {execution}"
                raise Scd2WriteError(msg)
            objects[execution] = key
        tables.append(TableInput(dataset, tuple(force), objects))
    return JobPlan(
        run_label=require_run_label(run_label),
        source_id=source_id,
        warehouse_bucket=warehouse_bucket,
        tables=tuple(tables),
        full_rebuild=full_rebuild,
        allow_empty=allow_empty,
    )


def _contract_and_policy(source_id: str, dataset: str) -> tuple[Any, Any]:
    """The ``bioguardia_ops`` contract and policy, under ``source_id``.

    Another source id is a scratch copy for the integration test, read from
    ``bronze.<source_id>__<dataset>``.
    """
    from open_data_platform.contracts.load import load_lakehouse_contracts
    from open_data_platform.lakehouse.silver.bioguardia_ops import POLICIES

    contract = next(
        c
        for c in load_lakehouse_contracts()
        if (c.source_id, c.dataset) == (SOURCE_ID, dataset)
    )
    if source_id != SOURCE_ID:
        contract = replace(contract, source_id=source_id)
    return contract, POLICIES[dataset]


def _rows(spark: Any, sql: str, timestamps: frozenset[str]) -> list[dict[str, Any]]:
    """Collect ``sql`` as dicts; ``unix_micros`` columns become aware instants."""
    out = []
    for row in spark.sql(sql).collect():
        item = row.asDict()
        for name in timestamps & item.keys():
            item[name] = from_micros(item[name])
        out.append(item)
    return out


def _view(spark: Any, rows: list[tuple[object, ...]], schema: str, name: str) -> None:
    spark.createDataFrame(rows, schema).createOrReplaceTempView(name)


def run_table(
    spark: Any,
    plan: JobPlan,
    table: TableInput,
    say: Say,
) -> dict[str, object]:
    """Apply one table's new executions; return the run's counts."""
    started = time.monotonic()
    spec: Scd2Spec = SPECS[table.dataset]
    contract, policy = _contract_and_policy(plan.source_id, table.dataset)
    types = {c.name: c.iceberg_type for c in drop_output_columns(contract, policy)}
    sql = TableSql(spec, plan.source_id, plan.warehouse_bucket, types)
    timestamps = frozenset(n for n, t in types.items() if t == "TIMESTAMP") | {
        "valid_from",
        "valid_to",
    }
    rebuild = plan.full_rebuild
    for statement in sql.create_audit():
        spark.sql(statement)
    applied: list[str] = []
    written: list[str] = []
    audit_ignored = False
    if not rebuild:
        for statement in sql.create_table():
            spark.sql(statement)
        written = [str(r[0]) for r in spark.sql(sql.written()).collect() if r[0]]
        applied = [str(r[0]) for r in spark.sql(sql.applied()).collect()]
        commits = spark.sql(sql.commits()).collect()
        if applied and not (commits and int(commits[0][0])):
            # A table with no commit was never written or was dropped and
            # recreated: the audit's watermark would keep it empty, so every
            # execution in force applies, as in a full rebuild.
            applied, audit_ignored = [], True
    run = plan_table(
        table.in_force, applied=applied, written=written, full_rebuild=rebuild
    )
    result: dict[str, object] = {
        "dataset": table.dataset,
        "table": sql.name,
        "steps": [s.execution.id for s in run.steps],
        "behind": [e.id for e in run.behind],
        "watermark": None if run.watermark is None else run.watermark.id,
        "audit_ignored": audit_ignored,
    }
    rewritten: list[int] = []
    if run.steps:
        missing = [
            s.execution.id for s in run.steps if s.execution.id not in table.objects
        ]
        if missing:
            msg = (
                f"{table.dataset}: executions in force without a Bronze object: "
                f"{', '.join(missing)}"
            )
            raise Scd2WriteError(msg)
        keys = [table.objects[s.execution.id] for s in run.steps]
        for statement in render_snapshot_history_sql(contract, policy, keys, view=ROWS):
            spark.sql(statement)
        spark.sql(sql.steps_view(run.steps))
        spark.sql(sql.snap_view())
        # Every later view reads the steps' rows: read Bronze once.
        spark.sql(sql.cache(SNAP))
        counts = {str(r[0]): int(r[1]) for r in spark.sql(sql.step_counts()).collect()}
        empty = sorted(e for e, n in counts.items() if n == 0)
        if empty and table.dataset not in plan.allow_empty:
            msg = (
                f"{table.dataset}: Bronze has no row for {', '.join(empty)}; "
                f"nothing written (--allow-volume-drop {plan.source_id}."
                f"{table.dataset} applies an empty snapshot)"
            )
            raise Scd2WriteError(msg)
        spark.sql(sql.cur_view(rebuild=rebuild))
        for statement in sql.key_views(run.steps):
            spark.sql(statement)
        reasons = spark.sql(sql.key_counts()).collect()[0].asDict()
        old = (
            {}
            if rebuild
            else _versions(spec, _rows(spark, sql.collect_versions(), timestamps))
        )
        first = {
            str(r[spec.key]): r for r in _rows(spark, sql.collect_first(), timestamps)
        }
        deltas: dict[tuple[int, str], dict[str, Any] | None] = {}
        for r in _rows(spark, sql.collect_deltas(), timestamps):
            index, key = int(r.pop(STEP)), str(r[spec.key])
            deltas[(index, key)] = r if r.pop(PRESENT) else None
        data = RunInput(versions=old, first=first, deltas=deltas)
        new, rewritten = apply_run(spec, run.steps, data)
        result |= {"rows_read": counts, "keys": reasons}
        result |= _write(spark, sql, spec, old, new, rebuild=rebuild)
        spark.sql(sql.uncache(SNAP))
    audit = [
        (plan.run_label, plan.source_id, table.dataset, s.execution.id, APPLIED, n)
        for s, n in zip(run.steps, rewritten, strict=True)
    ] + [
        (plan.run_label, plan.source_id, table.dataset, e.id, BEHIND, 0)
        for e in run.behind
    ]
    if audit:
        now = datetime.now(UTC)
        _view(
            spark, [(*row, now) for row in audit], ddl_schema(AUDIT_COLUMNS), AUDIT_ROWS
        )
        spark.sql(sql.audit_merge())
    result["keys_rewritten"] = rewritten
    result["seconds"] = round(time.monotonic() - started, 1)
    say(json.dumps(result, sort_keys=True))
    return result


def _versions(
    spec: Scd2Spec, rows: Sequence[Mapping[str, Any]]
) -> dict[str, list[Version]]:
    out: dict[str, list[Version]] = {}
    for row in rows:
        version = version_of(spec, row)
        out.setdefault(version.key, []).append(version)
    return out


def _write(
    spark: Any,
    sql: TableSql,
    spec: Scd2Spec,
    old: Mapping[str, Sequence[Version]],
    new: Mapping[str, Sequence[Version]],
    *,
    rebuild: bool,
) -> dict[str, object]:
    """One commit: the ``MERGE`` of the changes, or the rebuild's replace."""
    if rebuild:
        rows = [to_row(v) for key in sorted(new) for v in new[key]]
        _view(spark, rows, write_schema(sql.columns), WRITE)
        for statement in sql.rebuild():
            spark.sql(statement)
        return {"versions_written": len(rows), "versions_deleted": 0, "commit": True}
    upserts, deletes = write_rows(old, new)
    if not upserts and not deletes:
        return {"versions_written": 0, "versions_deleted": 0, "commit": False}
    rows = [to_row(v) for v in upserts]
    rows += [delete_row(spec, key, at) for key, at in deletes]
    _view(spark, rows, write_schema(sql.columns), WRITE)
    spark.sql(sql.merge())
    return {
        "versions_written": len(upserts),
        "versions_deleted": len(deletes),
        "commit": True,
    }


def run_plan(spark: Any, plan: JobPlan, say: Say = print) -> list[dict[str, object]]:
    """Every table of the plan, in order; a failure stops the run."""
    return [run_table(spark, plan, table, say) for table in plan.tables]


def _session() -> Any:
    from pyspark.sql import SparkSession

    return SparkSession.builder.appName("odp-174-silver-scd2").getOrCreate()


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Write the SCD Type 2 tables.")
    parser.add_argument("--plan", required=True, help="plan file from medallion_build")
    args = parser.parse_args(sys.argv[1:] if argv is None else argv)
    try:
        plan = JobPlan.from_json(Path(args.plan).read_text(encoding="utf-8"))
        run_plan(_session(), plan, lambda line: print(line, flush=True))
    except (Scd2Error, SilverError) as exc:
        print(f"silver-scd2 failed: {exc}", file=sys.stderr, flush=True)
        return 1
    except OSError as exc:
        print(f"silver-scd2 failed: {type(exc).__name__}", file=sys.stderr, flush=True)
        return 1
    return 0

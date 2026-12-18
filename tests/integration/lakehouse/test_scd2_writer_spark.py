"""The SCD Type 2 writer in Spark equals the oracle (ODP-174).

Needs the lakehouse services (``make up``; Spark runs in the ``spark``
service). The test writes only scratch tables: Bronze copies of the five
``bioguardia_ops`` snapshot tables under source id ``odps<run>``, their
``silver.odps<run>__<entity>_scd2`` tables and their ``silver_audit`` rows,
all removed at the end.

Each table gets one random history of ODP-173's generator (deletes, returns,
reverts, missing days, versions 2 and 3), with typed values Silver parses,
and ``staff`` gets one more key whose future assignment turns current in the
second run without any change. Then, through the real job
(``run_spark_kafka.sh scd2_job.py``):

1. run 1 applies the first half of the executions, run 2 the rest;
2. every column equals the writer's Python model in the same two runs, and
   values, spans and ``is_current`` equal ``derive_versions``, ``EXCEPT ALL``
   both ways;
3. a re-run with nothing new and a retry after deleting run 2's audit rows
   commit nothing (the snapshot count stays);
4. a plan naming an execution without Bronze rows fails and commits nothing;
5. ``--full-rebuild`` equals its Python model, every column;
6. a reading joined with ``as_of_join_sql`` gets a calibrated value that
   differs from the current row's.

Rows are synthetic. Run with ``uv run pytest -m integration`` and this
file's path.
"""

from __future__ import annotations

import importlib.util
import json
import os
import subprocess
import uuid
from collections.abc import Mapping, Sequence
from dataclasses import replace
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest

from open_data_platform.contracts.load import load_contracts
from open_data_platform.lakehouse.bronze import bronze_columns
from open_data_platform.lakehouse.silver.bioguardia_ops import POLICIES
from open_data_platform.lakehouse.silver.drop_plan import in_force
from open_data_platform.lakehouse.silver.drops import drop_output_columns
from open_data_platform.lakehouse.silver.scd2 import (
    SPECS,
    UPDATED_AT,
    Scd2Spec,
    Step,
    Version,
    as_of,
    as_of_join_sql,
    derive_versions,
)
from open_data_platform.lakehouse.silver.scd2_writer import (
    TableSql,
    apply_run,
    plan_table,
    run_input,
)

pytestmark = pytest.mark.integration

ROOT = Path(__file__).resolve().parents[3]


def _histories() -> Any:
    """The unit tests' generator (``tests/unit/lakehouse/scd2_histories.py``)."""
    path = ROOT / "tests" / "unit" / "lakehouse" / "scd2_histories.py"
    spec = importlib.util.spec_from_file_location("scd2_histories", path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


_HISTORIES = _histories()
at = _HISTORIES.at
random_history = _HISTORIES.random_history
WORK = "/opt/odp/work/test-scd2-writer"
BUCKET = os.environ.get("ODP_WAREHOUSE_BUCKET", "odp-warehouse")
RESULT = "odp-result"
SEED_SCAN = range(400)
_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)

Typed = dict[str, Any]
History = list[tuple[Step, dict[str, Typed]]]


# -- fixtures: typed values and their Bronze text ----------------------------


def _types(dataset: str) -> dict[str, str]:
    contract = _contract(dataset, "bioguardia_ops")
    columns = drop_output_columns(contract, POLICIES[dataset])
    return {c.name: c.iceberg_type for c in columns}


def _contract(dataset: str, source_id: str):
    found = next(
        c
        for c in load_contracts()
        if (c.source_id, c.dataset) == ("bioguardia_ops", dataset)
    )
    return replace(found, source_id=source_id)


_SYMBOLS = {"a": 1, "b": 2, "c": 3}


def _typed(kind: str, value: Any) -> Any:
    """The generator's symbol as the value Silver would type it."""
    if value is None or not isinstance(value, str) or kind == "STRING":
        return value
    n = _SYMBOLS[value]
    if kind.startswith("DECIMAL"):
        return Decimal(n)
    if kind == "BIGINT":
        return n
    if kind == "DOUBLE":
        return float(n)
    if kind == "BOOLEAN":
        return {1: True, 2: False, 3: None}[n]
    raise AssertionError(f"no symbol for type {kind}")


def _text(value: Any) -> str | None:
    """A typed value as Bronze text that Silver parses back to it."""
    if value is None:
        return None
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, datetime):
        assert value.tzinfo is not None
        return value.isoformat()
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, float):
        return repr(value)
    return str(value)


def _literal(kind: str, value: Any) -> str:
    """A typed value as a Spark literal (expected rows only; synthetic)."""
    if value is None:
        return f"CAST(NULL AS {kind})"
    if kind == "TIMESTAMP":
        return f"TIMESTAMP_MICROS({(value - _EPOCH) // timedelta(microseconds=1)})"
    if kind == "DATE":
        return f"DATE'{value.isoformat()}'"
    if kind == "BOOLEAN":
        return "true" if value else "false"
    if kind == "STRING":
        assert "'" not in value and "\\" not in value
        return f"'{value}'"
    return f"CAST('{value}' AS {kind})"


def _typed_history(spec: Scd2Spec, seed: int) -> History:
    types = _types(spec.dataset)
    return [
        (
            step,
            {
                k: {c: _typed(types[c], v) for c, v in r.items()}
                for k, r in rows.items()
            },
        )
        for step, rows in random_history(seed, spec)
    ]


def _seed(spec: Scd2Spec) -> int:
    """A history with a version 2, a delete, at least 5 steps, and, for
    ``devices``, a calibration whose as-of value differs from the current."""
    for seed in SEED_SCAN:
        history = _typed_history(spec, seed)
        ids = [s.execution.id for s, _ in history]
        if len(history) < 5 or not any(s.execution.version > 1 for s, _ in history):
            continue
        pairs = zip(history, history[1:], strict=False)
        if not any(set(a) - set(b) for (_s, a), (_t, b) in pairs):
            continue
        if (
            spec.dataset == "devices"
            and _as_of_case(spec, _final(spec, history, ids)) is None
        ):
            continue
        return seed
    raise AssertionError(f"no seed for {spec.dataset}")


def _pending_staff(history: History, cut: int) -> History:
    """Add STF-P, unchanged in every step, assigned from the day after the
    first export date of run 2: pending after run 1, current after run 2."""
    start = history[cut][0].execution.export_date + timedelta(days=1)
    row = {
        "staff_id": "STF-P",
        "assigned_reserve_id": "RSV-P",
        "team_code": "TP",
        "assignment_effective_from": start,
        "role": "ranger",
        "status": "active",
        UPDATED_AT: at(history[0][0].execution.export_date.isoformat(), 9),
    }
    return [(step, {**rows, "STF-P": row}) for step, rows in history]


# -- the Python model of the job's runs --------------------------------------


def _runs(
    spec: Scd2Spec,
    history: History,
    batches: Sequence[Sequence[str]],
    *,
    rebuild: bool = False,
) -> dict[str, list[Version]]:
    """What the job leaves after each batch lands, by the same rules."""
    rows_of = {s.execution.id: rows for s, rows in history}
    state: dict[str, list[Version]] = {}
    applied: list[str] = []
    landed: list[str] = []
    for batch in batches:
        landed += batch
        written = {v.written_execution for vs in state.values() for v in vs}
        plan = plan_table(
            in_force(frozenset(landed)),
            applied=applied,
            written=written,
            full_rebuild=rebuild,
        )
        run = [(s, rows_of[s.execution.id]) for s in plan.steps]
        if rebuild:
            state = {}
        if run:
            new, _ = apply_run(spec, plan.steps, run_input(spec, state, run))
            state.update(new)
        applied += [s.execution.id for s in plan.steps]
    return {k: v for k, v in state.items() if v}


def _final(
    spec: Scd2Spec, history: History, ids: Sequence[str]
) -> dict[str, list[Version]]:
    return _runs(spec, history, [ids])


def _as_of_case(
    spec: Scd2Spec, state: Mapping[str, Sequence[Version]]
) -> tuple[str, datetime, object, object] | None:
    """A key and instant whose as-of calibration offset differs from current."""
    index = spec.tracked.index("calibration_offset")
    for key, versions in sorted(state.items()):
        current = next((v for v in versions if v.is_current), None)
        if current is None:
            continue
        for version in versions:
            value = version.values[index]
            if value is not None and value != current.values[index]:
                found = as_of(versions, version.valid_from)
                assert found is version
                return key, version.valid_from, value, current.values[index]
    return None


def _oracle(
    spec: Scd2Spec, history: History, landed: Sequence[str]
) -> dict[str, list[Version]]:
    """``derive_versions`` over the steps the two runs applied, in order."""
    rows_of = {s.execution.id: rows for s, rows in history}
    steps: list[Step] = []
    applied: list[str] = []
    for batch in landed:
        done = [*applied, *batch]
        plan = plan_table(in_force(frozenset(done)), applied=applied)
        steps += plan.steps
        applied = [*applied, *(s.execution.id for s in plan.steps)]
    return derive_versions(spec, [(s, rows_of[s.execution.id]) for s in steps])


# -- Spark -----------------------------------------------------------------


class _Table:
    def __init__(self, spec: Scd2Spec, source_id: str, history: History) -> None:
        self.spec = spec
        self.source_id = source_id
        self.history = history
        self.contract = _contract(spec.dataset, source_id)
        self.columns = bronze_columns(self.contract)
        self.types = _types(spec.dataset)
        self.sql = TableSql(spec, source_id, BUCKET, self.types)
        self.bronze = f"bronze.`{source_id}__{spec.dataset}`"

    def key(self, execution: str) -> str:
        dt = execution[:10]
        return (
            f"raw/{self.source_id}/{self.spec.dataset}/dt={dt}/"
            f"execution_id={execution}/{self.spec.dataset}.csv.gz"
        )

    def load(self) -> list[str]:
        lines = [
            f"CREATE TABLE {self.bronze} ("
            + ", ".join(f"`{n}` STRING" for n in self.columns)
            + ") USING iceberg PARTITIONED BY (`dt`, `execution_id`) "
            f"LOCATION 's3a://{BUCKET}/test/{self.source_id}/"
            f"bronze_{self.spec.dataset}' "
            "TBLPROPERTIES ('format-version' = '2');"
        ]
        for step, rows in self.history:
            execution = step.execution.id
            dt = execution[:10]
            values = []
            for index, key in enumerate(sorted(rows)):
                data = {n: None for n in self.columns}
                data |= {
                    "source_id": self.source_id,
                    "execution_id": execution,
                    "_ingestion_ts": f"{dt}T06:00:00Z",
                    "raw_object_key": self.key(execution),
                    "record_index": str(index),
                    "dt": dt,
                    "_execution_completed_ts": f"{dt}T06:00:00Z",
                    "_raw_etag": f"etag-{execution}",
                }
                data |= {c: _text(v) for c, v in rows[key].items()}
                values.append(
                    "("
                    + ", ".join(_literal("STRING", data[n]) for n in self.columns)
                    + ")"
                )
            if values:
                lines.append(
                    f"INSERT INTO {self.bronze} VALUES\n  " + ",\n  ".join(values) + ";"
                )
        return lines

    def plan(self, landed: Sequence[str], extra: Sequence[str] = ()) -> dict[str, Any]:
        force = sorted(in_force(frozenset(landed)) | set(extra))
        return {
            "dataset": self.spec.dataset,
            "in_force": force,
            "objects": {e: self.key(e) for e in force},
        }

    def expected_view(self, name: str, state: Mapping[str, Sequence[Version]]) -> str:
        cols = self.sql.columns
        rows = []
        for versions in state.values():
            for v in versions:
                values = (
                    v.key,
                    *v.values,
                    v.updated_at,
                    v.valid_from,
                    v.valid_to,
                    v.is_current,
                    v.written_execution,
                )
                rows.append(
                    "("
                    + ", ".join(
                        _literal(t, x) for (_n, t), x in zip(cols, values, strict=True)
                    )
                    + ")"
                )
        names = ", ".join(n for n, _t in cols)
        return (
            f"CREATE OR REPLACE TEMPORARY VIEW `{name}` AS SELECT * FROM VALUES "
            + ", ".join(rows)
            + f" AS t({names});"
        )

    def compare(
        self, label: str, state: Mapping[str, Sequence[Version]], *, lineage: bool
    ) -> list[str]:
        view = f"exp_{self.spec.dataset}"
        skip = set() if lineage else {UPDATED_AT, "_written_execution"}
        cols = ", ".join(f"`{n}`" for n, _t in self.sql.columns if n not in skip)
        table = f"SELECT {cols} FROM {self.sql.target}"
        expected = f"SELECT {cols} FROM `{view}`"
        target = self.sql.target
        return [
            self.expected_view(view, state),
            _result(
                f"{label}.only_table",
                f"SELECT COUNT(*) FROM ({table} EXCEPT ALL {expected})",
            ),
            _result(
                f"{label}.only_expected",
                f"SELECT COUNT(*) FROM ({expected} EXCEPT ALL {table})",
            ),
            _result(f"{label}.rows", f"SELECT COUNT(*) FROM {target}"),
        ]

    def snapshots(self, label: str) -> str:
        return _result(
            f"{label}.snapshots", f"SELECT COUNT(*) FROM {self.sql.target}.snapshots"
        )

    def cleanup(self) -> list[str]:
        return [
            f"DROP TABLE IF EXISTS {self.sql.target} PURGE;",
            f"DROP TABLE IF EXISTS {self.bronze} PURGE;",
        ]


def _result(name: str, expression: str) -> str:
    return f"SELECT '{RESULT}', '{name}', CAST(({expression}) AS STRING);"


def _compose(command: str, stdin: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [
            "docker",
            "compose",
            "--profile",
            "lakehouse",
            "run",
            "--rm",
            "--no-deps",
            "-T",
            "spark",
            "sh",
            "-c",
            command,
        ],
        cwd=ROOT,
        input=stdin,
        capture_output=True,
        text=True,
        timeout=1800,
    )


def _spark_sql(sql: str, name: str) -> dict[str, str]:
    path = f"{WORK}/{name}.sql"
    done = _compose(
        f"mkdir -p {WORK} && cat > {path} && ODP_SPARK_SQL={path} "
        f"bash /opt/odp/spark/run_silver.sh; status=$?; rm -f {path}; exit $status",
        sql,
    )
    if done.returncode != 0:
        pytest.fail("spark-sql failed:\n" + "\n".join(done.stderr.splitlines()[-15:]))
    found = {}
    for line in done.stdout.splitlines():
        parts = line.split("\t")
        if len(parts) == 3 and parts[0] == RESULT:
            found[parts[1]] = parts[2]
    return found


def _job(plan: Mapping[str, Any], name: str) -> subprocess.CompletedProcess[str]:
    path = f"{WORK}/{name}.json"
    return _compose(
        f"mkdir -p {WORK} && cat > {path} && bash /opt/odp/spark/run_spark_kafka.sh "
        f"scd2_job.py --plan {path}; status=$?; rm -f {path}; exit $status",
        json.dumps(plan),
    )


def _run_job(plan: Mapping[str, Any], name: str) -> list[dict[str, Any]]:
    done = _job(plan, name)
    if done.returncode != 0:
        pytest.fail("silver-scd2 failed:\n" + "\n".join(done.stderr.splitlines()[-15:]))
    return [
        json.loads(line) for line in done.stdout.splitlines() if line.startswith("{")
    ]


# -- the test ----------------------------------------------------------------


def test_spark_writer_equals_the_oracle_on_every_column() -> None:
    run = uuid.uuid4().hex[:8]
    source_id = f"odps{run}"
    tables: dict[str, _Table] = {}
    batches: dict[str, list[list[str]]] = {}
    for dataset, spec in SPECS.items():
        history = _typed_history(spec, _seed(spec))
        ids = [s.execution.id for s, _ in history]
        # Run 2 starts on a new export date, so a move dated the day after it
        # is still pending at the end of run 1.
        cut = next(i for i in range(len(ids) // 2, len(ids)) if ids[i].endswith("-v1"))
        if dataset == "staff":
            history = _pending_staff(history, cut)
        tables[dataset] = _Table(spec, source_id, history)
        batches[dataset] = [ids[:cut], ids[cut:]]

    def plan(index: int, **extra: Any) -> dict[str, Any]:
        landed = {d: [e for b in batches[d][: index + 1] for e in b] for d in tables}
        return {
            "run_label": f"{source_id}-r{index + 1}",
            "source_id": source_id,
            "warehouse_bucket": BUCKET,
            "tables": [t.plan(landed[d]) for d, t in tables.items()],
            **extra,
        }

    audit = f"DELETE FROM silver_audit.`scd2_applied` WHERE source_id = '{source_id}';"
    cleanup = [line for t in tables.values() for line in t.cleanup()] + [audit]
    devices = tables["devices"]
    staff = tables["staff"]
    try:
        _spark_sql(
            "CREATE NAMESPACE IF NOT EXISTS bronze;\n"
            + "\n".join(line for t in tables.values() for line in t.load()),
            f"load-{run}",
        )

        first = _run_job(plan(0), f"r1-{run}")
        pending = _spark_sql(
            _result(
                "staff.pending_current",
                f"SELECT COUNT(*) FROM {staff.sql.target} "
                "WHERE staff_id = 'STF-P' AND is_current",
            ),
            f"r1check-{run}",
        )
        second = _run_job(plan(1), f"r2-{run}")

        checks: list[str] = []
        for dataset, table in tables.items():
            spec, history = table.spec, table.history
            model = _runs(spec, history, batches[dataset])
            checks += table.compare(f"{dataset}.model", model, lineage=True)
            checks += table.compare(
                f"{dataset}.oracle",
                _oracle(spec, history, batches[dataset]),
                lineage=False,
            )
            checks.append(table.snapshots(f"{dataset}.r2"))
        case = _as_of_case(
            devices.spec, _runs(devices.spec, devices.history, batches["devices"])
        )
        assert case is not None
        key, moment, as_of_value, current_value = case
        micros = (moment - _EPOCH) // timedelta(microseconds=1)
        join = as_of_join_sql(
            fact="f", at="read_at", dim="d", keys=[("device_id", "device_id")]
        )
        joined = f"FROM readings f JOIN {devices.sql.target} d ON {join}"
        checks += [
            "CREATE OR REPLACE TEMPORARY VIEW readings AS SELECT * FROM VALUES "
            f"('{key}', TIMESTAMP_MICROS({micros})) AS t(device_id, read_at);",
            _result(
                "asof.value",
                f"SELECT CAST(MAX(d.calibration_offset) AS STRING) {joined}",
            ),
            _result("asof.matches", f"SELECT COUNT(*) {joined}"),
            _result(
                "asof.current",
                "SELECT CAST(MAX(calibration_offset) AS STRING) "
                f"FROM {devices.sql.target} "
                f"WHERE device_id = '{key}' AND is_current",
            ),
        ]
        after_r2 = _spark_sql("\n".join(checks), f"r2check-{run}")

        rerun = _run_job(plan(1), f"r3-{run}")
        _spark_sql(
            f"DELETE FROM silver_audit.`scd2_applied` WHERE source_id = '{source_id}' "
            f"AND run_label = '{source_id}-r2';",
            f"drop-audit-{run}",
        )
        retry = _run_job(plan(1), f"r4-{run}")
        after_retry = _spark_sql(
            "\n".join(t.snapshots(f"{d}.retry") for d, t in tables.items()),
            f"r4check-{run}",
        )

        bad = plan(1)
        bad["tables"] = [
            devices.plan([e for b in batches["devices"] for e in b], ["2026-12-31-v1"])
        ]
        failed = _job(bad, f"r5-{run}")
        after_bad = _spark_sql(devices.snapshots("devices.bad"), f"r5check-{run}")

        # A dropped table comes back whole although the audit has its rows.
        zones = tables["zones"]
        _spark_sql(f"DROP TABLE {zones.sql.target} PURGE;", f"drop-zones-{run}")
        dropped = dict(plan(1), tables=[plan(1)["tables"][list(tables).index("zones")]])
        recovered = _run_job(dropped, f"r5b-{run}")
        after_drop = _spark_sql(
            "\n".join(
                zones.compare(
                    "zones.recovered",
                    _oracle(zones.spec, zones.history, batches["zones"]),
                    lineage=False,
                )
            ),
            f"r5bcheck-{run}",
        )

        _run_job(plan(1, full_rebuild=True), f"r6-{run}")
        rebuild_checks = []
        for dataset, table in tables.items():
            flat = [[e for b in batches[dataset] for e in b]]
            rebuilt = _runs(table.spec, table.history, flat, rebuild=True)
            rebuild_checks += table.compare(f"{dataset}.rebuild", rebuilt, lineage=True)
        after_rebuild = _spark_sql("\n".join(rebuild_checks), f"r6check-{run}")
    finally:
        _spark_sql("\n".join(cleanup), f"cleanup-{run}")

    # Run 1 wrote every table; the pending assignment was not current yet.
    assert all(r["commit"] for r in first), first
    assert pending["staff.pending_current"] == "0"
    staff_r2 = next(r for r in second if r["dataset"] == "staff")
    assert staff_r2["keys"]["boundary_keys"] >= 1
    for dataset in tables:
        for label in ("model", "oracle"):
            assert after_r2[f"{dataset}.{label}.only_table"] == "0", (dataset, label)
            assert after_r2[f"{dataset}.{label}.only_expected"] == "0", (dataset, label)
        assert int(after_r2[f"{dataset}.model.rows"]) > 0
        # Nothing new and a retry without the audit rows commit nothing.
        assert (
            after_retry[f"{dataset}.retry.snapshots"]
            == after_r2[f"{dataset}.r2.snapshots"]
        )
        assert after_rebuild[f"{dataset}.rebuild.only_table"] == "0", dataset
        assert after_rebuild[f"{dataset}.rebuild.only_expected"] == "0", dataset
    assert all(r["steps"] == [] for r in rerun), rerun
    # The retry may re-apply executions that wrote nothing; it commits nothing.
    assert not any(r.get("commit") for r in retry), retry
    assert after_r2["asof.matches"] == "1"
    assert Decimal(after_r2["asof.value"]) == Decimal(str(as_of_value))
    assert Decimal(after_r2["asof.current"]) == Decimal(str(current_value))
    assert after_r2["asof.value"] != after_r2["asof.current"]
    # An execution without Bronze rows fails the job before any commit.
    assert failed.returncode != 0
    # spark-submit's PythonRunner merges the job's stderr into its stdout.
    assert "Bronze has no row for 2026-12-31-v1" in failed.stdout, failed.stdout[-2000:]
    assert after_bad["devices.bad.snapshots"] == after_retry["devices.retry.snapshots"]
    # A table with no commit ignores the audit's watermark and is re-applied.
    assert recovered[0]["audit_ignored"] is True, recovered
    zone_ids = frozenset(e for b in batches["zones"] for e in b)
    assert len(recovered[0]["steps"]) == len(in_force(zone_ids)), recovered
    assert after_drop["zones.recovered.only_table"] == "0"
    assert after_drop["zones.recovered.only_expected"] == "0"

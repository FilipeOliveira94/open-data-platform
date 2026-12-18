"""ODP-174 live evidence: the SCD Type 2 tables against an independent reference.

For each of the five tables, the reference is built from every Bronze
snapshot in force, read through Trino (not Spark, not the Silver SQL):

- executions in force: the ``export_manifest`` executions in Bronze, the
  highest version per date (``drop_plan.in_force``);
- one survivor per execution and key: the lowest ``raw_object_key``, then
  ``record_index`` (Silver's documented snapshot rule);
- the Bronze text typed in Python by the documented Silver casts (a decimal
  only when it fits as written, a timestamp only with its offset, a boolean
  only ``true``/``false``);
- versions by ``derive_versions``, the declarative oracle of ODP-173, over
  the executions in order from nothing. It does not use the incremental
  path, the driver key rule or the Spark diff.

The Type 2 table is read through Trino too, and the two are compared on the
key, the tracked values, ``valid_from``, ``valid_to`` and ``is_current``.
Extracts go to files under ``--out`` (git-ignored); the output is counts and
column names, never a row value (AGENTS.md section 8).

    uv run python scripts/odp_174_scd2_reference.py --label r1 --out .local/odp-174
"""

from __future__ import annotations

import argparse
import csv
import re
import subprocess
import sys
from collections.abc import Callable, Sequence
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path

from open_data_platform.contracts.load import load_contracts
from open_data_platform.lakehouse.silver.bioguardia_ops import POLICIES
from open_data_platform.lakehouse.silver.common import decimal_pattern
from open_data_platform.lakehouse.silver.drop_plan import in_force
from open_data_platform.lakehouse.silver.drops import drop_output_columns
from open_data_platform.lakehouse.silver.scd2 import (
    SOURCE_ID,
    SPECS,
    Scd2Spec,
    Version,
    derive_versions,
    plan_executions,
    without_lineage,
)

NULL = "<null>"
OFFSET = re.compile(
    r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d{1,6})?([+-]\d{2}:\d{2}|Z)"
)
INTEGER = re.compile(r"[+-]?[0-9]+")
DECIMAL_TYPE = re.compile(r"DECIMAL\(([0-9]+),([0-9]+)\)")
csv.field_size_limit(sys.maxsize)


def trino(sql: str, out: Path) -> list[list[str]]:
    """Run ``sql`` in the Trino container; rows go to ``out``, not stdout."""
    command = [
        "docker",
        "compose",
        "--profile",
        "lakehouse",
        "exec",
        "-T",
        "trino",
        "odp-trino",
        "--output-format",
        "TSV",
        "--execute",
        sql,
    ]
    with out.open("w", encoding="utf-8") as handle:
        done = subprocess.run(command, stdout=handle, stderr=subprocess.PIPE, text=True)
    if done.returncode != 0:
        tail = " ".join(done.stderr.splitlines()[-3:])[:300]
        sys.exit(f"trino failed for {out.name}: {tail}")
    with out.open(encoding="utf-8") as handle:
        return [
            row for row in csv.reader(handle, delimiter="\t", quoting=csv.QUOTE_NONE)
        ]


def parser(kind: str) -> Callable[[str], object]:
    """The documented Silver cast of Bronze text to ``kind``; NULL on failure."""
    if kind == "STRING":
        return lambda text: text
    if kind == "BIGINT":
        return lambda text: int(text) if INTEGER.fullmatch(text.strip()) else None
    if kind == "DOUBLE":

        def double(text: str) -> object:
            try:
                return float(text)
            except ValueError:
                return None

        return double
    if kind == "BOOLEAN":
        return lambda text: {"true": True, "false": False}.get(text.lower())
    if kind == "DATE":

        def day(text: str) -> object:
            try:
                return date.fromisoformat(text.strip()[:10])
            except ValueError:
                return None

        return day
    if kind == "TIMESTAMP":
        return lambda text: (
            datetime.fromisoformat(text) if OFFSET.fullmatch(text) else None
        )
    match = DECIMAL_TYPE.fullmatch(kind)
    if match:
        pattern = re.compile(decimal_pattern(int(match[1]), int(match[2])))
        return lambda text: Decimal(text) if pattern.match(text) else None
    raise SystemExit(f"no parser for type {kind}")


def typed_reader(kind: str) -> Callable[[str], object]:
    """A Type 2 column as Trino prints it (typed already)."""
    if kind == "TIMESTAMP":
        return datetime.fromisoformat
    if kind == "BOOLEAN":
        return lambda text: text == "true"
    if kind == "DATE":
        return date.fromisoformat
    if kind == "BIGINT":
        return int
    if kind == "DOUBLE":
        return float
    if kind.startswith("DECIMAL"):
        return Decimal
    return lambda text: text


def _q(name: str) -> str:
    return '"' + name + '"'


def _as_text(name: str, kind: str) -> str:
    if kind == "TIMESTAMP":
        return f"coalesce(to_iso8601({_q(name)}), '{NULL}')"
    return f"coalesce(CAST({_q(name)} AS varchar), '{NULL}')"


def reference(
    spec: Scd2Spec, executions: Sequence[str], out: Path, label: str
) -> dict[str, list[Version]]:
    contract = next(
        c
        for c in load_contracts()
        if (c.source_id, c.dataset) == (SOURCE_ID, spec.dataset)
    )
    types = {
        c.name: c.iceberg_type
        for c in drop_output_columns(contract, POLICIES[spec.dataset])
    }
    cols = ", ".join(f"coalesce({_q(c)}, '{NULL}')" for c in spec.read_columns)
    ids = ", ".join(f"'{e}'" for e in executions)
    rows = trino(
        f"SELECT execution_id, raw_object_key, record_index, {cols} "
        f'FROM iceberg.bronze."{SOURCE_ID}__{spec.dataset}" '
        f"WHERE execution_id IN ({ids})",
        out / f"{label}-bronze-{spec.dataset}.tsv",
    )
    parse = {c: parser(types[c]) for c in spec.read_columns}
    best: dict[tuple[str, str], tuple[tuple[str, int], dict[str, object]]] = {}
    for execution, object_key, index, *values in rows:
        record = dict(zip(spec.read_columns, values, strict=True))
        if record[spec.key] == NULL:
            continue
        typed = {c: None if v == NULL else parse[c](v) for c, v in record.items()}
        rank = (object_key, int(index))
        slot = (execution, record[spec.key])
        if slot not in best or rank < best[slot][0]:
            best[slot] = (rank, typed)
    snapshots = []
    for step in plan_executions(executions).steps:
        rows_of = {
            key: row for (e, key), (_r, row) in best.items() if e == step.execution.id
        }
        snapshots.append((step, rows_of))
    return derive_versions(spec, snapshots)


def table(spec: Scd2Spec, out: Path, label: str) -> dict[str, list[Version]]:
    contract = next(
        c
        for c in load_contracts()
        if (c.source_id, c.dataset) == (SOURCE_ID, spec.dataset)
    )
    types = {
        c.name: c.iceberg_type
        for c in drop_output_columns(contract, POLICIES[spec.dataset])
    }
    columns = [(c, types[c]) for c in (spec.key, *spec.tracked)]
    columns += [
        ("valid_from", "TIMESTAMP"),
        ("valid_to", "TIMESTAMP"),
        ("is_current", "BOOLEAN"),
    ]
    rows = trino(
        "SELECT "
        + ", ".join(_as_text(n, t) for n, t in columns)
        + f' FROM iceberg.silver."{spec.table_name}"',
        out / f"{label}-scd2-{spec.dataset}.tsv",
    )
    read = [typed_reader(t) for _n, t in columns]
    found: dict[str, list[Version]] = {}
    for row in rows:
        values = [None if v == NULL else f(v) for f, v in zip(read, row, strict=True)]
        key, *tracked, valid_from, valid_to, current = values
        version = Version(
            str(key), tuple(tracked), None, valid_from, valid_to, bool(current), ""
        )
        found.setdefault(version.key, []).append(version)
    return found


def main() -> int:
    args = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    args.add_argument("--label", required=True)
    args.add_argument("--out", type=Path, default=Path(".local/odp-174"))
    opts = args.parse_args()
    opts.out.mkdir(parents=True, exist_ok=True)
    manifest = trino(
        "SELECT DISTINCT execution_id "
        f'FROM iceberg.bronze."{SOURCE_ID}__export_manifest"',
        opts.out / f"{opts.label}-executions.tsv",
    )
    executions = sorted(in_force(frozenset(row[0] for row in manifest)))
    print(
        f"{opts.label}: executions in force {len(executions)}: {' '.join(executions)}"
    )
    failures = 0
    for spec in SPECS.values():
        expected = without_lineage(reference(spec, executions, opts.out, opts.label))
        actual = without_lineage(table(spec, opts.out, opts.label))
        keys = set(expected) | set(actual)
        differ = sorted(k for k in keys if expected.get(k) != actual.get(k))
        columns: dict[str, int] = {}
        for key in differ:
            for want, got in zip(
                expected.get(key, []), actual.get(key, []), strict=False
            ):
                for name, a, b in zip(spec.tracked, want[0], got[0], strict=True):
                    if a != b:
                        columns[name] = columns.get(name, 0) + 1
        versions = sum(len(v) for v in actual.values())
        print(
            f"{opts.label}\t{spec.dataset}\tkeys={len(actual)}/{len(expected)}\t"
            f"versions={versions}/{sum(len(v) for v in expected.values())}\t"
            f"current={sum(v[-1] for vs in actual.values() for v in vs)}\t"
            f"differing_keys={len(differ)}\tcolumns={columns or '-'}"
        )
        failures += bool(differ)
    print(
        f"{opts.label}: {'PASS' if not failures else 'FAIL'} ({failures} tables differ)"
    )
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())

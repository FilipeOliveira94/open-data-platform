"""ODP-101 evidence: the planted R1 defects against the reconciliation findings.

Run by scripts/odp_101_reconciliation_check.sh after each round, with the
stack's environment loaded. It reads the planted lists in the evaluation
bucket (the pipeline never does) and the findings through Trino, compares
them in Python, and prints counts only: no key, no row value. SQL text holds
table, column and execution names only (AGENTS.md section 8).

Checks, for every execution R1 reconciled:
- every planted duplicate_exact and duplicate_conflict key is a duplicate_key
  finding of that execution, and every duplicate_key finding was planted;
- planted null_required defects on a key column equal the lineage's
  null_key_rows of the executions in force;
- a planted file defect (version 1) leaves its date as a gap in
  mart_bioguardia_export_days, unless a version 2 of the date landed.
Exit 1 when one fails.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
from collections import Counter
from datetime import date
from pathlib import Path

import yaml

from open_data_platform.object_storage import client_from_env
from open_data_platform.simulators.bioguardia.drop import drop_prefix

ROOT = Path(__file__).resolve().parents[1]
R = "iceberg.bioguardia_reconciliation"
DUPLICATES = frozenset({"duplicate_exact", "duplicate_conflict"})


def trino(sql: str) -> list[list[str]]:
    out = subprocess.run(
        [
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
        ],
        cwd=ROOT,
        check=True,
        capture_output=True,
        text=True,
    ).stdout
    return [line.split("\t") for line in out.splitlines() if line]


def tables() -> dict[tuple[str, str], dict]:
    project = yaml.safe_load(
        (ROOT / "dbt" / "dbt_project.yml").read_text(encoding="utf-8")
    )
    return {
        (t["source"], t["table"]): t
        for t in project["vars"]["bioguardia_export_tables"]
    }


def planted(client, bucket: str, source: str, execution: str) -> dict | None:
    day, _, version = execution.rpartition("-v")
    key = f"{drop_prefix(source, date.fromisoformat(day), int(version))}/planted.json"
    try:
        body = client.get_object(Bucket=bucket, Key=key)["Body"].read()
    except client.exceptions.NoSuchKey:
        return None
    return json.loads(body)


def found_duplicates(specs: dict[tuple[str, str], dict]) -> Counter:
    """(source, execution, table, planted-style key) of each duplicate finding."""
    found: Counter = Counter()
    for source, execution, table, business_key in trino(
        f"SELECT source_id, execution_id, table_name, business_key "
        f"FROM {R}.fct_bioguardia_export_duplicate_keys"
    ):
        spec = specs[(source, table)]
        if spec.get("record_key"):
            continue
        values = json.loads(business_key)
        found[
            (source, execution, table, "/".join(str(values[c]) for c in spec["key"]))
        ] += 1
    # Record-keyed tables: the finding names the Bronze file and row; the key
    # comes back from Bronze through a join, never through the SQL text.
    for (source, table), spec in specs.items():
        if not spec.get("record_key"):
            continue
        columns = ", ".join(f'b."{c}"' for c in spec["key"])
        for row in trino(
            f"SELECT d.execution_id, {columns} "
            f"FROM {R}.fct_bioguardia_export_duplicate_keys d "
            f"JOIN iceberg.bronze.{source}__{table} b "
            f"ON b.execution_id = d.execution_id "
            f"AND b.raw_object_key || '#' || b.record_index = d.business_key "
            f"WHERE d.source_id = '{source}' AND d.table_name = '{table}'"
        ):
            found[(source, row[0], table, "/".join(row[1:]))] += 1
    return found


def main() -> int:
    env = os.environ
    client = client_from_env(env)
    bucket = env.get("ODP_EVALUATION_BUCKET", "odp-evaluation")
    specs = tables()
    pairs = "SELECT DISTINCT source_id, execution_id FROM"
    executions = trino(f"{pairs} {R}.mart_bioguardia_export_control")
    in_force = {
        (s, e)
        for s, e in trino(f"{pairs} {R}.mart_bioguardia_export_lineage WHERE in_force")
    }
    wanted: Counter = Counter()
    null_keys = 0
    lists = 0
    corrections = 0
    for source, execution in executions:
        document = planted(client, bucket, source, execution)
        if document is None:
            print(f"no planted list for one execution of {source}")
            return 1
        lists += 1
        corrections += len(document.get("corrections", []))
        for defect in document.get("record_defects", []):
            spec = specs.get((source, defect["table"]))
            if spec is None:
                continue
            if defect["defect"] in DUPLICATES:
                wanted[(source, execution, defect["table"], defect["key"])] += 1
            elif (
                defect["defect"] == "null_required"
                and defect.get("column") in spec["key"]
            ):
                null_keys += (source, execution) in in_force
    found = found_duplicates(specs)
    missing = len(set(wanted) - set(found))
    extra = len(set(found) - set(wanted))
    lineage = f"{R}.mart_bioguardia_export_lineage"
    lineage_null = int(
        trino(
            f"SELECT coalesce(sum(null_key_rows), 0) FROM {lineage} WHERE in_force"
        )[0][0]
    )
    # File defects: version 1 only; a date with no landed drop is a gap.
    landed = {(s, e.rpartition("-v")[0]) for s, e in executions}
    gaps = {
        (s, d)
        for s, d in trino(
            "SELECT source_id, cast(export_date AS varchar) "
            "FROM iceberg.bioguardia_shared.mart_bioguardia_export_days "
            "WHERE NOT drop_landed"
        )
    }
    file_defects = repaired = gap_missing = 0
    days = {d for _, d in landed}
    for source in ("bioguardia_ops", "bioguardia_finance"):
        for day in sorted(days):
            document = planted(client, bucket, source, f"{day}-v1")
            for _ in (document or {}).get("file_defects", []):
                file_defects += 1
                if (source, day) in landed:
                    repaired += 1
                elif (source, day) not in gaps:
                    gap_missing += 1
    print(f"executions reconciled: {len(executions)}; planted lists read: {lists}")
    print(
        f"planted duplicate keys: {len(wanted)}; duplicate findings: {len(found)}; "
        f"missing: {missing}; not planted: {extra}"
    )
    print(f"planted NULL keys (in force): {null_keys}; lineage: {lineage_null}")
    print(
        f"planted file defects on landed days: {file_defects}; "
        f"repaired by version 2: {repaired}; not a gap: {gap_missing}"
    )
    print(
        "planted version-2 corrections (counted under superseded_by_version): "
        f"{corrections}"
    )
    ok = (
        missing == 0
        and extra == 0
        and null_keys == lineage_null
        and gap_missing == 0
        and lists > 0
    )
    print("planted R1 defects: " + ("all found, none extra" if ok else "MISMATCH"))
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())

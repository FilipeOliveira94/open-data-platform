"""ODP-188 evidence: the planted invalid values against Bronze, Silver and Gold.

Run by scripts/odp_188_range_check.sh (``before`` or ``after``) with the
stack's environment loaded. It reads the planted lists of the landed drops from
the evaluation bucket (the pipeline never does), compares them in Python, and
prints counts only: no key, no row value, and no value in SQL text.

before  Silver holds every planted row in force, none has an out_of_range
        reason, and neither does staging.
after   Bronze and staging have out_of_range on exactly the planted rows of the
        executions in force, Silver flags exactly the planted rows it holds,
        and Gold has one contract violation for each of those whose table a
        findings model covers. The findings models of before and after differ
        only by those rows, both ways. A change-table row that a later drop
        delivered again is not planted in Silver any more; its finding stays.
superseded
        After the replaced version 1 landed again too: the same, and staging
        also has one finding for each planted row of that version.
Exit 1 when one fails. scripts/odp_189_planted_compare.py replaces the
constants to compare another planted defect with its finding.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
from collections import Counter
from datetime import date
from pathlib import Path

from open_data_platform.object_storage import client_from_env
from open_data_platform.simulators.bioguardia.catalog import all_tables
from open_data_platform.simulators.bioguardia.drop import drop_prefix

ROOT = Path(__file__).resolve().parents[1]
SAVED = "iceberg.odp188_check"
DEFECT = "invalid_value"
REASON = "out_of_range"
LANDED = (
    (date(2026, 10, 1), 1),
    (date(2026, 10, 1), 2),
    (date(2026, 11, 18), 1),
    (date(2026, 12, 4), 1),
)
IN_FORCE = LANDED[1:]
# Whether the replaced version landed with the rule already in force, so that
# Bronze and staging hold its findings from the first round on.
REPLACED_IN_BRONZE = False
AREAS = ("biodiversity", "operations", "restoration", "shared")
# In no findings model (Filipe, 2026-12-22): flagged in Silver and staged only.
NOT_IN_GOLD = {"acoustic_recordings", "citizen_reports", "fire_hotspots"}
TABLES = {t.name: t for t in all_tables() if any(d.kind == DEFECT for d in t.defects)}
Row = tuple[str, ...]


def trino(sql: str) -> list[list[str]]:
    command = "docker compose --profile lakehouse exec -T trino odp-trino"
    out = subprocess.run(
        [*command.split(), "--output-format", "TSV", "--execute", sql],
        cwd=ROOT,
        check=True,
        capture_output=True,
        text=True,
    ).stdout
    return [line.split("\t") for line in out.splitlines() if line]


def planted_rows() -> dict[str, set[Row]]:
    """execution id: the (table, key, column) of its planted defects."""
    client = client_from_env(os.environ)
    rows: dict[str, set[Row]] = {}
    for day, version in LANDED:
        key = f"{drop_prefix('bioguardia_ops', day, version)}/planted.json"
        body = client.get_object(Bucket=os.environ["ODP_EVALUATION_BUCKET"], Key=key)
        rows[f"{day}-v{version}"] = {
            (d["table"], d["key"], d["column"])
            for d in json.loads(body["Body"].read())["record_defects"]
            if d["defect"] == DEFECT and d["table"] in TABLES
        }
    return rows


def key_sql(table: str) -> str:
    return " || '/' || ".join(f"cast({k} AS varchar)" for k in TABLES[table].key)


def layer_rows(layer: str) -> dict[Row, str]:
    """(execution, table, key) of the rows with the reason: ``_quarantined``.

    Bronze has the reasons only, so its value is ``-``.
    """
    rows: dict[Row, str] = {}
    for table in TABLES:
        flag = "cast(_quarantined AS varchar)" if layer == "silver" else "'-'"
        for execution, key, state in trino(
            "SELECT regexp_extract(raw_object_key, '/execution_id=([^/]+)/', 1),"
            f" {key_sql(table)}, {flag}"
            f" FROM iceberg.{layer}.{TABLES[table].source}__{table}"
            f" WHERE _quarantine_reasons LIKE '%{REASON}%'"
        ):
            rows[(execution, table, key)] = state
    return rows


def held(planted: set[Row]) -> int:
    """How many planted rows Silver holds, counted from their keys in Python."""
    count = 0
    for table in TABLES:
        keys = {key for t, key, _ in planted if t == table}
        if keys:
            count += len(
                keys
                & {
                    row[0]
                    for row in trino(
                        f"SELECT {key_sql(table)}"
                        f" FROM iceberg.silver.{TABLES[table].source}__{table}"
                    )
                }
            )
    return count


def replaced_later(rows: set[Row], executions: list[str]) -> set[Row]:
    """The change-table rows that a newer Bronze row in force replaces."""
    replaced: set[Row] = set()
    for table in {row[1] for row in rows if TABLES[row[1]].change_type == "change"}:
        newest: dict[str, tuple[float, str]] = {}
        for execution, key, updated in trino(
            "SELECT regexp_extract(raw_object_key, '/execution_id=([^/]+)/', 1),"
            f" {key_sql(table)},"
            " coalesce(to_unixtime(try(from_iso8601_timestamp(updated_at))), -1)"
            f" FROM iceberg.bronze.{TABLES[table].source}__{table}"
        ):
            if execution in executions:
                rank = (float(updated), execution)
                newest[key] = max(newest.get(key, rank), rank)
        # A key that Bronze lacks stays expected, so the checks report it.
        replaced |= {
            (execution, name, key, column)
            for execution, name, key, column in rows
            if name == table and newest.get(key, (0, execution))[1] != execution
        }
    return replaced


def source_key(table: str, business_key: str) -> str:
    """A staged JSON key as the planted list writes it: in the table's order."""
    values = json.loads(business_key)
    return "/".join(str(values[k]) for k in TABLES[table].key)


def staged_rows() -> list[tuple[str, Row]]:
    """Each finding: sidecar#row#field and its (execution, table, key, field)."""
    return [
        (
            f"{sidecar}#{field}",
            (
                sidecar.split("/execution_id=")[1].split("/")[0],
                dataset,
                source_key(dataset, key),
                field,
            ),
        )
        for sidecar, dataset, key, field in trino(
            "SELECT quarantine_object_key || '#' || cast(record_index AS varchar),"
            " dataset, business_key, field_name"
            " FROM iceberg.gold_staging.quarantine_findings"
            " WHERE source_id IN ('bioguardia_ops', 'bioguardia_finance')"
            f" AND reason = '{REASON}'"
        )
    ]


def gold_rows(table: str, staged: dict[str, Row]) -> Counter[Row]:
    """The contract violations with the reason in one findings model.

    The operations model keys them by sidecar and row, to keep patrol ids out
    of Gold; ``staged`` gives the source key of those.
    """
    found: Counter[Row] = Counter()
    for dataset, key, field in trino(
        f"SELECT source_dataset, business_key, field FROM {table}"
        f" WHERE issue_class = 'contract_violation' AND reason = '{REASON}'"
    ):
        name = dataset.removeprefix("bioguardia_ops.")
        if key.startswith("quarantine/"):
            _, table_name, row_key, _ = staged.get(f"{key}#{field}", ("", "", "", ""))
            source = row_key if table_name == name else "not staged"
        else:
            source = source_key(name, key)
        found[(name, source, field)] += 1
    return found


def main(phase: str) -> int:
    failures = 0

    def check(what: str, passed: bool) -> None:
        nonlocal failures
        failures += not passed
        print(f"{'ok' if passed else 'MISMATCH'}: {what}")

    planted = planted_rows()
    latest = f"{IN_FORCE[-1][0]}-v{IN_FORCE[-1][1]}"
    executions = [f"{day}-v{version}" for day, version in IN_FORCE]
    landed = {(e, *row) for e in executions for row in planted[e]}
    # A snapshot table holds its latest drop only, and reports only that one.
    reported = {
        row
        for row in landed
        if TABLES[row[1]].change_type != "snapshot" or row[0] == latest
    }
    # A change table reports every date, and holds the newest row of a key.
    newer = replaced_later(reported, executions)
    in_silver = reported - newer
    in_gold = {row for row in reported if row[1] not in NOT_IN_GOLD}
    print(f"planted per execution: { {e: len(rows) for e, rows in planted.items()} }")
    print(f"in force: {len(landed)}, in Silver: {len(in_silver)}, Gold: {len(in_gold)}")
    for what, rows in (("snapshots", landed - reported), ("change rows", newer)):
        tables = Counter(row[1] for row in rows)
        print(f"in replaced {what}: {dict(sorted(tables.items()))}")
    print(f"planted tables and fields: {len({(t, c) for _, t, _, c in landed})}")
    check("something was planted", len(in_gold) > 0)

    silver = layer_rows("silver")
    findings = staged_rows()
    by_sidecar = dict(findings)
    staged = Counter(row for _, row in findings)
    if phase == "before":
        by_key = {(t, k, c) for _, t, k, c in in_silver}
        count = held(by_key)
        check(f"planted rows in Silver: {count}", count == len(in_silver))
        check(f"{REASON} in Silver: {len(silver)}", not silver)
        check(f"{REASON} in staging: {staged.total()}", not staged)
        return failures

    every = {(e, *row) for e, rows in planted.items() for row in rows}
    in_bronze = every if REPLACED_IN_BRONZE else landed
    bronze = layer_rows("bronze")
    check(f"Bronze rows: {len(bronze)}", set(bronze) == {row[:3] for row in in_bronze})
    expected = set(in_bronze)
    if phase == "superseded" or REPLACED_IN_BRONZE:
        expected = every
        check("a replaced version has planted rows", len(expected) > len(landed))
    check(
        f"staged findings: {staged.total()} on {len(staged)} rows",
        staged == Counter(expected),
    )
    check(f"Silver rows: {len(silver)}", set(silver) == {row[:3] for row in in_silver})
    check("each is quarantined", set(silver.values()) == {"true"})
    newer_keys = {(t, k, c) for _, t, k, c in newer}
    count = held(newer_keys)
    check(
        f"replaced change rows whose key Silver still holds: {count}",
        count == len({(t, k) for t, k, _ in newer_keys}),
    )

    gold: Counter[Row] = Counter()
    for area in AREAS:
        table = f"bioguardia_{area}.fct_bioguardia_{area}_quality_findings"
        now, was = f"iceberg.{table}", f"{SAVED}.{table.split('.')[1]}"
        gold += gold_rows(now, by_sidecar)
        lost, added, other = trino(
            f"SELECT (SELECT count(*) FROM (SELECT * FROM {was} EXCEPT ALL"
            f" SELECT * FROM {now})),"
            f" (SELECT count(*) FROM (SELECT * FROM {now} EXCEPT ALL"
            f" SELECT * FROM {was})),"
            f" (SELECT count(*) FROM (SELECT * FROM {now} EXCEPT ALL"
            f" SELECT * FROM {was}) WHERE NOT (reason = '{REASON}'"
            " AND issue_class = 'contract_violation'))"
        )[0]
        check(
            f"{area} findings: {added} added, {lost} lost, {other} added that are"
            f" not {REASON} violations",
            lost == "0" and other == "0",
        )
    check(
        f"Gold contract violations: {gold.total()}",
        gold == Counter((t, k, c) for _, t, k, c in in_gold),
    )
    return failures


if __name__ == "__main__":
    sys.exit(1 if main(sys.argv[1]) else 0)

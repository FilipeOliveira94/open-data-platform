"""ODP-158 evidence: the planted malformed timestamps against Silver and Gold.

Run by scripts/odp_158_timestamp_check.sh (``before`` or ``after``) with the
stack's environment loaded. It reads the planted lists of the export versions
in force from the evaluation bucket (the pipeline never does), compares them in
Python, and prints counts only: no key, no row value, and no value in SQL text.

before  Silver has no event day for exactly the planted rows, none is flagged,
        and each is one ``event_time_unparsed`` finding in Gold.
after   Silver has no event day for the same rows, each is flagged with
        ``type_mismatch``, each file and record has one staged finding, that
        finding is one new Gold contract violation, ``event_time_unparsed`` is
        zero, and the rows Gold listed as unparsed before are the same rows.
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

from open_data_platform.object_storage import client_from_env
from open_data_platform.simulators.bioguardia.drop import drop_prefix

ROOT = Path(__file__).resolve().parents[1]
# table: (key columns, event time, Gold findings area)
TABLES = {
    "acoustic_detections": (("detection_id",), "detected_at", "biodiversity"),
    "patrol_track_points": (("patrol_id", "seq"), "recorded_at", "operations"),
}
IN_FORCE = ((date(2026, 10, 1), 2), (date(2026, 10, 2), 1))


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


def planted_rows() -> set[tuple[str, str]]:
    client = client_from_env(os.environ)
    rows = set()
    for day, version in IN_FORCE:
        key = f"{drop_prefix('bioguardia_ops', day, version)}/planted.json"
        body = client.get_object(Bucket=os.environ["ODP_EVALUATION_BUCKET"], Key=key)
        for defect in json.loads(body["Body"].read())["record_defects"]:
            if defect["defect"] == "malformed_timestamp":
                rows.add((defect["table"], defect["key"]))
    return rows


def unparsed_findings(schema: str, area: str) -> list[str]:
    return [
        row[0]
        for row in trino(
            f"SELECT source_dataset || '#' || business_key FROM {schema}"
            f".fct_bioguardia_{area}_quality_findings"
            " WHERE reason = 'event_time_unparsed'"
        )
    ]


def main(phase: str) -> int:
    failures = 0

    def check(what: str, passed: bool) -> None:
        nonlocal failures
        failures += not passed
        print(f"{'ok' if passed else 'MISMATCH'}: {what}")

    planted = planted_rows()
    silver: dict[tuple[str, str], tuple[str, str]] = {}  # planted key: file#row, flag
    violations: Counter[str] = Counter()
    staged: Counter[str] = Counter()
    unparsed: list[str] = []
    for table, (keys, field, area) in TABLES.items():
        key_sql = " || '/' || ".join(f"cast({k} AS varchar)" for k in keys)
        for key, row, flag in trino(
            f"SELECT {key_sql}, 'bioguardia_ops.{table}#' || raw_object_key || '#'"
            " || cast(record_index AS varchar), cast(_quarantined AS varchar)"
            f" FROM iceberg.silver.bioguardia_ops__{table} WHERE _event_day IS NULL"
        ):
            silver[(table, key)] = (row, flag)
        file_row = (
            f"'bioguardia_ops.{table}#' || regexp_replace(quarantine_object_key,"
            " '^quarantine/(.*)\\.jsonl$', 'raw/$1') || '#'"
            " || cast(record_index AS varchar)"
        )
        where = (
            f"source_id = 'bioguardia_ops' AND dataset = '{table}'"
            f" AND reason = 'type_mismatch' AND field_name = '{field}'"
        )
        staged.update(
            row[0]
            for row in trino(
                f"SELECT {file_row} FROM iceberg.gold_staging.quarantine_findings"
                f" WHERE {where}"
            )
        )
        # The Gold finding's id hashes file and row, so count them per area.
        violations[area] += int(
            trino(
                f"SELECT count(*) FROM iceberg.bioguardia_{area}"
                f".fct_bioguardia_{area}_quality_findings WHERE issue_class ="
                f" 'contract_violation' AND reason = 'type_mismatch' AND field ="
                f" '{field}' AND source_dataset = 'bioguardia_ops.{table}'"
            )[0][0]
        )
        unparsed += unparsed_findings(f"iceberg.bioguardia_{area}", area)

    rows = {row for row, _ in silver.values()}
    flagged = {row for row, flag in silver.values() if flag == "true"}
    print(
        f"planted in force: {len(planted)}, by table: {Counter(t for t, _ in planted)}"
    )
    check(f"Silver rows with no event day: {len(silver)}", set(silver) == planted)
    check("something was planted", len(planted) > 0)
    if phase == "before":
        check(f"flagged in Silver: {len(flagged)}", not flagged)
        check(f"staged type_mismatch: {staged.total()}", not staged)
        check(f"event_time_unparsed: {len(unparsed)}", sorted(unparsed) == sorted(rows))
        return failures
    saved = [
        row
        for _, _, area in TABLES.values()
        for row in unparsed_findings("iceberg.odp158_check", area)
    ]
    check(f"flagged in Silver: {len(flagged)}", flagged == rows)
    check(
        f"staged type_mismatch: {staged.total()} on {len(staged)} rows",
        staged == Counter(rows),
    )
    check(
        f"Gold contract violations: {violations.total()}",
        violations.total() == len(rows),
    )
    check(f"event_time_unparsed: {len(unparsed)}", not unparsed)
    check(f"the {len(saved)} rows unparsed before", sorted(saved) == sorted(rows))
    return failures


if __name__ == "__main__":
    sys.exit(1 if main(sys.argv[1]) else 0)

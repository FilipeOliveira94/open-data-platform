"""ODP-95 evidence: Spark-native Bronze equals the P3-13 Python parser.

For each named BioGuardia table and execution, read the landed gzip file from
MinIO, parse it with ``bronze.parse_payload`` (the P3-13 path) and the
quarantine sidecar with ``parse_quarantine_reasons``, then read the same
Bronze partition through the Trino CLI and compare every record by
``record_index``: payload columns, quarantine reasons, ``raw_object_key``.

Values stay in this process. Output is counts and column names only
(AGENTS.md section 8). Exit status 1 on any mismatch.

Run on the host with the Compose stack up (MinIO on localhost:9000, the
``trino`` service running):

    uv run python scripts/odp_95_bronze_parity.py \\
        --execution 2026-10-01-v1 --execution 2026-10-01-v2 \\
        incidents camera_trap_images soil_lab_results citizen_reports
"""

from __future__ import annotations

import argparse
import gzip
import json
import os
import subprocess
import sys

from botocore.exceptions import ClientError

from open_data_platform.contracts.load import load_bronze_contracts
from open_data_platform.lakehouse.bronze import (
    QUARANTINE_COLUMN,
    parse_payload,
    parse_quarantine_reasons,
    quarantine_key_for,
)
from open_data_platform.object_storage import client_from_env

SOURCE = "bioguardia_ops"


def _trino_rows(sql: str) -> list[dict[str, object]]:
    """Rows of ``sql`` from the Trino CLI as JSON, never printed."""
    result = subprocess.run(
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
            "JSON",
            "--execute",
            sql,
        ],
        check=False,
        capture_output=True,
        text=True,
    )
    if result.returncode != 0:
        msg = f"trino query failed (exit {result.returncode})"
        raise SystemExit(msg)
    return [json.loads(line) for line in result.stdout.splitlines() if line.strip()]


def _text(value: object) -> str | None:
    return None if value is None else str(value)


def check(client: object, bucket: str, dataset: str, execution_id: str) -> int:
    contract = next(
        c
        for c in load_bronze_contracts()
        if (c.source_id, c.dataset) == (SOURCE, dataset)
    )
    dt = execution_id[:10]
    prefix = f"raw/{SOURCE}/{dataset}/dt={dt}/execution_id={execution_id}/"
    listed = client.list_objects_v2(Bucket=bucket, Prefix=prefix).get("Contents", [])
    keys = [i["Key"] for i in listed if not i["Key"].endswith("/_COMPLETE")]
    if len(keys) != 1:
        print(f"{dataset} {execution_id}: expected one raw file, found {len(keys)}")
        return 1
    key = keys[0]
    body = gzip.decompress(client.get_object(Bucket=bucket, Key=key)["Body"].read())
    expected = parse_payload(contract, body)
    try:
        sidecar = client.get_object(Bucket=bucket, Key=quarantine_key_for(key))
        reasons = parse_quarantine_reasons(
            sidecar["Body"].read(), key=quarantine_key_for(key)
        )
    except ClientError as exc:
        if exc.response.get("Error", {}).get("Code") not in {"NoSuchKey", "404"}:
            raise
        reasons = {}
    names = [f.name for f in contract.fields]
    columns = ", ".join(
        f'"{c}"' for c in ("record_index", "raw_object_key", QUARANTINE_COLUMN, *names)
    )
    # Partition values only (an export date and version), never a row value.
    actual = _trino_rows(
        f"SELECT {columns} FROM iceberg.bronze.{SOURCE}__{dataset} "
        f"WHERE dt = '{dt}' AND execution_id = '{execution_id}'"
    )
    by_index = {int(str(row["record_index"])): row for row in actual}
    failures = 0
    if sorted(by_index) != list(range(len(expected))):
        print(
            f"{dataset} {execution_id}: record_index set differs "
            f"(bronze {len(by_index)}, parser {len(expected)})"
        )
        failures += 1
    differing: dict[str, int] = {}
    for index, record in enumerate(expected):
        row = by_index.get(index)
        if row is None:
            continue
        for name in names:
            if _text(row.get(name)) != record.get(name):
                differing[name] = differing.get(name, 0) + 1
        if _text(row.get(QUARANTINE_COLUMN)) != reasons.get(index):
            differing[QUARANTINE_COLUMN] = differing.get(QUARANTINE_COLUMN, 0) + 1
        if row.get("raw_object_key") != key:
            differing["raw_object_key"] = differing.get("raw_object_key", 0) + 1
    for name, count in sorted(differing.items()):
        print(f"{dataset} {execution_id}: column {name} differs in {count} records")
        failures += 1
    print(
        f"{dataset} {execution_id}: records={len(expected)} bronze={len(by_index)} "
        f"flagged={len(reasons)} mismatched_columns={len(differing)}"
    )
    return failures


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--execution", action="append", required=True)
    parser.add_argument("datasets", nargs="+")
    args = parser.parse_args(argv)
    env = dict(os.environ)
    env.setdefault("MINIO_ENDPOINT_URL", "http://localhost:9000")
    client = client_from_env(env)
    bucket = env.get("ODP_RAW_BUCKET", "odp-raw")
    failures = sum(
        check(client, bucket, dataset, execution_id)
        for dataset in args.datasets
        for execution_id in args.execution
    )
    print(f"parity: {'ok' if failures == 0 else f'{failures} failures'}")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())

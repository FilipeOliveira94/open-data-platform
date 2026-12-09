"""ODP-95 evidence: the P3-13 Python path against the Spark-native drop path.

Both read one landed BioGuardia table file (gzip) from MinIO:

- ``p3-13``: decompress the object and parse it with ``bronze.parse_payload``,
  the whole object in memory, as the P3-13 Bronze path does for every other
  source (it stages the parsed rows to JSONL after this step).
- ``spark``: the temporary view and SELECT that ``bronze_drops`` renders for
  that file, counted by ``run_bronze.sh`` (the same Spark launcher, driver
  memory and cores as a Bronze run). It writes no table.

Each path runs in its own child process; the result is wall seconds and the
child's peak resident memory (``ru_maxrss`` of the waited children). Only
counts, seconds and sizes are printed.

Run inside the Spark service (the repo's ``scripts`` folder is not mounted,
so the script comes on stdin):

    docker compose --profile lakehouse run --rm -T --no-deps spark \\
        python - acoustic_detections 2026-10-05-v1 < scripts/odp_95_measure.py
"""

from __future__ import annotations

import os
import resource
import subprocess
import sys
import tempfile
import time
from pathlib import Path

SOURCE = "bioguardia_ops"


def _key(client: object, bucket: str, dataset: str, execution_id: str) -> str:
    prefix = (
        f"raw/{SOURCE}/{dataset}/dt={execution_id[:10]}/execution_id={execution_id}/"
    )
    listed = client.list_objects_v2(Bucket=bucket, Prefix=prefix).get("Contents", [])
    keys = [i["Key"] for i in listed if not i["Key"].endswith("/_COMPLETE")]
    if len(keys) != 1:
        raise SystemExit(f"{dataset} {execution_id}: expected one raw file")
    return keys[0]


def _contract(dataset: str):  # noqa: ANN202
    from open_data_platform.contracts.load import load_bronze_contracts

    return next(
        c
        for c in load_bronze_contracts()
        if (c.source_id, c.dataset) == (SOURCE, dataset)
    )


# The P3-13 step in a child process: the whole object in memory, parsed to
# string rows. It prints its own peak RSS (KiB), so the Spark run's peak
# never masks it.
PARSE_CHILD = """
import gzip, os, resource, sys
from open_data_platform.contracts.load import load_bronze_contracts
from open_data_platform.lakehouse.bronze import parse_payload
from open_data_platform.object_storage import client_from_env
source, dataset, key = sys.argv[1:4]
env = dict(os.environ)
client = client_from_env(env)
body = client.get_object(Bucket=env["ODP_RAW_BUCKET"], Key=key)["Body"].read()
raw = gzip.decompress(body)
contract = next(c for c in load_bronze_contracts()
                if (c.source_id, c.dataset) == (source, dataset))
rows = parse_payload(contract, raw)
peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
print(f"rows={len(rows)} gzip_bytes={len(body)} csv_bytes={len(raw)} peak_kib={peak}")
"""


def spark_sql(dataset: str, execution_id: str) -> str:
    from open_data_platform.lakehouse import bronze_drops
    from open_data_platform.object_storage import client_from_env

    env = dict(os.environ)
    client = client_from_env(env)
    bucket = env["ODP_RAW_BUCKET"]
    key = _key(client, bucket, dataset, execution_id)
    contract = _contract(dataset)
    drop = bronze_drops.read_drop(
        client,
        bucket,
        SOURCE,
        f"raw/{SOURCE}/export_manifest/dt={execution_id[:10]}/"
        f"execution_id={execution_id}/",
        "0" * 32,
    )
    entry = drop.tables[dataset]
    head = client.head_object(Bucket=bucket, Key=key)
    metadata = {str(k).lower(): str(v) for k, v in head["Metadata"].items()}
    item = bronze_drops._Execution(  # noqa: SLF001 - measurement only
        dt=drop.dt,
        execution_id=drop.execution_id,
        key=key,
        etag="0" * 32,
        payload_format=entry.payload_format,
        columns=entry.columns,
        rows=entry.rows,
        ingestion_ts=metadata["_ingestion_ts"],
        completed_at=metadata["_ingestion_ts"],
        reasons_key=None,
    )
    views, select = bronze_drops._execution_select(  # noqa: SLF001
        contract, item, 0, bucket, env["ODP_WAREHOUSE_BUCKET"]
    )
    return "\n".join(
        [
            *views,
            "SELECT COUNT(*) AS row_count, COUNT(DISTINCT record_index) AS indexes",
            f"FROM ({select}) measured;",
        ]
    )


def _run(command: list[str], env: dict[str, str]) -> tuple[float, int, str]:
    before = resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss
    started = time.monotonic()
    result = subprocess.run(
        command, env=env, capture_output=True, text=True, check=False
    )
    seconds = time.monotonic() - started
    peak_kib = resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss
    if result.returncode != 0:
        raise SystemExit(f"{command[0]} failed with exit {result.returncode}")
    lines = [line for line in result.stdout.splitlines() if line.strip()]
    return seconds, max(peak_kib, before), lines[-1] if lines else ""


def main(argv: list[str]) -> int:
    from open_data_platform.object_storage import client_from_env

    # --spark-only: a full-scale file, where the P3-13 parse would need more
    # memory than the host has (its peak is then an extrapolated estimate).
    spark_only = "--spark-only" in argv
    dataset, execution_id = [a for a in argv if a != "--spark-only"]
    env = dict(os.environ)
    key = _key(client_from_env(env), env["ODP_RAW_BUCKET"], dataset, execution_id)
    with tempfile.TemporaryDirectory(dir="/opt/odp/work") as scratch:
        # Spark runs first, as the only child so far: its peak is its own.
        sql = Path(scratch) / "measure.sql"
        sql.write_text(spark_sql(dataset, execution_id), encoding="utf-8")
        spark_s, spark_kib, spark_out = _run(
            ["bash", "/opt/odp/spark/run_bronze.sh"], {**env, "ODP_SPARK_SQL": str(sql)}
        )
        print(
            f"spark {dataset} {execution_id}: seconds={spark_s:.1f} "
            f"peak_rss_mib={spark_kib // 1024} result={spark_out.split()}"
        )
        if spark_only:
            return 0
        p3_s, _kib, p3_out = _run(
            [sys.executable, "-c", PARSE_CHILD, SOURCE, dataset, key], env
        )
        fields = dict(item.split("=", 1) for item in p3_out.split())
        print(
            f"p3-13 {dataset} {execution_id}: seconds={p3_s:.1f} "
            f"peak_rss_mib={int(fields['peak_kib']) // 1024} rows={fields['rows']} "
            f"gzip_bytes={fields['gzip_bytes']} csv_bytes={fields['csv_bytes']}"
        )
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))

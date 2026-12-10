"""Merged Silver equals a replace over the same Bronze, in Spark (ODP-133).

Needs the lakehouse services (``make up``; Spark runs in the ``spark``
service). The test renders the real Silver scripts for a scratch copy of the
``olist_synth_cdc.orders`` contract (source id ``odpt<run>``), so it writes
only scratch tables: ``bronze.odpt<run>__orders`` and
``silver.odpt<run>__orders``, plus a copy table. It runs one ``spark-sql``
file that:

1. loads Bronze batch 1 and bootstraps Silver with the replace script;
2. loads batch 2 and batch 3 and merges each with the merge script;
3. copies the merged table, merges batch 3 again, and compares (a re-run);
4. replaces Silver from all of Bronze and compares it with the merged copy,
   every column, ``EXCEPT ALL`` both ways.

The batches hold the cases the merge guard must order as the replace does:
an update, a late older row, an ``updated_at`` tie broken by ingestion time,
a NULL (cast-failed) ``updated_at`` on either side, a newer quarantined row,
a null key, a key that first arrives in a later batch, an ``updated_at`` and
ingestion-time tie broken by ``execution_id``, and a ``record_index`` tie
that only a numeric comparison orders (``9`` < ``10``).

The same steps run a second time on a merge-on-read table
(``table_properties``), which must end with delete files and the property.

Rows are synthetic. The output is counts and property values; the scratch
tables and their quality counts are removed at the end.

Run with ``uv run pytest -m integration`` and this file's path.
"""

from __future__ import annotations

import os
import subprocess
import uuid
from dataclasses import replace
from pathlib import Path

import pytest

from open_data_platform.contracts.load import load_lakehouse_contracts
from open_data_platform.contracts.model import DataContract
from open_data_platform.lakehouse.bronze import bronze_columns
from open_data_platform.lakehouse.silver.common import (
    DedupPolicy,
    SilverBatch,
    render_silver_sql,
)
from open_data_platform.lakehouse.silver.olist_synth_cdc import POLICIES

pytestmark = pytest.mark.integration

ROOT = Path(__file__).resolve().parents[3]
WORK = "/opt/odp/work/test-silver-merge"
BUCKET = os.environ.get("ODP_WAREHOUSE_BUCKET", "odp-warehouse")
RESULT = "odp-result"
MOR = (("write.merge.mode", "merge-on-read"), ("write.update.mode", "merge-on-read"))

T0 = "2026-12-01T10:00:00Z"
T1 = "2026-12-02T10:00:00Z"
T2 = "2026-12-03T10:00:00Z"
T3 = "2026-12-04T10:00:00Z"
BAD = "not-a-timestamp"

# (key, updated_at, status, extra) per batch; extra may set a quarantine
# reason, a record index, or a null key.
BATCHES: tuple[tuple[str, str, tuple[tuple[str | None, str, str, dict], ...]], ...] = (
    (
        "w1",
        "2026-12-01T03:00:00Z",
        (
            ("k1", T1, "created", {}),
            ("k2", T2, "created", {}),
            ("k3", T1, "created", {}),
            ("k4", T1, "created", {}),
            ("k5", BAD, "created", {}),
            ("k6", T1, "created", {}),
            ("k9", T0, "created", {}),
        ),
    ),
    (
        "w2",
        "2026-12-02T03:00:00Z",
        (
            ("k1", T2, "shipped", {}),  # newer: replaces
            ("k2", T1, "late", {}),  # older, arrived late: ignored
            ("k3", T1, "tie", {}),  # same updated_at, later ingestion: replaces
            ("k4", BAD, "bad", {}),  # NULL updated_at: never beats a value
            ("k5", T1, "fixed", {}),  # a value beats the NULL
            ("k6", T3, "quarantined", {"_quarantine_reasons": "bad_value"}),
            (None, T3, "no-key", {}),
            ("k9", T1, "w2", {}),
            ("k10", T1, "idx-9", {"record_index": "9"}),
            ("k10", T1, "idx-10", {"record_index": "10"}),
        ),
    ),
    (
        "w3",
        # Same ingestion time as w2: execution_id breaks the k9 tie.
        "2026-12-02T03:00:00Z",
        (
            ("k7", T0, "new", {}),  # first seen in a later batch
            ("k8", T1, "first", {}),
            ("k8", T2, "second", {}),  # two rows of one key in one batch
            ("k9", T1, "w3", {}),
        ),
    ),
)


def _contract(source_id: str) -> DataContract:
    orders = next(
        item
        for item in load_lakehouse_contracts()
        if (item.source_id, item.dataset) == ("olist_synth_cdc", "orders")
    )
    return replace(orders, source_id=source_id)


def _key(source_id: str, day: int, execution: str) -> str:
    return (
        f"raw/{source_id}/orders/dt=2026-12-{day:02d}/"
        f"execution_id={execution}/part-0.json"
    )


def _value(value: str | None) -> str:
    if value is None:
        return "NULL"
    assert "'" not in value and "\\" not in value
    return f"'{value}'"


def _bronze_sql(contract: DataContract) -> tuple[str, tuple[str, ...], list[str]]:
    """Bronze DDL, the batch keys, and one INSERT per batch."""
    columns = bronze_columns(contract)
    table = f"bronze.`{contract.source_id}__orders`"
    ddl = (
        f"CREATE TABLE {table} ("
        + ", ".join(f"`{name}` STRING" for name in columns)
        + ") USING iceberg PARTITIONED BY (`dt`) "
        f"LOCATION 's3a://{BUCKET}/test/{contract.source_id}/bronze_orders' "
        "TBLPROPERTIES ('format-version' = '2');"
    )
    keys: list[str] = []
    inserts: list[str] = []
    for day, (execution, ingested, rows) in enumerate(BATCHES, start=1):
        key = _key(contract.source_id, day, execution)
        keys.append(key)
        values: list[str] = []
        for index, (order_id, updated_at, status, extra) in enumerate(rows):
            row = {name: None for name in columns}
            row.update(
                {
                    "source_id": contract.source_id,
                    "execution_id": execution,
                    "_ingestion_ts": ingested,
                    "raw_object_key": key,
                    "record_index": str(index),
                    "dt": f"2026-12-{day:02d}",
                    "_execution_completed_ts": ingested,
                    "_raw_etag": f"etag-{execution}",
                    "order_id": order_id,
                    "customer_id": f"c-{order_id}",
                    "order_status": status,
                    "order_purchase_timestamp": T0,
                    "order_estimated_delivery_date": T3,
                    "updated_at": updated_at,
                }
            )
            row.update(extra)
            values.append("(" + ", ".join(_value(row[n]) for n in columns) + ")")
        inserts.append(
            f"INSERT INTO {table} ("
            + ", ".join(f"`{name}`" for name in columns)
            + ") VALUES\n  "
            + ",\n  ".join(values)
            + ";"
        )
    return ddl, tuple(keys), inserts


def _result(name: str, expression: str) -> str:
    return f"SELECT '{RESULT}', '{name}', CAST(({expression}) AS STRING);"


def _differ(left: str, right: str) -> str:
    return (
        f"SELECT COUNT(*) FROM (SELECT * FROM {left} EXCEPT ALL SELECT * FROM {right})"
    )


def _scenario(source_id: str, policy: DedupPolicy) -> tuple[str, str]:
    """The test SQL for one scratch source, and its cleanup SQL."""
    contract = _contract(source_id)
    silver = f"silver.`{source_id}__orders`"
    copy = f"silver.`{source_id}__orders_merged`"
    ddl, keys, inserts = _bronze_sql(contract)

    def merge(*batch: str) -> str:
        return render_silver_sql(
            contract, BUCKET, policy, run_label=source_id, batch=SilverBatch(batch)
        )

    rebuild = render_silver_sql(contract, BUCKET, policy, run_label=source_id)
    lines = [
        "CREATE NAMESPACE IF NOT EXISTS bronze;",
        ddl,
        inserts[0],
        rebuild,
        inserts[1],
        merge(keys[1]),
        inserts[2],
        merge(keys[2]),
        f"CREATE TABLE {copy} USING iceberg "
        f"LOCATION 's3a://{BUCKET}/test/{source_id}/merged_copy' "
        f"AS SELECT * FROM {silver};",
        # A re-run of the last batch (or a retry after a lost registry write).
        merge(keys[2]),
        _result(f"{source_id}.rerun_added", _differ(silver, copy)),
        _result(f"{source_id}.rerun_removed", _differ(copy, silver)),
    ]
    if policy.table_properties:
        lines.append(
            _result(
                f"{source_id}.delete_files",
                f"SELECT COUNT(*) FROM {silver}.delete_files",
            )
        )
        lines.append(f"SHOW TBLPROPERTIES {silver} ('write.merge.mode');")
    lines += [
        rebuild,
        _result(f"{source_id}.rows", f"SELECT COUNT(*) FROM {silver}"),
        _result(f"{source_id}.merged_rows", f"SELECT COUNT(*) FROM {copy}"),
        _result(f"{source_id}.only_in_replace", _differ(silver, copy)),
        _result(f"{source_id}.only_in_merge", _differ(copy, silver)),
        _result(
            f"{source_id}.k9_execution",
            f"SELECT execution_id FROM {copy} WHERE order_id = 'k9'",
        ),
        _result(
            f"{source_id}.k10_status",
            f"SELECT order_status FROM {copy} WHERE order_id = 'k10'",
        ),
    ]
    cleanup = "\n".join(
        [
            f"DROP TABLE IF EXISTS {copy} PURGE;",
            f"DROP TABLE IF EXISTS {silver} PURGE;",
            f"DROP TABLE IF EXISTS bronze.`{source_id}__orders` PURGE;",
            "DELETE FROM silver_audit.`quality_counts` "
            f"WHERE source_id = '{source_id}';",
        ]
    )
    return "\n".join(lines), cleanup


def _spark_sql(sql: str, name: str) -> str:
    path = f"{WORK}/{name}.sql"
    command = (
        f"mkdir -p {WORK} && cat > {path} && "
        f"ODP_SPARK_SQL={path} bash /opt/odp/spark/run_silver.sh; "
        f"status=$?; rm -f {path}; exit $status"
    )
    completed = subprocess.run(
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
        input=sql,
        capture_output=True,
        text=True,
        timeout=1800,
    )
    assert completed.returncode == 0, "spark-sql failed"
    return completed.stdout


def _results(stdout: str) -> dict[str, str]:
    found: dict[str, str] = {}
    for line in stdout.splitlines():
        parts = line.split("\t")
        if len(parts) == 3 and parts[0] == RESULT:
            found[parts[1]] = parts[2]
        elif len(parts) == 2 and parts[0] == "write.merge.mode":
            found["write.merge.mode"] = parts[1]
    return found


def test_merged_silver_equals_a_replace_on_the_same_bronze() -> None:
    run = uuid.uuid4().hex[:8]
    cow, mor = f"odpt{run}c", f"odpt{run}m"
    base = POLICIES["orders"]
    cow_sql, cow_cleanup = _scenario(cow, base)
    mor_sql, mor_cleanup = _scenario(mor, replace(base, table_properties=MOR))
    try:
        found = _results(_spark_sql(cow_sql + "\n" + mor_sql, f"test-{run}"))
    finally:
        _spark_sql(cow_cleanup + "\n" + mor_cleanup, f"cleanup-{run}")
    for source in (cow, mor):
        # k1..k10 less k6's quarantined update; k6 keeps its batch-1 row.
        assert found[f"{source}.rows"] == "10", source
        assert found[f"{source}.merged_rows"] == "10", source
        assert found[f"{source}.only_in_replace"] == "0", source
        assert found[f"{source}.only_in_merge"] == "0", source
        assert found[f"{source}.rerun_added"] == "0", source
        assert found[f"{source}.rerun_removed"] == "0", source
        assert found[f"{source}.k9_execution"] == "w3", source
        assert found[f"{source}.k10_status"] == "idx-10", source
    assert int(found[f"{mor}.delete_files"]) > 0
    assert found["write.merge.mode"] == "merge-on-read"

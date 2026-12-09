"""Storage per Iceberg table after each refresh (ODP-95).

Snapshot expiry (ODP-60) is deferred, so every file a table ever committed
stays in object storage. ``lakehouse_state.storage_bytes`` records, per run
and table:

- ``stored_bytes`` and ``stored_objects``: every object under the table's
  location (data, delete and metadata files of all snapshots), as listed.
- ``live_bytes``, ``data_files``, ``delete_files``, ``total_records``: the
  current snapshot's summary, what a reader scans now.
- ``snapshots``: snapshots the metadata still lists.

``stored_bytes`` growing faster than ``live_bytes`` is what the old
snapshots cost; a growing ``delete_files`` count is the read cost of
merge-on-read until compaction (ODP-60). The step that records it never
fails the refresh: an error prints its type and records nothing.
Only names, counts and sizes are stored.
"""

from __future__ import annotations

import json
import sys
from collections.abc import Callable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import TYPE_CHECKING

from open_data_platform.lakehouse.iceberg_catalog import CATALOG_NAME
from open_data_platform.lakehouse.promotion_registry import SCHEMA, state_transaction

if TYPE_CHECKING:
    from botocore.client import BaseClient

DDL = (
    f"CREATE SCHEMA IF NOT EXISTS {SCHEMA}",
    f"""CREATE TABLE IF NOT EXISTS {SCHEMA}.storage_bytes (
        run_label text NOT NULL,
        namespace text NOT NULL,
        table_name text NOT NULL,
        stored_bytes bigint NOT NULL CHECK (stored_bytes >= 0),
        stored_objects integer NOT NULL CHECK (stored_objects >= 0),
        live_bytes bigint CHECK (live_bytes >= 0),
        data_files integer CHECK (data_files >= 0),
        delete_files integer CHECK (delete_files >= 0),
        total_records bigint CHECK (total_records >= 0),
        snapshots integer NOT NULL CHECK (snapshots >= 0),
        recorded_at timestamptz NOT NULL,
        PRIMARY KEY (run_label, namespace, table_name)
    )""",
)


@dataclass(frozen=True, slots=True)
class TableStorage:
    """Stored and live size of one Iceberg table."""

    namespace: str
    table_name: str
    stored_bytes: int
    stored_objects: int
    live_bytes: int | None
    data_files: int | None
    delete_files: int | None
    total_records: int | None
    snapshots: int


def table_storage(
    namespace: str,
    table_name: str,
    metadata: Mapping[str, object],
    objects: Sequence[tuple[str, int]],
) -> TableStorage:
    """Combine the listing of a table's location with its current snapshot."""
    snapshots = [s for s in _list(metadata.get("snapshots"))]
    current = metadata.get("current-snapshot-id")
    summary: Mapping[str, object] = next(
        (
            s.get("summary") or {}
            for s in snapshots
            if s.get("snapshot-id") == current and isinstance(s.get("summary"), dict)
        ),
        {},
    )
    return TableStorage(
        namespace=namespace,
        table_name=table_name,
        stored_bytes=sum(size for _key, size in objects),
        stored_objects=len(objects),
        live_bytes=_count(summary.get("total-files-size")),
        data_files=_count(summary.get("total-data-files")),
        delete_files=_count(summary.get("total-delete-files")),
        total_records=_count(summary.get("total-records")),
        snapshots=len(snapshots),
    )


def measure_tables(
    client: BaseClient,
    catalog_rows: Sequence[tuple[str, str, str]],
) -> Iterator[TableStorage]:
    """``(namespace, table, metadata_location)`` rows to their storage."""
    for namespace, table, location in catalog_rows:
        bucket, key = _split_s3(location)
        metadata = json.loads(client.get_object(Bucket=bucket, Key=key)["Body"].read())
        table_location = metadata.get("location")
        if not isinstance(table_location, str):
            msg = f"{namespace}.{table}: metadata has no location"
            raise ValueError(msg)
        root_bucket, root = _split_s3(table_location)
        objects = list(_list_sizes(client, root_bucket, root.rstrip("/") + "/"))
        yield table_storage(namespace, table, metadata, objects)


def record_storage(
    client: BaseClient,
    env: Mapping[str, str],
    run_label: str,
    *,
    now: Callable[[], datetime] = lambda: datetime.now(UTC),
) -> int:
    """Measure every catalog table and store one row each. Return the count."""
    with state_transaction(env, "storage") as conn:
        rows = conn.execute(
            "SELECT table_namespace, table_name, metadata_location "
            "FROM iceberg_tables WHERE catalog_name = %s "
            "ORDER BY table_namespace, table_name",
            (CATALOG_NAME,),
        ).fetchall()
    measured = list(
        measure_tables(client, [(str(a), str(b), str(c)) for a, b, c in rows])
    )
    recorded = now()
    with state_transaction(env, "storage") as conn:
        for statement in DDL:
            conn.execute(statement)
        conn.execute(
            f"DELETE FROM {SCHEMA}.storage_bytes WHERE run_label = %s", (run_label,)
        )
        for item in measured:
            conn.execute(
                f"INSERT INTO {SCHEMA}.storage_bytes (run_label, namespace, "
                "table_name, stored_bytes, stored_objects, live_bytes, data_files, "
                "delete_files, total_records, snapshots, recorded_at) "
                "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
                (
                    run_label,
                    item.namespace,
                    item.table_name,
                    item.stored_bytes,
                    item.stored_objects,
                    item.live_bytes,
                    item.data_files,
                    item.delete_files,
                    item.total_records,
                    item.snapshots,
                    recorded,
                ),
            )
    return len(measured)


def record_storage_safely(
    client: BaseClient, env: Mapping[str, str], run_label: str
) -> bool:
    """``record_storage`` that prints the error type instead of failing."""
    try:
        count = record_storage(client, env, run_label)
    except Exception as exc:  # noqa: BLE001 - a measurement never fails the refresh
        print(f"storage: not recorded ({type(exc).__name__})", file=sys.stderr)
        return False
    print(f"storage: {count} tables recorded")
    return True


def _split_s3(location: str) -> tuple[str, str]:
    scheme, _, rest = location.partition("://")
    bucket, _, key = rest.partition("/")
    if scheme not in {"s3", "s3a"} or not bucket or not key:
        msg = "location is not an S3 path"
        raise ValueError(msg)
    return bucket, key


def _list_sizes(
    client: BaseClient, bucket: str, prefix: str
) -> Iterator[tuple[str, int]]:
    token: str | None = None
    while True:
        kwargs: dict[str, object] = {"Bucket": bucket, "Prefix": prefix}
        if token is not None:
            kwargs["ContinuationToken"] = token
        response = client.list_objects_v2(**kwargs)
        for item in response.get("Contents", []):
            yield str(item["Key"]), int(item.get("Size", 0))
        if not response.get("IsTruncated"):
            return
        token = response.get("NextContinuationToken")
        if not isinstance(token, str) or not token:
            return


def _count(value: object) -> int | None:
    try:
        number = int(str(value))
    except ValueError:
        return None
    return number if number >= 0 else None


def _list(value: object) -> list[dict]:
    return (
        [item for item in value if isinstance(item, dict)]
        if isinstance(value, list)
        else []
    )

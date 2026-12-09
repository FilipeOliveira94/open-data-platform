"""Storage per Iceberg table (ODP-95). No MinIO or Postgres."""

from __future__ import annotations

import json

import pytest
from fake_s3 import FakeS3

from open_data_platform.lakehouse import storage
from open_data_platform.lakehouse.iceberg_catalog import current_columns

WAREHOUSE = "odp-warehouse"
ROOT = "bronze/bioguardia_ops/incidents"


def _metadata(current: int | None = 2) -> dict:
    return {
        "location": f"s3a://{WAREHOUSE}/{ROOT}",
        "current-snapshot-id": current,
        "current-schema-id": 1,
        "schemas": [
            {"schema-id": 0, "fields": [{"id": 1, "name": "a"}]},
            {
                "schema-id": 1,
                "fields": [{"id": 1, "name": "a"}, {"id": 2, "name": "b"}],
            },
        ],
        "snapshots": [
            {"snapshot-id": 1, "summary": {"total-files-size": "10"}},
            {
                "snapshot-id": 2,
                "summary": {
                    "total-files-size": "300",
                    "total-data-files": "3",
                    "total-delete-files": "2",
                    "total-records": "41",
                },
            },
        ],
    }


def test_storage_combines_the_listing_with_the_current_snapshot() -> None:
    objects = [("data/a.parquet", 200), ("data/b.parquet", 100), ("metadata/m.json", 7)]
    measured = storage.table_storage("bronze", "t", _metadata(), objects)
    assert measured == storage.TableStorage(
        namespace="bronze",
        table_name="t",
        stored_bytes=307,
        stored_objects=3,
        live_bytes=300,
        data_files=3,
        delete_files=2,
        total_records=41,
        snapshots=2,
    )


def test_a_table_without_a_current_snapshot_has_no_live_counts() -> None:
    measured = storage.table_storage("bronze", "t", _metadata(current=None), [])
    assert (measured.live_bytes, measured.data_files, measured.delete_files) == (
        None,
        None,
        None,
    )
    assert (measured.stored_bytes, measured.snapshots) == (0, 2)


def test_measure_lists_only_the_table_location() -> None:
    s3 = FakeS3()
    metadata_key = f"{ROOT}/metadata/00002.metadata.json"
    s3.put_object(
        Bucket=WAREHOUSE, Key=metadata_key, Body=json.dumps(_metadata()).encode()
    )
    s3.put_object(Bucket=WAREHOUSE, Key=f"{ROOT}/data/x.parquet", Body=b"12345")
    s3.put_object(Bucket=WAREHOUSE, Key=f"{ROOT}_other/data/y.parquet", Body=b"1")
    rows = [("bronze", "incidents", f"s3a://{WAREHOUSE}/{metadata_key}")]

    (measured,) = storage.measure_tables(s3, rows)  # type: ignore[arg-type]

    listed = [key for op, _b, key in s3.calls if op == "list_objects_v2"]
    assert listed == [f"{ROOT}/"]
    assert measured.stored_objects == 2
    assert measured.delete_files == 2


def test_recording_never_fails_and_names_only_the_error_type(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    def broken(*_args: object, **_kwargs: object) -> int:
        msg = "password=planted-secret"
        raise RuntimeError(msg)

    monkeypatch.setattr(storage, "record_storage", broken)
    assert storage.record_storage_safely(FakeS3(), {}, "run") is False  # type: ignore[arg-type]
    captured = capsys.readouterr()
    assert "RuntimeError" in captured.err
    assert "planted-secret" not in captured.err + captured.out


def test_current_columns_follow_the_current_schema() -> None:
    assert current_columns(_metadata()) == ("a", "b")
    assert current_columns({"current-schema-id": 9, "schemas": []}) == ()

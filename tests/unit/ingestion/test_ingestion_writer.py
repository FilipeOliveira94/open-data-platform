"""Unit tests for the minimal raw writer (mocked S3 client)."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any
from unittest.mock import MagicMock

import pytest
from botocore.exceptions import ClientError

from open_data_platform.ingestion.writer import write_raw_object


def _client_error() -> ClientError:
    return ClientError(
        {"Error": {"Code": "404", "Message": "Not Found"}},
        "HeadBucket",
    )


def test_write_raw_object_puts_key_and_metadata() -> None:
    client = MagicMock()
    client.head_bucket.side_effect = _client_error()
    ts = datetime(2026, 10, 18, 15, 0, 0, tzinfo=UTC)
    body = b'{"ok": true}'

    result = write_raw_object(
        client,
        bucket="odp-raw",
        body=body,
        source_id="dummyjson_products",
        dataset="products",
        execution_id="run-001",
        object_name="products.json",
        ingestion_ts=ts,
        content_type="application/json",
    )

    assert result.bucket == "odp-raw"
    assert result.key == (
        "raw/dummyjson_products/products/dt=2026-10-18/"
        "execution_id=run-001/products.json"
    )
    assert result.metadata.source_id == "dummyjson_products"
    assert result.metadata.execution_id == "run-001"
    assert result.metadata.to_object_metadata()["_ingestion_ts"] == (
        "2026-10-18T15:00:00Z"
    )

    client.create_bucket.assert_called_once_with(Bucket="odp-raw")
    client.put_object.assert_called_once_with(
        Bucket="odp-raw",
        Key=result.key,
        Body=body,
        Metadata={
            "source_id": "dummyjson_products",
            "execution_id": "run-001",
            "_ingestion_ts": "2026-10-18T15:00:00Z",
        },
        ContentType="application/json",
    )


def test_write_raw_object_same_identity_same_key() -> None:
    client = MagicMock()
    client.head_bucket.return_value = {}
    ts = datetime(2026, 10, 18, 12, 0, 0, tzinfo=UTC)
    kwargs: dict[str, Any] = {
        "bucket": "odp-raw",
        "source_id": "olist_brazilian_ecommerce",
        "dataset": "orders",
        "execution_id": "backfill-1",
        "object_name": "orders.csv",
        "ingestion_ts": ts,
    }

    first = write_raw_object(client, body=b"v1", **kwargs)
    second = write_raw_object(client, body=b"v2", **kwargs)

    assert first.key == second.key
    assert client.put_object.call_count == 2
    assert client.put_object.call_args_list[0].kwargs["Body"] == b"v1"
    assert client.put_object.call_args_list[1].kwargs["Body"] == b"v2"


def test_write_raw_object_quarantine_prefix_uses_the_sidecar_key() -> None:
    client = MagicMock()
    client.head_bucket.return_value = {}
    ts = datetime(2026, 10, 26, 12, tzinfo=UTC)

    result = write_raw_object(
        client,
        bucket="odp-raw",
        body=b"{}\n",
        source_id="ibge_localidades",
        dataset="municipios",
        execution_id="run-001",
        object_name="municipios.json",
        ingestion_ts=ts,
        content_type="application/x-ndjson",
        prefix="quarantine",
    )

    assert result.key == (
        "quarantine/ibge_localidades/municipios/dt=2026-10-26/"
        "execution_id=run-001/municipios.json.jsonl"
    )
    assert client.put_object.call_args.kwargs["Key"] == result.key
    assert client.put_object.call_args.kwargs["Metadata"]["source_id"] == (
        "ibge_localidades"
    )


def test_write_raw_object_rejects_an_unknown_prefix() -> None:
    with pytest.raises(ValueError, match="prefix must be raw or quarantine"):
        write_raw_object(
            MagicMock(),
            bucket="odp-raw",
            body=b"x",
            source_id="demo_storefront",
            dataset="clickstream",
            execution_id="run-001",
            object_name="events.jsonl",
            prefix="bronze",
        )


def test_completion_marker_lists_object_names_without_row_values() -> None:
    import json

    from open_data_platform.ingestion.writer import (
        clear_completion_marker,
        write_completion_marker,
    )

    client = MagicMock()
    client.head_bucket.return_value = {}
    ts = datetime(2026, 10, 18, 15, 0, 0, tzinfo=UTC)
    done = datetime(2026, 10, 18, 15, 5, 0, tzinfo=UTC)
    identity: dict[str, Any] = {
        "bucket": "odp-raw",
        "source_id": "dummyjson_products",
        "dataset": "products",
        "execution_id": "run-001",
        "ingestion_ts": ts,
    }
    expected_key = (
        "raw/dummyjson_products/products/dt=2026-10-18/execution_id=run-001/_COMPLETE"
    )

    assert clear_completion_marker(client, **identity) == expected_key
    client.delete_object.assert_called_once_with(Bucket="odp-raw", Key=expected_key)

    key = write_completion_marker(
        client,
        object_names=("b.json", "a.json"),
        completed_at=done,
        **identity,
    )

    assert key == expected_key
    body = json.loads(client.put_object.call_args.kwargs["Body"])
    assert body == {
        "completed_at": "2026-10-18T15:05:00Z",
        "dataset": "products",
        "execution_id": "run-001",
        "object_count": 2,
        "object_names": ["a.json", "b.json"],
        "source_id": "dummyjson_products",
    }


def test_completion_marker_needs_an_object() -> None:
    from open_data_platform.ingestion.writer import write_completion_marker

    with pytest.raises(ValueError, match="at least one object"):
        write_completion_marker(
            MagicMock(),
            bucket="odp-raw",
            source_id="ibge_localidades",
            dataset="municipios",
            execution_id="run-001",
            ingestion_ts=datetime(2026, 10, 18, tzinfo=UTC),
            object_names=(),
        )


def test_partition_date_sets_dt_and_a_path_body_is_uploaded(tmp_path) -> None:
    """ODP-94: ``dt=`` is the business date; a file goes up in parts."""
    client = MagicMock()
    payload = tmp_path / "zones.csv.gz"
    payload.write_bytes(b"\x1f\x8b gzip bytes")
    ts = datetime(2026, 12, 9, 23, 30, tzinfo=UTC)

    result = write_raw_object(
        client,
        bucket="odp-raw",
        body=payload,
        source_id="bioguardia_ops",
        dataset="zones",
        execution_id="2026-12-02-v1",
        object_name="zones.csv.gz",
        ingestion_ts=ts,
        content_type="application/gzip",
        partition_date=datetime(2026, 12, 2).date(),
    )

    assert result.key == (
        "raw/bioguardia_ops/zones/dt=2026-12-02/execution_id=2026-12-02-v1/zones.csv.gz"
    )
    client.put_object.assert_not_called()
    call = client.upload_file.call_args.kwargs
    assert call["Filename"] == str(payload)
    assert call["Key"] == result.key
    assert call["ExtraArgs"]["ContentType"] == "application/gzip"
    assert call["ExtraArgs"]["Metadata"]["execution_id"] == "2026-12-02-v1"

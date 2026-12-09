"""Streaming read and classification (ODP-94): same findings as in memory."""

from __future__ import annotations

import gzip
import io
from decimal import Decimal

import pytest

from open_data_platform.contracts import stream
from open_data_platform.contracts.load import contract_from_mapping
from open_data_platform.contracts.records import (
    PayloadStructureError,
    classify_records,
)
from open_data_platform.contracts.stream import classify_stream, iter_payload_records


def _contract(payload_format: str = "csv", compression: str | None = "gzip"):
    data = {
        "contract_version": 1,
        "source_id": "bioguardia_ops",
        "dataset": "notes_table",
        "description": "d",
        "payload_format": payload_format,
        "grain": "g",
        "primary_key": ["id", "seq"],
        "fields": [
            _field("id", "string"),
            _field("seq", "integer"),
            _field("amount", "decimal", nullable=True, precision=8, scale=2),
            _field("notes", "string", nullable=True),
        ],
        "on_invalid": "quarantine_flag",
        "on_structural_error": "fail_batch",
        "update_pattern": "append_only",
        "governance": {"source_family": "conservation_analysis", "owner": "platform"},
        "provenance": {"system": "generator"},
        "changelog": [{"version": 1, "note": "n"}],
    }
    if compression:
        data["compression"] = compression
    return contract_from_mapping(data, origin="test")


def _field(name: str, kind: str, nullable: bool = False, **extra) -> dict:
    return {
        "name": name,
        "type": kind,
        "nullable": nullable,
        "classification": "internal",
        "description": name,
        **extra,
    }


CSV = (
    "id,seq,amount,notes\n"
    'a,1,10.50,"first line\nsecond line, with comma"\n'
    "a,2,oops,\n"
    ",3,1.00,\n"
    "b,1,2.00,\n"
    "b,1,3.00,conflicting duplicate\n"
    "c,x,1.00,\n"
)


def _records(contract, body: bytes):
    return list(iter_payload_records(contract, io.BytesIO(body)))


def test_gzip_csv_counts_a_quoted_multi_line_cell_as_one_record() -> None:
    records = _records(_contract(), gzip.compress(CSV.encode()))
    assert len(records) == 6
    assert records[0]["notes"] == "first line\nsecond line, with comma"
    assert records[0]["amount"] == Decimal("10.50")


def test_plain_and_jsonl_payloads_are_read() -> None:
    plain = _contract(compression=None)
    assert len(_records(plain, CSV.encode())) == 6
    jsonl = _contract("jsonl")
    body = gzip.compress(
        b'{"id": "a", "seq": 1, "amount": 1.25}\n{"id": "b", "seq": 2}\n'
    )
    records = _records(jsonl, body)
    assert [r["id"] for r in records] == ["a", "b"]
    assert records[0]["amount"] == Decimal("1.25")


def test_streamed_findings_equal_the_in_memory_classifier() -> None:
    contract = _contract()
    body = gzip.compress(CSV.encode())
    expected = classify_records(contract, _records(contract, body))
    result = classify_stream(
        contract, lambda: iter_payload_records(contract, io.BytesIO(body))
    )
    assert result.record_count == 6
    assert result.findings == expected
    assert {(f.record_index, f.reason) for f in expected} >= {
        (1, "type_mismatch"),
        (2, "null_violation"),
        (3, "duplicate_primary_key"),
        (4, "duplicate_primary_key"),
        (5, "type_mismatch"),
    }


def test_a_hash_collision_never_reports_a_duplicate(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Every key hashes alike: only keys that are really equal are duplicates."""
    monkeypatch.setattr(stream, "_key_hash", lambda token: 42)
    contract = _contract()
    body = gzip.compress(CSV.encode())
    result = classify_stream(
        contract, lambda: iter_payload_records(contract, io.BytesIO(body))
    )
    duplicates = sorted(
        f.record_index for f in result.findings if f.reason == "duplicate_primary_key"
    )
    assert duplicates == [3, 4]


@pytest.mark.parametrize(
    ("body", "phrase"),
    [
        (gzip.compress(b"id,seq,amount\na,1,2\n"), "header"),
        (gzip.compress(b"id,seq,amount,notes\na,1,2\n"), "CSV row 0"),
        (gzip.compress(CSV.encode())[:-12], "unreadable"),
        (b"not gzip at all", "unreadable"),
        (gzip.compress(b"\xff\xfe,seq,amount,notes\n"), "unreadable"),
    ],
)
def test_unreadable_payloads_raise_a_structure_error(body: bytes, phrase: str) -> None:
    with pytest.raises(PayloadStructureError, match=phrase):
        _records(_contract(), body)


def test_a_blank_jsonl_line_is_a_structure_error() -> None:
    body = gzip.compress(b'{"id": "a", "seq": 1}\n\n{"id": "b", "seq": 2}\n')
    with pytest.raises(PayloadStructureError, match="line 1 is empty"):
        _records(_contract("jsonl"), body)


def test_structure_errors_name_no_value() -> None:
    secret = "PLANTED-SECRET-VALUE"
    body = gzip.compress(f"id,seq,amount,notes\n{secret},1,2,x,extra\n".encode())
    with pytest.raises(PayloadStructureError) as caught:
        _records(_contract(), body)
    assert secret not in str(caught.value)

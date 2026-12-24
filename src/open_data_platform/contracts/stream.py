"""Read and classify a payload as a stream of records (ODP-94).

``records.classify_records`` holds every record in memory. A BioGuardia table
can hold about 19M records a day, so this module reads one record at a time,
from plain or gzip bytes, and keeps only the findings and one 8-byte hash per
primary key, in a temporary SQLite file. A hash that repeats is a candidate;
a second pass over the payload compares the exact key values, so a hash
collision never reports a duplicate.

The findings equal ``classify_records`` on the same records, in the same
order (a unit test checks).
"""

from __future__ import annotations

import csv
import gzip
import hashlib
import io
import sqlite3
import tempfile
import zlib
from collections.abc import Callable, Iterable, Iterator, Mapping
from contextlib import closing
from dataclasses import dataclass
from pathlib import Path
from typing import BinaryIO

from open_data_platform.contracts import decimals
from open_data_platform.contracts.model import DataContract
from open_data_platform.contracts.records import (
    InvalidRecord,
    PayloadStructureError,
    check_record,
    duplicate_finding,
    parsed_csv_record,
    record_snapshot,
    reference_ids,
    require_resolved_days,
)

_BATCH = 50_000


@dataclass(frozen=True, slots=True)
class StreamClassification:
    """The record count of a payload and its findings."""

    record_count: int
    findings: tuple[InvalidRecord, ...]


def iter_payload_records(
    contract: DataContract, payload: BinaryIO
) -> Iterator[dict[str, object]]:
    """Yield the records of ``payload`` one at a time, as the classifier reads them.

    ``payload`` holds the bytes as they land in raw: gzip when the contract
    says ``compression: gzip``. A CSV payload has a header whose names equal
    the contract's fields; a JSONL payload has one JSON object per line. A
    payload that cannot be read raises ``PayloadStructureError`` naming the
    dataset and the record index, never a value.
    """
    if contract.payload_format not in {"csv", "jsonl"}:
        msg = f"{contract.dataset}: streaming reads csv or jsonl only"
        raise PayloadStructureError(msg)
    raw: BinaryIO = payload
    if contract.compression == "gzip":
        raw = gzip.GzipFile(fileobj=payload, mode="rb")  # type: ignore[assignment]
    text = io.TextIOWrapper(raw, encoding="utf-8", newline="")
    reader = _csv_records if contract.payload_format == "csv" else _jsonl_records
    read = 0
    try:
        for record in reader(contract, text):
            yield record
            read += 1
    except (OSError, EOFError, zlib.error, UnicodeDecodeError, csv.Error) as exc:
        msg = f"{contract.dataset}: payload unreadable after {read} records"
        raise PayloadStructureError(msg) from exc


def classify_stream(
    contract: DataContract,
    open_records: Callable[[], Iterable[Mapping[str, object]]],
    *,
    parents: Mapping[str, frozenset[object]] | None = None,
    work_dir: Path | None = None,
) -> StreamClassification:
    """Classify the records ``open_records()`` yields, like ``classify_records``.

    ``open_records`` is called once, and a second time only when a key hash
    repeats; both calls must yield the same records. ``parents`` stays in
    memory: the tables that others refer to are small snapshots.
    """
    require_resolved_days(contract)
    ids = reference_ids(contract, parents)
    findings: list[InvalidRecord] = []
    count = 0
    with tempfile.TemporaryDirectory(dir=work_dir) as scratch:
        db_path = Path(scratch) / "keys.sqlite"
        with closing(sqlite3.connect(db_path)) as db:
            db.execute("CREATE TABLE k (h INTEGER NOT NULL)")
            batch: list[tuple[int]] = []
            for index, record in enumerate(open_records()):
                count = index + 1
                snapshot = record_snapshot(index, record)
                token = check_record(contract, index, snapshot, findings, ids)
                if token is None:
                    continue
                batch.append((_key_hash(token),))
                if len(batch) >= _BATCH:
                    db.executemany("INSERT INTO k VALUES (?)", batch)
                    batch.clear()
            if batch:
                db.executemany("INSERT INTO k VALUES (?)", batch)
            candidates = {
                row[0]
                for row in db.execute("SELECT h FROM k GROUP BY h HAVING COUNT(*) > 1")
            }
        if candidates:
            findings.extend(_duplicates(contract, open_records, candidates, ids))
    return StreamClassification(record_count=count, findings=tuple(findings))


def _duplicates(
    contract: DataContract,
    open_records: Callable[[], Iterable[Mapping[str, object]]],
    candidates: set[int],
    ids: Mapping[str, frozenset[object]],
) -> list[InvalidRecord]:
    """Second pass: exact key groups among the candidate hashes."""
    groups: dict[tuple[object, ...], list[tuple[int, dict[str, object]]]] = {}
    ignored: list[InvalidRecord] = []
    for index, record in enumerate(open_records()):
        snapshot = record_snapshot(index, record)
        token = check_record(contract, index, snapshot, ignored, ids)
        ignored.clear()
        if token is None or _key_hash(token) not in candidates:
            continue
        groups.setdefault(token, []).append((index, snapshot))
    duplicated = sorted(
        (
            (index, snapshot)
            for members in groups.values()
            if len(members) > 1
            for index, snapshot in members
        ),
        key=lambda item: item[0],
    )
    return [
        duplicate_finding(index, contract, snapshot) for index, snapshot in duplicated
    ]


def _key_hash(token: tuple[object, ...]) -> int:
    digest = hashlib.blake2b(repr(token).encode("utf-8"), digest_size=8).digest()
    return int.from_bytes(digest, "big", signed=True)


def _csv_records(
    contract: DataContract, text: io.TextIOWrapper
) -> Iterator[dict[str, object]]:
    reader = csv.reader(text)
    try:
        header = next(reader)
    except StopIteration as exc:
        msg = f"{contract.dataset}: CSV payload has no header"
        raise PayloadStructureError(msg) from exc
    expected = {field.name for field in contract.fields}
    if (
        not header
        or any(name == "" for name in header)
        or len(header) != len(set(header))
        or set(header) != expected
    ):
        msg = f"{contract.dataset}: CSV header does not match the contract"
        raise PayloadStructureError(msg)
    width = len(header)
    for index, row in enumerate(reader):
        if len(row) != width:
            msg = f"{contract.dataset}: CSV row {index} does not match the contract"
            raise PayloadStructureError(msg)
        yield parsed_csv_record(contract, dict(zip(header, row, strict=True)))


def _jsonl_records(
    contract: DataContract, text: io.TextIOWrapper
) -> Iterator[dict[str, object]]:
    for index, line in enumerate(text):
        content = line.rstrip("\n").rstrip("\r")
        if content == "":
            msg = f"{contract.dataset}: JSONL line {index} is empty"
            raise PayloadStructureError(msg)
        try:
            item = decimals.json_loads(content)
        except ValueError as exc:
            msg = f"{contract.dataset}: JSONL line {index} is not JSON"
            raise PayloadStructureError(msg) from exc
        if not isinstance(item, dict):
            msg = f"{contract.dataset}: JSONL line {index} must be a JSON object"
            raise PayloadStructureError(msg)
        yield item

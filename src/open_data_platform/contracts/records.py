"""Classify records against a contract. This module does not read or write storage."""

from __future__ import annotations

import math
import re
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import date
from decimal import Decimal

from open_data_platform.contracts import decimals, temporal
from open_data_platform.contracts.model import (
    ContractError,
    ContractField,
    DataContract,
)

NULL_VIOLATION = "null_violation"
TYPE_MISMATCH = "type_mismatch"
OUT_OF_RANGE = "out_of_range"
MISSING_REFERENCE = "missing_reference"
DUPLICATE_PRIMARY_KEY = "duplicate_primary_key"

_INTEGER_RE = re.compile(r"-?(0|[1-9][0-9]*)\Z")
_NUMBER_RE = re.compile(r"-?(0|[1-9][0-9]*)(\.[0-9]+)?\Z")
_TEXT_TYPES = frozenset({"string", "timestamp", "date"})


class PayloadStructureError(ValueError):
    """A payload cannot be read as records for its contract."""


@dataclass(frozen=True, slots=True)
class InvalidRecord:
    """One contract violation inside an otherwise readable payload."""

    record_index: int
    reason: str
    field: str | None
    primary_key: dict[str, object]
    record: dict[str, object]


def classify_records(
    contract: DataContract,
    records: Sequence[Mapping[str, object]],
    *,
    parents: Mapping[str, frozenset[object]] | None = None,
) -> tuple[InvalidRecord, ...]:
    """Return null, type, range, reference, and duplicate findings.

    Records stay unchanged.

    A null primary-key value is a null violation and is not grouped as a
    duplicate. When a key repeats, every row in that group is reported.
    An empty ``primary_key`` skips the duplicate check. Nullable nulls are
    valid. ``timestamp`` and ``date`` are strings that parse under the rule
    Silver uses (``contracts.temporal``), calendar day included. A ``decimal``
    is an ``int`` or a ``Decimal`` that fits the field's precision and scale; a
    ``float`` is a type mismatch, because it has already been through binary
    rounding. A value of the right type below the field's ``minimum`` or above
    its ``maximum`` is out of range; a null or mistyped value has only its
    null or type finding. A date or timestamp is compared as a whole day, a
    timestamp on its day in the source's offset (``temporal.SOURCE_DAY_ZONES``).
    A contract with a bound that counts from the export date raises
    ``ContractError`` until ``for_export_date`` has resolved it.

    ``parents`` holds the ids of each table the contract's fields refer to
    (``key_values``). An id absent from its table is a missing reference. A
    contract with references raises ``ContractError`` without those ids, so
    the check is never skipped silently.
    """
    require_resolved_days(contract)
    ids = reference_ids(contract, parents)
    findings: list[InvalidRecord] = []
    snapshots: list[dict[str, object]] = []
    groups: dict[tuple[object, ...], list[int]] = {}
    for index, record in enumerate(records):
        snapshot = record_snapshot(index, record)
        snapshots.append(snapshot)
        token = check_record(contract, index, snapshot, findings, ids)
        if token is not None:
            groups.setdefault(token, []).append(index)
    duplicated = {
        index for indexes in groups.values() if len(indexes) > 1 for index in indexes
    }
    for index, snapshot in enumerate(snapshots):
        if index not in duplicated:
            continue
        findings.append(
            _finding(index, DUPLICATE_PRIMARY_KEY, None, contract, snapshot)
        )
    return tuple(findings)


def require_resolved_days(contract: DataContract) -> None:
    """Raise when a bound still counts from an export date nobody gave."""
    names = [field.name for field in contract.fields if field.needs_export_date]
    if names:
        msg = (
            f"{contract.source_id}/{contract.dataset}: the range check of "
            f"{', '.join(names)} needs the export date"
        )
        raise ContractError(msg)


def reference_ids(
    contract: DataContract, parents: Mapping[str, frozenset[object]] | None
) -> Mapping[str, frozenset[object]]:
    """``parents``, once it is known to hold every table the contract refers to."""
    ids = parents or {}
    absent = [name for name in contract.referenced_datasets if name not in ids]
    if absent:
        msg = (
            f"{contract.source_id}/{contract.dataset}: the reference check "
            f"needs the ids of {', '.join(absent)}"
        )
        raise ContractError(msg)
    return ids


def key_values(
    contract: DataContract, records: Iterable[Mapping[str, object]]
) -> frozenset[object]:
    """The ids of a table that other tables refer to.

    A row counts even when another of its fields is invalid: its id exists. A
    null or mistyped key does not.
    """
    if len(contract.primary_key) != 1:
        msg = f"{contract.source_id}/{contract.dataset}: not one primary key field"
        raise ContractError(msg)
    key = next(f for f in contract.fields if f.name == contract.primary_key[0])
    values = (record.get(key.name) for record in records)
    return frozenset(
        value
        for value in values
        if value is not None and _matches(contract.source_id, key, value)
    )


def record_snapshot(index: int, record: object) -> dict[str, object]:
    """A copy of one record; a non-object is a structural error."""
    if not isinstance(record, Mapping):
        msg = f"record {index} must be an object"
        raise PayloadStructureError(msg)
    return dict(record)


def check_record(
    contract: DataContract,
    index: int,
    snapshot: dict[str, object],
    findings: list[InvalidRecord],
    ids: Mapping[str, frozenset[object]],
) -> tuple[object, ...] | None:
    """Append the null, type, range, and reference findings of one record.

    ``contract`` has passed ``require_resolved_days``, and ``ids`` comes from
    ``reference_ids``. Returns the primary-key token that
    the duplicate check groups, or ``None`` when the key is absent, null,
    mistyped, or unhashable. A key outside its range still identifies its
    row, so it keeps its token.
    """
    pk_names = contract.primary_key
    pk_ok = True
    for field in contract.fields:
        value = snapshot.get(field.name)
        missing = field.name not in snapshot or value is None
        if missing and (not field.nullable or field.name in pk_names):
            findings.append(
                _finding(index, NULL_VIOLATION, field.name, contract, snapshot)
            )
            if field.name in pk_names:
                pk_ok = False
            continue
        if missing:
            continue
        if not _matches(contract.source_id, field, value):
            findings.append(
                _finding(index, TYPE_MISMATCH, field.name, contract, snapshot)
            )
            if field.name in pk_names:
                pk_ok = False
        elif _outside_range(contract.source_id, field, value):
            findings.append(
                _finding(index, OUT_OF_RANGE, field.name, contract, snapshot)
            )
        elif field.references and value not in ids[field.references.dataset]:
            findings.append(
                _finding(index, MISSING_REFERENCE, field.name, contract, snapshot)
            )
    if not contract.primary_key or not pk_ok:
        return None
    token = tuple(snapshot[name] for name in contract.primary_key)
    try:
        hash(token)
    except TypeError:
        return None
    return token


def duplicate_finding(
    index: int, contract: DataContract, snapshot: dict[str, object]
) -> InvalidRecord:
    """The finding of one record whose primary key repeats."""
    return _finding(index, DUPLICATE_PRIMARY_KEY, None, contract, snapshot)


def parsed_csv_record(
    contract: DataContract,
    cells: Mapping[str, str],
) -> dict[str, object]:
    """Convert one CSV row into values the classifier understands.

    An empty cell is null. Integer, number, decimal, and boolean cells that do
    not match their token stay as the original text so the classifier can
    report a type mismatch. A decimal cell becomes a ``Decimal``, never a
    float. ``timestamp`` and ``date`` stay text.
    """
    return {
        field.name: _csv_cell(field, cells[field.name]) for field in contract.fields
    }


def load_jsonl_records(body: bytes) -> tuple[dict[str, object], ...]:
    """Parse UTF-8 JSONL into objects. A bad line is a structural error.

    A number with a fraction or an exponent is read as a ``Decimal``.
    """
    try:
        text = body.decode("utf-8")
    except UnicodeDecodeError as exc:
        msg = "JSONL payload is not UTF-8"
        raise PayloadStructureError(msg) from exc
    records: list[dict[str, object]] = []
    for index, line in enumerate(text.splitlines()):
        if line == "":
            msg = f"JSONL line {index} is empty"
            raise PayloadStructureError(msg)
        try:
            item = decimals.json_loads(line)
        except ValueError as exc:
            msg = f"JSONL line {index} is not JSON"
            raise PayloadStructureError(msg) from exc
        if not isinstance(item, dict):
            msg = f"JSONL line {index} must be a JSON object"
            raise PayloadStructureError(msg)
        records.append(item)
    return tuple(records)


def encode_findings(findings: Sequence[InvalidRecord]) -> bytes:
    """Encode findings as JSONL. Each object keeps a fixed key order.

    A ``Decimal`` in the record keeps its exact text.
    """
    lines = [
        decimals.json_dumps(
            {
                "record_index": item.record_index,
                "reason": item.reason,
                "field": item.field,
                "primary_key": item.primary_key,
                "record": item.record,
            }
        )
        for item in findings
    ]
    return ("\n".join(lines) + "\n").encode("utf-8")


def _finding(
    index: int,
    reason: str,
    field: str | None,
    contract: DataContract,
    record: dict[str, object],
) -> InvalidRecord:
    primary_key = {name: record.get(name) for name in contract.primary_key}
    return InvalidRecord(
        record_index=index,
        reason=reason,
        field=field,
        primary_key=primary_key,
        record=record,
    )


def _matches(source_id: str, field: ContractField, value: object) -> bool:
    if field.field_type == "string":
        return isinstance(value, str)
    if field.field_type == "integer":
        return isinstance(value, int) and not isinstance(value, bool)
    if field.field_type == "number":
        if isinstance(value, bool):
            return False
        if isinstance(value, int):
            return True
        if isinstance(value, Decimal):
            return math.isfinite(float(value))
        return isinstance(value, float) and _finite(value)
    if field.field_type == "decimal":
        return _decimal_matches(field, value)
    if field.field_type == "boolean":
        return isinstance(value, bool)
    if field.field_type in {"timestamp", "date"}:
        return isinstance(value, str) and temporal.parses(
            source_id, field.field_type, value
        )
    if field.field_type == "json":
        return isinstance(value, dict | list)
    return False


def _decimal_matches(field: ContractField, value: object) -> bool:
    if field.precision is None or field.scale is None:
        return False
    if isinstance(value, bool):
        return False
    if isinstance(value, int):
        return decimals.fits(Decimal(value), field.precision, field.scale)
    if isinstance(value, Decimal):
        return decimals.fits(value, field.precision, field.scale)
    return False


def _outside_range(source_id: str, field: ContractField, value: object) -> bool:
    """Whether a value ``_matches`` accepted is outside the field's bounds.

    A float is compared as the decimal its text shows, so 0.3 is not above a
    maximum of 0.3. A date or timestamp is compared as a day.
    """
    low, high = field.minimum, field.maximum
    if low is None and high is None:
        return False
    if isinstance(value, str):
        day = temporal.day_ordinal(source_id, field.field_type, value)
        return (isinstance(low, date) and day < low.toordinal()) or (
            isinstance(high, date) and day > high.toordinal()
        )
    if isinstance(value, float):
        number = Decimal(repr(value))
    elif isinstance(value, int | Decimal):
        number = Decimal(value)
    else:
        return False
    return (isinstance(low, Decimal) and number < low) or (
        isinstance(high, Decimal) and number > high
    )


def _finite(value: float) -> bool:
    return value == value and value not in {float("inf"), float("-inf")}


def _csv_cell(field: ContractField, text: str) -> object:
    if text == "":
        return None
    if field.field_type in _TEXT_TYPES:
        return text
    if field.field_type == "integer" and _INTEGER_RE.fullmatch(text):
        return int(text)
    if field.field_type == "number" and _NUMBER_RE.fullmatch(text):
        if "." in text:
            return float(text)
        return int(text)
    if field.field_type == "decimal" and _NUMBER_RE.fullmatch(text):
        return Decimal(text)
    if field.field_type == "boolean" and text in {"true", "false", "True", "False"}:
        return text in {"true", "True"}
    return text

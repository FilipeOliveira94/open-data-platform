"""Debezium change events of the olist_synth tables (ODP-45).

The event schema and the consumer rules are in
``docs/architecture/cdc-event-schema.md``. This module holds the pure parts:

- :func:`decode` turns one Kafka record of a table topic into a
  :class:`ChangeEvent`;
- :func:`check_encoding` compares an event's columns with the table contract;
- :func:`apply_events` is the reference model of the consumer rules (order,
  duplicates, deletes, truncate) that the Spark consumer of ODP-46
  (``open_data_platform.streaming.olist_synth_cdc``) implements;
- :func:`summarize` renders what ``make cdc-demo`` prints.

Errors and summaries name the table, the op or the field. They never carry a
column value or a key: ``customers`` holds ``pii`` fields (AGENTS.md §8).
"""

from __future__ import annotations

import json
import re
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from functools import cache
from typing import Any

from open_data_platform.contracts.load import load_contracts
from open_data_platform.contracts.model import ContractField, DataContract

SOURCE_ID = "olist_synth_cdc"
TABLES: tuple[str, ...] = ("sellers", "customers", "orders", "order_items")
TOPIC_PREFIX = "odp.cdc.olist_synth"
OPS = frozenset({"r", "c", "u", "d", "t"})
TOMBSTONE = "tombstone"

# Debezium's encoding of timestamptz (io.debezium.time.ZonedTimestamp), in UTC.
_ISO_UTC = re.compile(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d{1,9})?Z")

Position = tuple[int, int]


class CdcEventError(ValueError):
    """A record that does not have the documented event shape."""


@dataclass(frozen=True)
class ChangeEvent:
    """One record of a table topic.

    ``op`` is ``r``, ``c``, ``u``, ``d``, ``t`` or :data:`TOMBSTONE`. ``key`` is
    the primary key in contract order, ``None`` for ``t``. ``position`` is the
    stream position from ``source.sequence``, ``None`` for a tombstone.
    ``source_ts_ms`` is ``source.ts_ms``, when the change was made at the
    source; ``None`` for a tombstone or when the envelope has none.
    """

    table: str
    op: str
    key: tuple[Any, ...] | None
    position: Position | None
    before: Mapping[str, Any] | None
    after: Mapping[str, Any] | None
    source_ts_ms: int | None = None


def topic(table: str) -> str:
    """Kafka topic of one olist_synth table."""
    return f"{TOPIC_PREFIX}.{table}"


@cache
def load_table_contracts() -> Mapping[str, DataContract]:
    """The ``olist_synth_cdc`` contracts by table."""
    found = {
        contract.dataset: contract
        for contract in load_contracts()
        if contract.source_id == SOURCE_ID and contract.dataset in TABLES
    }
    missing = [name for name in TABLES if name not in found]
    if missing:
        msg = f"missing contract for {SOURCE_ID}: {', '.join(missing)}"
        raise CdcEventError(msg)
    return found


def position(source: Mapping[str, Any]) -> Position:
    """Stream position of an event from ``source.sequence``.

    ``sequence`` is ``[lastCommitLsn, lsn]`` as strings. ``lastCommitLsn`` is
    null on snapshot (``r``) events, read as -1, so a snapshot row sorts before
    every streamed change. ``lsn`` alone is not ordered along the topic: a
    transaction that commits later can hold a lower LSN.
    """
    raw = source.get("sequence")
    try:
        parsed = json.loads(raw) if isinstance(raw, str) else None
    except json.JSONDecodeError:
        parsed = None
    if not isinstance(parsed, list) or len(parsed) != 2 or parsed[1] is None:
        msg = "source.sequence is not [lastCommitLsn, lsn]"
        raise CdcEventError(msg)
    try:
        commit = -1 if parsed[0] is None else int(parsed[0])
        lsn = int(parsed[1])
    except (TypeError, ValueError) as exc:
        msg = "source.sequence holds a non-integer LSN"
        raise CdcEventError(msg) from exc
    return commit, lsn


def decode(table: str, key: bytes | None, value: bytes | None) -> ChangeEvent:
    """Decode one record of ``table``'s topic (JSON key and value, no schemas)."""
    contracts = load_table_contracts()
    if table not in contracts:
        msg = f"unknown table: {table}"
        raise CdcEventError(msg)
    primary_key = contracts[table].primary_key
    if value is None:
        if key is None:
            msg = f"{table}: tombstone without key"
            raise CdcEventError(msg)
        return ChangeEvent(
            table, TOMBSTONE, _key(table, primary_key, key), None, None, None
        )

    envelope = _json(value, f"{table}: value is not JSON")
    if not isinstance(envelope, dict):
        msg = f"{table}: envelope is not a JSON object"
        raise CdcEventError(msg)
    op = envelope.get("op")
    if op not in OPS:
        msg = f"{table}: unknown op"
        raise CdcEventError(msg)
    source = envelope.get("source")
    if not isinstance(source, dict):
        msg = f"{table}: envelope has no source block"
        raise CdcEventError(msg)
    at = position(source)
    ts_ms = source.get("ts_ms")
    source_ts_ms = (
        ts_ms if isinstance(ts_ms, int) and not isinstance(ts_ms, bool) else None
    )
    if op == "t":
        if key is not None:
            msg = f"{table}: truncate event with a key"
            raise CdcEventError(msg)
        return ChangeEvent(table, "t", None, at, None, None, source_ts_ms)
    if key is None:
        msg = f"{table}: {op} event without key"
        raise CdcEventError(msg)
    record_key = _key(table, primary_key, key)
    before = _row(envelope.get("before"), table, "before")
    after = _row(envelope.get("after"), table, "after")
    if op == "d" and (before is None or after is not None):
        msg = f"{table}: d event needs before and no after"
        raise CdcEventError(msg)
    if op != "d" and after is None:
        msg = f"{table}: {op} event without after"
        raise CdcEventError(msg)
    return ChangeEvent(table, op, record_key, at, before, after, source_ts_ms)


def check_encoding(
    event: ChangeEvent, contracts: Mapping[str, DataContract]
) -> list[str]:
    """Problems with ``event``'s columns against the table contract, by field.

    The record key is checked on every keyed event, tombstones and deletes
    included, so a key of the wrong type never reaches a sink.
    """
    contract = contracts[event.table]
    if event.key is not None:
        fields = {item.name: item for item in contract.fields}
        for name, value in zip(contract.primary_key, event.key, strict=True):
            problem = _field_problem(fields[name], value)
            if problem:
                return [f"{event.table}.{name}: key {problem}"]
    if event.op == "d":
        # REPLICA IDENTITY DEFAULT: `before` holds the old key; Debezium fills
        # the other columns with placeholders.
        assert event.before is not None
        old_key = tuple(event.before.get(name) for name in contract.primary_key)
        if old_key != event.key:
            return [f"{event.table}: before key differs from the record key"]
        return []
    if event.after is None:
        return []
    problems: list[str] = []
    names = [field.name for field in contract.fields]
    missing = [name for name in names if name not in event.after]
    extra = sorted(set(event.after) - set(names))
    if missing:
        problems.append(f"{event.table}: missing columns {', '.join(missing)}")
    if extra:
        problems.append(f"{event.table}: unexpected columns {', '.join(extra)}")
    for field in contract.fields:
        if field.name in event.after:
            problem = _field_problem(field, event.after[field.name])
            if problem:
                problems.append(f"{event.table}.{field.name}: {problem}")
    return problems


def apply_events(
    events: Iterable[ChangeEvent],
) -> dict[str, dict[tuple[Any, ...], dict[str, Any]]]:
    """Apply events in topic order with the consumer rules; return rows by table.

    - Per key, an event applies only when its position is above the last
      position applied for that key. Equal or lower is a re-sent duplicate.
    - ``d`` removes the row and keeps its position, so a re-sent older
      ``c`` cannot bring it back.
    - ``t`` clears the table and sets a floor at its position. Any later
      record at or below the floor is a re-send from before the truncate.
    - Tombstones carry nothing for this consumer.
    """
    rows: dict[str, dict[tuple[Any, ...], dict[str, Any]]] = {}
    applied: dict[str, dict[tuple[Any, ...], Position]] = {}
    floors: dict[str, Position] = {}
    for event in events:
        table_rows = rows.setdefault(event.table, {})
        table_applied = applied.setdefault(event.table, {})
        if event.op == TOMBSTONE:
            continue
        assert event.position is not None
        floor = floors.get(event.table)
        if floor is not None and event.position <= floor:
            continue
        if event.op == "t":
            table_rows.clear()
            table_applied.clear()
            floors[event.table] = event.position
            continue
        assert event.key is not None
        last = table_applied.get(event.key)
        if last is not None and event.position <= last:
            continue
        table_applied[event.key] = event.position
        if event.op == "d":
            table_rows.pop(event.key, None)
        else:
            assert event.after is not None
            table_rows[event.key] = dict(event.after)
    return rows


def summarize(table: str, events: Iterable[ChangeEvent]) -> list[str]:
    """Lines for the demo: the ops seen and the column names. No values."""
    listed = list(events)
    ops = " ".join(event.op for event in listed) or "(none)"
    fields = next((list(event.after) for event in listed if event.after), [])
    return [
        f"{topic(table)}",
        f"  ops:    {ops}",
        f"  after:  {', '.join(fields) or '(none)'}",
    ]


def _field_problem(field: ContractField, value: object) -> str | None:
    if value is None:
        return None if field.nullable else "null in a non-null column"
    kind = field.field_type
    if kind == "string":
        return None if isinstance(value, str) else "expected a JSON string"
    if kind == "integer":
        ok = isinstance(value, int) and not isinstance(value, bool)
        return None if ok else "expected a JSON integer"
    if kind == "decimal":
        scale = field.scale or 0
        pattern = rf"-?\d+\.\d{{{scale}}}" if scale else r"-?\d+"
        ok = isinstance(value, str) and re.fullmatch(pattern, value) is not None
        return None if ok else f"expected a decimal string with scale {scale}"
    if kind == "timestamp":
        ok = isinstance(value, str) and _ISO_UTC.fullmatch(value) is not None
        return None if ok else "expected an ISO-8601 UTC string"
    return f"no CDC encoding for contract type {kind}"


def _key(table: str, primary_key: tuple[str, ...], raw: bytes) -> tuple[Any, ...]:
    parsed = _json(raw, f"{table}: key is not JSON")
    if not isinstance(parsed, dict):
        msg = f"{table}: key is not a JSON object"
        raise CdcEventError(msg)
    for name in primary_key:
        if name not in parsed:
            msg = f"{table}: key field {name} missing"
            raise CdcEventError(msg)
    return tuple(parsed[name] for name in primary_key)


def _row(value: object, table: str, label: str) -> Mapping[str, Any] | None:
    if value is None:
        return None
    if not isinstance(value, dict):
        msg = f"{table}: {label} is not a JSON object"
        raise CdcEventError(msg)
    return value


def _json(raw: bytes, message: str) -> object:
    try:
        return json.loads(raw)
    except (json.JSONDecodeError, UnicodeDecodeError) as exc:
        raise CdcEventError(message) from exc

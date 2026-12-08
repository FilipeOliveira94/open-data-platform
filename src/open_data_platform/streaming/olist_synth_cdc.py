"""The olist_synth CDC consumer: one micro-batch, planned in Python (ODP-46).

The Spark job (:mod:`open_data_platform.streaming.olist_synth_cdc_spark`)
collects each micro-batch of the four ``odp.cdc.olist_synth.*`` topics and
hands the records to :func:`plan_batch`. The rules are the ODP-45 consumer
rules (``docs/architecture/cdc-event-schema.md``), applied with the ODP-45
decoder:

- every record must come from partition 0 and decode against its table
  contract, or the batch fails with the topic, partition and offset, never a
  value. A skipped record would let the sink drift from the source silently;
- a ``t`` deletes every row of its table and raises the table's floor to its
  position. Records at or below the stored floor or the batch's last ``t``
  are skipped;
- per key, the record with the highest position wins. Spark applies it with
  a guarded ``MERGE`` (:mod:`open_data_platform.lakehouse.merge`): it
  replaces the stored row only when its position is higher, so a re-sent or
  replayed record changes nothing;
- a ``d`` becomes a soft delete: the key, the position, ``_cdc_deleted`` and
  null in every other column, so a re-sent older ``c`` cannot bring the row
  back and the deleted row's attributes leave the table.

Every record, tombstones included, also becomes one change-log row.

This module has no Spark dependency, so CI tests it. Errors name topics,
offsets, tables and fields only (AGENTS.md section 8).
"""

from __future__ import annotations

import json
import re
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from decimal import Decimal, InvalidOperation
from typing import Any

from open_data_platform.contracts.model import ContractField, DataContract
from open_data_platform.ingestion.olist_synth_cdc.cdc_events import (
    TABLES,
    TOMBSTONE,
    TOPIC_PREFIX,
    CdcEventError,
    ChangeEvent,
    Position,
    check_encoding,
    decode,
    load_table_contracts,
)

NAMESPACE = "stream"
TABLE_PREFIX = "olist_synth__"
LOG_TABLE = f"{TABLE_PREFIX}changes"
FLOORS_TABLE = f"{TABLE_PREFIX}floors"
REBUILDS_TABLE = f"{TABLE_PREFIX}rebuilds"

# Columns the sink adds to the contract columns of each current-state table.
COMMIT_LSN = "_cdc_commit_lsn"
LSN = "_cdc_lsn"
OP = "_cdc_op"
DELETED = "_cdc_deleted"
SOURCE_TS = "_cdc_source_ts"
APPLIED_AT = "_cdc_applied_at"
GUARD: tuple[str, str] = (COMMIT_LSN, LSN)

# The change log: one row per Kafka record.
LOG_COLUMNS: tuple[tuple[str, str], ...] = (
    ("rebuild_id", "STRING"),
    ("batch_id", "BIGINT"),
    ("topic", "STRING"),
    ("kafka_partition", "INT"),
    ("kafka_offset", "BIGINT"),
    ("kafka_ts", "TIMESTAMP"),
    ("table_name", "STRING"),
    ("op", "STRING"),
    ("commit_lsn", "BIGINT"),
    ("lsn", "BIGINT"),
    ("key_json", "STRING"),
    ("row_json", "STRING"),
    ("source_ts", "TIMESTAMP"),
    ("ingested_at", "TIMESTAMP"),
)

_CDC_COLUMNS: tuple[tuple[str, str], ...] = (
    (COMMIT_LSN, "BIGINT"),
    (LSN, "BIGINT"),
    (OP, "STRING"),
    (DELETED, "BOOLEAN"),
    (SOURCE_TS, "TIMESTAMP"),
    (APPLIED_AT, "TIMESTAMP"),
)
_SQL_TYPES: dict[str, str] = {
    "string": "STRING",
    "integer": "INT",
    "timestamp": "TIMESTAMP",
}
_PREFIX_RE = re.compile(r"^[a-z0-9_]+(\.[a-z0-9_-]+)*$")
_UPSERT_OPS = frozenset({"r", "c", "u"})


class CdcBatchError(ValueError):
    """A micro-batch the consumer must not apply. Names the record, no value."""


@dataclass(frozen=True, slots=True)
class Column:
    """One column of a stream table, as Spark SQL DDL parts."""

    name: str
    sql_type: str
    nullable: bool = True


@dataclass(frozen=True, slots=True)
class KafkaRecord:
    """One record of a micro-batch, as the Kafka source reads it."""

    topic: str
    partition: int
    offset: int
    key: bytes | None
    value: bytes | None
    timestamp: datetime


@dataclass(slots=True)
class TablePlan:
    """What one batch writes to one current-state table.

    ``rows`` holds one row per key, the winning record of the batch. When
    ``truncate`` is set, the ``MERGE`` also deletes every stored row whose key
    is not in ``rows``, and the table's floor is raised to it afterwards.
    """

    table: str
    rows: list[dict[str, Any]] = field(default_factory=list)
    truncate: Position | None = None
    skipped: int = 0


@dataclass(slots=True)
class BatchPlan:
    """What one micro-batch writes: per-table plans and the change-log rows."""

    tables: dict[str, TablePlan]
    log_rows: list[dict[str, Any]]

    def counts(self) -> dict[str, int]:
        """Counts for the batch log line: records, rows, truncates, skipped."""
        return {
            "records": len(self.log_rows),
            "rows": sum(len(plan.rows) for plan in self.tables.values()),
            "truncates": sum(1 for p in self.tables.values() if p.truncate),
            "skipped": sum(plan.skipped for plan in self.tables.values()),
        }


def qualified(name: str, namespace: str = NAMESPACE) -> str:
    """``namespace.name`` of a stream table."""
    return f"{namespace}.{name}"


def state_table(table: str) -> str:
    """Name (without namespace) of one source table's current-state table."""
    if table not in TABLES:
        msg = f"unknown table: {table}"
        raise CdcBatchError(msg)
    return f"{TABLE_PREFIX}{table}"


def topic_tables(prefix: str = TOPIC_PREFIX) -> dict[str, str]:
    """Topic name to table name for ``prefix``. Tests use a scratch prefix."""
    if _PREFIX_RE.fullmatch(prefix) is None:
        msg = f"topic prefix is not a plain dotted name: {prefix!r}"
        raise CdcBatchError(msg)
    return {f"{prefix}.{table}": table for table in TABLES}


def state_columns(contract: DataContract) -> tuple[Column, ...]:
    """Contract columns, then the sink's ``_cdc_*`` columns.

    Key columns are ``NOT NULL``. Every other contract column is nullable,
    because a soft delete keeps only the key.
    """
    keys = set(contract.primary_key)
    columns = [
        Column(item.name, _sql_type(item), nullable=item.name not in keys)
        for item in contract.fields
    ]
    columns.extend(Column(name, kind, nullable=False) for name, kind in _CDC_COLUMNS)
    return tuple(columns)


def plan_batch(
    records: Iterable[KafkaRecord],
    floors: Mapping[str, Position],
    *,
    topics: Mapping[str, str],
    rebuild_id: str,
    batch_id: int,
    applied_at: datetime,
) -> BatchPlan:
    """Decode, check and reduce one micro-batch in topic offset order.

    ``floors`` holds each table's stored truncate floor. ``topics`` maps the
    subscribed topics to tables (:func:`topic_tables`).
    """
    contracts = load_table_contracts()
    ordered = sorted(records, key=lambda r: (r.topic, r.partition, r.offset))
    events: dict[str, list[ChangeEvent]] = {table: [] for table in TABLES}
    log_rows: list[dict[str, Any]] = []
    for record in ordered:
        event = _checked_event(record, topics, contracts)
        events[event.table].append(event)
        log_rows.append(_log_row(record, event, rebuild_id, batch_id, applied_at))
    plans: dict[str, TablePlan] = {}
    for table, table_events in events.items():
        if not table_events:
            continue
        plan = _plan_table(
            table, table_events, floors.get(table), contracts[table], applied_at
        )
        if plan.rows or plan.truncate is not None or plan.skipped:
            plans[table] = plan
    return BatchPlan(tables=plans, log_rows=log_rows)


def _checked_event(
    record: KafkaRecord,
    topics: Mapping[str, str],
    contracts: Mapping[str, DataContract],
) -> ChangeEvent:
    where = f"{record.topic} partition {record.partition} offset {record.offset}"
    table = topics.get(record.topic)
    if table is None:
        msg = f"{where}: not a subscribed table topic"
        raise CdcBatchError(msg)
    if record.partition != 0:
        msg = f"{where}: table topics must have one partition (order rule)"
        raise CdcBatchError(msg)
    try:
        event = decode(table, record.key, record.value)
    except CdcEventError as exc:
        raise CdcBatchError(f"{where}: {exc}") from exc
    problems = check_encoding(event, contracts)
    if problems:
        msg = f"{where}: " + "; ".join(problems)
        raise CdcBatchError(msg)
    return event


def _plan_table(
    table: str,
    events: Sequence[ChangeEvent],
    stored_floor: Position | None,
    contract: DataContract,
    applied_at: datetime,
) -> TablePlan:
    truncates = [e.position for e in events if e.op == "t" and e.position is not None]
    batch_floor = max(truncates) if truncates else None
    floor = stored_floor
    if batch_floor is not None and (floor is None or batch_floor > floor):
        floor = batch_floor
    plan = TablePlan(table=table)
    if batch_floor is not None and (stored_floor is None or batch_floor > stored_floor):
        plan.truncate = batch_floor
    winners: dict[tuple[Any, ...], ChangeEvent] = {}
    for event in events:
        if event.op == TOMBSTONE or event.op == "t":
            continue
        assert event.position is not None and event.key is not None
        if floor is not None and event.position <= floor:
            plan.skipped += 1
            continue
        current = winners.get(event.key)
        if current is None or event.position > _position(current):
            if current is not None:
                plan.skipped += 1
            winners[event.key] = event
        else:
            plan.skipped += 1
    plan.rows = [
        _state_row(event, contract, applied_at)
        for event in sorted(winners.values(), key=_position)
    ]
    return plan


def _position(event: ChangeEvent) -> Position:
    assert event.position is not None
    return event.position


def _state_row(
    event: ChangeEvent, contract: DataContract, applied_at: datetime
) -> dict[str, Any]:
    assert event.key is not None and event.position is not None
    deleted = event.op == "d"
    keys = dict(zip(contract.primary_key, event.key, strict=True))
    row: dict[str, Any] = {}
    for item in contract.fields:
        if item.name in keys:
            row[item.name] = _typed(contract.dataset, item, keys[item.name])
        elif deleted or event.op not in _UPSERT_OPS:
            row[item.name] = None
        else:
            assert event.after is not None
            row[item.name] = _typed(contract.dataset, item, event.after.get(item.name))
    row[COMMIT_LSN], row[LSN] = event.position
    row[OP] = event.op
    row[DELETED] = deleted
    row[SOURCE_TS] = _ms(event.source_ts_ms) or applied_at
    row[APPLIED_AT] = applied_at
    return row


def _log_row(
    record: KafkaRecord,
    event: ChangeEvent,
    rebuild_id: str,
    batch_id: int,
    applied_at: datetime,
) -> dict[str, Any]:
    commit, lsn = event.position if event.position is not None else (None, None)
    contracts = load_table_contracts()
    key_json = None
    if event.key is not None:
        names = contracts[event.table].primary_key
        key_json = json.dumps(dict(zip(names, event.key, strict=True)), sort_keys=True)
    row_json = None
    if event.op in _UPSERT_OPS and event.after is not None:
        row_json = json.dumps(dict(event.after), sort_keys=True)
    return {
        "rebuild_id": rebuild_id,
        "batch_id": batch_id,
        "topic": record.topic,
        "kafka_partition": record.partition,
        "kafka_offset": record.offset,
        "kafka_ts": record.timestamp,
        "table_name": event.table,
        "op": event.op,
        "commit_lsn": commit,
        "lsn": lsn,
        "key_json": key_json,
        "row_json": row_json,
        "source_ts": _ms(event.source_ts_ms),
        "ingested_at": applied_at,
    }


def _sql_type(item: ContractField) -> str:
    if item.field_type == "decimal":
        if item.precision is None or item.scale is None:
            msg = f"decimal field {item.name} has no precision and scale"
            raise CdcBatchError(msg)
        return f"DECIMAL({item.precision},{item.scale})"
    kind = _SQL_TYPES.get(item.field_type)
    if kind is None:
        msg = f"field {item.name}: no stream type for {item.field_type}"
        raise CdcBatchError(msg)
    return kind


def _typed(table: str, item: ContractField, value: Any) -> Any:
    """Python value for Spark from the checked JSON encoding."""
    if value is None:
        return None
    kind = item.field_type
    try:
        if kind == "decimal":
            return Decimal(value)
        if kind == "timestamp":
            return datetime.fromisoformat(value).astimezone(UTC)
    except (InvalidOperation, TypeError, ValueError) as exc:
        msg = f"{table}.{item.name}: value does not convert to {kind}"
        raise CdcBatchError(msg) from exc
    return value


def _ms(value: int | None) -> datetime | None:
    if value is None:
        return None
    return datetime.fromtimestamp(value / 1000, tz=UTC)

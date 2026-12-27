"""BioGuardia telemetry to Bronze (ODP-98): the parts without Spark.

The Spark job (:mod:`open_data_platform.streaming.telemetry_bronze_spark`)
reads the four telemetry topics with one Structured Streaming query each and
appends every Kafka record to a Bronze Iceberg table of its own, through the
Iceberg streaming sink. This module holds what the job, its tests and the
hourly landing report share: table names and columns, the reader options,
checkpoint and progress paths, the single-writer lock, the offset check and
the mapping of Spark's data-loss error to a message without record values.

Grain: one row per Kafka record, key ``(topic, kafka_partition,
kafka_offset)``. Only the identifier and the event time are read from the
payload; a record whose payload does not parse still lands, with nulls.
"""

from __future__ import annotations

import fcntl
import json
import os
import re
from collections.abc import Iterable, Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path

from open_data_platform.step_failure import StepError

SOURCE_ID = "bioguardia_telemetry"
NAMESPACE = "bronze"
SCRATCH_PREFIX = "telemetry_scratch_"
CHECKPOINT_ROOT = Path(
    os.environ.get("ODP_STREAM_CHECKPOINT_ROOT", "/opt/odp/checkpoints")
)
LOCK_NAME = ".lock"
PROGRESS_DIR = "progress"
PARTITION_COLUMN = "event_day"
# The variable that names the file where the job leaves why it failed (ODP-219).
CAUSE_FILE = "ODP_STREAM_CAUSE_FILE"
# The start time that service_log.py gives the service, so that the failure line
# and the log's key have the same one (ODP-220).
SERVICE_START = "ODP_SERVICE_START"

# Dataset (table suffix) -> topic. ADR-0028 and create-topics.sh own the topics.
TOPICS: dict[str, str] = {
    "readings": "bioguardia.telemetry.readings.v1",
    "health": "bioguardia.telemetry.health.v1",
    "alerts": "bioguardia.telemetry.alerts.v1",
    "gateway": "bioguardia.telemetry.gateway.v1",
}
# The payload field that identifies a record, and the one that dates it.
ID_FIELD: dict[str, str] = {
    "readings": "event_id",
    "health": "event_id",
    "alerts": "event_id",
    "gateway": "record_id",
}
TIME_FIELD: dict[str, str | None] = {
    "readings": "event_time",
    "health": "event_time",
    "alerts": "event_time",
    "gateway": None,
}

TABLE_PROPERTIES: dict[str, str] = {
    "format-version": "2",
    # Old metadata.json files are deleted; snapshots stay until ODP-60.
    "write.metadata.delete-after-commit.enabled": "true",
    "write.metadata.previous-versions-max": "50",
}

_NAMESPACE_RE = re.compile(rf"^(?:{NAMESPACE}|{SCRATCH_PREFIX}[a-z0-9]+)$")
_BUCKET_RE = re.compile(r"^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$")
_TOPIC_RE = re.compile(r"^[A-Za-z0-9._-]{1,200}$")


class TelemetryBronzeError(StepError):
    """The job cannot run as asked. The message names why, never a value."""


@dataclass(frozen=True, slots=True)
class Column:
    name: str
    sql_type: str
    nullable: bool = True


def columns(dataset: str) -> tuple[Column, ...]:
    """The Bronze columns of one dataset, in table order."""
    _require_dataset(dataset)
    return (
        Column("topic", "STRING", nullable=False),
        Column("kafka_partition", "INT", nullable=False),
        Column("kafka_offset", "BIGINT", nullable=False),
        Column("kafka_ts", "TIMESTAMP", nullable=False),
        Column("kafka_key", "BINARY"),
        Column("payload", "BINARY"),
        Column(ID_FIELD[dataset], "STRING"),
        Column("event_time", "TIMESTAMP"),
        Column(PARTITION_COLUMN, "DATE", nullable=False),
        Column("_ingested_at", "TIMESTAMP", nullable=False),
    )


def ddl(cols: Iterable[Column]) -> str:
    """Spark DDL column list."""
    return ", ".join(
        f"`{c.name}` {c.sql_type}{'' if c.nullable else ' NOT NULL'}" for c in cols
    )


def table_name(dataset: str) -> str:
    """``<source_id>__<dataset>``, the Bronze naming convention."""
    _require_dataset(dataset)
    return f"{SOURCE_ID}__{dataset}"


def qualified(dataset: str, namespace: str = NAMESPACE) -> str:
    return f"{require_namespace(namespace)}.{table_name(dataset)}"


def table_location(bucket: str, namespace: str, dataset: str) -> str:
    """The table's own prefix, beside the batch Bronze tables."""
    if _BUCKET_RE.fullmatch(bucket) is None:
        msg = "ODP_WAREHOUSE_BUCKET must be a plain bucket name"
        raise TelemetryBronzeError(msg)
    _require_dataset(dataset)
    return f"s3a://{bucket}/{require_namespace(namespace)}/{SOURCE_ID}/{dataset}"


def create_table_sql(bucket: str, namespace: str, dataset: str) -> str:
    """``CREATE TABLE IF NOT EXISTS`` of one dataset. Names only, no values."""
    props = ", ".join(f"'{k}' = '{v}'" for k, v in TABLE_PROPERTIES.items())
    return (
        f"CREATE TABLE IF NOT EXISTS {qualified(dataset, namespace)}"
        f" ({ddl(columns(dataset))}) USING iceberg"
        f" PARTITIONED BY (`{PARTITION_COLUMN}`)"
        f" LOCATION '{table_location(bucket, namespace, dataset)}'"
        f" TBLPROPERTIES ({props})"
    )


def select_expressions(dataset: str) -> tuple[str, ...]:
    """Spark SQL over the Kafka source's columns, one per Bronze column.

    ``event_day`` is the UTC day of the parsed event time, else of the Kafka
    timestamp (the gateway topic has no event time). The session time zone
    is UTC (``run_spark_kafka.sh``). ``get_json_object`` returns null for a
    payload that is not JSON or lacks the field; ``try_to_timestamp`` returns
    null for a time that does not parse. Nothing is filtered.
    """
    _require_dataset(dataset)
    text = "CAST(value AS STRING)"
    ident = f"get_json_object({text}, '$.{ID_FIELD[dataset]}')"
    time_field = TIME_FIELD[dataset]
    event_time = (
        "CAST(NULL AS TIMESTAMP)"
        if time_field is None
        else (
            f"try_to_timestamp(get_json_object({text}, '$.{time_field}'),"
            " \"yyyy-MM-dd'T'HH:mm:ss.SSSX\")"
        )
    )
    return (
        "topic",
        "CAST(partition AS INT) AS kafka_partition",
        "offset AS kafka_offset",
        "timestamp AS kafka_ts",
        "key AS kafka_key",
        "value AS payload",
        f"{ident} AS {ID_FIELD[dataset]}",
        f"{event_time} AS event_time",
        f"to_date(coalesce({event_time}, timestamp)) AS {PARTITION_COLUMN}",
        "current_timestamp() AS _ingested_at",
    )


def reader_options(
    topic: str,
    bootstrap: str,
    *,
    max_offsets_per_trigger: int,
    allow_data_loss: bool = False,
) -> dict[str, str]:
    """Options of one query's Kafka source.

    A new checkpoint starts at the earliest offset Kafka retains. Offsets
    that left retention before they were read fail the query, unless the
    operator's one-off drain passes ``allow_data_loss``.
    """
    if _TOPIC_RE.fullmatch(topic) is None:
        msg = "topic name has an unexpected shape"
        raise TelemetryBronzeError(msg)
    if max_offsets_per_trigger < 1:
        msg = "max offsets per trigger must be positive"
        raise TelemetryBronzeError(msg)
    return {
        "kafka.bootstrap.servers": bootstrap,
        "subscribe": topic,
        "startingOffsets": "earliest",
        "failOnDataLoss": "false" if allow_data_loss else "true",
        "maxOffsetsPerTrigger": str(max_offsets_per_trigger),
    }


def require_namespace(namespace: str) -> str:
    if _NAMESPACE_RE.fullmatch(namespace) is None:
        msg = f"namespace must be {NAMESPACE} or {SCRATCH_PREFIX}<suffix>"
        raise TelemetryBronzeError(msg)
    return namespace


def is_scratch(namespace: str) -> bool:
    return require_namespace(namespace) != NAMESPACE


def resolve_topics(namespace: str, overrides: Mapping[str, str]) -> dict[str, str]:
    """Dataset -> topic; only a scratch namespace may read other topics."""
    if overrides and not is_scratch(namespace):
        msg = f"--topic overrides are for {SCRATCH_PREFIX}<suffix> namespaces only"
        raise TelemetryBronzeError(msg)
    unknown = sorted(set(overrides) - set(TOPICS))
    if unknown:
        msg = f"unknown datasets: {', '.join(unknown)}"
        raise TelemetryBronzeError(msg)
    topics = {**TOPICS, **overrides}
    for topic in topics.values():
        if _TOPIC_RE.fullmatch(topic) is None:
            msg = "topic name has an unexpected shape"
            raise TelemetryBronzeError(msg)
    return topics


def checkpoint_dir(root: Path, namespace: str, dataset: str) -> Path:
    """Each namespace and dataset has its own checkpoint."""
    _require_dataset(dataset)
    return root / require_namespace(namespace) / dataset


def progress_path(root: Path, namespace: str, dataset: str) -> Path:
    _require_dataset(dataset)
    return root / require_namespace(namespace) / PROGRESS_DIR / f"{dataset}.json"


@contextmanager
def writer_lock(root: Path, namespace: str) -> Iterator[Path]:
    """Hold an exclusive lock on the namespace's checkpoints, or fail.

    Every process that writes the namespace's tables or checkpoints (the
    service, a drain, ``drop-scratch``) takes it; a second one exits at once.
    The lock goes with the process, so a killed driver leaves none behind.
    """
    folder = root / require_namespace(namespace)
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / LOCK_NAME
    handle = path.open("a")
    try:
        try:
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            msg = f"another process writes namespace {namespace}; stop it first"
            raise TelemetryBronzeError(msg, failure_type="unexpected") from None
        yield path
    finally:
        handle.close()


_DATA_LOSS_MARKERS = ("failOnDataLoss", "KAFKA_DATA_LOSS", "data may have been lost")


def data_loss_message(error_text: str, topics: Iterable[str]) -> str | None:
    """A data-loss failure as ``data loss on <topic> partition <p>``, or None.

    Spark's message names topic-partitions and offsets; the record values
    are not in it, but only the known topic names and partition numbers are
    copied out, so nothing else of the text reaches the log.
    """
    if not any(marker in error_text for marker in _DATA_LOSS_MARKERS):
        return None
    found: set[tuple[str, int]] = set()
    for topic in topics:
        for match in re.finditer(rf"(?<![\w.-]){re.escape(topic)}-(\d+)\b", error_text):
            found.add((topic, int(match.group(1))))
    if not found:
        return "data loss on a telemetry topic (partition not named)"
    parts = ", ".join(f"{t} partition {p}" for t, p in sorted(found))
    return f"data loss on {parts}"


@dataclass(frozen=True, slots=True)
class PartitionOffsets:
    """Landed offsets of one Kafka partition, from ``check``."""

    partition: int
    rows: int
    distinct_offsets: int
    first_offset: int | None
    last_offset: int | None

    @property
    def duplicates(self) -> int:
        return self.rows - self.distinct_offsets

    @property
    def missing(self) -> int:
        """Offsets between the first and the last that did not land."""
        if self.first_offset is None or self.last_offset is None:
            return 0
        return self.last_offset - self.first_offset + 1 - self.distinct_offsets


def partition_offsets(pairs: Iterable[tuple[int, int]]) -> list[PartitionOffsets]:
    """``(partition, offset)`` pairs to per-partition counts, sorted."""
    seen: dict[int, list[int]] = {}
    for partition, offset in pairs:
        seen.setdefault(int(partition), []).append(int(offset))
    return [
        PartitionOffsets(
            partition=p,
            rows=len(offsets),
            distinct_offsets=len(set(offsets)),
            first_offset=min(offsets),
            last_offset=max(offsets),
        )
        for p, offsets in sorted(seen.items())
    ]


def offset_gaps(offsets: Iterable[int]) -> list[tuple[int, int]]:
    """Missing ``[from, to]`` ranges between the first and last offset."""
    ordered = sorted(set(offsets))
    gaps: list[tuple[int, int]] = []
    for low, high in zip(ordered, ordered[1:], strict=False):
        if high > low + 1:
            gaps.append((low + 1, high - 1))
    return gaps


def compare_end_offsets(
    landed: Iterable[PartitionOffsets], broker_end: Mapping[int, int]
) -> list[str]:
    """Problems between landed offsets and the broker's end offsets.

    ``broker_end`` maps each partition to the offset of its next record. A
    drained consumer has landed every offset below it; a partition with no
    record has end offset 0 and needs no row.
    """
    problems: list[str] = []
    by_partition = {p.partition: p for p in landed}
    for partition, end in sorted(broker_end.items()):
        landed_p = by_partition.get(partition)
        last = None if landed_p is None else landed_p.last_offset
        if end == 0 and last is None:
            continue
        if last is None or last + 1 != end:
            problems.append(
                f"partition {partition}: last landed {last}, broker end {end}"
            )
    for partition in sorted(set(by_partition) - set(broker_end)):
        problems.append(f"partition {partition}: landed but unknown to the broker")
    return problems


def head_problems(landed: Iterable[PartitionOffsets]) -> list[str]:
    """Partitions whose first landed offset is not 0.

    On topics that Bronze reads from their first message, such as a backfill's
    (ODP-199), a later start means Kafka expired records before they were read.
    """
    return [
        f"partition {p.partition}: first landed {p.first_offset}, not 0"
        for p in landed
        if p.first_offset != 0
    ]


def progress_record(
    progress: Mapping[str, object], written_at: str
) -> dict[str, object]:
    """The fields of a ``StreamingQueryProgress`` that the report reads.

    Offsets, counts, ids and times only. ``latest`` is the broker's end
    offset per partition when the batch was planned (Kafka source
    ``latestOffset``), so ``latest - end`` is the lag at that moment.
    """
    sources = progress.get("sources")
    source = sources[0] if isinstance(sources, list) and sources else {}
    if not isinstance(source, Mapping):
        source = {}
    return {
        "batch_id": progress.get("batchId"),
        "timestamp": progress.get("timestamp"),
        "num_input_rows": progress.get("numInputRows"),
        "trigger_ms": _get(progress, "durationMs", "triggerExecution"),
        "end": _offsets(source.get("endOffset")),
        "latest": _offsets(source.get("latestOffset")),
        "written_at": written_at,
    }


def write_progress(path: Path, record: Mapping[str, object]) -> None:
    """Replace the progress file atomically (write, then rename)."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(record, sort_keys=True), encoding="utf-8")
    os.replace(tmp, path)


def _offsets(value: object) -> dict[str, int]:
    """Kafka source offsets ``{topic: {partition: offset}}`` -> ``{p: offset}``."""
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except ValueError:
            return {}
    if not isinstance(value, Mapping) or len(value) != 1:
        return {}
    (per_partition,) = value.values()
    if not isinstance(per_partition, Mapping):
        return {}
    out: dict[str, int] = {}
    for partition, offset in per_partition.items():
        if str(partition).isdigit() and isinstance(offset, int):
            out[str(partition)] = offset
    return out


def _get(mapping: Mapping[str, object], *keys: str) -> object:
    value: object = mapping
    for key in keys:
        if not isinstance(value, Mapping):
            return None
        value = value.get(key)
    return value


def _require_dataset(dataset: str) -> None:
    if dataset not in TOPICS:
        msg = f"unknown telemetry dataset: {dataset}"
        raise TelemetryBronzeError(msg)

"""Spark Structured Streaming job of the olist_synth CDC consumer (ODP-46).

``docker/spark/cdc_stream.py`` runs :func:`main` through ``spark-submit``
(``make cdc-stream ARGS=…``). One query subscribes to the four table topics;
each micro-batch is planned by
:func:`open_data_platform.streaming.olist_synth_cdc.plan_batch` and written
with Iceberg commits. Modes:

- ``run``: processing-time trigger until stopped (``--max-seconds`` stops it
  between micro-batches).
- ``drain``: ``Trigger.AvailableNow`` from the checkpoint, then exit.
- ``rebuild-start``: after ``make cdc-drop`` stopped the connector, record a
  pending rebuild (a new ``rebuild_id`` and the current time as its start
  timestamp), then drop the current-state tables, the floors and the
  checkpoint. The change log and the rebuild history stay.
- ``rebuild-finish``: after ``make cdc-up`` took a new snapshot, create the
  tables and drain from the first Kafka record at or after the start
  timestamp, then mark the rebuild finished. Every record the dropped
  connector wrote is older than the start timestamp (Kafka ``CreateTime``,
  checked live on 2026-12-07), so none of them is read.

``scripts/cdc_stream_rebuild.sh`` (``make cdc-stream-rebuild``) runs the four
steps in that order; a failure at any step leaves the rebuild pending, and
running it again starts a new one.
- ``status``: the checkpoint's batch ids, the current rebuild and counts.
- ``export --out``: the current rows of each table, and the change-log row
  count per rebuild, as JSON lines in a file under the work root, for the
  integration test. Nothing is printed.
- ``drop-scratch``: drop a ``stream_<suffix>`` test namespace and its
  checkpoint. It refuses ``stream``.

``run`` and ``drain`` refuse to start without a finished rebuild and its
checkpoint. Output is counts, ids, names and offsets, never a row value.
PySpark is imported inside the functions that need it.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import shutil
import sys
import time
import uuid
from collections.abc import Sequence
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

from open_data_platform.ingestion.olist_synth_cdc.cdc_events import (
    TABLES,
    TOPIC_PREFIX,
    load_table_contracts,
)
from open_data_platform.lakehouse.merge import render_guarded_merge_sql
from open_data_platform.streaming.olist_synth_cdc import (
    DELETED,
    FLOORS_TABLE,
    GUARD,
    LOG_COLUMNS,
    LOG_TABLE,
    NAMESPACE,
    REBUILDS_TABLE,
    BatchPlan,
    CdcBatchError,
    Column,
    KafkaRecord,
    plan_batch,
    qualified,
    state_columns,
    state_table,
    topic_tables,
)

BATCH_PROPERTY = "odp.cdc.batch"
WORK_ROOT = Path(os.environ.get("ODP_WORK_ROOT", "/opt/odp/work"))
DEFAULT_CHECKPOINT = WORK_ROOT / "checkpoints" / "cdc_olist_synth"
_NAMESPACE_RE = re.compile(rf"^{NAMESPACE}(_[a-z0-9]+)?$")
_BUCKET_RE = re.compile(r"^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$")
_ID_RE = re.compile(r"^[0-9]{8}t[0-9]{6}z_[0-9a-f]{8}$")

FLOOR_COLUMNS: tuple[Column, ...] = (
    Column("table_name", "STRING", nullable=False),
    Column("floor_commit_lsn", "BIGINT", nullable=False),
    Column("floor_lsn", "BIGINT", nullable=False),
)
REBUILD_COLUMNS: tuple[Column, ...] = (
    Column("rebuild_id", "STRING", nullable=False),
    Column("start_ts", "TIMESTAMP", nullable=False),
    Column("started_at", "TIMESTAMP", nullable=False),
    Column("finished_at", "TIMESTAMP"),
)


class StreamStateError(RuntimeError):
    """The stream's state does not allow this mode. The message says why."""


def _say(message: str) -> None:
    print(f"cdc_stream: {message}", flush=True)


def parse_args(argv: Sequence[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(prog="cdc_stream")
    parser.add_argument(
        "--bootstrap", default=os.environ.get("ODP_KAFKA_BOOTSTRAP", "kafka:9092")
    )
    parser.add_argument("--topic-prefix", default=TOPIC_PREFIX)
    parser.add_argument("--namespace", type=_namespace, default=NAMESPACE)
    parser.add_argument("--checkpoint", type=Path, default=None)
    parser.add_argument("--max-offsets-per-trigger", type=_positive, default=10_000)
    modes = parser.add_subparsers(dest="mode", required=True)
    run = modes.add_parser("run")
    run.add_argument("--trigger-seconds", type=_positive, default=60)
    run.add_argument("--max-seconds", type=_positive, default=None)
    modes.add_parser("drain")
    modes.add_parser("rebuild-start")
    modes.add_parser("rebuild-finish")
    modes.add_parser("status")
    export = modes.add_parser("export")
    export.add_argument("--out", type=Path, required=True)
    modes.add_parser("drop-scratch")
    return parser.parse_args(argv)


def default_checkpoint(namespace: str) -> Path:
    """The checkpoint of ``namespace``: each namespace has its own."""
    if namespace == NAMESPACE:
        return DEFAULT_CHECKPOINT
    return DEFAULT_CHECKPOINT.with_name(f"{DEFAULT_CHECKPOINT.name}_{namespace}")


def require_checkpoint(namespace: str, checkpoint: Path | None) -> Path:
    """Refuse the ``stream`` checkpoint for a scratch namespace, and back."""
    if checkpoint is None:
        return default_checkpoint(namespace)
    is_default = checkpoint.resolve() == DEFAULT_CHECKPOINT.resolve()
    if is_default != (namespace == NAMESPACE):
        msg = f"--checkpoint {checkpoint} does not belong to namespace {namespace}"
        raise StreamStateError(msg)
    return checkpoint


def _namespace(value: str) -> str:
    if _NAMESPACE_RE.fullmatch(value) is None:
        msg = f"namespace must be {NAMESPACE} or {NAMESPACE}_<suffix>"
        raise argparse.ArgumentTypeError(msg)
    return value


def _positive(value: str) -> int:
    number = int(value)
    if number < 1:
        raise argparse.ArgumentTypeError("must be a positive integer")
    return number


def ddl(columns: Sequence[Column]) -> str:
    """Spark DDL column list, also the ``createDataFrame`` schema string."""
    return ", ".join(
        f"`{c.name}` {c.sql_type}{'' if c.nullable else ' NOT NULL'}" for c in columns
    )


def table_location(bucket: str, namespace: str, name: str) -> str:
    """Each stream table's own prefix in the warehouse bucket."""
    if _BUCKET_RE.fullmatch(bucket) is None:
        msg = "ODP_WAREHOUSE_BUCKET must be a plain bucket name"
        raise StreamStateError(msg)
    return f"s3a://{bucket}/{namespace}/olist_synth/{name}"


def new_rebuild_id(now: datetime) -> str:
    """A sortable rebuild id: UTC time and a random suffix."""
    return f"{now.strftime('%Y%m%dt%H%M%Sz')}_{uuid.uuid4().hex[:8]}"


def require_rebuild_id(value: str) -> str:
    """Reject an id that is not one :func:`new_rebuild_id` made."""
    if _ID_RE.fullmatch(value) is None:
        msg = "rebuild id has an unexpected shape"
        raise StreamStateError(msg)
    return value


def log_columns() -> tuple[Column, ...]:
    keyed = {"rebuild_id", "batch_id", "topic", "kafka_partition", "kafka_offset"}
    return tuple(
        Column(name, kind, nullable=name not in keyed) for name, kind in LOG_COLUMNS
    )


def batch_tag(rebuild_id: str, batch_id: int) -> str:
    """Snapshot property value that marks a batch's change-log append."""
    return f"{require_rebuild_id(rebuild_id)}:{batch_id}"


# --- Spark --------------------------------------------------------------


def _session():
    from pyspark.sql import SparkSession

    return SparkSession.builder.appName("odp-46-cdc-stream").getOrCreate()


def _create_table(
    spark, namespace: str, name: str, columns: Sequence[Column], extra: str = ""
) -> None:
    bucket = os.environ.get("ODP_WAREHOUSE_BUCKET", "")
    location = table_location(bucket, namespace, name)
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {namespace}")
    spark.sql(
        f"CREATE TABLE IF NOT EXISTS {qualified(name, namespace)} ({ddl(columns)})"
        f" USING iceberg {extra}LOCATION '{location}'"
        " TBLPROPERTIES ('format-version' = '2')"
    )


def ensure_tables(spark, namespace: str) -> None:
    """Create the bucket and every stream table that is missing.

    Existing tables stay. A fresh stack has no warehouse bucket until a batch
    step or this consumer creates it.
    """
    from open_data_platform.object_storage import client_from_env, ensure_bucket

    bucket = os.environ.get("ODP_WAREHOUSE_BUCKET", "")
    table_location(bucket, namespace, LOG_TABLE)
    ensure_bucket(client_from_env(os.environ), bucket)
    contracts = load_table_contracts()
    for table in TABLES:
        _create_table(
            spark, namespace, state_table(table), state_columns(contracts[table])
        )
    _create_table(spark, namespace, FLOORS_TABLE, FLOOR_COLUMNS)
    _create_table(spark, namespace, REBUILDS_TABLE, REBUILD_COLUMNS)
    _create_table(
        spark,
        namespace,
        LOG_TABLE,
        log_columns(),
        "PARTITIONED BY (`table_name`, days(`kafka_ts`)) ",
    )


def _rebuilds(spark, namespace: str) -> list[Any]:
    if not spark.catalog.tableExists(qualified(REBUILDS_TABLE, namespace)):
        return []
    rows = spark.table(qualified(REBUILDS_TABLE, namespace)).collect()
    return sorted(rows, key=lambda r: r["started_at"])


def current_rebuild(spark, namespace: str) -> Any:
    """The latest rebuild row, or ``None``."""
    rows = _rebuilds(spark, namespace)
    return rows[-1] if rows else None


def _require_streamable(spark, args: argparse.Namespace) -> Any:
    rebuild = current_rebuild(spark, args.namespace)
    if rebuild is None:
        msg = "no rebuild recorded: run make cdc-stream-rebuild first"
        raise StreamStateError(msg)
    if rebuild["finished_at"] is None:
        msg = (
            f"rebuild {rebuild['rebuild_id']} is not finished:"
            " run make cdc-stream-rebuild"
        )
        raise StreamStateError(msg)
    if not (args.checkpoint / "offsets").is_dir():
        msg = "no checkpoint: run make cdc-stream-rebuild"
        raise StreamStateError(msg)
    return rebuild


def read_floors(spark, namespace: str) -> dict[str, tuple[int, int]]:
    rows = spark.table(qualified(FLOORS_TABLE, namespace)).collect()
    return {
        r["table_name"]: (int(r["floor_commit_lsn"]), int(r["floor_lsn"])) for r in rows
    }


def _tuples(rows: Sequence[dict[str, Any]], columns: Sequence[Column]) -> list[tuple]:
    return [tuple(row[c.name] for c in columns) for row in rows]


def _log_appended(spark, namespace: str, tag: str) -> bool:
    from pyspark.sql import functions as F

    snapshots = spark.table(f"{qualified(LOG_TABLE, namespace)}.snapshots")
    hits = snapshots.filter(F.col("summary")[BATCH_PROPERTY] == F.lit(tag))
    return hits.limit(1).count() > 0


def apply_plan(spark, namespace: str, plan: BatchPlan, tag: str) -> None:
    """Write one planned batch: log append, table ``MERGE``s, then floors.

    Each write is idempotent, so Spark replaying the batch after a crash
    between two of them repairs the state:

    - the log append is skipped when a snapshot already carries ``tag``;
    - a ``MERGE`` replaces a row only with a higher position;
    - floors are raised after the table ``MERGE``s, so a crash before them
      replays the truncate, and a crash after them finds every table done.
    """
    contracts = load_table_contracts()
    if plan.log_rows and not _log_appended(spark, namespace, tag):
        columns = log_columns()
        frame = spark.createDataFrame(_tuples(plan.log_rows, columns), ddl(columns))
        (
            frame.writeTo(qualified(LOG_TABLE, namespace))
            .option(f"snapshot-property.{BATCH_PROPERTY}", tag)
            .append()
        )
    floors: list[dict[str, Any]] = []
    for table, table_plan in plan.tables.items():
        if not table_plan.rows and table_plan.truncate is None:
            continue
        contract = contracts[table]
        columns = state_columns(contract)
        view = f"cdc_batch_{table}"
        spark.createDataFrame(
            _tuples(table_plan.rows, columns), ddl(columns)
        ).createOrReplaceTempView(view)
        spark.sql(
            render_guarded_merge_sql(
                target=qualified(state_table(table), namespace),
                source_view=view,
                keys=contract.primary_key,
                guard=GUARD,
                delete_unmatched=table_plan.truncate is not None,
            )
        )
        if table_plan.truncate is not None:
            commit, lsn = table_plan.truncate
            floors.append(
                {"table_name": table, "floor_commit_lsn": commit, "floor_lsn": lsn}
            )
    if floors:
        spark.createDataFrame(
            _tuples(floors, FLOOR_COLUMNS), ddl(FLOOR_COLUMNS)
        ).createOrReplaceTempView("cdc_batch_floors")
        spark.sql(
            render_guarded_merge_sql(
                target=qualified(FLOORS_TABLE, namespace),
                source_view="cdc_batch_floors",
                keys=("table_name",),
                guard=("floor_commit_lsn", "floor_lsn"),
            )
        )


def _batch_function(args: argparse.Namespace, rebuild_id: str):
    topics = topic_tables(args.topic_prefix)

    def apply(frame, batch_id: int) -> None:
        spark = frame.sparkSession
        records = [
            KafkaRecord(
                topic=r["topic"],
                partition=int(r["partition"]),
                offset=int(r["offset"]),
                key=None if r["key"] is None else bytes(r["key"]),
                value=None if r["value"] is None else bytes(r["value"]),
                timestamp=r["timestamp"],
            )
            for r in frame.select(
                "topic", "partition", "offset", "key", "value", "timestamp"
            ).collect()
        ]
        if not records:
            return
        plan = plan_batch(
            records,
            read_floors(spark, args.namespace),
            topics=topics,
            rebuild_id=rebuild_id,
            batch_id=batch_id,
            applied_at=datetime.now(UTC),
        )
        apply_plan(spark, args.namespace, plan, batch_tag(rebuild_id, batch_id))
        counts = " ".join(f"{k}={v}" for k, v in plan.counts().items())
        _say(f"batch {batch_id}: {counts}")

    return apply


def _query(spark, args: argparse.Namespace, rebuild: Any, *, start_ts: datetime | None):
    reader = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", args.bootstrap)
        .option("subscribe", ",".join(topic_tables(args.topic_prefix)))
        .option("failOnDataLoss", "true")
        .option("maxOffsetsPerTrigger", str(args.max_offsets_per_trigger))
    )
    if start_ts is not None:
        # Only a new checkpoint reads the starting options. The first record
        # at or after the rebuild's start timestamp; a topic with none starts
        # at its end offset at query start.
        # PySpark returns a naive local time; ``timestamp()`` reads it back
        # the same way, so the epoch is right in any process time zone.
        millis = int(start_ts.timestamp() * 1000)
        reader = reader.option("startingTimestamp", str(millis)).option(
            "startingOffsetsByTimestampStrategy", "latest"
        )
    source = reader.load()
    return (
        source.writeStream.foreachBatch(_batch_function(args, rebuild["rebuild_id"]))
        .option("checkpointLocation", str(args.checkpoint))
        .queryName("odp_cdc_olist_synth")
    )


def _stream(args: argparse.Namespace) -> int:
    spark = _session()
    rebuild = _require_streamable(spark, args)
    ensure_tables(spark, args.namespace)
    writer = _query(spark, args, rebuild, start_ts=None)
    if args.mode == "drain":
        _await(writer.trigger(availableNow=True).start())
        _say(f"drain finished, rebuild {rebuild['rebuild_id']}")
        return 0
    query = writer.trigger(processingTime=f"{args.trigger_seconds} seconds").start()
    if args.max_seconds is None:
        _await(query)
        return 0
    _await(query, args.max_seconds)
    while query.status["isTriggerActive"]:
        time.sleep(0.05)
    query.stop()
    _say(f"run stopped between micro-batches, rebuild {rebuild['rebuild_id']}")
    return 0


def _await(query, seconds: int | None = None) -> None:
    """Wait for ``query``; a failed batch becomes a :class:`CdcBatchError`.

    The query's exception carries the Python traceback of the batch. Only
    its ``CdcBatchError`` line is kept: that message names the record's
    topic, partition and offset, never a value.
    """
    from pyspark.errors import StreamingQueryException

    try:
        if seconds is None:
            query.awaitTermination()
        else:
            query.awaitTermination(seconds)
    except StreamingQueryException as exc:
        marker = f"{CdcBatchError.__name__}: "
        lines = [line for line in str(exc).splitlines() if marker in line]
        if lines:
            raise CdcBatchError(lines[-1].split(marker, 1)[1]) from None
        msg = f"query {query.name} stopped: {type(exc).__name__}"
        raise StreamStateError(msg) from None


def _rebuild_start(args: argparse.Namespace) -> int:
    spark = _session()
    ensure_tables(spark, args.namespace)
    now = datetime.now(UTC)
    rebuild_id = new_rebuild_id(now)
    spark.createDataFrame([(rebuild_id, now, now, None)], ddl(REBUILD_COLUMNS)).writeTo(
        qualified(REBUILDS_TABLE, args.namespace)
    ).append()
    for table in TABLES:
        name = qualified(state_table(table), args.namespace)
        spark.sql(f"DROP TABLE IF EXISTS {name} PURGE")
    floors = qualified(FLOORS_TABLE, args.namespace)
    spark.sql(f"DROP TABLE IF EXISTS {floors} PURGE")
    shutil.rmtree(args.checkpoint, ignore_errors=True)
    if args.checkpoint.exists():
        msg = "the checkpoint could not be deleted"
        raise StreamStateError(msg)
    _say(f"rebuild {rebuild_id} started; tables and checkpoint dropped")
    return 0


def _rebuild_finish(args: argparse.Namespace) -> int:
    spark = _session()
    rebuild = current_rebuild(spark, args.namespace)
    if rebuild is None or rebuild["finished_at"] is not None:
        msg = "no pending rebuild: run make cdc-stream-rebuild"
        raise StreamStateError(msg)
    if args.checkpoint.exists():
        msg = "a checkpoint exists for a pending rebuild: run make cdc-stream-rebuild"
        raise StreamStateError(msg)
    rebuild_id = require_rebuild_id(rebuild["rebuild_id"])
    ensure_tables(spark, args.namespace)
    writer = _query(spark, args, rebuild, start_ts=rebuild["start_ts"])
    _await(writer.trigger(availableNow=True).start())
    spark.sql(
        f"UPDATE {qualified(REBUILDS_TABLE, args.namespace)}"
        f" SET finished_at = current_timestamp() WHERE rebuild_id = '{rebuild_id}'"
    )
    _say(f"rebuild {rebuild_id} finished; run make cdc-stream ARGS=run")
    return 0


def _status(args: argparse.Namespace) -> int:
    from pyspark.sql import functions as F

    offsets = _batch_ids(args.checkpoint / "offsets")
    commits = _batch_ids(args.checkpoint / "commits")
    _say(
        f"checkpoint: newest planned batch {max(offsets, default=None)},"
        f" newest committed batch {max(commits, default=None)}"
    )
    spark = _session()
    rebuild = current_rebuild(spark, args.namespace)
    if rebuild is None:
        _say("no rebuild recorded")
        return 1
    state = "finished" if rebuild["finished_at"] is not None else "PENDING"
    _say(f"rebuild {rebuild['rebuild_id']}: {state}")
    for table in TABLES:
        name = qualified(state_table(table), args.namespace)
        if not spark.catalog.tableExists(name):
            _say(f"{name}: missing")
            continue
        counts = (
            spark.table(name)
            .agg(
                F.count(F.lit(1)).alias("rows"),
                F.count_if(F.col(DELETED)).alias("deleted"),
            )
            .collect()[0]
        )
        _say(f"{name}: rows {counts['rows']}, soft-deleted {counts['deleted']}")
    log = spark.table(qualified(LOG_TABLE, args.namespace)).filter(
        F.col("rebuild_id") == F.lit(rebuild["rebuild_id"])
    )
    rows = log.count()
    offsets = log.select("topic", "kafka_partition", "kafka_offset").distinct().count()
    _say(f"change log of this rebuild: rows {rows}, distinct offsets {offsets}")
    if rows != offsets:
        _say("FAIL the change log holds an offset twice")
        return 1
    return 0 if state == "finished" else 1


def _export(args: argparse.Namespace) -> int:
    out = args.out.resolve()
    if WORK_ROOT.resolve() not in out.parents:
        msg = "--out must be under the work root"
        raise StreamStateError(msg)
    spark = _session()
    out.parent.mkdir(parents=True, exist_ok=True)
    written = 0
    with out.open("w", encoding="utf-8") as handle:
        for table in TABLES:
            frame = spark.table(qualified(state_table(table), args.namespace))
            for row in frame.collect():
                handle.write(
                    json.dumps({"table": table, "row": _jsonable(row.asDict())}) + "\n"
                )
                written += 1
        log = spark.table(qualified(LOG_TABLE, args.namespace))
        for row in log.groupBy("rebuild_id").count().collect():
            handle.write(
                json.dumps({"log": row["rebuild_id"], "rows": row["count"]}) + "\n"
            )
    _say(f"exported {written} rows")
    return 0


def _drop_scratch(args: argparse.Namespace) -> int:
    """Drop a test namespace's tables and its checkpoint. Never ``stream``."""
    if args.namespace == NAMESPACE:
        msg = f"drop-scratch refuses the {NAMESPACE} namespace"
        raise StreamStateError(msg)
    spark = _session()
    names = [state_table(t) for t in TABLES]
    names += [LOG_TABLE, FLOORS_TABLE, REBUILDS_TABLE]
    for name in names:
        spark.sql(f"DROP TABLE IF EXISTS {qualified(name, args.namespace)} PURGE")
    spark.sql(f"DROP NAMESPACE IF EXISTS {args.namespace}")
    shutil.rmtree(args.checkpoint, ignore_errors=True)
    _say(f"dropped {len(names)} tables of {args.namespace} and its checkpoint")
    return 0


def _jsonable(row: dict[str, Any]) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for name, value in row.items():
        if isinstance(value, Decimal):
            out[name] = str(value)
        elif isinstance(value, datetime):
            out[name] = value.isoformat()
        else:
            out[name] = value
    return out


def _batch_ids(directory: Path) -> list[int]:
    if not directory.is_dir():
        return []
    return [int(p.name) for p in directory.iterdir() if p.name.isdigit()]


def main(argv: Sequence[str] | None = None) -> int:
    args = parse_args(sys.argv[1:] if argv is None else argv)
    try:
        args.checkpoint = require_checkpoint(args.namespace, args.checkpoint)
        if args.mode in ("run", "drain"):
            return _stream(args)
        if args.mode == "rebuild-start":
            return _rebuild_start(args)
        if args.mode == "rebuild-finish":
            return _rebuild_finish(args)
        if args.mode == "status":
            return _status(args)
        if args.mode == "drop-scratch":
            return _drop_scratch(args)
        return _export(args)
    except (StreamStateError, CdcBatchError) as exc:
        _say(f"FAIL {exc}")
        return 1

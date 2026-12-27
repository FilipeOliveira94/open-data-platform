"""Spark job of the BioGuardia telemetry stream to Bronze (ODP-98).

``docker/spark/telemetry_bronze.py`` runs :func:`main` through
``run_spark_kafka.sh``, started by :mod:`telemetry_bronze_service`, which
writes the failure line (ODP-219). The Compose service ``telemetry-bronze`` runs mode
``run`` with ``restart: unless-stopped``; ``make telemetry-bronze ARGS=…``
runs the other modes. One SparkSession holds one query per topic, each with
its own checkpoint, appending through the Iceberg streaming sink: one Iceberg
commit per micro-batch, and a batch replayed after a crash is skipped when
its epoch is already committed (P11-04). Delivery is at-least-once; there is
no exactly-once claim.

Modes:

- ``run``: processing-time trigger until stopped. If one query fails, the
  others stop and the process exits 1; Compose restarts it and each query
  resumes from its checkpoint. ``--max-seconds`` stops it between batches.
- ``drain``: ``Trigger.AvailableNow`` from the checkpoints, then exit.
  ``--allow-data-loss`` (drain only) skips offsets that left Kafka's
  retention; ``check`` then shows the gap.
- ``status``: checkpoint batch ids and table row counts.
- ``check``: per table and partition, rows, distinct offsets, first and
  last offset, gaps and duplicates; rows against distinct ids. With
  ``--broker-end FILE`` (``topic:partition:offset`` lines) it also asserts
  the last landed offset + 1 equals the broker end offset, and with
  ``--from-start`` that every partition starts at offset 0. Exit 1 on a
  problem.
- ``drop-scratch``: drop a scratch namespace's tables and checkpoints.

Every write mode takes the namespace's lock. Output is counts, ids, names
and offsets, never a row value.
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import sys
import time
from collections.abc import Sequence
from datetime import UTC, datetime
from pathlib import Path

from open_data_platform.step_failure import describe, working_on
from open_data_platform.streaming.telemetry_bronze import (
    CAUSE_FILE,
    CHECKPOINT_ROOT,
    ID_FIELD,
    NAMESPACE,
    SOURCE_ID,
    TOPICS,
    PartitionOffsets,
    TelemetryBronzeError,
    checkpoint_dir,
    compare_end_offsets,
    create_table_sql,
    data_loss_message,
    head_problems,
    is_scratch,
    offset_gaps,
    progress_path,
    progress_record,
    qualified,
    reader_options,
    require_namespace,
    resolve_topics,
    select_expressions,
    write_progress,
    writer_lock,
)

POLL_SECONDS = 2.0
# Most gap ranges printed per partition.
MAX_GAPS_SHOWN = 5


def _say(message: str) -> None:
    print(f"telemetry_bronze: {message}", flush=True)


def _positive(value: str) -> int:
    number = int(value)
    if number < 1:
        raise argparse.ArgumentTypeError("must be a positive integer")
    return number


def _topic_override(value: str) -> tuple[str, str]:
    dataset, sep, topic = value.partition("=")
    if not sep or not dataset or not topic:
        raise argparse.ArgumentTypeError("use DATASET=TOPIC")
    return dataset, topic


def parse_args(argv: Sequence[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(prog="telemetry_bronze")
    parser.add_argument(
        "--bootstrap", default=os.environ.get("ODP_KAFKA_BOOTSTRAP", "kafka:9092")
    )
    parser.add_argument("--namespace", default=NAMESPACE)
    parser.add_argument("--checkpoint-root", type=Path, default=CHECKPOINT_ROOT)
    parser.add_argument(
        "--topic", dest="topics", action="append", type=_topic_override, default=[]
    )
    parser.add_argument(
        "--datasets", default=",".join(TOPICS), help="comma-separated datasets"
    )
    parser.add_argument(
        "--max-offsets-per-trigger",
        type=_positive,
        default=int(os.environ.get("ODP_TELEMETRY_MAX_OFFSETS_PER_TRIGGER", "500000")),
    )
    modes = parser.add_subparsers(dest="mode", required=True)
    run = modes.add_parser("run")
    run.add_argument(
        "--trigger-seconds",
        type=_positive,
        default=int(os.environ.get("ODP_TELEMETRY_TRIGGER_SECONDS", "120")),
    )
    run.add_argument("--max-seconds", type=_positive, default=None)
    drain = modes.add_parser("drain")
    drain.add_argument("--allow-data-loss", action="store_true")
    modes.add_parser("status")
    check = modes.add_parser("check")
    check.add_argument("--broker-end", type=Path, default=None)
    check.add_argument("--from-start", action="store_true")
    modes.add_parser("drop-scratch")
    return parser.parse_args(argv)


def _datasets(args: argparse.Namespace) -> list[str]:
    names = [d for d in args.datasets.split(",") if d]
    unknown = sorted(set(names) - set(TOPICS))
    if unknown or not names:
        msg = f"--datasets must name some of {', '.join(TOPICS)}"
        raise TelemetryBronzeError(msg)
    return names


# --- Spark --------------------------------------------------------------


def _session():
    from pyspark.sql import SparkSession

    # Spark's Kafka source declares every column nullable, so Iceberg would
    # refuse the required key columns at plan time. With the check off, the
    # columns stay required in the table, and a null that reaches one fails
    # the Parquet write and the batch, loudly.
    return (
        SparkSession.builder.appName("odp-98-telemetry-bronze")
        .config("spark.sql.iceberg.check-nullability", "false")
        .getOrCreate()
    )


def ensure_tables(spark, namespace: str, datasets: Sequence[str]) -> None:
    """Create the bucket, namespace and missing tables; existing ones stay."""
    from open_data_platform.object_storage import client_from_env, ensure_bucket

    bucket = os.environ.get("ODP_WAREHOUSE_BUCKET", "")
    statements = [create_table_sql(bucket, namespace, d) for d in datasets]
    ensure_bucket(client_from_env(os.environ), bucket)
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {require_namespace(namespace)}")
    for statement in statements:
        spark.sql(statement)


def _writer(spark, args: argparse.Namespace, dataset: str, topic: str, *, loss: bool):
    options = reader_options(
        topic,
        args.bootstrap,
        max_offsets_per_trigger=args.max_offsets_per_trigger,
        allow_data_loss=loss,
    )
    source = spark.readStream.format("kafka").options(**options).load()
    rows = source.selectExpr(*select_expressions(dataset)).repartition("event_day")
    return (
        rows.writeStream.format("iceberg")
        .outputMode("append")
        .option(
            "checkpointLocation",
            str(checkpoint_dir(args.checkpoint_root, args.namespace, dataset)),
        )
        .queryName(f"odp_telemetry_bronze_{args.namespace}_{dataset}")
    )


def _stream(args: argparse.Namespace) -> int:
    datasets = _datasets(args)
    topics = resolve_topics(args.namespace, dict(args.topics))
    loss = getattr(args, "allow_data_loss", False)
    with writer_lock(args.checkpoint_root, args.namespace):
        spark = _session()
        ensure_tables(spark, args.namespace, datasets)
        queries = {}
        for dataset in datasets:
            writer = _writer(spark, args, dataset, topics[dataset], loss=loss)
            if args.mode == "drain":
                writer = writer.trigger(availableNow=True)
            else:
                writer = writer.trigger(
                    processingTime=f"{args.trigger_seconds} seconds"
                )
            queries[dataset] = writer.toTable(qualified(dataset, args.namespace))
        _say(
            f"{args.mode}: {len(queries)} queries on namespace {args.namespace}"
            + (" (data loss allowed)" if loss else "")
        )
        _supervise(args, queries, topics)
    return 0


def _supervise(args: argparse.Namespace, queries: dict, topics: dict[str, str]) -> None:
    """Write each query's progress; stop all when one fails or all end."""
    started = time.monotonic()
    seen: dict[str, object] = {}
    try:
        while True:
            for dataset, query in queries.items():
                _record_progress(args, dataset, query, seen)
            failed = [d for d, q in queries.items() if q.exception() is not None]
            if failed:
                _raise_failure(queries[failed[0]], failed[0], topics)
            if all(not q.isActive for q in queries.values()):
                for dataset, query in queries.items():
                    _record_progress(args, dataset, query, seen)
                _say(f"{args.mode} finished")
                return
            max_seconds = getattr(args, "max_seconds", None)
            if max_seconds is not None and time.monotonic() - started >= max_seconds:
                _stop_between_batches(queries)
                for dataset, query in queries.items():
                    _record_progress(args, dataset, query, seen)
                _say("run stopped between micro-batches")
                return
            time.sleep(POLL_SECONDS)
    finally:
        for query in queries.values():
            if query.isActive:
                query.stop()


def _stop_between_batches(queries: dict) -> None:
    for query in queries.values():
        while query.isActive and query.status["isTriggerActive"]:
            time.sleep(0.05)
        query.stop()


def _record_progress(args, dataset: str, query, seen: dict[str, object]) -> None:
    progress = query.lastProgress
    if not progress:
        return
    stamp = (progress.get("batchId"), progress.get("timestamp"))
    if seen.get(dataset) == stamp:
        return
    seen[dataset] = stamp
    now = datetime.now(UTC).isoformat()
    record = progress_record(progress, now)
    write_progress(progress_path(args.checkpoint_root, args.namespace, dataset), record)
    if progress.get("numInputRows"):
        _say(
            f"{dataset} batch {record['batch_id']}: rows {record['num_input_rows']},"
            f" {record['trigger_ms']} ms, end {record['end']}"
        )


def _raise_failure(query, dataset: str, topics: dict[str, str]) -> None:
    """A failed query as a named error; Spark's text is not printed."""
    text = str(query.exception())
    loss = data_loss_message(text, topics.values())
    with working_on(SOURCE_ID, dataset):
        if loss is not None:
            raise TelemetryBronzeError(loss, failure_type="kafka_data_loss")
        raise TelemetryBronzeError(
            f"query {dataset} stopped: {type(query.exception()).__name__}",
            failure_type="spark_error",
        )


def _leave_cause(exc: BaseException) -> None:
    """For :mod:`telemetry_bronze_service`, which writes the line: Spark still
    logs after this code has ended."""
    path = os.environ.get(CAUSE_FILE)
    if path:
        failure = describe(exc, os.environ)
        cause = {
            "error_type": failure.error_type,
            "message": failure.message,
            "dataset": failure.dataset,
        }
        Path(path).write_text(json.dumps(cause), encoding="utf-8")


def _status(args: argparse.Namespace) -> int:
    spark = _session()
    for dataset in _datasets(args):
        folder = checkpoint_dir(args.checkpoint_root, args.namespace, dataset)
        offsets = _batch_ids(folder / "offsets")
        commits = _batch_ids(folder / "commits")
        name = qualified(dataset, args.namespace)
        rows = (
            spark.table(name).count() if spark.catalog.tableExists(name) else "missing"
        )
        _say(
            f"{name}: rows {rows}; newest planned batch {max(offsets, default=None)},"
            f" newest committed batch {max(commits, default=None)}"
        )
    return 0


def _broker_end(path: Path, topics: dict[str, str]) -> dict[str, dict[int, int]]:
    """``topic:partition:offset`` lines (``kafka-get-offsets.sh``) by topic."""
    out: dict[str, dict[int, int]] = {t: {} for t in topics.values()}
    for line in path.read_text(encoding="utf-8").splitlines():
        parts = line.strip().split(":")
        if len(parts) != 3 or parts[0] not in out:
            continue
        topic, partition, offset = parts
        out[topic][int(partition)] = int(offset)
    return out


def _check(args: argparse.Namespace) -> int:
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    spark = _session()
    topics = resolve_topics(args.namespace, dict(args.topics))
    broker = None if args.broker_end is None else _broker_end(args.broker_end, topics)
    problems = 0
    for dataset in _datasets(args):
        name = qualified(dataset, args.namespace)
        if not spark.catalog.tableExists(name):
            _say(f"{name}: missing")
            problems += 1
            continue
        table = spark.table(name)
        ident = ID_FIELD[dataset]
        totals = table.agg(
            F.count(F.lit(1)).alias("rows"),
            F.countDistinct(ident).alias("ids"),
            F.count_if(F.col(ident).isNull()).alias("null_ids"),
            F.count_if(F.col("event_time").isNull()).alias("null_times"),
            F.count_if(F.col("payload").isNull()).alias("null_payloads"),
        ).collect()[0]
        _say(
            f"{name}: rows {totals['rows']}, distinct {ident} {totals['ids']},"
            f" null {ident} {totals['null_ids']}, null event_time"
            f" {totals['null_times']}, null payload {totals['null_payloads']}"
        )
        per = (
            table.groupBy("kafka_partition")
            .agg(
                F.count(F.lit(1)).alias("rows"),
                F.countDistinct("kafka_offset").alias("distinct"),
                F.min("kafka_offset").alias("first"),
                F.max("kafka_offset").alias("last"),
                F.min("kafka_ts").alias("first_ts"),
            )
            .orderBy("kafka_partition")
            .collect()
        )
        landed = [
            PartitionOffsets(
                int(r["kafka_partition"]),
                int(r["rows"]),
                int(r["distinct"]),
                r["first"],
                r["last"],
            )
            for r in per
        ]
        for row, part in zip(per, landed, strict=True):
            _say(
                f"  partition {part.partition}: rows {part.rows}, offsets"
                f" {part.first_offset}..{part.last_offset}, missing {part.missing},"
                f" duplicate {part.duplicates}, first kafka_ts {row['first_ts']}"
            )
            if part.missing or part.duplicates:
                problems += 1
        if any(p.missing for p in landed):
            _print_gaps(table, Window, F)
        if args.from_start:
            for problem in head_problems(landed):
                _say(f"  FAIL {problem}")
                problems += 1
        if broker is not None:
            for problem in compare_end_offsets(landed, broker[topics[dataset]]):
                _say(f"  FAIL {problem}")
                problems += 1
    _say(f"check: {problems} problems")
    if problems:
        raise TelemetryBronzeError(
            f"{problems} problems in the landed offsets", failure_type="check_failed"
        )
    return 0


def _print_gaps(table, window_cls, F) -> None:
    """Missing offset ranges, a few per partition (offsets only)."""
    w = window_cls.partitionBy("kafka_partition").orderBy("kafka_offset")
    gaps = (
        table.select("kafka_partition", "kafka_offset")
        .distinct()
        .withColumn("next", F.lead("kafka_offset").over(w))
        .filter(F.col("next") > F.col("kafka_offset") + 1)
        .orderBy("kafka_partition", "kafka_offset")
        .collect()
    )
    shown: dict[int, int] = {}
    for row in gaps:
        partition = int(row["kafka_partition"])
        shown[partition] = shown.get(partition, 0) + 1
        if shown[partition] <= MAX_GAPS_SHOWN:
            for low, high in offset_gaps([row["kafka_offset"], row["next"]]):
                _say(f"  gap partition {partition}: offsets {low}..{high}")


def _drop_scratch(args: argparse.Namespace) -> int:
    if not is_scratch(args.namespace):
        msg = f"drop-scratch refuses the {NAMESPACE} namespace"
        raise TelemetryBronzeError(msg)
    with writer_lock(args.checkpoint_root, args.namespace):
        spark = _session()
        for dataset in TOPICS:
            spark.sql(
                f"DROP TABLE IF EXISTS {qualified(dataset, args.namespace)} PURGE"
            )
        spark.sql(f"DROP NAMESPACE IF EXISTS {args.namespace}")
    shutil.rmtree(args.checkpoint_root / args.namespace, ignore_errors=True)
    _say(f"dropped the tables and checkpoints of {args.namespace}")
    return 0


def _batch_ids(directory: Path) -> list[int]:
    if not directory.is_dir():
        return []
    return [int(p.name) for p in directory.iterdir() if p.name.isdigit()]


def main(argv: Sequence[str] | None = None) -> int:
    args = parse_args(sys.argv[1:] if argv is None else argv)
    try:
        require_namespace(args.namespace)
        resolve_topics(args.namespace, dict(args.topics))
        if args.mode in ("run", "drain"):
            return _stream(args)
        if args.mode == "status":
            return _status(args)
        if args.mode == "check":
            return _check(args)
        return _drop_scratch(args)
    except TelemetryBronzeError as exc:
        _leave_cause(exc)
        _say(f"FAIL {exc}")
        return 1
    except Exception as exc:
        _leave_cause(exc)
        raise

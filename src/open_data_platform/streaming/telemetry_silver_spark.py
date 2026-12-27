"""Spark job of telemetry Silver and hourly aggregates (ODP-99).

``docker/spark/telemetry_silver.py`` runs :func:`main` through
``run_spark_kafka.sh``; ``python -m open_data_platform.streaming.telemetry_silver
run`` (``make telemetry-silver``, the ``telemetry_silver_hourly`` DAG) writes the
plan and records the result. Per stream (readings, health, then alerts):

1. Read the Bronze rows appended between the plan's two snapshots (an
   Iceberg incremental append scan). Their event hours are the new-data
   hours. Rows without ``event_time`` are quarantined once each, in the
   quarantine table's NULL-hour partition.
2. Readings only: compare the devices Type 2 versions at the two devices
   snapshots, for the devices whose versions differ, and add the held hours
   whose calibration or end-of-day zone changed
   (:func:`telemetry_silver_rules.changed_hours`).
3. Record the hours in ``silver_audit.telemetry_changed_hours`` (before any
   data commit, so a failed run leaves a superset), then recompute each hour
   from every Bronze row in it: deduplicate by ``event_id``, quarantine
   invalid payloads and skewed clocks, calibrate with the as-of join, and
   replace the hour in the quarantine, Silver and aggregate tables, one
   atomic overwrite per table.

``full_rebuild`` replaces every table from all Bronze rows with one
``CREATE OR REPLACE TABLE … AS SELECT`` each. Rows reach Spark as data
frames; statements carry names only, and the output is counts only.
"""

from __future__ import annotations

import argparse
import json
import sys
from collections import defaultdict
from collections.abc import Callable, Sequence
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

from open_data_platform.lakehouse.child_failure import leave_cause
from open_data_platform.lakehouse.silver.scd2 import as_of_join_sql
from open_data_platform.streaming.telemetry_silver_rules import (
    ALL_METRICS,
    AUDIT_NAMESPACE,
    CAUSE_BACKFILL,
    CAUSE_DEVICES,
    CAUSE_NEW,
    CAUSE_REBUILD,
    CAUSE_SUFFIX,
    CHANGED_HOURS_COLUMNS,
    CLOCK_AHEAD,
    CLOCK_BEHIND,
    COLUMNS,
    DEVICE_TYPES,
    EVENT_TIME_INVALID,
    HOUR,
    INVALID_PAYLOAD,
    LOCAL_OFFSET,
    METRICS,
    PAYLOAD_FIELDS,
    PRIMARY,
    REASONS,
    TIME_PATTERN,
    UNKNOWN_ZONE,
    JobPlan,
    TelemetrySilverError,
    Version,
    changed_hours,
    changed_hours_table,
    create_changed_hours_sql,
    create_table_sql,
    next_watermark,
    qualified,
    replace_table_sql,
    require_namespace,
    stream_tables,
)

Say = Callable[[str], None]
AHEAD_MICROS = 5 * 60 * 1_000_000
BEHIND_MICROS = 25 * 3600 * 1_000_000


def _say(message: str) -> None:
    print(f"telemetry_silver: {message}", flush=True)


def _utc(micros: int) -> datetime:
    return datetime(1970, 1, 1, tzinfo=UTC) + timedelta(microseconds=micros)


# -- reads ----------------------------------------------------------------------


def _at(spark: Any, table: str, snapshot: int) -> Any:
    return spark.read.format("iceberg").option("snapshot-id", str(snapshot)).load(table)


def _appended(spark: Any, table: str, start: int | None, end: int) -> Any:
    """Bronze rows added after snapshot ``start`` up to ``end`` (all at
    ``end`` without a start)."""
    if start is None:
        return _at(spark, table, end)
    if start == end:
        return _at(spark, table, end).limit(0)
    return (
        spark.read.format("iceberg")
        .option("start-snapshot-id", str(start))
        .option("end-snapshot-id", str(end))
        .load(table)
    )


def _hours_of(frame: Any) -> set[datetime]:
    from pyspark.sql import functions as F

    rows = (
        frame.where(F.col("event_time").isNotNull())
        .select(F.unix_micros(F.date_trunc("HOUR", "event_time")).alias("h"))
        .distinct()
        .collect()
    )
    return {_utc(int(r["h"])) for r in rows}


def _in_hours(frame: Any, hours: Sequence[datetime]) -> Any:
    """Rows whose event hour is one of ``hours``; the ``event_day`` partition
    and per-day ``event_time`` bounds let Iceberg skip files."""
    from functools import reduce

    from pyspark.sql import functions as F

    by_day: dict[date, list[datetime]] = defaultdict(list)
    for hour in hours:
        by_day[hour.date()].append(hour)
    ranges = [
        (F.col("event_day") == F.lit(day))
        & (F.col("event_time") >= F.lit(min(hs)))
        & (F.col("event_time") < F.lit(max(hs) + HOUR))
        for day, hs in sorted(by_day.items())
    ]
    bounded = frame.where(reduce(lambda a, b: a | b, ranges))
    return bounded.where(F.date_trunc("HOUR", "event_time").isin(list(hours)))


def _devices(spark: Any, table: str, snapshot: int | None) -> Any:
    """The devices versions telemetry reads, empty without a snapshot."""
    from pyspark.sql.types import (
        DecimalType,
        StringType,
        StructField,
        StructType,
        TimestampType,
    )

    schema = StructType(
        [
            StructField("device_id", StringType()),
            StructField("valid_from", TimestampType()),
            StructField("valid_to", TimestampType()),
            StructField("calibration_gain", DecimalType(6, 4)),
            StructField("calibration_offset", DecimalType(10, 4)),
            StructField("zone_id", StringType()),
        ]
    )
    if snapshot is None:
        return spark.createDataFrame([], schema)
    return _at(spark, table, snapshot).select(*schema.fieldNames())


def _held_hours(spark: Any, table: str) -> list[datetime]:
    from pyspark.sql import functions as F

    if not spark.catalog.tableExists(table):
        return []
    rows = (
        spark.table(f"{table}.partitions")
        .select(F.unix_micros("partition.event_hour").alias("h"))
        .where(F.col("h").isNotNull())
        .collect()
    )
    return sorted({_utc(int(r["h"])) for r in rows})


def device_hours(spark: Any, plan: JobPlan, held: Sequence[datetime]) -> set[datetime]:
    """Held hours that a change of the devices versions touches."""
    from pyspark.sql import functions as F

    start, end = plan.start.get("devices"), plan.end.get("devices")
    if start == end or not held:
        return set()
    cols = [
        "device_id",
        F.unix_micros("valid_from").alias("valid_from"),
        F.unix_micros("valid_to").alias("valid_to"),
        "calibration_gain",
        "calibration_offset",
        "zone_id",
    ]
    old = _devices(spark, plan.devices_table, start).select(*cols)
    new = _devices(spark, plan.devices_table, end).select(*cols)
    changed = (
        old.exceptAll(new)
        .unionByName(new.exceptAll(old))
        .select("device_id")
        .distinct()
    )
    histories: dict[str, dict[str, list[Version]]] = defaultdict(
        lambda: {"old": [], "new": []}
    )
    for side, frame in (("old", old), ("new", new)):
        for row in frame.join(changed, "device_id").collect():
            histories[row["device_id"]][side].append(
                Version(
                    _utc(int(row["valid_from"])),
                    None if row["valid_to"] is None else _utc(int(row["valid_to"])),
                    row["calibration_gain"],
                    row["calibration_offset"],
                    row["zone_id"],
                )
            )
    out: set[datetime] = set()
    for pair in histories.values():
        old_v = sorted(pair["old"], key=lambda v: v.valid_from)
        new_v = sorted(pair["new"], key=lambda v: v.valid_from)
        out |= changed_hours(old_v, new_v, held)
    return out


# -- parse, deduplicate, classify -------------------------------------------------


def payload_schema(stream: str) -> Any:
    from pyspark.sql.types import (
        DoubleType,
        IntegerType,
        LongType,
        StringType,
        StructField,
        StructType,
    )

    common = [
        StructField("event_id", StringType()),
        StructField("device_id", StringType()),
        StructField("device_type", StringType()),
        StructField("stream", StringType()),
        StructField("seq", LongType()),
        StructField("event_time", StringType()),
        StructField("gateway_time", StringType()),
        StructField("firmware_version", StringType()),
    ]
    if stream == "readings":
        metrics = StructType([StructField(m, DoubleType()) for m in ALL_METRICS])
        return StructType(
            [
                *common,
                StructField("metrics", metrics),
                StructField("battery_pct", IntegerType()),
                StructField("rssi_dbm", IntegerType()),
            ]
        )
    types = {
        "INT": IntegerType(),
        "BIGINT": LongType(),
        "DOUBLE": DoubleType(),
        "STRING": StringType(),
    }
    fields = [StructField(name, types[t]) for name, t in PAYLOAD_FIELDS[stream]]
    return StructType([*common, *fields])


def parsed(frame: Any, stream: str) -> Any:
    """Bronze rows with the payload read into the stream's fields, the
    gateway time, ``valid`` and ``reason`` (per row, before dedup)."""
    from pyspark.sql import functions as F

    p = F.from_json(F.col("payload").cast("string"), payload_schema(stream))
    out = frame.withColumn("_p", p).withColumn(
        "gateway_time",
        F.expr(f'try_to_timestamp(`_p`.`gateway_time`, "{TIME_PATTERN}")'),
    )
    valid = (
        F.col("_p").isNotNull()
        & F.col("event_id").isNotNull()
        & (F.col("_p.event_id") == F.col("event_id"))
        & F.col("_p.device_id").isNotNull()
        & F.col("_p.device_type").isin(*DEVICE_TYPES[stream])
        & F.col("gateway_time").isNotNull()
    )
    event = F.unix_micros("event_time")
    gateway = F.unix_micros("gateway_time")
    reason = (
        F.when(~F.coalesce(valid, F.lit(False)), F.lit(INVALID_PAYLOAD))
        .when(event > gateway + F.lit(AHEAD_MICROS), F.lit(CLOCK_AHEAD))
        .when(event < gateway - F.lit(BEHIND_MICROS), F.lit(CLOCK_BEHIND))
    )
    # Only what the later steps read: the raw payload would otherwise go
    # through the dedup shuffle and the cache beside its parsed fields.
    return (
        out.withColumn("valid", F.coalesce(valid, F.lit(False)))
        .withColumn("reason", reason)
        .select(
            "event_id",
            "event_time",
            "topic",
            "kafka_partition",
            "kafka_offset",
            "kafka_ts",
            "_p",
            "gateway_time",
            "valid",
            "reason",
        )
    )


def survivors(frame: Any) -> Any:
    """One row per ``event_id`` (per Kafka record when there is none): the
    first valid copy by ``(kafka_ts, kafka_partition, kafka_offset)``, with
    ``_copies``, the Bronze rows of the event. Its reason decides it."""
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    key = F.coalesce(
        F.col("event_id"),
        F.concat_ws(":", "topic", "kafka_partition", "kafka_offset"),
    )
    keyed = frame.withColumn("_key", key)
    order = Window.partitionBy("_key").orderBy(
        F.when(F.col("valid"), 0).otherwise(1),
        "kafka_ts",
        "kafka_partition",
        "kafka_offset",
    )
    every = Window.partitionBy("_key")
    return (
        keyed.withColumn("_rank", F.row_number().over(order))
        .withColumn("_copies", F.count(F.lit(1)).over(every))
        .where(F.col("_rank") == 1)
        .drop("_rank", "_key")
        .withColumn("event_hour", F.date_trunc("HOUR", "event_time"))
    )


def quarantine_rows(frame: Any, run_label: str) -> Any:
    from pyspark.sql import functions as F

    return frame.select(
        "event_hour",
        "reason",
        "event_id",
        F.col("_p.device_id").alias("device_id"),
        F.col("_p.device_type").alias("device_type"),
        "event_time",
        "gateway_time",
        "_copies",
        "topic",
        "kafka_partition",
        "kafka_offset",
        "kafka_ts",
        F.lit(run_label).alias("_written_run"),
    )


def without_time(frame: Any, run_label: str) -> Any:
    """Bronze rows without ``event_time``: one quarantine row each."""
    from pyspark.sql import functions as F

    rows = frame.where(F.col("event_time").isNull()).withColumn(
        "_p", F.lit(None).cast("struct<device_id:string,device_type:string>")
    )
    return quarantine_rows(
        rows.withColumn("event_hour", F.lit(None).cast("timestamp"))
        .withColumn("reason", F.lit(EVENT_TIME_INVALID))
        .withColumn("gateway_time", F.lit(None).cast("timestamp"))
        .withColumn("_copies", F.lit(1)),
        run_label,
    )


def _event_columns(F: Any) -> list[Any]:
    return [
        "event_hour",
        "event_id",
        F.col("_p.device_id").alias("device_id"),
        F.col("_p.device_type").alias("device_type"),
        F.col("_p.seq").alias("seq"),
        "event_time",
        "gateway_time",
        F.col("_p.firmware_version").alias("firmware_version"),
    ]


def _kafka_columns(run_label: str, F: Any) -> list[Any]:
    return [
        "_copies",
        "topic",
        "kafka_partition",
        "kafka_offset",
        "kafka_ts",
        F.lit(run_label).alias("_written_run"),
    ]


def payload_rows(frame: Any, stream: str, run_label: str) -> Any:
    """Accepted health or alert events: the payload's fields as they are."""
    from pyspark.sql import functions as F

    return frame.select(
        *_event_columns(F),
        *(F.col(f"_p.{name}").alias(name) for name, _type in PAYLOAD_FIELDS[stream]),
        *_kafka_columns(run_label, F),
    )


def readings_rows(spark: Any, frame: Any, devices: Any, run_label: str) -> Any:
    """Accepted readings with the calibration valid at ``event_time``."""
    from pyspark.sql import functions as F

    primary_raw = F.lit(None).cast("double")
    primary_name = F.lit(None).cast("string")
    for kind, metric in PRIMARY.items():
        is_kind = F.col("_p.device_type") == F.lit(kind)
        primary_raw = F.when(is_kind, F.col(f"_p.metrics.{metric}")).otherwise(
            primary_raw
        )
        primary_name = F.when(is_kind, F.lit(metric)).otherwise(primary_name)
    facts = frame.withColumn("primary_raw", primary_raw).withColumn(
        "primary_metric", primary_name
    )
    facts = facts.withColumn("device_id", F.col("_p.device_id"))
    facts.createOrReplaceTempView("odp99_facts")
    devices.createOrReplaceTempView("odp99_devices")
    on = as_of_join_sql(
        fact="f", at="event_time", dim="d", keys=[("device_id", "device_id")]
    )
    joined = spark.sql(
        "SELECT f.*, d.calibration_gain, d.calibration_offset"
        f" FROM odp99_facts f LEFT JOIN odp99_devices d ON {on}"
    )
    value = F.col("primary_raw") * F.col("calibration_gain").cast("double") + F.col(
        "calibration_offset"
    ).cast("double")
    metrics = []
    for metric in ALL_METRICS:
        calibrated_here = F.col("primary_metric") == F.lit(metric)
        metrics.append(
            F.when(calibrated_here, value)
            .otherwise(F.col(f"_p.metrics.{metric}"))
            .alias(metric)
        )
    return joined.select(
        *_event_columns(F),
        *metrics,
        F.col("_p.battery_pct").alias("battery_pct"),
        F.col("_p.rssi_dbm").alias("rssi_dbm"),
        "primary_metric",
        "primary_raw",
        "calibration_gain",
        "calibration_offset",
        *_kafka_columns(run_label, F),
    )


def device_hour_rows(readings: Any, run_label: str) -> Any:
    """Per device, hour and metric of its type: counts, min, max, an exact
    decimal sum and the mean of calibrated values."""
    from pyspark.sql import functions as F

    entries = []
    for metric in ALL_METRICS:
        kinds = [k for k, names in METRICS.items() if metric in names]
        entries.append(
            F.when(
                F.col("device_type").isin(*kinds),
                F.struct(F.lit(metric).alias("metric"), F.col(metric).alias("value")),
            )
        )
    long = readings.select(
        "event_hour",
        "device_id",
        "device_type",
        F.explode(F.filter(F.array(*entries), lambda e: e.isNotNull())).alias("e"),
    ).select("event_hour", "device_id", "device_type", "e.metric", F.col("e.value"))
    exact = F.col("value").cast("decimal(24,6)")
    grouped = long.groupBy("event_hour", "device_id", "device_type", "metric").agg(
        F.count(F.lit(1)).alias("reading_count"),
        F.count("value").alias("value_count"),
        F.min("value").alias("value_min"),
        F.max("value").alias("value_max"),
        F.sum(exact).cast("decimal(24,6)").alias("value_sum"),
    )
    return grouped.withColumn("value_mean", _mean(F)).withColumn(
        "_written_run", F.lit(run_label)
    )


def _mean(F: Any) -> Any:
    return F.when(
        F.col("value_count") > 0,
        F.col("value_sum").cast("double") / F.col("value_count"),
    )


def zone_hour_rows(spark: Any, device_hours: Any, devices: Any, run_label: str) -> Any:
    """Device-hours summed per zone, the zone being the device's version at
    the end of the hour's local day (ODP-175), ``unknown`` without one."""
    from pyspark.sql import functions as F

    midnight = F.expr(
        "to_utc_timestamp(CAST(date_add(to_date(from_utc_timestamp("
        f"event_hour, '{LOCAL_OFFSET}')), 1) AS TIMESTAMP), '{LOCAL_OFFSET}')"
    )
    device_hours.withColumn("_midnight", midnight).createOrReplaceTempView("odp99_dh")
    devices.createOrReplaceTempView("odp99_devices")
    joined = spark.sql(
        "SELECT h.*, d.zone_id FROM odp99_dh h LEFT JOIN odp99_devices d"
        " ON d.device_id = h.device_id AND d.valid_from < h._midnight"
        " AND (d.valid_to IS NULL OR d.valid_to >= h._midnight)"
    )
    grouped = (
        joined.withColumn("zone_id", F.coalesce("zone_id", F.lit(UNKNOWN_ZONE)))
        .groupBy("event_hour", "zone_id", "device_type", "metric")
        .agg(
            F.count(F.lit(1)).alias("device_count"),
            F.sum("reading_count").alias("reading_count"),
            F.sum("value_count").alias("value_count"),
            F.min("value_min").alias("value_min"),
            F.max("value_max").alias("value_max"),
            F.sum("value_sum").cast("decimal(24,6)").alias("value_sum"),
        )
    )
    return grouped.withColumn("value_mean", _mean(F)).withColumn(
        "_written_run", F.lit(run_label)
    )


# -- writes ---------------------------------------------------------------------


def _typed(frame: Any, dataset: str) -> Any:
    from pyspark.sql import functions as F

    return frame.select(
        *(F.col(c.name).cast(c.sql_type).alias(c.name) for c in COLUMNS[dataset])
    )


class Writer:
    """Replaces hours of one namespace's tables; or whole tables (rebuild)."""

    def __init__(self, spark: Any, plan: JobPlan, say: Say) -> None:
        self.spark = spark
        self.plan = plan
        self.say = say

    def table(self, dataset: str) -> str:
        return qualified(dataset, self.plan.silver_namespace)

    def ensure(self) -> None:
        plan = self.plan
        for namespace in {plan.silver_namespace, plan.audit_namespace}:
            self.spark.sql(
                f"CREATE NAMESPACE IF NOT EXISTS {require_namespace(namespace)}"
            )
        self.spark.sql(create_changed_hours_sql(plan.bucket, plan.audit_namespace))
        for dataset in COLUMNS:
            self.spark.sql(
                create_table_sql(plan.bucket, plan.silver_namespace, dataset)
            )

    def hours(self, dataset: str, frame: Any, hours: Sequence[datetime]) -> None:
        from pyspark.sql import functions as F

        typed = _typed(frame, dataset)
        if self.plan.full_rebuild:
            view = f"odp99_fresh_{dataset}"
            typed.createOrReplaceTempView(view)
            self.spark.sql(
                replace_table_sql(
                    self.plan.bucket, self.plan.silver_namespace, dataset, view
                )
            )
        else:
            # The option too: tables from before ODP-207 lack the property.
            typed.writeTo(self.table(dataset)).option(
                "fanout-enabled", "false"
            ).overwrite(F.col("event_hour").isin(list(hours)))
        self.say(f"{dataset}: {len(hours)} hours written")

    def untimed(self, dataset: str, frame: Any) -> int:
        """Append quarantine rows without an hour that are not there yet."""
        from pyspark.sql import functions as F

        key = ["topic", "kafka_partition", "kafka_offset"]
        held = (
            self.spark.table(self.table(dataset))
            .where(F.col("event_hour").isNull())
            .select(*key)
        )
        fresh = _typed(frame, dataset).join(held, key, "left_anti")
        count = fresh.count()
        if count:
            fresh.writeTo(self.table(dataset)).append()
        return count

    def changed(self, rows: list[tuple[str, datetime, str]]) -> None:
        """Record the hours to recompute before any data commit."""
        if not rows:
            return
        now = datetime.now(UTC)
        frame = self.spark.createDataFrame(
            [(self.plan.run_label, d, h, c, now) for d, h, c in rows],
            ", ".join(f"{c.name} {c.sql_type}" for c in CHANGED_HOURS_COLUMNS),
        )
        frame.createOrReplaceTempView("odp99_changed")
        target = changed_hours_table(self.plan.audit_namespace)
        self.spark.sql(
            f"MERGE INTO {target} t USING odp99_changed s"
            " ON t.run_label = s.run_label AND t.dataset = s.dataset"
            " AND t.event_hour = s.event_hour"
            " WHEN NOT MATCHED THEN INSERT *"
        )


# -- the run ----------------------------------------------------------------------


def _hour_causes(
    new: set[datetime], devices: set[datetime], backfill: set[datetime], rebuild: bool
) -> dict[datetime, str]:
    causes: dict[datetime, str] = {}
    for hours, cause in (
        (backfill, CAUSE_BACKFILL),
        (devices, CAUSE_DEVICES),
        (new, CAUSE_REBUILD if rebuild else CAUSE_NEW),
    ):
        for hour in hours:
            causes[hour] = cause
    return causes


def run_stream(
    spark: Any,
    plan: JobPlan,
    stream: str,
    writer: Writer,
    devices: Any,
    devices_hours: set[datetime],
    say: Say,
) -> dict[str, object]:
    from pyspark import StorageLevel

    table = plan.table(stream)
    start, end = plan.start.get(stream), plan.end.get(stream)
    if end is None:
        say(f"{stream}: no Bronze table; skipped")
        return {"skipped": True}
    new = _appended(spark, table, None if plan.full_rebuild else start, end)
    if not plan.full_rebuild:
        # Every cache of event rows is on disk: a backlog after a stop is many
        # times an hourly run and must fit the same driver heap.
        new = new.persist(StorageLevel.DISK_ONLY)
    try:
        return _run_stream(
            spark, plan, stream, writer, devices, devices_hours, say, new
        )
    finally:
        new.unpersist()


def _run_stream(
    spark: Any,
    plan: JobPlan,
    stream: str,
    writer: Writer,
    devices: Any,
    devices_hours: set[datetime],
    say: Say,
    new: Any,
) -> dict[str, object]:
    from pyspark import StorageLevel
    from pyspark.sql import functions as F

    table = plan.table(stream)
    end = plan.end[stream]
    new_hours = _hours_of(new)
    backfill: set[datetime] = set()
    window = plan.backfill()
    if window is not None and not plan.full_rebuild:
        low, high = window
        source = _at(spark, table, end)
        backfill = {
            h
            for h in _hours_of(
                source.where(
                    F.col("event_day").between(F.lit(low.date()), F.lit(high.date()))
                    & (F.col("event_time") >= F.lit(low))
                    & (F.col("event_time") < F.lit(high))
                )
            )
        }
    from_devices = devices_hours if stream == "readings" else set()
    causes = _hour_causes(new_hours, from_devices, backfill, plan.full_rebuild)
    hours = sorted(causes)
    writer.changed([(stream, h, c) for h, c in sorted(causes.items())])

    # Watermark and late arrivals, from the new rows only.
    seen = parsed(new.where(F.col("event_time").isNotNull()), stream)
    accepted = seen.where(F.col("reason").isNull())
    # A stream read for the first time (alerts, on a stack from before ODP-203)
    # has no earlier read that its rows could be late for.
    first_read = plan.start.get(stream) is None
    before = (
        None
        if plan.watermark is None or first_read
        else datetime.fromisoformat(plan.watermark)
    )
    after_watermark = (
        F.lit(0) if before is None else F.count_if(F.col("event_time") < F.lit(before))
    )
    late = accepted.agg(
        F.max(F.unix_micros("gateway_time")).alias("latest"),
        after_watermark.alias("after_watermark"),
        F.count(F.lit(1)).alias("new_accepted_rows"),
    ).collect()[0]
    latest = None if late["latest"] is None else _utc(int(late["latest"]))

    tables = stream_tables(stream)
    quarantine_ds, silver_ds = tables[0], tables[1]
    untimed = without_time(new, plan.run_label)
    if plan.full_rebuild:
        rows = _at(spark, table, end).where(F.col("event_time").isNotNull())
    elif hours:
        rows = _in_hours(_at(spark, table, end), hours)
    else:
        rows = None
    stats: dict[str, object] = {
        "new_rows": new.count(),
        "hours_new": len(new_hours),
        "hours_devices": len(from_devices),
        "hours_backfill": len(backfill),
        "hours_written": len(hours),
        "after_watermark": int(late["after_watermark"]),
        "new_accepted_rows": int(late["new_accepted_rows"]),
        "latest_gateway": None if latest is None else latest.isoformat(),
    }
    if rows is not None:
        best = survivors(parsed(rows, stream)).persist(StorageLevel.DISK_ONLY)
        try:
            bad = best.where(F.col("reason").isNotNull())
            good = best.where(F.col("reason").isNull())
            quarantine = quarantine_rows(bad, plan.run_label)
            if plan.full_rebuild:
                quarantine = quarantine.unionByName(untimed)
            writer.hours(quarantine_ds, quarantine, hours)
            if stream == "readings":
                silver = readings_rows(spark, good, devices, plan.run_label).persist(
                    StorageLevel.DISK_ONLY
                )
            else:
                silver = payload_rows(good, stream, plan.run_label)
            writer.hours(silver_ds, silver, hours)
            if stream == "readings":
                per_device = device_hour_rows(silver, plan.run_label).persist(
                    StorageLevel.DISK_ONLY
                )
                writer.hours(tables[2], per_device, hours)
                writer.hours(
                    tables[3],
                    zone_hour_rows(spark, per_device, devices, plan.run_label),
                    hours,
                )
                stats["uncalibrated"] = silver.where(
                    F.col("primary_raw").isNotNull()
                    & F.col("calibration_gain").isNull()
                ).count()
                per_device.unpersist()
                silver.unpersist()
            counts = best.groupBy("reason").agg(
                F.count(F.lit(1)).alias("events"),
                F.sum(F.col("_copies") - 1).alias("extra_copies"),
            )
            by_reason = {r["reason"]: r for r in counts.collect()}
            stats["rows_written"] = (
                int(by_reason[None]["events"]) if None in by_reason else 0
            )
            stats["duplicate_copies"] = sum(
                int(r["extra_copies"]) for r in by_reason.values()
            )
            stats["quarantined"] = {
                reason: int(by_reason[reason]["events"]) if reason in by_reason else 0
                for reason in REASONS
                if reason != EVENT_TIME_INVALID
            }
        finally:
            best.unpersist()
    if not plan.full_rebuild:
        stats["event_time_invalid_new"] = writer.untimed(quarantine_ds, untimed)
    say(
        f"{stream}: new rows {stats['new_rows']}, hours {len(hours)} (new"
        f" {len(new_hours)}, devices {len(from_devices)}, backfill {len(backfill)})"
    )
    return stats


def run(spark: Any, plan: JobPlan, say: Say = _say) -> dict[str, object]:
    writer = Writer(spark, plan, say)
    writer.ensure()
    readings_table = qualified("readings", plan.silver_namespace)
    held = [] if plan.full_rebuild else _held_hours(spark, readings_table)
    hours_from_devices = set() if plan.full_rebuild else device_hours(spark, plan, held)
    devices = _devices(spark, plan.devices_table, plan.end.get("devices"))
    devices = devices.persist()
    result: dict[str, object] = {
        "run_label": plan.run_label,
        "full_rebuild": plan.full_rebuild,
        "devices_hours": len(hours_from_devices),
        "streams": {},
    }
    latest: datetime | None = None
    try:
        for stream in plan.streams:
            stats = run_stream(
                spark, plan, stream, writer, devices, hours_from_devices, say
            )
            result["streams"][stream] = stats  # type: ignore[index]
            gw = stats.get("latest_gateway")
            if isinstance(gw, str):
                moment = datetime.fromisoformat(gw)
                latest = moment if latest is None else max(latest, moment)
    finally:
        devices.unpersist()
    before = None if plan.watermark is None else datetime.fromisoformat(plan.watermark)
    after = next_watermark(before, latest)
    result["watermark"] = None if after is None else after.isoformat()
    return result


def _session() -> Any:
    from pyspark.sql import SparkSession

    return SparkSession.builder.appName("odp-99-telemetry-silver").getOrCreate()


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="telemetry_silver_spark")
    parser.add_argument("--plan", required=True, type=Path)
    parser.add_argument("--result", required=True, type=Path)
    args = parser.parse_args(sys.argv[1:] if argv is None else argv)
    try:
        plan = JobPlan.from_json(args.plan.read_text(encoding="utf-8"))
        result = run(_session(), plan)
    except TelemetrySilverError as exc:
        leave_cause(args.result.with_suffix(CAUSE_SUFFIX), exc)
        _say(f"FAIL {exc}")
        return 1
    except Exception as exc:
        leave_cause(args.result.with_suffix(CAUSE_SUFFIX), exc)
        if not isinstance(exc, (OSError, ValueError)):
            raise
        _say(f"FAIL {type(exc).__name__}")
        return 1
    tmp = args.result.with_suffix(".tmp")
    tmp.write_text(json.dumps(result, sort_keys=True), encoding="utf-8")
    tmp.replace(args.result)
    _say(f"done: {json.dumps(result, sort_keys=True)}")
    return 0


__all__ = ["AUDIT_NAMESPACE", "main", "run"]

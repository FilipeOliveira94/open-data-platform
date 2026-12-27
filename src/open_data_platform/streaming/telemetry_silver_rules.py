"""Telemetry Silver and hourly aggregates (ODP-99): the rules, without Spark.

The Spark job (:mod:`open_data_platform.streaming.telemetry_silver_spark`)
and the run wrapper (:mod:`open_data_platform.streaming.telemetry_silver`)
share what is here: table names and columns, the clock-skew window, the hour
and local-day arithmetic, the comparison of two device-version histories
that names the hours to recompute, and the run plan.

Grain: one Silver row per ``event_id``, placed in the UTC hour of its
``event_time`` (Bronze's parsed column). An hour's rows depend only on the
Bronze rows whose ``event_time`` falls in it and on the devices Type 2
versions, so a run recomputes every hour that got a new Bronze row or whose
versions changed, and nothing else; the tables then equal a full rebuild.

Nothing here renders a row value into SQL: statements take identifiers that
match a fixed pattern, and hours reach Spark as column expressions.
"""

from __future__ import annotations

import bisect
import json
import re
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import asdict, dataclass, field, replace
from datetime import UTC, date, datetime, time, timedelta, timezone
from decimal import Decimal

from open_data_platform.step_failure import StepError

SOURCE_ID = "bioguardia_telemetry"
BRONZE_NAMESPACE = "bronze"
SILVER_NAMESPACE = "silver"
AUDIT_NAMESPACE = "silver_audit"
SCRATCH_PREFIX = "telemetry_scratch_"
# The file beside the result where a failed Spark job leaves why (ODP-219).
CAUSE_SUFFIX = ".cause"
DEVICES_TABLE = "silver.bioguardia_ops__devices_scd2"
DEVICES_SOURCE = "bioguardia_ops"
DEVICES_CHECK = "devices_scd2"

STREAMS = ("readings", "health", "alerts")
HOUR = timedelta(hours=1)
DAY = timedelta(days=1)

# The device buffer (docs/sources/bioguardia-telemetry.md): a device keeps
# 12 hours of messages through a connectivity outage. An hour that ends
# before (latest accepted gateway_time - BUFFER) is closed to such uploads.
BUFFER = timedelta(hours=12)
# The clock-skew window around gateway_time. A normal event is at most 1 s
# ahead of gateway_time; a skewed clock is 2 h ahead or counts from
# 2000-01-01. Behind: the 12 h device buffer, plus 12 h of gateway replay
# after a producer stop (deliveries since restart - 12 h, each an upload of
# up to 12 h), plus 1 h for the replay's catch-up.
AHEAD_LIMIT = timedelta(minutes=5)
BEHIND_LIMIT = timedelta(hours=25)

# The agency's local business day, as Silver drops and ODP-175 use it
# (``silver/drops.py`` LOCAL_OFFSET); a unit test keeps the two equal.
LOCAL = timezone(timedelta(hours=-3))
LOCAL_OFFSET = "-03:00"

CLOCK_AHEAD = "clock_ahead"
CLOCK_BEHIND = "clock_behind"
EVENT_TIME_INVALID = "event_time_invalid"
INVALID_PAYLOAD = "invalid_payload"
REASONS = (CLOCK_AHEAD, CLOCK_BEHIND, EVENT_TIME_INVALID, INVALID_PAYLOAD)

# Primary metric per device type: raw on the wire, calibrated in Silver as
# ``raw * calibration_gain + calibration_offset`` with the version valid at
# event_time. The other metrics are factory-calibrated.
PRIMARY: dict[str, str] = {
    "smoke_heat": "smoke_ppm",
    "weather": "temp_c",
    "river_gauge": "water_level_cm",
    "soil_moisture": "vwc_pct",
}
METRICS: dict[str, tuple[str, ...]] = {
    "smoke_heat": ("smoke_ppm", "temp_c", "humidity_pct"),
    "weather": (
        "temp_c",
        "humidity_pct",
        "wind_speed_ms",
        "wind_dir_deg",
        "pressure_hpa",
        "rain_mm",
    ),
    "river_gauge": ("water_level_cm", "water_temp_c", "turbidity_ntu"),
    "soil_moisture": ("vwc_pct", "soil_temp_c"),
}
ALL_METRICS: tuple[str, ...] = tuple(
    sorted({m for names in METRICS.values() for m in names})
)
DEVICE_TYPES: dict[str, tuple[str, ...]] = {
    "readings": tuple(PRIMARY),
    "health": (
        "smoke_heat",
        "weather",
        "river_gauge",
        "soil_moisture",
        "acoustic",
        "camera_trap",
    ),
}
# Any device can raise a tamper or low_battery alert.
DEVICE_TYPES["alerts"] = DEVICE_TYPES["health"]
# Payload fields, beside the event's own, that Silver keeps as they are.
PAYLOAD_FIELDS: dict[str, tuple[tuple[str, str], ...]] = {
    "health": (
        ("battery_pct", "INT"),
        ("solar_w", "DOUBLE"),
        ("rssi_dbm", "INT"),
        ("uptime_s", "BIGINT"),
        ("storage_free_mb", "INT"),
        ("enclosure_temp_c", "DOUBLE"),
    ),
    "alerts": (
        ("alert_type", "STRING"),
        ("severity", "INT"),
        ("confidence", "DOUBLE"),
    ),
}
# The producer's time pattern, as Bronze parses event_time (ODP-98).
TIME_PATTERN = "yyyy-MM-dd'T'HH:mm:ss.SSSX"

_IDENT = re.compile(r"^[a-z][a-z0-9_]*$")
_NAMESPACE = re.compile(rf"^(?:bronze|silver|silver_audit|{SCRATCH_PREFIX}[a-z0-9]+)$")
_BUCKET = re.compile(r"^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$")
_RUN_LABEL = re.compile(r"^[A-Za-z0-9._:+-]{1,200}$")


class TelemetrySilverError(StepError):
    """The run cannot go on. The message names why, never a row value."""


# -- tables -------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class Column:
    name: str
    sql_type: str


def _cols(*pairs: tuple[str, str]) -> tuple[Column, ...]:
    return tuple(Column(n, t) for n, t in pairs)


_KAFKA = (
    ("_copies", "INT"),
    ("topic", "STRING"),
    ("kafka_partition", "INT"),
    ("kafka_offset", "BIGINT"),
    ("kafka_ts", "TIMESTAMP"),
)
_EVENT = (
    ("event_hour", "TIMESTAMP"),
    ("event_id", "STRING"),
    ("device_id", "STRING"),
    ("device_type", "STRING"),
    ("seq", "BIGINT"),
    ("event_time", "TIMESTAMP"),
    ("gateway_time", "TIMESTAMP"),
    ("firmware_version", "STRING"),
)
_AGG = (
    ("reading_count", "BIGINT"),
    ("value_count", "BIGINT"),
    ("value_min", "DOUBLE"),
    ("value_max", "DOUBLE"),
    ("value_sum", "DECIMAL(24,6)"),
    ("value_mean", "DOUBLE"),
)
WRITTEN_RUN = ("_written_run", "STRING")

COLUMNS: dict[str, tuple[Column, ...]] = {
    "readings": _cols(
        *_EVENT,
        *((m, "DOUBLE") for m in ALL_METRICS),
        ("battery_pct", "INT"),
        ("rssi_dbm", "INT"),
        ("primary_metric", "STRING"),
        ("primary_raw", "DOUBLE"),
        ("calibration_gain", "DECIMAL(6,4)"),
        ("calibration_offset", "DECIMAL(10,4)"),
        *_KAFKA,
        WRITTEN_RUN,
    ),
    "health": _cols(*_EVENT, *PAYLOAD_FIELDS["health"], *_KAFKA, WRITTEN_RUN),
    "alerts": _cols(*_EVENT, *PAYLOAD_FIELDS["alerts"], *_KAFKA, WRITTEN_RUN),
    "readings_quarantine": _cols(
        ("event_hour", "TIMESTAMP"),
        ("reason", "STRING"),
        ("event_id", "STRING"),
        ("device_id", "STRING"),
        ("device_type", "STRING"),
        ("event_time", "TIMESTAMP"),
        ("gateway_time", "TIMESTAMP"),
        *_KAFKA,
        WRITTEN_RUN,
    ),
    "readings_device_hour": _cols(
        ("event_hour", "TIMESTAMP"),
        ("device_id", "STRING"),
        ("device_type", "STRING"),
        ("metric", "STRING"),
        *_AGG,
        WRITTEN_RUN,
    ),
    "readings_zone_hour": _cols(
        ("event_hour", "TIMESTAMP"),
        ("zone_id", "STRING"),
        ("device_type", "STRING"),
        ("metric", "STRING"),
        ("device_count", "BIGINT"),
        *_AGG,
        WRITTEN_RUN,
    ),
}
COLUMNS["health_quarantine"] = COLUMNS["readings_quarantine"]
COLUMNS["alerts_quarantine"] = COLUMNS["readings_quarantine"]
CHANGED_HOURS_COLUMNS = _cols(
    ("run_label", "STRING"),
    ("dataset", "STRING"),
    ("event_hour", "TIMESTAMP"),
    ("cause", "STRING"),
    ("recorded_at", "TIMESTAMP"),
)
CHANGED_HOURS = "telemetry_changed_hours"
# Zone of a device-day without a version at the end of its local day (ODP-175).
UNKNOWN_ZONE = "unknown"
# Causes of a recomputed hour in the changed-hours audit.
CAUSE_NEW = "new_data"
CAUSE_DEVICES = "devices"
CAUSE_BACKFILL = "backfill"
CAUSE_REBUILD = "rebuild"

TABLE_PROPERTIES: dict[str, str] = {
    "format-version": "2",
    "write.metadata.delete-after-commit.enabled": "true",
    "write.metadata.previous-versions-max": "50",
    # Spark sorts each write by event_hour, so a task has one file open. Fanout,
    # Iceberg's default, keeps one open per hour: heap grew with a run's hours.
    "write.spark.fanout.enabled": "false",
}


def stream_tables(stream: str) -> tuple[str, ...]:
    """The Silver datasets one stream writes, in commit order."""
    if stream == "readings":
        return (
            "readings_quarantine",
            "readings",
            "readings_device_hour",
            "readings_zone_hour",
        )
    if stream in PAYLOAD_FIELDS:
        return (f"{stream}_quarantine", stream)
    raise TelemetrySilverError(f"unknown telemetry stream: {stream}")


def require_namespace(namespace: str) -> str:
    if _NAMESPACE.fullmatch(namespace) is None:
        msg = "namespace must be bronze, silver, silver_audit or a scratch namespace"
        raise TelemetrySilverError(msg)
    return namespace


def require_ident(name: str) -> str:
    if _IDENT.fullmatch(name) is None:
        raise TelemetrySilverError("identifier has an unexpected shape")
    return name


def require_table(name: str) -> str:
    """``namespace.table`` with both parts checked."""
    namespace, dot, table = name.partition(".")
    if not dot:
        raise TelemetrySilverError("table must be namespace.table")
    return f"{require_namespace(namespace)}.{require_ident(table)}"


def require_run_label(label: str) -> str:
    if _RUN_LABEL.fullmatch(label) is None:
        raise TelemetrySilverError("run label has an unexpected shape")
    return label


def table_name(dataset: str) -> str:
    if dataset not in COLUMNS:
        raise TelemetrySilverError(f"unknown telemetry Silver dataset: {dataset}")
    return f"{SOURCE_ID}__{dataset}"


def qualified(dataset: str, namespace: str = SILVER_NAMESPACE) -> str:
    return f"{require_namespace(namespace)}.{table_name(dataset)}"


def bronze_table(stream: str, namespace: str = BRONZE_NAMESPACE) -> str:
    if stream not in STREAMS:
        raise TelemetrySilverError(f"unknown telemetry stream: {stream}")
    return f"{require_namespace(namespace)}.{SOURCE_ID}__{stream}"


def ddl(columns: Iterable[Column]) -> str:
    return ", ".join(f"`{c.name}` {c.sql_type}" for c in columns)


def typed_select(columns: Iterable[Column]) -> str:
    """``CAST(`c` AS t) AS `c`, …``: names and types only."""
    return ", ".join(f"CAST(`{c.name}` AS {c.sql_type}) AS `{c.name}`" for c in columns)


def _location(bucket: str, namespace: str, table: str) -> str:
    if _BUCKET.fullmatch(bucket) is None:
        raise TelemetrySilverError("ODP_WAREHOUSE_BUCKET must be a plain bucket name")
    return f"s3a://{bucket}/{require_namespace(namespace)}/{SOURCE_ID}/{table}"


def _properties() -> str:
    return ", ".join(f"'{k}' = '{v}'" for k, v in TABLE_PROPERTIES.items())


def create_table_sql(bucket: str, namespace: str, dataset: str) -> str:
    """``CREATE TABLE IF NOT EXISTS`` of one Silver dataset, by event hour."""
    return (
        f"CREATE TABLE IF NOT EXISTS {qualified(dataset, namespace)}"
        f" ({ddl(COLUMNS[dataset])}) USING iceberg PARTITIONED BY (`event_hour`)"
        f" LOCATION '{_location(bucket, namespace, dataset)}'"
        f" TBLPROPERTIES ({_properties()})"
    )


def replace_table_sql(bucket: str, namespace: str, dataset: str, view: str) -> str:
    """One atomic ``CREATE OR REPLACE TABLE … AS SELECT`` from a temp view."""
    return (
        f"CREATE OR REPLACE TABLE {qualified(dataset, namespace)} USING iceberg"
        f" PARTITIONED BY (`event_hour`)"
        f" LOCATION '{_location(bucket, namespace, dataset)}'"
        f" TBLPROPERTIES ({_properties()})"
        f" AS SELECT {typed_select(COLUMNS[dataset])} FROM {require_ident(view)}"
    )


def changed_hours_table(namespace: str = AUDIT_NAMESPACE) -> str:
    return f"{require_namespace(namespace)}.{CHANGED_HOURS}"


def create_changed_hours_sql(bucket: str, namespace: str) -> str:
    return (
        f"CREATE TABLE IF NOT EXISTS {changed_hours_table(namespace)}"
        f" ({ddl(CHANGED_HOURS_COLUMNS)}) USING iceberg"
        f" LOCATION '{_location(bucket, namespace, CHANGED_HOURS)}'"
        f" TBLPROPERTIES ({_properties()})"
    )


# -- events -------------------------------------------------------------------


def clock_reason(event_time: datetime, gateway_time: datetime) -> str | None:
    """``clock_ahead``, ``clock_behind`` or ``None`` inside the window.

    Both bounds are inclusive: exactly 5 min ahead or exactly 25 h behind is
    accepted.
    """
    if event_time > gateway_time + AHEAD_LIMIT:
        return CLOCK_AHEAD
    if event_time < gateway_time - BEHIND_LIMIT:
        return CLOCK_BEHIND
    return None


def hour_floor(moment: datetime) -> datetime:
    return moment.astimezone(UTC).replace(minute=0, second=0, microsecond=0)


def local_day(moment: datetime) -> date:
    """The agency's local business day of an instant."""
    return moment.astimezone(LOCAL).date()


def local_midnight(day: date) -> datetime:
    """00:00 local of ``day``, in UTC (03:00 UTC)."""
    return datetime.combine(day, time(0), LOCAL).astimezone(UTC)


def end_of_local_day(moment: datetime) -> datetime:
    """The local midnight that ends the local day of ``moment``."""
    return local_midnight(local_day(moment) + DAY)


def calibrated(raw: float | None, gain: Decimal | None, offset: Decimal | None):
    """``raw * gain + offset`` in doubles, as Spark computes it; ``None`` when
    any part is missing."""
    if raw is None or gain is None or offset is None:
        return None
    return raw * float(gain) + float(offset)


# -- device versions ------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class Version:
    """One devices Type 2 version, reduced to what telemetry reads."""

    valid_from: datetime
    valid_to: datetime | None
    gain: Decimal | None
    offset: Decimal | None
    zone_id: str | None


def calibration_at(versions: Sequence[Version], instant: datetime):
    """``(gain, offset)`` of the version valid at ``instant`` (``as_of_join_sql``:
    ``valid_from <= t < valid_to``); ``(None, None)`` without one."""
    for v in versions:
        if v.valid_from <= instant and (v.valid_to is None or instant < v.valid_to):
            return (v.gain, v.offset)
    return (None, None)


def zone_at_end(versions: Sequence[Version], midnight: datetime) -> str | None:
    """Zone of the version holding the instant just before ``midnight``.

    ODP-175's rule (``bioguardia_device_as_of``): ``valid_from < midnight``
    and ``valid_to IS NULL OR valid_to >= midnight``.
    """
    for v in versions:
        if v.valid_from < midnight and (v.valid_to is None or v.valid_to >= midnight):
            return v.zone_id
    return None


def _held_between(
    held: Sequence[datetime], low: datetime | None, high: datetime | None
) -> list[datetime]:
    """Held hours ``h`` with ``low <= h < high`` (``None`` is unbounded)."""
    start = 0 if low is None else bisect.bisect_left(held, low)
    stop = len(held) if high is None else bisect.bisect_left(held, high)
    return list(held[start:stop])


def changed_hours(
    old: Sequence[Version], new: Sequence[Version], held: Sequence[datetime]
) -> set[datetime]:
    """The held hours whose output differs between two version histories.

    ``held`` is the sorted hour starts that Silver readings holds. An hour
    differs when the calibration valid at some instant inside it differs, or
    when the zone at the end of its local day differs (zone aggregates).
    Both lookups are constant between version boundaries: the calibration
    on ``[b_i, b_i+1)`` (it takes the version starting at a boundary), the
    end-of-day zone on ``(b_i-1, b_i]`` (it takes the version ending at one).
    """
    bounds = sorted(
        {v.valid_from for v in (*old, *new)}
        | {v.valid_to for v in (*old, *new) if v.valid_to is not None}
    )
    out: set[datetime] = set()
    if not bounds or not held:
        return out
    for i, start in enumerate(bounds):
        end = bounds[i + 1] if i + 1 < len(bounds) else None
        if calibration_at(old, start) != calibration_at(new, start):
            # [start, end) meets [h, h + 1 h) when floor(start) <= h < end.
            out.update(_held_between(held, hour_floor(start), end))
    probes = [(b, (bounds[i - 1] if i else None)) for i, b in enumerate(bounds)]
    beyond = bounds[-1] + timedelta(microseconds=1)
    for at, low in [*probes, (beyond, bounds[-1])]:
        if zone_at_end(old, at) == zone_at_end(new, at):
            continue
        # Midnights m in (low, high]; their local days run [m - 1 day, m).
        high = None if at is beyond else at
        first = local_midnight(local_day(low) + DAY) if low is not None else None
        last = None if high is None else local_midnight(local_day(high))
        if first is not None and last is not None and first > last:
            continue
        out.update(
            _held_between(
                held,
                None if first is None else first - DAY,
                last,
            )
        )
    return out


# -- run plan -------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class Snapshots:
    """Snapshot ids of the inputs; ``None`` when the table does not exist, and
    for ``alerts`` also in a run recorded before ODP-203."""

    readings: int | None
    health: int | None
    alerts: int | None
    devices: int | None


@dataclass(frozen=True, slots=True)
class LastRun:
    run_label: str
    snapshots: Snapshots
    watermark: datetime | None


SKIP = "skip"
RUN = "run"
WAIT = "wait"


@dataclass(frozen=True, slots=True)
class Decision:
    action: str
    reason: str
    devices: int | None = None


def decide(
    last: LastRun | None,
    current: Snapshots,
    *,
    devices_check_open: bool,
    full_rebuild: bool = False,
    backfill: bool = False,
) -> Decision:
    """Whether a run starts Spark, and which devices snapshot it reads.

    The devices Type 2 table is read at its current snapshot only when no
    ``devices_scd2`` check is open: ``silver_scd2`` opens the check before
    it writes and the check closes after ``silver-checks``, so a snapshot id
    read before seeing no open check was checked. With an open check the run
    keeps the last run's snapshot, and the comparison catches up once it
    passes; with no last run it waits.
    """
    if all(getattr(current, stream) is None for stream in STREAMS):
        return Decision(SKIP, "no telemetry Bronze table")
    if devices_check_open:
        if last is None and current.devices is not None:
            return Decision(WAIT, "devices_scd2 check open and no earlier run")
        devices = None if last is None else last.snapshots.devices
    else:
        devices = current.devices
    if full_rebuild or backfill or last is None:
        return Decision(
            RUN, "rebuild" if full_rebuild else "first run or backfill", devices
        )
    if last.snapshots == replace(current, devices=devices):
        return Decision(SKIP, "nothing new", devices)
    return Decision(RUN, "new Bronze snapshots or devices versions", devices)


@dataclass(slots=True)
class JobPlan:
    """What the Spark job reads and writes; written by the wrapper."""

    run_label: str
    bucket: str
    readings_table: str
    health_table: str
    alerts_table: str
    devices_table: str
    silver_namespace: str
    audit_namespace: str
    start: dict[str, int | None]
    end: dict[str, int | None]
    full_rebuild: bool = False
    backfill_from: str | None = None
    backfill_to: str | None = None
    watermark: str | None = None
    streams: list[str] = field(default_factory=lambda: list(STREAMS))

    def __post_init__(self) -> None:
        require_run_label(self.run_label)
        for stream in STREAMS:
            require_table(self.table(stream))
        require_table(self.devices_table)
        require_namespace(self.silver_namespace)
        require_namespace(self.audit_namespace)
        for name in self.streams:
            if name not in STREAMS:
                raise TelemetrySilverError(f"unknown telemetry stream: {name}")
        for key in (*STREAMS, "devices"):
            for side in (self.start, self.end):
                value = side.get(key)
                if value is not None and not isinstance(value, int):
                    raise TelemetrySilverError("snapshot ids must be integers")

    def table(self, stream: str) -> str:
        """The Bronze table of one stream."""
        if stream not in STREAMS:
            raise TelemetrySilverError(f"unknown telemetry stream: {stream}")
        return getattr(self, f"{stream}_table")

    def to_json(self) -> str:
        return json.dumps(asdict(self), sort_keys=True)

    @classmethod
    def from_json(cls, text: str) -> JobPlan:
        value = json.loads(text)
        if not isinstance(value, Mapping):
            raise TelemetrySilverError("plan must be a JSON object")
        return cls(**value)

    def backfill(self) -> tuple[datetime, datetime] | None:
        if self.backfill_from is None or self.backfill_to is None:
            return None
        low = parse_hour(self.backfill_from)
        high = parse_hour(self.backfill_to)
        if high <= low:
            raise TelemetrySilverError("backfill end must be after its start")
        return low, high


def parse_hour(text: str) -> datetime:
    """An ISO hour with an offset, as a UTC hour start."""
    moment = datetime.fromisoformat(text)
    if moment.tzinfo is None:
        raise TelemetrySilverError("a time needs a UTC offset")
    if moment != hour_floor(moment):
        raise TelemetrySilverError("a backfill bound must be a whole hour")
    return moment.astimezone(UTC)


def next_watermark(before: datetime | None, latest_gateway: datetime | None):
    """``max(before, latest accepted gateway_time - BUFFER)``."""
    candidate = None if latest_gateway is None else latest_gateway - BUFFER
    if before is None:
        return candidate
    if candidate is None:
        return before
    return max(before, candidate)

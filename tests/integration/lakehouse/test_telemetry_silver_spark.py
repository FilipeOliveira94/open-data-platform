"""Telemetry Silver in Spark equals a Python oracle (ODP-99).

Needs the lakehouse services (``make up``; Spark runs in the ``spark``
service). The test writes only scratch tables: Bronze copies of the three
telemetry tables and a devices table in ``telemetry_scratch_<run>b``, the
Silver, aggregate and audit tables in ``telemetry_scratch_<run>s``, all
dropped at the end. Rows are synthetic.

Through the real job (``run_spark_kafka.sh telemetry_silver.py``):

1. run 1 reads Bronze batch 1: duplicates, an invalid copy before a valid
   one, both clock skews and both inclusive bounds, an invalid device type,
   a row without ``event_time``, a device without any version;
2. run 2 reads batch 2 (a late upload, a copy of an earlier event, a row on
   the next UTC day but the same local day). It runs first for readings only,
   as a job killed between the streams, then for every stream, as a job
   killed after its last commit, then again from the same snapshots, as the
   wrapper's retry does;
3. run 3 reads a devices change only: a late calibration and a relocation
   after a local midnight; it recomputes exactly the hours the diff names;
4. a re-run with nothing new commits nothing; a backfill recomputes its
   hours; ``full_rebuild`` replaces every table;
5. the alerts tables are dropped and a run starts without an alerts snapshot,
   as on a stack whose last run predates ODP-203: it reads every alert and
   commits nothing to the other tables.

The Silver tables start without ``write.spark.fanout.enabled``, as on a stack
from before ODP-207, and every write of hours must still sort by ``event_hour``
in the plan Spark ran, so that a task keeps one file open, not one per hour.

After runs 1, 2, 3, the backfill, the rebuild and run 5, every table equals the
oracle (``EXCEPT ALL`` both ways). Run with ``uv run pytest -m integration``
and this file's path.
"""

from __future__ import annotations

import base64
import json
import os
import subprocess
import uuid
from collections import defaultdict
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest

from open_data_platform.object_storage import client_from_env, ensure_bucket
from open_data_platform.streaming import telemetry_bronze as tb
from open_data_platform.streaming import telemetry_silver_rules as r
from open_data_platform.streaming.telemetry_silver_rules import JobPlan, Version

pytestmark = pytest.mark.integration

ROOT = Path(__file__).resolve().parents[3]
BUCKET = os.environ.get("ODP_WAREHOUSE_BUCKET", "odp-warehouse")
RESULT = "odp-result"
JOB_RESULT = "odp-job-result"
JOB_WRITES = "odp-job-writes"
# The job's entry point, then what each table overwrite sorted its rows by just
# before the write, read from the plans Spark ran.
JOB_WITH_PLANS = f"""
import json, re, sys
from pyspark.sql import SparkSession
from open_data_platform.streaming.telemetry_silver_spark import main

status = main()
spark = SparkSession.builder.getOrCreate()
runs = spark._jsparkSession.sharedState().statusStore().executionsList()
sorts = []
for i in range(runs.size()):
    plan = runs.apply(i).physicalPlanDescription()
    if "\\nOverwriteByExpression (" not in plan:
        continue
    # The indent is the write's own plan; a cached input nests plans deeper.
    top = re.search(
        r"\\n   \\+- == Initial Plan ==\\n      (\\w+) \\((\\d+)\\)", plan
    )
    if top[1] != "Sort":
        sorts.append("unsorted: " + top[1])
        continue
    node = plan.split("\\n(" + top[2] + ") Sort", 1)[1]
    sorts.append(re.search(r"Arguments: \\[(\\w+)#", node)[1])
print("\\n{JOB_WRITES} " + json.dumps(sorts))
sys.exit(status)
"""
D = datetime(2026, 12, 10, tzinfo=UTC)
ALERT_TYPES = ("smoke_alarm", "water_level_high", "low_battery")


def at(hour: int, minute: int = 0, day: int = 0) -> datetime:
    return D + timedelta(days=day, hours=hour, minutes=minute)


def _wire(moment: datetime) -> str:
    """The producer's time text (``yyyy-MM-dd'T'HH:mm:ss.SSSX``)."""
    return moment.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%S.000Z")


# -- fixture -----------------------------------------------------------------


@dataclass(frozen=True)
class Rec:
    stream: str
    batch: int
    offset: int
    kafka_ts: datetime
    event_id: str
    event_time: datetime | None  # as Bronze parsed it
    payload: dict[str, Any]


def _payload(
    stream: str,
    event_id: str,
    device_id: str | None,
    device_type: str | None,
    event_time: datetime,
    gateway: datetime,
    metrics: dict[str, float] | None = None,
    *,
    time_text: str | None = None,
) -> dict[str, Any]:
    body: dict[str, Any] = {
        "event_id": event_id,
        "device_id": device_id,
        "device_type": device_type,
        "stream": stream,
        "seq": 1,
        "event_time": time_text or _wire(event_time),
        "gateway_time": _wire(gateway),
        "firmware_version": "1.0.0",
        "battery_pct": 90,
        "rssi_dbm": -70,
    }
    if stream == "readings":
        body["metrics"] = metrics or {}
    elif stream == "alerts":
        del body["battery_pct"], body["rssi_dbm"]
        # A different value per alert, so a mixed-up row shows.
        n = int(event_id[1:])
        body |= {
            "alert_type": ALERT_TYPES[n % len(ALERT_TYPES)],
            "severity": 1 + n % 5,
            "confidence": round(0.9 + n / 1000, 3),
        }
    else:
        body |= {
            "solar_w": 1.5,
            "uptime_s": 3600,
            "storage_free_mb": 512,
            "enclosure_temp_c": 30.25,
        }
    return body


class _Batch:
    def __init__(self) -> None:
        self.recs: list[Rec] = []
        self.offsets = dict.fromkeys(r.STREAMS, 0)

    def add(
        self,
        batch: int,
        stream: str,
        event_id: str,
        device: str | None,
        kind: str | None,
        event_time: datetime,
        gateway: datetime | None = None,
        metrics: dict[str, float] | None = None,
        *,
        kafka_ts: datetime | None = None,
        untimed: bool = False,
    ) -> None:
        gateway = gateway or event_time
        payload = _payload(
            stream,
            event_id,
            device,
            kind,
            event_time,
            gateway,
            metrics,
            time_text="not-a-time" if untimed else None,
        )
        self.offsets[stream] += 1
        self.recs.append(
            Rec(
                stream,
                batch,
                self.offsets[stream],
                kafka_ts or gateway + timedelta(seconds=1),
                event_id,
                None if untimed else event_time,
                payload,
            )
        )


def _records() -> list[Rec]:
    b = _Batch()
    smk, wth, riv = "SMK-1", "WTH-1", "RIV-1"
    # Batch 1, readings.
    b.add(
        1,
        "readings",
        "r01",
        smk,
        "smoke_heat",
        at(5, 10),
        metrics={"smoke_ppm": 10.0, "temp_c": 21.5},
    )
    b.add(
        1,
        "readings",
        "r02",
        smk,
        "smoke_heat",
        at(11, 20),
        metrics={"smoke_ppm": 20.0, "temp_c": 22.0},
    )
    b.add(
        1,
        "readings",
        "r03",
        wth,
        "weather",
        at(5, 30),
        metrics={"temp_c": 15.0, "rain_mm": 0.25},
    )
    b.add(
        1,
        "readings",
        "r04",
        riv,
        "river_gauge",
        at(6),
        metrics={"water_level_cm": 100.0},
    )
    for second in (1, 2):
        b.add(
            1,
            "readings",
            "r05",
            smk,
            "smoke_heat",
            at(6, 10),
            metrics={"smoke_ppm": 12.5, "temp_c": 21.0},
            kafka_ts=at(6, 10) + timedelta(seconds=second),
        )
    b.add(1, "readings", "r06", smk, "smoke_heat", at(9), at(7), {"smoke_ppm": 1.0})
    b.add(
        1,
        "readings",
        "r07",
        wth,
        "weather",
        datetime(2000, 1, 1, tzinfo=UTC),
        at(7, 30),
        {"temp_c": 1.0},
    )
    b.add(1, "readings", "r08", "SMK-9", "toaster", at(7), metrics={"smoke_ppm": 1.0})
    b.add(
        1,
        "readings",
        "r09",
        smk,
        "smoke_heat",
        at(7, 5),
        metrics={"smoke_ppm": 1.0},
        untimed=True,
    )
    b.add(1, "readings", "r10", wth, "weather", at(8, 5), at(8), {"temp_c": 16.0})
    b.add(
        1, "readings", "r11", smk, "smoke_heat", at(5), at(6, day=1), {"smoke_ppm": 8.0}
    )
    # r14: an invalid copy reaches Kafka first; the valid one survives.
    b.add(
        1,
        "readings",
        "r14",
        smk,
        None,
        at(7, 40),
        metrics={"smoke_ppm": 9.0},
        kafka_ts=at(7, 41),
    )
    b.add(
        1,
        "readings",
        "r14",
        smk,
        "smoke_heat",
        at(7, 40),
        metrics={"smoke_ppm": 9.0},
        kafka_ts=at(7, 42),
    )
    # Batch 1, health.
    b.add(1, "health", "h01", smk, "smoke_heat", at(5, 15))
    b.add(1, "health", "h02", "ACO-1", "acoustic", at(5, 20))
    b.add(1, "health", "h03", "ACO-2", "toaster", at(5, 25))
    # Batch 2: a third copy of r05, a late upload, the next UTC day but the
    # same local day, another row without event_time, the next local day.
    b.add(
        2,
        "readings",
        "r05",
        smk,
        "smoke_heat",
        at(6, 10),
        metrics={"smoke_ppm": 12.5, "temp_c": 21.0},
        kafka_ts=at(7, day=1),
    )
    b.add(
        2,
        "readings",
        "r12",
        smk,
        "smoke_heat",
        at(4, 40),
        at(4, day=1),
        {"smoke_ppm": 7.5},
    )
    b.add(
        2,
        "readings",
        "r13",
        wth,
        "weather",
        at(2, 30, day=1),
        metrics={"temp_c": 14.0, "rain_mm": 0.5},
    )
    b.add(
        2,
        "readings",
        "r15",
        wth,
        "weather",
        at(9, day=1),
        metrics={"temp_c": 1.0},
        untimed=True,
    )
    b.add(
        2,
        "readings",
        "r17",
        riv,
        "river_gauge",
        at(8, day=1),
        metrics={"water_level_cm": 101.0},
    )
    b.add(2, "readings", "r18", wth, "weather", at(9, day=1), metrics={"temp_c": 13.0})
    b.add(2, "health", "h01", smk, "smoke_heat", at(5, 15), kafka_ts=at(9, day=1))
    b.add(2, "health", "h04", smk, "smoke_heat", at(6, 15))
    _alerts(b)
    return b.recs


def _alerts(b: _Batch) -> None:
    """The cases of readings, for alerts: ``add(batch, id, device, type, event,
    gateway)``."""

    def add(batch, event_id, device, kind, event_time, gateway=None, **kw) -> None:
        b.add(batch, "alerts", event_id, device, kind, event_time, gateway, **kw)

    second = timedelta(seconds=1)
    add(1, "a01", "SMK-1", "smoke_heat", at(5, 10))
    # Two copies.
    add(1, "a02", "RIV-1", "river_gauge", at(6, 10), kafka_ts=at(6, 10) + second)
    add(1, "a02", "RIV-1", "river_gauge", at(6, 10), kafka_ts=at(6, 10) + 2 * second)
    # Clocks 2 h ahead (a03) and counted from 2000 (a04). On each bound, which
    # is accepted (a05, a07), and one second past it (a06, a08).
    add(1, "a03", "SMK-1", "smoke_heat", at(9), at(7))
    add(1, "a04", "ACO-1", "acoustic", datetime(2000, 1, 1, tzinfo=UTC), at(7, 30))
    add(1, "a05", "SMK-1", "smoke_heat", at(8, 5), at(8))
    add(1, "a06", "SMK-1", "smoke_heat", at(8, 5) + second, at(8))
    add(1, "a07", "SMK-1", "smoke_heat", at(5), at(6, day=1))
    add(1, "a08", "SMK-1", "smoke_heat", at(5) - second, at(6, day=1))
    # An unknown device type; an invalid copy that reaches Kafka first.
    add(1, "a09", "XXX-1", "toaster", at(7))
    add(1, "a10", "CAM-1", None, at(7, 40), kafka_ts=at(7, 41))
    add(1, "a10", "CAM-1", "camera_trap", at(7, 40), kafka_ts=at(7, 42))
    add(1, "a11", "SMK-1", "smoke_heat", at(7, 5), untimed=True)
    # Batch 2: a third copy, a 23 h late upload, a new hour, no event_time.
    add(2, "a02", "RIV-1", "river_gauge", at(6, 10), kafka_ts=at(7, day=1))
    add(2, "a12", "SMK-1", "smoke_heat", at(4, 40), at(3, 40, day=1))
    add(2, "a13", "RIV-1", "river_gauge", at(2, 30, day=1))
    add(2, "a14", "SMK-1", "smoke_heat", at(9, day=1), untimed=True)


def _v(start: datetime, end: datetime | None, gain: str, offset: str, zone: str):
    return Version(start, end, Decimal(gain), Decimal(offset), zone)


# The devices Type 2 versions before and after run 3: a late calibration of
# SMK-1 for [10:00, 12:00), and WTH-1 moved after the local midnight that
# ends day D (03:00 UTC on D+1), so only its local day D+1 changes zone.
# RIV-1 has none. Of the held hours, the diff names 11:00 (calibration) and
# D+1 08:00 and 09:00 (zone), not D+1 02:00: a UTC hour of local day D.
DEVICES = {
    "s0": {
        "SMK-1": [_v(at(0, day=-1), None, "1.0", "0.0", "Z1")],
        "WTH-1": [_v(at(0, day=-1), None, "1.0", "0.0", "Z1")],
    },
    "s1": {
        "SMK-1": [
            _v(at(0, day=-1), at(10), "1.0", "0.0", "Z1"),
            _v(at(10), at(12), "2.0", "0.5", "Z1"),
            _v(at(12), None, "1.0", "0.0", "Z1"),
        ],
        "WTH-1": [
            _v(at(0, day=-1), at(5, day=1), "1.0", "0.0", "Z1"),
            _v(at(5, day=1), None, "1.0", "0.0", "Z2"),
        ],
    },
}
DEVICES_HOURS_R3 = {at(11), at(8, day=1), at(9, day=1)}


# -- oracle --------------------------------------------------------------------


def _ts(moment: datetime | None) -> str | None:
    return (
        None if moment is None else moment.astimezone(UTC).strftime("%Y-%m-%d %H:%M:%S")
    )


def _dbl(value: float | None) -> str | None:
    return None if value is None else repr(float(value))


def _dec(value: Decimal | None, places: int) -> str | None:
    return None if value is None else f"{value:.{places}f}"


def _gateway(rec: Rec) -> datetime:
    return datetime.strptime(
        rec.payload["gateway_time"], "%Y-%m-%dT%H:%M:%S.%fZ"
    ).replace(tzinfo=UTC)


def _valid(rec: Rec) -> bool:
    p = rec.payload
    return (
        p.get("event_id") == rec.event_id
        and p.get("device_id") is not None
        and p.get("device_type") in r.DEVICE_TYPES[rec.stream]
    )


def _reason(rec: Rec) -> str | None:
    if not _valid(rec):
        return r.INVALID_PAYLOAD
    assert rec.event_time is not None
    return r.clock_reason(rec.event_time, _gateway(rec))


def oracle(
    recs: list[Rec], versions: dict[str, list[Version]]
) -> dict[str, list[dict]]:
    out: dict[str, list[dict]] = defaultdict(list)
    for stream in r.STREAMS:
        mine = [x for x in recs if x.stream == stream]
        quarantine = f"{stream}_quarantine"
        for rec in mine:
            if rec.event_time is None:
                out[quarantine].append(
                    {
                        "event_hour": None,
                        "reason": r.EVENT_TIME_INVALID,
                        "event_id": rec.event_id,
                        "_copies": "1",
                        "kafka_offset": str(rec.offset),
                    }
                )
        groups: dict[str, list[Rec]] = defaultdict(list)
        for rec in mine:
            if rec.event_time is not None:
                groups[rec.event_id].append(rec)
        for event_id, copies in groups.items():
            best = min(copies, key=lambda c: (not _valid(c), c.kafka_ts, c.offset))
            assert best.event_time is not None
            hour = r.hour_floor(best.event_time)
            reason = _reason(best)
            if reason is not None:
                out[quarantine].append(
                    {
                        "event_hour": _ts(hour),
                        "reason": reason,
                        "event_id": event_id,
                        "_copies": str(len(copies)),
                        "kafka_offset": str(best.offset),
                    }
                )
                continue
            p = best.payload
            row = {
                "event_hour": _ts(hour),
                "event_id": event_id,
                "device_id": p["device_id"],
                "device_type": p["device_type"],
                "_copies": str(len(copies)),
                "kafka_offset": str(best.offset),
            }
            if stream == "health":
                out["health"].append(row)
                continue
            if stream == "alerts":
                out["alerts"].append(
                    row
                    | {
                        "event_time": _ts(best.event_time),
                        "gateway_time": _ts(_gateway(best)),
                        "alert_type": p["alert_type"],
                        "severity": str(p["severity"]),
                        "confidence": _dbl(p["confidence"]),
                    }
                )
                continue
            kind = p["device_type"]
            primary = r.PRIMARY[kind]
            raw = p["metrics"].get(primary)
            gain, offset = r.calibration_at(
                versions.get(p["device_id"], []), best.event_time
            )
            value = r.calibrated(raw, gain, offset)
            out["readings"].append(
                row
                | {
                    "event_time": _ts(best.event_time),
                    "gateway_time": _ts(_gateway(best)),
                    "primary_metric": primary,
                    "primary_raw": _dbl(raw),
                    "calibration_gain": _dec(gain, 4),
                    "calibration_offset": _dec(offset, 4),
                    "primary_value": _dbl(value),
                }
            )
            for metric in r.METRICS[kind]:
                metric_value = value if metric == primary else p["metrics"].get(metric)
                out["_values"].append(
                    {
                        "hour": hour,
                        "device_id": p["device_id"],
                        "device_type": kind,
                        "metric": metric,
                        "value": metric_value,
                    }
                )
    out["readings_device_hour"], out["readings_zone_hour"] = _aggregates(
        out.pop("_values", []), versions
    )
    return dict(out)


def _summary(values: list[float | None]) -> dict[str, str | None]:
    present = [v for v in values if v is not None]
    total = sum((Decimal(repr(v)) for v in present), Decimal(0)) if present else None
    return {
        "reading_count": str(len(values)),
        "value_count": str(len(present)),
        "value_min": _dbl(min(present)) if present else None,
        "value_max": _dbl(max(present)) if present else None,
        "value_sum": _dec(total, 6),
    }


def _aggregates(values: list[dict], versions: dict[str, list[Version]]):
    per_device: dict[tuple, list] = defaultdict(list)
    for v in values:
        per_device[(v["hour"], v["device_id"], v["device_type"], v["metric"])].append(
            v["value"]
        )
    device_rows, per_zone = [], defaultdict(list)
    for (hour, device, kind, metric), found in sorted(per_device.items()):
        summary = _summary(found)
        device_rows.append(
            {
                "event_hour": _ts(hour),
                "device_id": device,
                "device_type": kind,
                "metric": metric,
            }
            | summary
        )
        zone = r.zone_at_end(versions.get(device, []), r.end_of_local_day(hour))
        per_zone[(hour, zone or r.UNKNOWN_ZONE, kind, metric)].append(summary)
    zone_rows = []
    for (hour, zone, kind, metric), parts in sorted(per_zone.items()):
        sums = [Decimal(p["value_sum"]) for p in parts if p["value_sum"] is not None]
        zone_rows.append(
            {
                "event_hour": _ts(hour),
                "zone_id": zone,
                "device_type": kind,
                "metric": metric,
                "device_count": str(len(parts)),
                "reading_count": str(sum(int(p["reading_count"]) for p in parts)),
                "value_count": str(sum(int(p["value_count"]) for p in parts)),
                "value_sum": _dec(sum(sums, Decimal(0)), 6) if sums else None,
            }
        )
    return device_rows, zone_rows


# Columns compared per dataset: (name, Spark expression over the table).
_PRIMARY_VALUE = (
    "CASE primary_metric "
    + " ".join(f"WHEN '{m}' THEN `{m}`" for m in sorted(set(r.PRIMARY.values())))
    + " END"
)
COMPARED: dict[str, tuple[tuple[str, str], ...]] = {
    "readings": tuple(
        (c, f"`{c}`")
        for c in (
            "event_hour",
            "event_id",
            "device_id",
            "device_type",
            "event_time",
            "gateway_time",
            "primary_metric",
            "primary_raw",
            "calibration_gain",
            "calibration_offset",
        )
    )
    + (
        ("primary_value", _PRIMARY_VALUE),
        ("_copies", "`_copies`"),
        ("kafka_offset", "`kafka_offset`"),
    ),
    "health": tuple(
        (c, f"`{c}`")
        for c in (
            "event_hour",
            "event_id",
            "device_id",
            "device_type",
            "_copies",
            "kafka_offset",
        )
    ),
    "alerts": tuple(
        (c, f"`{c}`")
        for c in (
            "event_hour",
            "event_id",
            "device_id",
            "device_type",
            "event_time",
            "gateway_time",
            "alert_type",
            "severity",
            "confidence",
            "_copies",
            "kafka_offset",
        )
    ),
    "readings_quarantine": tuple(
        (c, f"`{c}`")
        for c in ("event_hour", "reason", "event_id", "_copies", "kafka_offset")
    ),
    "readings_device_hour": tuple(
        (c, f"`{c}`")
        for c in (
            "event_hour",
            "device_id",
            "device_type",
            "metric",
            "reading_count",
            "value_count",
            "value_min",
            "value_max",
            "value_sum",
        )
    ),
    "readings_zone_hour": tuple(
        (c, f"`{c}`")
        for c in (
            "event_hour",
            "zone_id",
            "device_type",
            "metric",
            "device_count",
            "reading_count",
            "value_count",
            "value_sum",
        )
    ),
}
COMPARED["health_quarantine"] = COMPARED["readings_quarantine"]
COMPARED["alerts_quarantine"] = COMPARED["readings_quarantine"]


# -- Spark plumbing ----------------------------------------------------------------


def _cause(output: str) -> str:
    """The first error lines of a Spark log (names and paths, synthetic rows)."""
    lines = output.splitlines()
    first = [x for x in lines if "Exception" in x or "Error" in x][:5]
    return "\n".join([*first, "..."])


def _result(name: str, expression: str) -> str:
    return f"SELECT '{RESULT}', '{name}', CAST(({expression}) AS STRING);"


def _compose(command: str, stdin: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [
            "docker",
            "compose",
            "--profile",
            "lakehouse",
            "run",
            "--rm",
            "--no-deps",
            "-T",
            "spark",
            "sh",
            "-c",
            command,
        ],
        cwd=ROOT,
        input=stdin,
        capture_output=True,
        text=True,
        timeout=1800,
    )


class Scratch:
    def __init__(self, run: str) -> None:
        self.run = run
        self.bronze_ns = f"{r.SCRATCH_PREFIX}{run}b"
        self.silver_ns = f"{r.SCRATCH_PREFIX}{run}s"
        self.work = f"/opt/odp/work/test-telemetry-silver-{run}"
        self.data = f"file://{self.work}/data.jsonl"
        self.devices = f"{self.bronze_ns}.devices_scd2"
        self.sorts: dict[str, list[str]] = {}  # per run, one per overwrite

    def bronze(self, stream: str) -> str:
        return r.bronze_table(stream, self.bronze_ns)

    def silver(self, dataset: str) -> str:
        return r.qualified(dataset, self.silver_ns)

    def sql(
        self, statements: list[str], name: str, data: str | None = None
    ) -> dict[str, str]:
        encoded = base64.b64encode("\n".join(statements).encode()).decode()
        path = f"{self.work}/{name}.sql"
        write_data = f"cat > {self.work}/data.jsonl && " if data is not None else ""
        done = _compose(
            f"mkdir -p {self.work} && {write_data}echo {encoded} | base64 -d > {path}"
            f" && ODP_SPARK_SQL={path} bash /opt/odp/spark/run_silver.sh;"
            f" status=$?; rm -f {path}; exit $status",
            data or "",
        )
        if done.returncode != 0:
            pytest.fail("spark-sql failed:\n" + _cause(done.stderr))
        found = {}
        for line in done.stdout.splitlines():
            parts = line.split("\t")
            if len(parts) == 3 and parts[0] == RESULT:
                found[parts[1]] = parts[2]
        return found

    def job(self, plan: JobPlan) -> dict[str, Any]:
        base = f"{self.work}/{plan.run_label}"
        spark_dir = f"{self.work}/spark"
        entry = base64.b64encode(JOB_WITH_PLANS.encode()).decode()
        done = _compose(
            f"mkdir -p {spark_dir} && cp /opt/odp/spark/*.* {spark_dir}/"
            f" && echo {entry} | base64 -d > {spark_dir}/telemetry_silver.py"
            f" && cat > {base}.json && bash"
            f" {spark_dir}/run_spark_kafka.sh telemetry_silver.py"
            f" --plan {base}.json --result {base}.out; status=$?; echo;"
            f' [ -f {base}.out ] && printf "{JOB_RESULT} %s\\n" "$(cat {base}.out)";'
            f" rm -f {base}.json {base}.out; exit $status",
            plan.to_json(),
        )
        if done.returncode != 0:
            tail = (done.stdout + done.stderr).splitlines()[-25:]
            pytest.fail(
                f"job {plan.run_label} failed:\n"
                + _cause(done.stdout + done.stderr)
                + "\n".join(tail)
            )
        lines = [x for x in done.stdout.splitlines() if x.startswith(JOB_RESULT)]
        assert lines, done.stdout[-2000:]
        writes = [x for x in done.stdout.splitlines() if x.startswith(JOB_WRITES)]
        self.sorts[plan.run_label.split("-", 1)[1]] = json.loads(
            writes[-1].removeprefix(JOB_WRITES)
        )
        return json.loads(lines[-1].removeprefix(JOB_RESULT).strip())

    # -- statements ------------------------------------------------------------

    def setup(self) -> list[str]:
        devices_location = f"s3a://{BUCKET}/{self.bronze_ns}/devices_scd2"
        return [
            f"CREATE NAMESPACE IF NOT EXISTS {self.bronze_ns};",
            *(tb.create_table_sql(BUCKET, self.bronze_ns, s) + ";" for s in r.STREAMS),
            f"CREATE TABLE {self.devices} (device_id STRING, valid_from TIMESTAMP,"
            " valid_to TIMESTAMP, calibration_gain DECIMAL(6,4),"
            " calibration_offset DECIMAL(10,4), zone_id STRING) USING iceberg"
            f" LOCATION '{devices_location}';",
            f"CREATE NAMESPACE IF NOT EXISTS {self.silver_ns};",
            *(self.create_before_odp_207(d) + ";" for d in r.COLUMNS),
        ]

    def create_before_odp_207(self, dataset: str) -> str:
        """The table as a stack from before ODP-207 holds it."""
        new = r.create_table_sql(BUCKET, self.silver_ns, dataset)
        old = new.replace(", 'write.spark.fanout.enabled' = 'false'", "")
        assert "fanout" not in old
        return old

    def data_view(self) -> str:
        return (
            "CREATE OR REPLACE TEMPORARY VIEW odp_data USING json"
            f" OPTIONS (path '{self.data}', primitivesAsString 'true');"
        )

    def load_bronze(self, batch: int) -> list[str]:
        out = []
        for stream in r.STREAMS:
            out.append(
                f"INSERT INTO {self.bronze(stream)} SELECT topic,"
                " CAST(kafka_partition AS INT), CAST(kafka_offset AS BIGINT),"
                " CAST(kafka_ts AS TIMESTAMP), CAST(NULL AS BINARY),"
                " CAST(payload AS BINARY), event_id, CAST(event_time AS TIMESTAMP),"
                " CAST(event_day AS DATE), CAST(ingested_at AS TIMESTAMP)"
                f" FROM odp_data WHERE kind = 'bronze' AND stream = '{stream}'"
                f" AND batch = '{batch}';"
            )
            out.append(self.snapshot(self.bronze(stream), f"b{batch}.{stream}"))
        return out

    def load_devices(self, version: str, verb: str) -> list[str]:
        return [
            f"{verb} {self.devices} SELECT device_id, CAST(valid_from AS TIMESTAMP),"
            " CAST(valid_to AS TIMESTAMP), CAST(cal_gain AS DECIMAL(6,4)),"
            " CAST(cal_offset AS DECIMAL(10,4)), zone_id FROM odp_data"
            f" WHERE kind = 'device' AND version = '{version}';",
            self.snapshot(self.devices, f"devices.{version}"),
        ]

    @staticmethod
    def snapshot(table: str, name: str) -> str:
        return (
            f"SELECT '{RESULT}', '{name}', CAST(snapshot_id AS STRING)"
            f" FROM {table}.snapshots ORDER BY committed_at DESC LIMIT 1;"
        )

    def compare(self, phase: str) -> list[str]:
        out = []
        for dataset, cols in COMPARED.items():
            table = self.silver(dataset)
            got = ", ".join(f"CAST({expr} AS STRING)" for _n, expr in cols)
            want = ", ".join(f"`{n}`" for n, _e in cols)
            left = f"SELECT {got} FROM {table}"
            right = (
                f"SELECT {want} FROM odp_data WHERE kind = 'expected'"
                f" AND phase = '{phase}' AND ds = '{dataset}'"
            )
            out += [
                _result(
                    f"{phase}.{dataset}.only_table",
                    f"SELECT COUNT(*) FROM ({left} EXCEPT ALL {right})",
                ),
                _result(
                    f"{phase}.{dataset}.only_expected",
                    f"SELECT COUNT(*) FROM ({right} EXCEPT ALL {left})",
                ),
                _result(f"{phase}.{dataset}.rows", f"SELECT COUNT(*) FROM {table}"),
            ]
        return out

    def snapshot_counts(
        self, label: str, datasets: list[str] | None = None
    ) -> list[str]:
        """Snapshots per table: of ``datasets``, or of every table and the audit."""
        tables = [self.silver(d) for d in datasets or r.COLUMNS]
        if datasets is None:
            tables.append(r.changed_hours_table(self.silver_ns))
        return [
            _result(f"{label}.{t}", f"SELECT COUNT(*) FROM {t}.snapshots")
            for t in tables
        ]

    def audit_hours(self, label: str, run_label: str, cause: str) -> str:
        return _result(
            label,
            "SELECT concat_ws(',',"
            " sort_array(collect_list(CAST(event_hour AS STRING))))"
            f" FROM {r.changed_hours_table(self.silver_ns)}"
            f" WHERE run_label = '{run_label}' AND dataset = 'readings'"
            f" AND cause = '{cause}'",
        )

    def cleanup(self) -> list[str]:
        tables = [self.silver(d) for d in r.COLUMNS]
        tables += [r.changed_hours_table(self.silver_ns), self.devices]
        tables += [self.bronze(s) for s in r.STREAMS]
        return [f"DROP TABLE IF EXISTS {t} PURGE;" for t in tables] + [
            f"DROP NAMESPACE IF EXISTS {self.silver_ns};",
            f"DROP NAMESPACE IF EXISTS {self.bronze_ns};",
        ]

    def plan(self, label: str, start: dict, end: dict, **extra: Any) -> JobPlan:
        return JobPlan(
            run_label=f"t99{self.run}-{label}",
            bucket=BUCKET,
            readings_table=self.bronze("readings"),
            health_table=self.bronze("health"),
            alerts_table=self.bronze("alerts"),
            devices_table=self.devices,
            silver_namespace=self.silver_ns,
            audit_namespace=self.silver_ns,
            start=start,
            end=end,
            **extra,
        )


def _data(recs: list[Rec]) -> str:
    """Every row the test loads or expects, one JSON object per line."""
    rows: list[dict[str, Any]] = []
    for rec in recs:
        day = (rec.event_time or rec.kafka_ts).date()
        rows.append(
            {
                "kind": "bronze",
                "stream": rec.stream,
                "batch": str(rec.batch),
                "topic": tb.TOPICS[rec.stream],
                "kafka_partition": "0",
                "kafka_offset": str(rec.offset),
                "kafka_ts": rec.kafka_ts.isoformat(),
                "payload": json.dumps(rec.payload, sort_keys=True),
                "event_id": rec.event_id,
                "event_time": None
                if rec.event_time is None
                else rec.event_time.isoformat(),
                "event_day": day.isoformat(),
                "ingested_at": rec.kafka_ts.isoformat(),
            }
        )
    for version, devices in DEVICES.items():
        for device, versions in devices.items():
            for v in versions:
                rows.append(
                    {
                        "kind": "device",
                        "version": version,
                        "device_id": device,
                        "valid_from": v.valid_from.isoformat(),
                        "valid_to": None
                        if v.valid_to is None
                        else v.valid_to.isoformat(),
                        "cal_gain": str(v.gain),
                        "cal_offset": str(v.offset),
                        "zone_id": v.zone_id,
                    }
                )
    batch1 = [x for x in recs if x.batch == 1]
    phases = {
        "r1": oracle(batch1, DEVICES["s0"]),
        "r2": oracle(recs, DEVICES["s0"]),
        "s1": oracle(recs, DEVICES["s1"]),
    }
    for phase, datasets in phases.items():
        for dataset in COMPARED:
            for row in datasets.get(dataset, []):
                rows.append({"kind": "expected", "phase": phase, "ds": dataset} | row)
    return "\n".join(json.dumps(x, sort_keys=True) for x in rows) + "\n"


# -- the test ------------------------------------------------------------------


def test_telemetry_silver_equals_the_oracle() -> None:
    # Bronze creates the warehouse bucket on a live stack; a fresh one has none.
    ensure_bucket(client_from_env(os.environ), BUCKET)
    run = uuid.uuid4().hex[:8]
    s = Scratch(run)
    recs = _records()
    data = _data(recs)
    results: dict[str, dict[str, Any]] = {}
    checks: dict[str, str] = {}
    others = [d for d in r.COLUMNS if d not in r.stream_tables("alerts")]
    try:
        loaded = s.sql(
            [
                *s.setup(),
                s.data_view(),
                *s.load_bronze(1),
                *s.load_devices("s0", "INSERT INTO"),
            ],
            "load1",
            data,
        )
        b1 = {k: int(loaded[f"b1.{k}"]) for k in r.STREAMS}
        dev0 = int(loaded["devices.s0"])
        none = dict.fromkeys((*r.STREAMS, "devices"))
        end1 = b1 | {"devices": dev0}
        results["r1"] = s.job(s.plan("r1", none, end1))
        watermark = results["r1"]["watermark"]

        loaded = s.sql([s.data_view(), *s.compare("r1"), *s.load_bronze(2)], "load2")
        checks |= loaded
        end2 = {k: int(loaded[f"b2.{k}"]) for k in r.STREAMS} | {"devices": dev0}
        # A job killed after readings, one killed after its last commit, then
        # the retry from the same snapshots.
        results["r2p"] = s.job(
            s.plan("r2", end1, end2, watermark=watermark, streams=["readings"])
        )
        results["r2q"] = s.job(s.plan("r2", end1, end2, watermark=watermark))
        results["r2"] = s.job(s.plan("r2", end1, end2, watermark=watermark))

        loaded = s.sql(
            [
                s.data_view(),
                *s.compare("r2"),
                *s.load_devices("s1", "INSERT OVERWRITE"),
            ],
            "devices",
        )
        checks |= loaded
        end3 = end2 | {"devices": int(loaded["devices.s1"])}
        results["r3"] = s.job(
            s.plan("r3", end2, end3, watermark=results["r2"]["watermark"])
        )
        label3 = f"t99{run}-r3"
        checks |= s.sql(
            [
                s.data_view(),
                *s.compare("s1"),
                s.audit_hours("r3.devices_hours", label3, r.CAUSE_DEVICES),
                *s.snapshot_counts("before_rerun"),
            ],
            "check3",
        )
        results["r4"] = s.job(s.plan("r4", end3, end3))
        checks |= s.sql(s.snapshot_counts("after_rerun"), "check4")

        backfill = (at(5).isoformat(), at(7).isoformat())
        results["r5"] = s.job(
            s.plan("r5", end3, end3, backfill_from=backfill[0], backfill_to=backfill[1])
        )
        label5 = f"t99{run}-r5"
        checks |= {
            f"r5.{k}": v
            for k, v in s.sql(
                [
                    s.data_view(),
                    *s.compare("s1"),
                    s.audit_hours("backfill_hours", label5, r.CAUSE_BACKFILL),
                ],
                "check5",
            ).items()
        }
        results["r6"] = s.job(s.plan("r6", end3, end3, full_rebuild=True))
        label6 = f"t99{run}-r6"
        checks |= {
            f"r6.{k}": v
            for k, v in s.sql(
                [
                    s.data_view(),
                    *s.compare("s1"),
                    *(
                        _result(
                            f"stale.{d}",
                            f"SELECT COUNT(*) FROM {s.silver(d)}"
                            f" WHERE _written_run <> '{label6}'",
                        )
                        for d in r.COLUMNS
                    ),
                    # What a stack from before ODP-203 has: no alerts tables.
                    *(
                        f"DROP TABLE {s.silver(d)} PURGE;"
                        for d in r.stream_tables("alerts")
                    ),
                    *s.snapshot_counts("before_upgrade", others),
                ],
                "check6",
            ).items()
        }
        results["r7"] = s.job(
            s.plan(
                "r7",
                end3 | {"alerts": None},
                end3,
                watermark=results["r3"]["watermark"],
            )
        )
        checks |= {
            f"r7.{k}": v
            for k, v in s.sql(
                [
                    s.data_view(),
                    *s.compare("s1"),
                    *s.snapshot_counts("after_upgrade", others),
                ],
                "check7",
            ).items()
        }
    finally:
        s.sql(s.cleanup(), "cleanup")

    # Every write of hours sorted by event_hour: on tables without the property
    # (runs 1 to 5) and in the rebuild. Four readings tables, two health ones,
    # two alerts ones; the upgrade writes the alerts ones alone.
    every, readings_only = ["event_hour"] * 8, ["event_hour"] * 4
    assert s.sorts == {
        "r1": every,
        # The killed jobs' label is r2 too: the retry's writes replace theirs.
        "r2": every,
        "r3": readings_only,
        "r4": [],
        "r5": every,
        "r6": every,
        "r7": ["event_hour"] * 2,
    }

    # Every table equals the oracle after each run that wrote it.
    for prefix, phase in (
        ("", "r1"),
        ("", "r2"),
        ("", "s1"),
        ("r5.", "s1"),
        ("r6.", "s1"),
        ("r7.", "s1"),
    ):
        for dataset in COMPARED:
            key = f"{prefix}{phase}.{dataset}"
            assert checks[f"{key}.only_table"] == "0", key
            assert checks[f"{key}.only_expected"] == "0", key
            assert int(checks[f"{key}.rows"]) > 0, key

    readings1 = results["r1"]["streams"]["readings"]
    assert readings1["quarantined"] == {
        r.CLOCK_AHEAD: 1,
        r.CLOCK_BEHIND: 1,
        r.INVALID_PAYLOAD: 1,
    }
    assert readings1["event_time_invalid_new"] == 1
    assert readings1["duplicate_copies"] == 2  # r05's second copy, r14's invalid one
    assert readings1["uncalibrated"] == 1  # RIV-1 has no version
    # The latest accepted gateway time is r11's, D+1 06:00; less 12 h.
    assert watermark == at(18).isoformat()

    # The killed run appended batch 2's row without event_time; its retry
    # did not append it again.
    assert results["r2p"]["streams"]["readings"]["event_time_invalid_new"] == 1
    assert "health" not in results["r2p"]["streams"]
    readings2 = results["r2"]["streams"]["readings"]
    assert readings2["event_time_invalid_new"] == 0
    # r05's third copy and the late upload r12 are older than the watermark.
    assert readings2["after_watermark"] == 2

    # Run 3 read no new Bronze row and recomputed the hours the diff names.
    assert results["r3"]["devices_hours"] == len(DEVICES_HOURS_R3)
    assert results["r3"]["streams"]["readings"]["new_rows"] == 0
    assert checks["r3.devices_hours"] == ",".join(
        sorted(_ts(h) for h in DEVICES_HOURS_R3)
    )

    # Nothing new: no table got a snapshot.
    for key, value in checks.items():
        if key.startswith("before_rerun."):
            assert checks[key.replace("before_rerun.", "after_rerun.", 1)] == value, key
    assert all(
        stats["hours_written"] == 0 for stats in results["r4"]["streams"].values()
    ), results["r4"]

    # The backfill recomputed the hours with data in [05:00, 07:00).
    assert checks["r5.backfill_hours"] == ",".join(_ts(h) for h in (at(5), at(6)))
    # The rebuild replaced every row.
    for dataset in r.COLUMNS:
        assert checks[f"r6.stale.{dataset}"] == "0", dataset

    # Alerts: each case fired, and the killed job's row without event_time
    # was not appended again.
    alerts1 = results["r1"]["streams"]["alerts"]
    assert alerts1["quarantined"] == {
        r.CLOCK_AHEAD: 2,  # a03 (2 h) and a06 (1 s past the bound)
        r.CLOCK_BEHIND: 2,  # a04 (year 2000) and a08 (1 s past the bound)
        r.INVALID_PAYLOAD: 1,
    }
    assert alerts1["event_time_invalid_new"] == 1
    assert alerts1["duplicate_copies"] == 2  # a02's second copy, a10's invalid one
    assert results["r2q"]["streams"]["alerts"]["event_time_invalid_new"] == 1
    alerts2 = results["r2"]["streams"]["alerts"]
    assert alerts2["event_time_invalid_new"] == 0
    assert alerts2["after_watermark"] == 2  # a02's third copy, a12

    # The upgrade read every alert, none of them late, and nothing else.
    upgrade = results["r7"]["streams"]
    assert upgrade["alerts"]["new_rows"] == sum(x.stream == "alerts" for x in recs)
    assert upgrade["alerts"]["after_watermark"] == 0
    assert (upgrade["readings"]["new_rows"], upgrade["health"]["new_rows"]) == (0, 0)
    for key, value in checks.items():
        if key.startswith("r6.before_upgrade."):
            after = key.replace("r6.before_upgrade.", "r7.after_upgrade.", 1)
            assert checks[after] == value, key

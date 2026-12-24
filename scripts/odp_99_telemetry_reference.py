"""ODP-99 live evidence: telemetry Silver against an independent reference.

Recomputes, in Trino, what telemetry Silver must hold from Bronze and the
devices Type 2 table at the snapshots of the last recorded run (or
``--label``), and compares it with the Silver tables as they are now:

- ``<stream>``: one row per event (first valid copy by Kafka time), its
  hour, Kafka coordinates and copies; for readings also the calibrated
  primary metric, from the version valid at ``event_time``; for alerts also
  both times, type, severity and confidence;
- ``<stream>_quarantine``: the same for quarantined events and their reason,
  plus one row per Bronze row without ``event_time``;
- ``readings_device_hour`` and ``readings_zone_hour``: counts and sums per
  device, or per zone at the end of the hour's local day (UTC-3).

The reference shares names and the documented rules with the job, not its
code: SQL written here from the rules (payload validity, the 5-minute and
25-hour window, the as-of join, ODP-175's end-of-day zone). Each check
prints the number of differing rows, which must be 0; it runs one query per
``--slice-hours`` of data, which together cover every hour. The ``skew`` check
compares the quarantined clock reasons with the planted list the export
wrote for each day (``planted.json`` in the evaluation bucket): every
device with a skew quarantine is planted, and every planted device whose
window overlaps the data has quarantined events of its kind.

Output is names, counts and snapshot ids only. Statements carry table
names, snapshot ids and hours; rows the skew check reads stay in memory.

    uv run python scripts/odp_99_telemetry_reference.py [--label L] [--from HOUR]
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
from collections import defaultdict
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

from open_data_platform.lakehouse.promotion_registry import SCHEMA, state_transaction
from open_data_platform.streaming import telemetry_silver_rules as r

TRINO = ["docker", "compose", "--profile", "lakehouse", "exec", "-T", "trino"]
CATALOG = "iceberg"
# Spark sums each value rounded to 6 decimals; the reference sums doubles.
# Each value can differ by 5e-7, so the tolerance grows with the count.
TOLERANCE = 0.001
PER_VALUE = 1e-6


def trino(sql: str) -> list[list[str]]:
    done = subprocess.run(
        [*TRINO, "odp-trino", "--output-format", "TSV", "--execute", sql],
        capture_output=True,
        text=True,
        check=False,
    )
    if done.returncode != 0:
        tail = "\n".join(done.stderr.splitlines()[-5:])
        raise SystemExit(f"trino failed:\n{tail}")
    return [line.split("\t") for line in done.stdout.splitlines() if line]


def _silver(dataset: str) -> str:
    return f"{CATALOG}.{r.qualified(dataset)}"


def _bronze(stream: str, snapshot: int) -> str:
    return f"{CATALOG}.{r.bronze_table(stream)} FOR VERSION AS OF {snapshot}"


def _devices(snapshot: int | None) -> str:
    if snapshot is None:
        return (
            "(SELECT CAST(NULL AS varchar) device_id, CAST(NULL AS timestamp(6) with"
            " time zone) valid_from, CAST(NULL AS timestamp(6) with time zone)"
            " valid_to, CAST(NULL AS decimal(6,4)) calibration_gain,"
            " CAST(NULL AS decimal(10,4)) calibration_offset,"
            " CAST(NULL AS varchar) zone_id WHERE false)"
        )
    return f"{CATALOG}.{r.DEVICES_TABLE} FOR VERSION AS OF {snapshot}"


def _types(stream: str) -> str:
    return ", ".join(f"'{t}'" for t in r.DEVICE_TYPES[stream])


@dataclass(frozen=True)
class Slice:
    """Whole UTC hours compared by one query: ``low <= hour < high``, open
    where None. The first slice also takes the year-2000 hours of devices
    whose clock went back and the rows without an hour."""

    low: str | None
    high: str | None
    first: bool


def slices(since: str | None, low: datetime, high: datetime, hours: int) -> list[Slice]:
    """Slices of ``hours`` that together cover every hour (from ``since``):
    ``low`` and ``high`` only place the cuts, the ends stay open."""
    start = datetime.fromisoformat(since) if since else low
    cuts = []
    cut = start + timedelta(hours=hours)
    while cut <= high:
        cuts.append(cut.isoformat())
        cut += timedelta(hours=hours)
    edges = [since, *cuts, None]
    return [
        Slice(a, b, i == 0)
        for i, (a, b) in enumerate(zip(edges[:-1], edges[1:], strict=True))
    ]


def _hours(column: str, part: Slice) -> str:
    bounds = [
        f"{column} {op} from_iso8601_timestamp('{edge}')"
        for op, edge in ((">=", part.low), ("<", part.high))
        if edge is not None
    ]
    if not bounds:
        return "true"
    inside = " AND ".join(bounds)
    if not part.first:
        return f"({inside})"
    return (
        f"(({inside}) OR {column} < TIMESTAMP '2001-01-01 00:00:00 UTC'"
        f" OR {column} IS NULL)"
    )


def events(stream: str, snapshot: int, part: Slice) -> str:
    """Every Bronze row with event time: parsed, judged, ranked. A slice reads
    all copies of each event with a copy in its hours, whatever hour the other
    copies claim, so the survivor and the copies are those of the whole table."""
    metrics = ""
    if stream == "readings":
        metrics = "".join(
            f", TRY_CAST(json_extract_scalar(j, '$.metrics.{m}') AS double) AS m_{m}"
            for m in r.ALL_METRICS
        )
    key = (
        "coalesce(event_id, topic || ':' || CAST(kafka_partition AS varchar)"
        " || ':' || CAST(kafka_offset AS varchar))"
    )
    return f"""
    b AS (
      SELECT topic, kafka_partition, kafka_offset, kafka_ts, event_id, event_time,
             try(json_parse(from_utf8(payload))) AS j
      FROM {_bronze(stream, snapshot)} WHERE event_time IS NOT NULL
        AND {key} IN (SELECT {key} FROM {_bronze(stream, snapshot)}
          WHERE event_time IS NOT NULL AND {_hours("event_time", part)})
    ), p AS (
      SELECT b.*, json_extract_scalar(j, '$.device_id') AS device_id,
             json_extract_scalar(j, '$.device_type') AS device_type,
             try(from_iso8601_timestamp(json_extract_scalar(j, '$.gateway_time')))
               AS gateway_time{metrics}
      FROM b
    ), v AS (
      SELECT p.*, coalesce(j IS NOT NULL AND event_id IS NOT NULL
               AND json_extract_scalar(j, '$.event_id') = event_id
               AND device_id IS NOT NULL AND device_type IN ({_types(stream)})
               AND gateway_time IS NOT NULL, false) AS valid
      FROM p
    ), e AS (
      SELECT v.*, date_trunc('hour', event_time) AS event_hour,
        CASE WHEN NOT valid THEN '{r.INVALID_PAYLOAD}'
             WHEN event_time > gateway_time + INTERVAL '5' MINUTE THEN '{r.CLOCK_AHEAD}'
             WHEN event_time < gateway_time - INTERVAL '25' HOUR THEN '{r.CLOCK_BEHIND}'
        END AS reason,
        row_number() OVER (PARTITION BY {key} ORDER BY
          CASE WHEN valid THEN 0 ELSE 1 END, kafka_ts, kafka_partition, kafka_offset)
          AS rk,
        count(*) OVER (PARTITION BY {key}) AS copies
      FROM v
    ), s AS (SELECT * FROM e WHERE rk = 1)"""


def _primary(source: str) -> str:
    whens = " ".join(
        f"WHEN '{kind}' THEN {source}{metric}" for kind, metric in r.PRIMARY.items()
    )
    return f"CASE device_type {whens} END"


def readings_ref(snapshots: dict, part: Slice) -> str:
    """The reference readings: accepted survivors, calibrated as of
    ``event_time``; every metric's value as Silver must hold it."""
    values = ", ".join(
        f"CASE WHEN primary_metric = '{m}' THEN primary_value ELSE m_{m} END AS v_{m}"
        for m in r.ALL_METRICS
    )
    return f"""WITH {events("readings", snapshots["readings"], part)},
    a AS (
      SELECT s.*, {_primary("m_")} AS primary_raw,
        CASE device_type {" ".join(f"WHEN '{k}' THEN '{m}'" for k, m in r.PRIMARY.items())}
        END AS primary_metric
      FROM s WHERE reason IS NULL AND {_hours("event_hour", part)}
    ), c AS (
      SELECT a.*, a.primary_raw * CAST(d.calibration_gain AS double)
               + CAST(d.calibration_offset AS double) AS primary_value
      FROM a LEFT JOIN {_devices(snapshots["devices"])} d
        ON d.device_id = a.device_id AND a.event_time >= d.valid_from
       AND (d.valid_to IS NULL OR a.event_time < d.valid_to)
    ), ref AS (SELECT c.*, {values} FROM c)"""


def _both_ways(left: str, right: str) -> str:
    return (
        f"SELECT (SELECT count(*) FROM (({left}) EXCEPT ALL ({right})))"
        f" + (SELECT count(*) FROM (({right}) EXCEPT ALL ({left})))"
    )


def checks(snapshots: dict, part: Slice) -> list[tuple[str, str]]:
    out: list[tuple[str, str]] = []
    silver_value = _primary("")  # Silver holds the calibrated value in place
    out.append(
        (
            "readings",
            readings_ref(snapshots, part)
            + " "
            + _both_ways(
                "SELECT event_hour, event_id, device_id, kafka_partition, kafka_offset,"
                " CAST(copies AS integer), round(primary_value, 6) FROM ref",
                "SELECT event_hour, event_id, device_id, kafka_partition, kafka_offset,"
                f" _copies, round({silver_value}, 6) FROM {_silver('readings')}"
                f" WHERE {_hours('event_hour', part)}",
            ),
        )
    )
    out.append(
        (
            "health",
            f"WITH {events('health', snapshots['health'], part)} "
            + _both_ways(
                "SELECT event_hour, event_id, device_id, kafka_partition, kafka_offset,"
                " CAST(copies AS integer) FROM s WHERE reason IS NULL"
                f" AND {_hours('event_hour', part)}",
                "SELECT event_hour, event_id, device_id, kafka_partition, kafka_offset,"
                f" _copies FROM {_silver('health')} WHERE {_hours('event_hour', part)}",
            ),
        )
    )
    if snapshots["alerts"] is not None:
        out.append(
            (
                "alerts",
                f"WITH {events('alerts', snapshots['alerts'], part)} "
                + _both_ways(
                    "SELECT event_hour, event_id, device_id, device_type, event_time,"
                    " gateway_time, json_extract_scalar(j, '$.alert_type'),"
                    " CAST(json_extract_scalar(j, '$.severity') AS integer),"
                    " CAST(json_extract_scalar(j, '$.confidence') AS double),"
                    " kafka_partition, kafka_offset, CAST(copies AS integer)"
                    f" FROM s WHERE reason IS NULL AND {_hours('event_hour', part)}",
                    "SELECT event_hour, event_id, device_id, device_type, event_time,"
                    " gateway_time, alert_type, severity, confidence,"
                    f" kafka_partition, kafka_offset, _copies FROM {_silver('alerts')}"
                    f" WHERE {_hours('event_hour', part)}",
                ),
            )
        )
    for stream in r.STREAMS:
        if snapshots[stream] is None:
            continue  # main() names it
        untimed = (
            f"SELECT CAST(NULL AS timestamp(6) with time zone), '{r.EVENT_TIME_INVALID}',"
            " event_id, kafka_partition, kafka_offset, 1"
            f" FROM {_bronze(stream, snapshots[stream])} WHERE event_time IS NULL"
            f" AND {'true' if part.first else 'false'}"
        )
        out.append(
            (
                f"{stream}_quarantine",
                f"WITH {events(stream, snapshots[stream], part)} "
                + _both_ways(
                    "SELECT event_hour, reason, event_id, kafka_partition, kafka_offset,"
                    " CAST(copies AS integer) FROM s WHERE reason IS NOT NULL"
                    f" AND {_hours('event_hour', part)} UNION ALL {untimed}",
                    "SELECT event_hour, reason, event_id, kafka_partition, kafka_offset,"
                    f" _copies FROM {_silver(f'{stream}_quarantine')}"
                    f" WHERE {_hours('event_hour', part)}",
                ),
            )
        )
    unnest = " ".join(
        f"WHEN '{kind}' THEN ARRAY[{', '.join(f"'{m}'" for m in names)}]"
        for kind, names in r.METRICS.items()
    )
    pick = " ".join(f"WHEN '{m}' THEN v_{m}" for m in r.ALL_METRICS)
    device_hours = f"""
    dh AS (
      SELECT event_hour, device_id, device_type, metric,
             count(*) AS reading_count, count(value) AS value_count,
             sum(value) AS value_sum
      FROM (SELECT ref.*, x.metric, CASE x.metric {pick} END AS value
            FROM ref CROSS JOIN UNNEST(CASE device_type {unnest} END) AS x(metric))
      GROUP BY 1, 2, 3, 4
    )"""
    out.append(
        (
            "readings_device_hour",
            readings_ref(snapshots, part)
            + f", {device_hours}"
            + _mismatch(
                "dh",
                f"(SELECT * FROM {_silver('readings_device_hour')}"
                f" WHERE {_hours('event_hour', part)})",
                ("event_hour", "device_id", "device_type", "metric"),
                ("reading_count", "value_count"),
            ),
        )
    )
    midnight = (
        "date_trunc('day', h.event_hour - INTERVAL '3' HOUR)"
        " + INTERVAL '1' DAY + INTERVAL '3' HOUR"
    )
    out.append(
        (
            "readings_zone_hour",
            readings_ref(snapshots, part) + f", {device_hours}, zh AS ("
            " SELECT h.event_hour, coalesce(d.zone_id, 'unknown') AS zone_id,"
            " h.device_type, h.metric, count(*) AS device_count,"
            " sum(h.reading_count) AS reading_count, sum(h.value_count) AS value_count,"
            " sum(h.value_sum) AS value_sum"
            f" FROM dh h LEFT JOIN {_devices(snapshots['devices'])} d"
            f" ON d.device_id = h.device_id AND d.valid_from < {midnight}"
            f" AND (d.valid_to IS NULL OR d.valid_to >= {midnight})"
            " GROUP BY 1, 2, 3, 4)"
            + _mismatch(
                "zh",
                f"(SELECT * FROM {_silver('readings_zone_hour')}"
                f" WHERE {_hours('event_hour', part)})",
                ("event_hour", "zone_id", "device_type", "metric"),
                ("device_count", "reading_count", "value_count"),
            ),
        )
    )
    return out


def _mismatch(ref: str, table: str, keys: tuple[str, ...], counts: tuple[str, ...]):
    on = " AND ".join(f"a.{k} = t.{k}" for k in keys)
    differ = " OR ".join(f"a.{c} <> t.{c}" for c in counts)
    return (
        f" SELECT count(*) FROM {ref} a FULL OUTER JOIN {table} t ON {on}"
        f" WHERE a.{keys[0]} IS NULL OR t.{keys[0]} IS NULL OR {differ}"
        " OR (a.value_sum IS NULL) <> (t.value_sum IS NULL)"
        f" OR abs(a.value_sum - CAST(t.value_sum AS double))"
        f" > {TOLERANCE} + {PER_VALUE} * t.value_count"
    )


def skew(env: dict[str, str]) -> dict[str, int]:
    """Quarantined clock reasons against the planted skew list."""
    from open_data_platform.object_storage import client_from_env

    found: dict[str, set[str]] = defaultdict(set)
    for stream in r.STREAMS:
        rows = trino(
            f"SELECT device_id, reason FROM {_silver(f'{stream}_quarantine')}"
            f" WHERE reason IN ('{r.CLOCK_AHEAD}', '{r.CLOCK_BEHIND}')"
            " GROUP BY device_id, reason"
        )
        for device, reason in rows:
            found[device].add(reason)
    span = trino(
        "SELECT to_unixtime(min(gateway_time)), to_unixtime(max(gateway_time))"
        f" FROM {_silver('readings')}"
    )[0]
    low, high = (datetime.fromtimestamp(float(x), UTC) for x in span)
    client = client_from_env(env)
    bucket = env.get("ODP_EVALUATION_BUCKET", "odp-evaluation")
    planted: dict[str, set[str]] = defaultdict(set)
    days = 0
    listing = client.list_objects_v2(Bucket=bucket, Prefix=f"{r.SOURCE_ID}/")
    for item in listing.get("Contents", []):
        if not item["Key"].endswith("/planted.json"):
            continue
        days += 1
        body = json.loads(
            client.get_object(Bucket=bucket, Key=item["Key"])["Body"].read()
        )
        for entry in body["clock_skew_devices"]:
            start = datetime.fromisoformat(entry["start"].replace("Z", "+00:00"))
            end = datetime.fromisoformat(entry["end"].replace("Z", "+00:00"))
            if start < high and end > low:
                reason = (
                    r.CLOCK_AHEAD if entry["offset_seconds"] == 7200 else r.CLOCK_BEHIND
                )
                planted[entry["device_id"]].add(reason)
    return {
        "planted_days": days,
        "planted_in_window": len(planted),
        "planted_found": sum(
            1 for d, rs in planted.items() if rs <= found.get(d, set())
        ),
        "planted_missing": sum(
            1 for d, rs in planted.items() if not rs <= found.get(d, set())
        ),
        "quarantined_devices": len(found),
        "quarantined_not_planted": len(set(found) - set(planted)),
    }


def fingerprints(datasets: list[str]) -> list[str]:
    """Rows and an order-free checksum of every column but the write lineage,
    per table (all without ``datasets``): equal before and after a rebuild of
    the same Bronze."""
    out = []
    for dataset in datasets or r.COLUMNS:
        columns = r.COLUMNS[dataset]
        names = ", ".join(c.name for c in columns if c.name != r.WRITTEN_RUN[0])
        row = trino(
            f"SELECT count(*), to_hex(checksum(ROW({names}))) FROM {_silver(dataset)}"
        )[0]
        out.append(f"fingerprint {dataset}: rows {row[0]}, checksum {row[1]}")
    return out


def held_hours() -> tuple[datetime, datetime]:
    """First and last hour Silver readings hold, without the year-2000 ones."""
    row = trino(
        "SELECT to_unixtime(min(event_hour)), to_unixtime(max(event_hour))"
        f" FROM {_silver('readings')}"
        " WHERE event_hour >= TIMESTAMP '2001-01-01 00:00:00 UTC'"
    )[0]
    low, high = (datetime.fromtimestamp(float(x), UTC) for x in row)
    return low, high


def last_run(env: dict[str, str], label: str | None) -> tuple[str, dict]:
    with state_transaction(env, "odp-99 reference") as conn:
        where = "WHERE run_label = %s" if label else ""
        row = conn.execute(
            f"SELECT run_label, readings_snapshot_id, health_snapshot_id,"
            f" alerts_snapshot_id, devices_snapshot_id"
            f" FROM {SCHEMA}.telemetry_silver_runs {where}"
            " ORDER BY finished_at DESC LIMIT 1",
            (label,) if label else (),
        ).fetchone()
    if row is None:
        raise SystemExit("no telemetry Silver run recorded")
    names = ("readings", "health", "alerts", "devices")
    return row[0], dict(zip(names, row[1:], strict=True))


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--label", default=None)
    parser.add_argument("--from", dest="since", default=None, help="ISO hour, UTC")
    parser.add_argument(
        "--slice-hours",
        type=int,
        default=8,
        help="hours per query; one query over a day passes Trino's memory limit",
    )
    parser.add_argument("--no-skew", action="store_true")
    parser.add_argument(
        "--fingerprint", nargs="*", choices=list(r.COLUMNS), metavar="DATASET"
    )
    args = parser.parse_args(argv)
    if args.fingerprint is not None:
        print("\n".join(fingerprints(args.fingerprint)))
        return 0
    if args.since is not None:
        r.parse_hour(args.since)
    if args.slice_hours < 1:
        parser.error("--slice-hours must be at least 1")
    env = dict(os.environ)
    label, snapshots = last_run(env, args.label)
    print(
        f"reference: run {label}; snapshots readings {snapshots['readings']},"
        f" health {snapshots['health']}, alerts {snapshots['alerts']},"
        f" devices {snapshots['devices']};"
        f" hours {'all' if args.since is None else 'from ' + args.since}",
        flush=True,
    )
    if snapshots["alerts"] is None:
        print("reference: NOT compared: alerts (the run did not read them)")
    failed = 0
    parts = slices(args.since, *held_hours(), args.slice_hours)
    differing: dict[str, int] = defaultdict(int)
    seconds: dict[str, float] = defaultdict(float)
    for part in parts:
        for name, sql in checks(snapshots, part):
            started = datetime.now(UTC)
            differing[name] += int(trino(sql)[0][0])
            seconds[name] += (datetime.now(UTC) - started).total_seconds()
    for name, value in differing.items():
        status = "ok" if value == 0 else "DIFFERS"
        failed += value != 0
        print(
            f"reference {name}: {value} differing rows in {len(parts)} slices"
            f" ({seconds[name]:.0f} s) {status}"
        )
    if not args.no_skew:
        counts = skew(env)
        print("skew: " + ", ".join(f"{k} {v}" for k, v in counts.items()))
        failed += counts["quarantined_not_planted"] > 0 or counts["planted_missing"] > 0
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())

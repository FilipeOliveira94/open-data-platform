"""ODP-203 live evidence: how ODP-204 and ODP-102 build their telemetry marts.

THROWAWAY: deleted, with its test and the `timing` step of
odp_203_alerts_check.sh, in the commit that records the measurement
(issue #203: the draft queries are not merged).

Builds draft queries of the gauge-hour, drought (ODP-204) and zone fire-risk
(ODP-102) marts whole, over every local day given and over the first half of
them, and projects the three together to one year at scale 1. Each round
builds both ranges, so each round gives one projection:

    per day = (seconds of all days - seconds of half) / (days - half)
    year    = seconds of half + per day * (365 * scale-up - half)

Rule (Filipe, 2026-12-23): over 60 s, the marts are incremental by day; at or
below 60 s, they are recomputed whole. Rounds on both sides of 60 s, or close
to it, mean incremental. So `whole` needs every round at or below 48 s (60 s
less 20%) and a cost that grows with the days; a round where it does not grow
measured noise, not the data.

It first waits up to 20 minutes for a quiet machine. The builds raise the load
average themselves, so a round is busy when the load is high before it, or
still high two minutes after it, when its own share is gone. The load right
after the round is only printed. With a busy round, the result is "not
reliable" and the mode incremental, whatever the seconds say. Load does not
only make a projection higher: a half range slowed more than the full one makes
the cost per day, and so the year, too low.

Seconds are Trino's own (system.runtime.queries), without the CLI's start-up.
Every query creates one table in the schema odp203_build_mode, which is
dropped at the end. Output is names, dates, counts and seconds.

    uv run python scripts/odp_203_build_mode.py --from 2026-11-26 --to 2026-12-01
"""

from __future__ import annotations

import argparse
import os
import subprocess
import time as clock
import uuid
from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta, timezone
from statistics import median

TRINO = ["docker", "compose", "--profile", "lakehouse", "exec", "-T", "trino"]
SCHEMA = "iceberg.odp203_build_mode"
SILVER = "iceberg.silver"
LOCAL = timezone(timedelta(hours=-3))
YEAR_DAYS = 365
LIMIT_SECONDS = 60.0
CLOSE = 0.2
QUIET_WAIT_SECONDS = 20 * 60
SETTLE_SECONDS = 2 * 60

_LOCAL_DAY = "cast({0} AT TIME ZONE '-03:00' AS date)"
_NEXT_MIDNIGHT = (
    "with_timezone(cast(h.event_day + INTERVAL '1' DAY AS timestamp(6)), '-03:00')"
)

GAUGE_HOURS = f"""
WITH levels AS (
  SELECT device_id, event_hour, reading_count, value_count, value_min, value_mean,
    value_max
  FROM {SILVER}.bioguardia_telemetry__readings_device_hour
  WHERE device_type = 'river_gauge' AND metric = 'water_level_cm' AND {{hours}}
),
flood AS (
  SELECT device_id, event_hour,
    count_if(alert_type = 'water_level_high') AS high_alerts,
    count_if(alert_type = 'water_level_critical') AS critical_alerts
  FROM {SILVER}.bioguardia_telemetry__alerts
  WHERE alert_type IN ('water_level_high', 'water_level_critical') AND {{hours}}
  GROUP BY device_id, event_hour
),
h AS (
  SELECT device_id, event_hour AS hour_start,
    {_LOCAL_DAY.format("event_hour")} AS event_day,
    coalesce(l.reading_count, 0) AS reading_count,
    coalesce(l.value_count, 0) AS value_count,
    l.value_min AS level_cm_min, l.value_mean AS level_cm_mean,
    l.value_max AS level_cm_max,
    coalesce(f.high_alerts, 0) AS high_alerts,
    coalesce(f.critical_alerts, 0) AS critical_alerts
  FROM levels l FULL JOIN flood f USING (device_id, event_hour)
)
SELECT h.device_id, coalesce(d.zone_id, 'unknown') AS zone_id, h.hour_start,
  h.event_day, h.reading_count, h.value_count, h.level_cm_min, h.level_cm_mean,
  h.level_cm_max, h.high_alerts, h.critical_alerts
FROM h LEFT JOIN {SILVER}.bioguardia_ops__devices_scd2 d
  ON d.device_id = h.device_id AND d.valid_from < {_NEXT_MIDNIGHT}
  AND (d.valid_to IS NULL OR d.valid_to >= {_NEXT_MIDNIGHT})
"""

# SWDI = 10 (moisture - FC) / (FC - WP), field capacity 36%, wilting point 22%.
SOIL_DROUGHT = f"""
WITH days AS (
  SELECT zone_id, {_LOCAL_DAY.format("event_hour")} AS event_day,
    max(device_count) AS device_count, count(value_mean) AS observed_hours,
    avg(value_mean) AS vwc_pct_mean
  FROM {SILVER}.bioguardia_telemetry__readings_zone_hour
  WHERE device_type = 'soil_moisture' AND metric = 'vwc_pct' AND {{hours}}
  GROUP BY 1, 2
),
indexed AS (
  SELECT *, 10 * (vwc_pct_mean - 36e0) / (36e0 - 22e0) AS swdi FROM days
)
SELECT *,
  CASE WHEN swdi >= 0 THEN 'none' WHEN swdi >= -2 THEN 'mild'
    WHEN swdi >= -5 THEN 'moderate' WHEN swdi >= -10 THEN 'severe'
    WHEN swdi < -10 THEN 'extreme' END AS drought_level
FROM indexed
"""

ZONE_FIRE_RISK = f"""
WITH ground AS (
  SELECT zone_id, {_LOCAL_DAY.format("event_hour")} AS event_day,
    max(value_max) FILTER (WHERE metric = 'smoke_ppm') AS smoke_ppm_max,
    max(value_max) FILTER (WHERE metric = 'temp_c') AS heat_c_max,
    count_if(metric = 'smoke_ppm' AND value_max >= 100) AS smoke_alert_hours,
    max(value_mean) FILTER (WHERE metric = 'wind_speed_ms') AS wind_speed_ms_peak_hour,
    count_if(metric = 'smoke_ppm' AND value_count > 0) AS smoke_hours_observed,
    count_if(metric = 'wind_speed_ms' AND value_count > 0) AS wind_hours_observed
  FROM {SILVER}.bioguardia_telemetry__readings_zone_hour
  WHERE {{hours}} AND (
    (device_type = 'smoke_heat' AND metric IN ('smoke_ppm', 'temp_c'))
    OR (device_type = 'weather' AND metric = 'wind_speed_ms'))
  GROUP BY 1, 2
),
hotspots AS (
  SELECT zone_id, _event_day AS event_day, count(*) AS hotspot_count,
    cast(sum(frp_mw) AS double) AS hotspot_frp_mw
  FROM {SILVER}.bioguardia_ops__fire_hotspots
  WHERE zone_id IS NOT NULL AND {{days}}
  GROUP BY 1, 2
),
joined AS (
  SELECT zone_id, event_day, g.smoke_ppm_max, g.heat_c_max,
    coalesce(g.smoke_alert_hours, 0) AS smoke_alert_hours, g.wind_speed_ms_peak_hour,
    coalesce(s.hotspot_count, 0) AS hotspot_count, s.hotspot_frp_mw,
    coalesce(g.smoke_hours_observed, 0) AS smoke_hours_observed,
    coalesce(g.wind_hours_observed, 0) AS wind_hours_observed,
    coalesce(g.smoke_ppm_max >= 100, false) AS smoke_signal,
    coalesce(g.heat_c_max >= 35, false) AS heat_signal,
    coalesce(s.hotspot_count > 0, false) AS hotspot_signal
  FROM ground g FULL JOIN hotspots s USING (zone_id, event_day)
),
flagged AS (
  SELECT *, coalesce(wind_speed_ms_peak_hour >= 8, false)
    AND (smoke_signal OR heat_signal OR hotspot_signal) AS wind_signal
  FROM joined
),
counted AS (
  SELECT *, if(smoke_signal, 1, 0) + if(heat_signal, 1, 0)
    + if(hotspot_signal, 1, 0) + if(wind_signal, 1, 0) AS fire_signals
  FROM flagged
)
SELECT *,
  CASE WHEN zone_id = 'unknown' THEN NULL WHEN fire_signals = 0 THEN 'low'
    WHEN fire_signals = 1 THEN 'moderate' WHEN fire_signals = 2 THEN 'high'
    WHEN fire_signals = 3 THEN 'very_high' ELSE 'extreme' END AS fire_risk_level
FROM counted
"""

MARTS = {
    "gauge_hours": GAUGE_HOURS,
    "soil_drought": SOIL_DROUGHT,
    "zone_fire_risk": ZONE_FIRE_RISK,
}


def select(mart: str, first: date, last: date) -> str:
    """The mart's rows for the local days ``first`` to ``last``, both included."""
    low, high = (
        datetime.combine(day, time(), LOCAL).astimezone(UTC).strftime("%F %T UTC")
        for day in (first, last + timedelta(days=1))
    )
    return MARTS[mart].format(
        hours=f"event_hour >= TIMESTAMP '{low}' AND event_hour < TIMESTAMP '{high}'",
        days=f"_event_day BETWEEN DATE '{first}' AND DATE '{last}'",
    )


# -- the projection ------------------------------------------------------------


@dataclass(frozen=True)
class Round:
    """Seconds of the three marts together, over all days and over half."""

    all_days: float
    half: float


def project(one: Round, days: int, half: int, scale: float) -> float | None:
    """Seconds for one year at scale 1; None when more days cost no more."""
    per_day = (one.all_days - one.half) / (days - half)
    if per_day <= 0:
        return None
    return one.half + per_day * (YEAR_DAYS / scale - half)


def mode(projections: list[float | None], busy: bool = False) -> tuple[str, str]:
    """The build mode and why."""
    if not projections:
        return "incremental", "nothing was measured"
    if busy:
        return "incremental", "not reliable: the machine was busy"
    known = [p for p in projections if p is not None]
    if len(known) < len(projections):
        return "incremental", "a round did not grow with the days: noise"
    if min(known) > LIMIT_SECONDS:
        return "incremental", "every round is over 60 s"
    if max(known) > LIMIT_SECONDS:
        return "incremental", "rounds fall on both sides of 60 s"
    if max(known) > LIMIT_SECONDS * (1 - CLOSE):
        return "incremental", "a round is close to 60 s"
    return "whole", "every round is at or below 48 s"


# -- the machine ---------------------------------------------------------------


def load() -> float:
    """The one-minute load average."""
    return os.getloadavg()[0]


def quiet_limit() -> float:
    """Half the cores: above it, other jobs take part of the machine."""
    return (os.cpu_count() or 1) / 2


def wait_for_quiet(seconds: float) -> float:
    """The load once it is quiet, or after ``seconds``."""
    until = clock.monotonic() + seconds
    while (now := load()) > quiet_limit() and clock.monotonic() < until:
        clock.sleep(5)
    return now


# -- Trino ---------------------------------------------------------------------


@dataclass(frozen=True)
class Built:
    seconds: float
    rows: int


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


def build(first: date, ranges: dict[int, date]) -> dict[int, dict[str, Built]]:
    """Builds each mart whole for each range, one after the other, in one CLI
    call: per range and mart, Trino's seconds and the rows."""
    run = f"odp203-{uuid.uuid4().hex}"
    sent = []
    for size, last in ranges.items():
        for mart in MARTS:
            table, tag = f"{SCHEMA}.{mart}", f"{run}/{mart}/{size}/"
            sent += [
                f"CREATE TABLE {table} AS /* {tag} */ {select(mart, first, last)}",
                f"SELECT 'rows', '{mart}', '{size}', count(*) FROM {table}",
                f"DROP TABLE {table}",
            ]
    sent.append(
        "SELECT 'ms', split_part(query, '/', 3), split_part(query, '/', 4),"
        " date_diff('millisecond', started, \"end\") FROM system.runtime.queries"
        f" WHERE query LIKE 'CREATE TABLE%{run}%' AND state = 'FINISHED'"
    )
    found: dict[tuple[str, str, str], int] = {}
    for line in trino(";\n".join(sent)):
        if line[0] not in ("rows", "ms"):  # the CLI's own "CREATE TABLE: 9 rows"
            continue
        kind, mart, size, value = line
        if (kind, mart, size) in found:
            raise SystemExit(f"{mart}, {size} days: two {kind} values")
        found[kind, mart, size] = int(value)
    try:
        return {
            size: {
                mart: Built(
                    found["ms", mart, str(size)] / 1000, found["rows", mart, str(size)]
                )
                for mart in MARTS
            }
            for size in ranges
        }
    except KeyError as missing:
        raise SystemExit(f"Trino gave no {missing} for a build") from None


def drop() -> None:
    for mart in MARTS:
        trino(f"DROP TABLE IF EXISTS {SCHEMA}.{mart}")
    trino(f"DROP SCHEMA IF EXISTS {SCHEMA}")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="odp_203_build_mode")
    parser.add_argument("--from", dest="first", type=date.fromisoformat, required=True)
    parser.add_argument("--to", dest="last", type=date.fromisoformat, required=True)
    parser.add_argument("--rounds", type=int, default=5)
    args = parser.parse_args(argv)
    scale = float(os.environ["ODP_BIOGUARDIA_SCALE"])
    days = (args.last - args.first).days + 1
    half = days // 2
    if half < 1 or args.rounds < 1 or not 0 < scale <= 1:
        parser.error("needs two days or more, one round or more, a scale up to 1")
    ranges = {days: args.last, half: args.first + timedelta(days=half - 1)}
    print(f"{days} and {half} local days from {args.first}, scale {scale}")

    location = f"s3a://{os.environ['ODP_WAREHOUSE_BUCKET']}/odp203_build_mode"
    drop()
    trino(f"CREATE SCHEMA {SCHEMA} WITH (location = '{location}')")
    rounds: list[Round] = []
    busy = False
    try:
        print(f"load {load():.1f} at the start; busy is above {quiet_limit():.0f}")
        before = wait_for_quiet(QUIET_WAIT_SECONDS)
        for n in range(args.rounds + 1):
            total = {}
            name = f"round {n}" if n else "warm-up"
            for size, took in build(args.first, ranges).items():
                empty = [m for m, one in took.items() if one.rows == 0]
                if empty:
                    raise SystemExit(f"no rows in {', '.join(empty)}")
                total[size] = sum(one.seconds for one in took.values())
                detail = ", ".join(
                    f"{m} {one.seconds:.2f} s {one.rows}" for m, one in took.items()
                )
                print(f"{name}, {size} days: {total[size]:.2f} s ({detail} rows)")
            after = load()
            # Once a round was busy the result is settled: no more waiting.
            settled = after if busy else wait_for_quiet(SETTLE_SECONDS)
            print(
                f"{name}: load {before:.1f} before, {after:.1f} right after,"
                f" {settled:.1f} settled"
            )
            if n:  # the warm-up fills Trino's caches and is not counted
                busy = busy or max(before, settled) > quiet_limit()
                rounds.append(Round(total[days], total[half]))
            before = settled
    finally:
        drop()

    projections = [project(one, days, half, scale) for one in rounds]
    shown = ", ".join("no growth" if p is None else f"{p:.0f} s" for p in projections)
    print(f"projected to {YEAR_DAYS} days at scale 1, per round: {shown}")
    known = [p for p in projections if p is not None]
    if known:
        print(f"median {median(known):.0f} s")
    picked, why = mode(projections, busy)
    print(f"build mode: {picked} ({why})")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

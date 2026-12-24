"""ODP-199 evidence: backfilled days in Bronze and Silver against the simulator.

Per device, UTC day of the event id, stream and quarantine reason, the number
of events, the sum and the weighted sum of their sequence numbers, and the
copies must equal the model's. The three streams are read from Silver and its
quarantine, and alerts also from Bronze, which has no reason. For every day
before the last one, the events in Silver must also equal
``device_daily_counters`` (generated less dropped) in the simulator's day plan,
which the daily export writes.

Prints counts only, never a device or event id. Exit 1 on a difference.

    uv run python scripts/odp_199_backfill_compare.py --start D --end D
    uv run python scripts/odp_199_backfill_compare.py --start D --end D --model-only
"""

from __future__ import annotations

import argparse
import subprocess
import sys
from collections import Counter, defaultdict
from concurrent.futures import ProcessPoolExecutor
from datetime import UTC, date, datetime, timedelta

from open_data_platform.simulators.bioguardia.clock import DAY_SECONDS, utc_midnight
from open_data_platform.simulators.bioguardia.fleet import fleet_for
from open_data_platform.simulators.bioguardia.telemetry import Schedule
from open_data_platform.simulators.bioguardia.world import WorldConfig, build_world
from open_data_platform.streaming import telemetry_silver_rules as r

Key = tuple[str, str, str, str]  # stream, device, day, reason
STREAMS = {"R": "readings", "H": "health", "A": "alerts"}
BRONZE_ALERTS = "B"  # the same alerts, read from Bronze


def model_day(day: date, first: date) -> dict[Key, list[int]]:
    """[events, sum of seq, sum of seq * copies, copies] of one day's messages."""
    schedule = Schedule(fleet_for(build_world(WorldConfig.from_env())))
    start = utc_midnight(day)
    out: dict[Key, list[int]] = defaultdict(lambda: [0, 0, 0, 0])
    early: set[tuple[str, int, str]] = set()
    for lo in range(start, start + DAY_SECONDS, 3600):
        for d in schedule.deliveries(lo, lo + 3600):
            offset = next((o for a, b, o in d.device_day.skew if a <= d.emitted < b), 0)
            reason = r.clock_reason(
                datetime.fromtimestamp(d.emitted + offset, UTC),
                datetime.fromtimestamp(d.at + 1, UTC),
            )
            device = d.device_day.device.device_id
            totals = out[(d.stream, device, f"{d.day:%Y%m%d}", reason or "")]
            # A retransmission counts as an event only when the original was
            # sent before the range began.
            if d.duplicate:
                new = day == first and d.at < start + 10
                new = new and (device, d.seq, d.stream) not in early
            else:
                new = True
                if d.at < start + 10:
                    early.add((device, d.seq, d.stream))
            totals[0] += new
            totals[1] += d.seq * new
            totals[2] += d.seq
            totals[3] += 1
    return dict(out)


def model(days: list[date]) -> dict[Key, list[int]]:
    out: dict[Key, list[int]] = defaultdict(lambda: [0, 0, 0, 0])
    with ProcessPoolExecutor(min(4, len(days))) as pool:
        for part in pool.map(model_day, days, [days[0]] * len(days)):
            for key, values in part.items():
                out[key] = [a + b for a, b in zip(out[key], values, strict=True)]
    return out


def bronze_alerts(expected: dict[Key, list[int]]) -> dict[Key, list[int]]:
    """What Bronze must hold of the model's alerts: every reason together."""
    out: dict[Key, list[int]] = defaultdict(lambda: [0, 0, 0, 0])
    for (mark, device, day, _), values in expected.items():
        if mark == "A":
            key = (BRONZE_ALERTS, device, day, "")
            out[key] = [a + b for a, b in zip(out[key], values, strict=True)]
    return dict(out)


def lake() -> dict[Key, list[int]]:
    ident = "substr(event_id, -16, 8), substr(event_id, 1, length(event_id) - 17)"
    seq = "cast(substr(event_id, -6) AS bigint)"
    selects = []
    for mark in STREAMS:
        for table, reason in (("", "''"), ("_quarantine", "reason")):
            name = r.qualified(f"{STREAMS[mark]}{table}")
            selects.append(
                f"SELECT '{mark}', {ident}, {reason}, count(*), sum({seq}),"
                f" sum({seq} * _copies), sum(_copies) FROM iceberg.{name}"
                " GROUP BY 1, 2, 3, 4"
            )
    selects.append(
        f"SELECT '{BRONZE_ALERTS}', {ident}, '', count(DISTINCT event_id),"
        f" sum(DISTINCT {seq}), sum({seq}), count(*)"
        " FROM iceberg.bronze.bioguardia_telemetry__alerts GROUP BY 1, 2, 3, 4"
    )
    out: dict[Key, list[int]] = {}
    for sql in selects:
        done = subprocess.run(
            [
                *("docker", "compose", "--profile", "lakehouse", "exec", "-T"),
                *("trino", "odp-trino", "--output-format", "TSV", "--execute", sql),
            ],
            check=True,
            capture_output=True,
            text=True,
        )
        for line in done.stdout.splitlines():
            mark, day, device, reason, *numbers = line.split("\t")
            out[(mark, device, day, reason)] = [int(n) for n in numbers]
    return out


def against_counters(found: dict[Key, list[int]], days: list[date]) -> int:
    """Device-days whose events differ from generated less dropped."""
    config = WorldConfig.from_env()
    fleet = fleet_for(build_world(config))
    events: Counter[tuple[str, str]] = Counter()
    for (mark, device, day, _), values in found.items():
        if mark != BRONZE_ALERTS:
            events[(device, day)] += values[0]
    differing = checked = 0
    for day in days:
        plan = fleet.plan(day)
        for device_day in plan.devices:
            *generated, dropped, _ = plan.counters(
                device_day, config.buffer_hours * 3600
            )
            landed = events[(device_day.device.device_id, f"{day:%Y%m%d}")]
            checked += 1
            differing += landed != sum(generated) - dropped
    print(f"device-days against the counters: {checked:,}, differing {differing}")
    return differing if checked else 1


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--start", type=date.fromisoformat, required=True)
    parser.add_argument("--end", type=date.fromisoformat, required=True)
    parser.add_argument("--model-only", action="store_true")
    args = parser.parse_args()
    span = (args.end - args.start).days
    days = [args.start + timedelta(days=n) for n in range(span + 1)]
    expected = model(days)
    found = expected if args.model_only else lake()
    reasons: Counter[str] = Counter()
    for (mark, _, _, reason), values in expected.items():
        reasons[f"{STREAMS[mark]} {reason or 'accepted'}"] += values[0]
    for name, events in sorted(reasons.items()):
        print(f"model {name}: {events:,} events")
    expected.update(bronze_alerts(expected))
    differing = sum(
        expected.get(key) != found.get(key) for key in expected.keys() | found.keys()
    )
    silver = [v for k, v in found.items() if k[0] != BRONZE_ALERTS]
    copies = sum(v[3] - v[0] for v in silver)
    print(
        f"groups compared: {len(expected):,}, differing {differing};"
        f" {sum(v[0] for v in silver):,} events, {copies:,} extra copies"
    )
    # The first day lacks nothing of its own; the last waits for later uploads.
    return 1 if differing + against_counters(found, days[:-1]) else 0


if __name__ == "__main__":
    sys.exit(main())

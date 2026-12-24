"""ODP-102 evidence: the wildfire marts against the generator's own fires.

The generator knows its fires (zone, start, end); the pipeline never does. For
the landed ops drops and the telemetry that reached them, this script models
the first ground alert, satellite hotspot and incident report of each fire, and
the number of each. ``mart_bioguardia_fire_detection`` must hold exactly one
row for each fire with a signal, with those times and counts, and no other row.

It also reports two things that pass or fail nothing: the zone-days outside
every fire that cross a smoke or heat limit, with the highest value seen on a
quiet zone-day (Filipe, 2026-12-23), and the risk level of the zone-days with
a fire.

    uv run python scripts/odp_102_fires_compare.py --drops 2026-11-26:1,2026-11-27:2
    uv run python scripts/odp_102_fires_compare.py --drops ... --model-only

``--drops`` names the landed version in force of each day; a day left out is a
drop that did not land. ``--telemetry-to`` is the last UTC day whose messages
were sent (default: two days after the last drop). Prints days, field names and
counts, never a zone or a row. Exit 1 on a difference.
"""

from __future__ import annotations

import argparse
import subprocess
from collections import Counter, defaultdict
from collections.abc import Iterator
from dataclasses import dataclass, field, replace
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

from open_data_platform.simulators.bioguardia.catalog import OPS_CATALOG
from open_data_platform.simulators.bioguardia.clock import (
    DAY_SECONDS,
    local_midnight,
    utc_midnight,
)
from open_data_platform.simulators.bioguardia.context import DayContext
from open_data_platform.simulators.bioguardia.fleet import (
    ALERTS,
    DayPlan,
    Fleet,
    fleet_for,
)
from open_data_platform.simulators.bioguardia.telemetry import Schedule
from open_data_platform.simulators.bioguardia.world import (
    World,
    WorldConfig,
    build_world,
)
from open_data_platform.streaming.telemetry_silver_rules import clock_reason

ROOT = Path(__file__).resolve().parents[1]
FIRE_ALERTS = ("smoke_alarm", "heat_spike")
KINDS = ("alert", "hotspot", "report")
LATEST_REPORT = 6 * 3600  # a report comes at most 6 h after the start
LATEST_ALERT = 1200  # an alarm comes at most 20 min after the start
SPECS = {spec.name: spec for spec in OPS_CATALOG}
Drops = dict[date, int]
# zone, then first time and count of each kind
Expected = tuple[str, tuple[int | None, ...], tuple[int, ...]]


@dataclass
class Fire:
    zone: str
    start: int
    end: int
    times: dict[str, list[int]] = field(
        default_factory=lambda: {kind: [] for kind in KINDS}
    )

    def expected(self) -> Expected:
        return (
            self.zone,
            tuple(min(self.times[k], default=None) for k in KINDS),
            tuple(len(self.times[k]) for k in KINDS),
        )


class SmokeAlerts(Schedule):
    """The gateway's schedule with the smoke sensors' alerts alone: the other
    streams do not change when an alert is delivered, and take minutes a day."""

    def __init__(self, fleet: Fleet) -> None:
        super().__init__(fleet)
        self._alerts_only: dict[date, DayPlan] = {}

    def plan(self, day: date) -> DayPlan:
        if day not in self._alerts_only:
            plan = super().plan(day)
            self._alerts_only[day] = replace(
                plan,
                devices=[
                    replace(d, readings=[], health=[])
                    for d in plan.devices
                    if d.device.slot.kind.name == "smoke_heat"
                ],
            )
        return self._alerts_only[day]


def epoch(text: str) -> int | None:
    try:
        return int(datetime.fromisoformat(text).timestamp())
    except ValueError:  # a planted defect
        return None


def drop_rows(world: World, table: str, drops: Drops) -> Iterator[dict[str, str]]:
    spec = SPECS[table]
    names = [column.name for column in spec.columns]
    for day, version in sorted(drops.items()):
        for row in spec.rows(DayContext(world, day, version)):
            yield dict(zip(names, row, strict=False))


def alerts(world: World, first: date, last: date) -> Iterator[tuple[str, int]]:
    """(zone, event time) of each fire alert that telemetry Silver accepts."""
    schedule = SmokeAlerts(fleet_for(world))
    seen: set[str] = set()
    for offset in range((last - first).days + 1):
        start = utc_midnight(first + timedelta(days=offset))
        for d in schedule.deliveries(start, start + DAY_SECONDS):
            alert = d.device_day.alerts[d.seq] if d.stream == ALERTS else None
            if alert is None or alert.alert_type not in FIRE_ALERTS:
                continue
            shift = next((o for a, b, o in d.device_day.skew if a <= d.emitted < b), 0)
            at = d.emitted + shift
            late = clock_reason(
                datetime.fromtimestamp(at, UTC), datetime.fromtimestamp(d.at + 1, UTC)
            )
            if late is None and d.event_id not in seen:
                seen.add(d.event_id)
                yield world.zones[d.device_day.zone].zone_id, at


def hotspots(world: World, drops: Drops) -> Iterator[tuple[str, int]]:
    seen: set[str] = set()
    for row in drop_rows(world, "fire_hotspots", drops):
        at = epoch(row["detected_at"])
        if row["zone_id"] and at is not None and row["hotspot_id"] not in seen:
            seen.add(row["hotspot_id"])
            yield row["zone_id"], at


def reports(world: World, drops: Drops) -> Iterator[tuple[str, int]]:
    """Wildfire incidents in their last landed state, less the deleted ones."""
    last: dict[str, tuple[str, str, str]] = {}
    for row in drop_rows(world, "incidents", drops):
        last[row["incident_id"]] = (
            row["incident_type"],
            row["zone_id"],
            row["reported_at"],
        )
    for row in drop_rows(world, "deleted_records", drops):
        if row["table_name"] == "incidents":
            last.pop(row["record_id"], None)
    for kind, zone, reported_at in last.values():
        at = epoch(reported_at)
        if kind == "wildfire" and zone and at is not None:
            yield zone, at


def model(
    world: World, drops: Drops, telemetry_to: date | None = None
) -> tuple[list[Fire], int]:
    """The fires of the reported days, and the signals no fire explains."""
    first, last = min(drops), max(drops)
    lo, hi = local_midnight(first), local_midnight(last) + DAY_SECONDS
    by_zone: dict[str, list[Fire]] = defaultdict(list)
    fleet = fleet_for(world)
    for offset in range(-1, (last - first).days + 2):
        for event in fleet.fires(first + timedelta(days=offset)):
            zone = world.zones[event.zone].zone_id
            by_zone[zone].append(Fire(zone, event.start, event.end))
    strays = 0
    signals = {
        "alert": alerts(world, first, telemetry_to or last + timedelta(days=2)),
        "hotspot": hotspots(world, drops),
        "report": reports(world, drops),
    }
    for kind, found in signals.items():
        for zone, at in found:
            if not lo <= at < hi:
                continue
            fire = next(
                (
                    f
                    for f in by_zone[zone]
                    if f.start
                    <= at
                    <= {
                        "alert": f.start + LATEST_ALERT,
                        "hotspot": f.end,
                        "report": f.start + LATEST_REPORT,
                    }[kind]
                ),
                None,
            )
            if fire is None:
                strays += 1
            else:
                fire.times[kind].append(at)
    return [f for fires in by_zone.values() for f in fires], strays


def trino(sql: str) -> list[list[str]]:
    command = "docker compose --profile lakehouse exec -T trino odp-trino"
    out = subprocess.run(
        [*command.split(), "--output-format", "TSV", "--execute", sql],
        cwd=ROOT,
        check=True,
        capture_output=True,
        text=True,
    ).stdout
    return [line.split("\t") for line in out.splitlines() if line]


def mart_fires() -> list[Expected]:
    times = ", ".join(
        f"coalesce(cast(cast(floor(to_unixtime(first_{k}_at)) AS bigint)"
        " AS varchar), '')"
        for k in KINDS
    )
    counts = ", ".join(f"{k}_count" for k in KINDS)
    return [
        (
            row[0],
            tuple(int(v) if v else None for v in row[1:4]),
            tuple(int(v) for v in row[4:7]),
        )
        for row in trino(
            f"SELECT zone_id, {times}, {counts} "
            "FROM iceberg.bioguardia_wildfire.mart_bioguardia_fire_detection"
        )
    ]


def day_of(fire: Expected) -> str:
    """The local day of a fire's first signal."""
    first = min(t for t in fire[1] if t is not None)
    return f"{datetime.fromtimestamp(first - 3 * 3600, UTC):%Y-%m-%d}"


def differences(expected: list[Expected], found: list[Expected]) -> list[str]:
    """One line per difference: the day and the fields, never the zone."""
    left, right = Counter(expected), Counter(found)
    missing = sorted((left - right).elements(), key=repr)
    extra = sorted((right - left).elements(), key=repr)
    out: list[str] = []
    for fire in missing:
        twin = next((e for e in extra if e[0] == fire[0]), None)
        if twin is None:
            out.append(f"{day_of(fire)}: a generated fire has no row")
            continue
        extra.remove(twin)
        fields = [
            f"first_{k}_at" for i, k in enumerate(KINDS) if fire[1][i] != twin[1][i]
        ]
        fields += [
            f"{k}_count" for i, k in enumerate(KINDS) if fire[2][i] != twin[2][i]
        ]
        out.append(f"{day_of(fire)}: a fire differs in {', '.join(fields)}")
    return out + [f"{day_of(e)}: a row with no generated fire" for e in extra]


def report_zone_days(fires: list[Fire]) -> None:
    """Zone-days with and without a generated fire, from the risk mart."""
    burning = {
        (f.zone, f"{datetime.fromtimestamp(t - 3 * 3600, UTC):%Y-%m-%d}")
        for f in fires
        for t in range(f.start, f.end + 3600, 3600)
    }
    quiet = crossing = 0
    peaks = {"smoke": 0.0, "heat": 0.0}
    levels: Counter[str] = Counter()
    for zone, day, smoke, heat, signal, level in trino(
        "SELECT zone_id, cast(event_day AS varchar), "
        "coalesce(cast(smoke_ppm_max AS varchar), ''), "
        "coalesce(cast(heat_c_max AS varchar), ''), "
        "cast(coalesce(smoke_signal, false) OR coalesce(heat_signal, false)"
        " AS varchar), coalesce(fire_risk_level, 'none') "
        "FROM iceberg.bioguardia_wildfire.mart_bioguardia_zone_fire_risk"
    ):
        if (zone, day) in burning:
            levels[level] += 1
            continue
        quiet += 1
        crossing += signal == "true"
        peaks["smoke"] = max(peaks["smoke"], float(smoke or 0))
        peaks["heat"] = max(peaks["heat"], float(heat or 0))
    print(f"quiet zone-days {quiet}, over the smoke or heat limit {crossing}")
    print(f"quiet peaks: smoke {peaks['smoke']:.1f} ppm, heat {peaks['heat']:.1f} C")
    print("zone-days with a fire, by level: " + (str(dict(sorted(levels.items())))))


def parse_drops(text: str) -> Drops:
    pairs = (item.split(":") for item in text.split(","))
    return {date.fromisoformat(day): int(version) for day, version in pairs}


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--drops", required=True, type=parse_drops)
    parser.add_argument("--telemetry-to", type=date.fromisoformat)
    parser.add_argument("--model-only", action="store_true")
    args = parser.parse_args()
    world = build_world(WorldConfig.from_env())
    fires, strays = model(world, args.drops, args.telemetry_to)
    expected = [f.expected() for f in fires if any(f.times.values())]
    shapes = Counter(
        "+".join(k for k, n in zip(KINDS, e[2], strict=True) if n) for e in expected
    )
    print(
        f"generated fires with a signal {len(expected)}: {dict(sorted(shapes.items()))}"
    )
    print(f"signals outside every fire {strays}")
    if args.model_only:
        return 0
    found = mart_fires()
    print(f"mart rows {len(found)}")
    problems = differences(expected, found)
    if not expected:
        problems.append("no generated fire to compare")
    for line in problems:
        print(f"DIFFERENT {line}")
    report_zone_days(fires)
    return int(bool(problems))


if __name__ == "__main__":
    raise SystemExit(main())

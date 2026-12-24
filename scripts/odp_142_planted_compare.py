"""ODP-142 evidence: one compared UTC day of R2 against what was planted.

Run by scripts/odp_142_stream_check.sh with the stack's environment loaded.
Three references, none of which the pipeline reads:

- the simulator: per device, the events the day generated and the ones the
  device dropped; and, for each gateway restart in Bronze, the events the
  producer skipped, recomputed from its last checkpoint and restart time;
- Bronze, counted again without Silver: distinct event ids and records per
  device and stream;
- the day's planted list in the evaluation bucket: outages, skewed clocks and
  chattering devices.

Checks: every per-device count, missing total and cause equals its reference;
no unexplained loss; every planted device has its finding, and every such
finding was planted (a reading burst may also be a sensor in a planted fire
zone); extra copies and wrong clocks equal Bronze's; and no class is empty that
day. Prints counts only: no device id, no event id.
Exit 1 when a check fails.
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
from collections import Counter
from collections.abc import Iterable
from datetime import UTC, date, datetime
from itertools import pairwise
from pathlib import Path

from open_data_platform.object_storage import client_from_env
from open_data_platform.simulators.bioguardia import telemetry
from open_data_platform.simulators.bioguardia.world import WorldConfig, build_world
from open_data_platform.streaming.telemetry_silver_rules import (
    AHEAD_LIMIT,
    BEHIND_LIMIT,
)

ROOT = Path(__file__).resolve().parents[1]
R = "iceberg.bioguardia_reconciliation"
STREAMS = {"readings": "R", "health": "H", "alerts": "A"}
FAILED: list[str] = []


def trino(sql: str) -> list[list[str]]:
    out = subprocess.run(
        [
            *("docker", "compose", "--profile", "lakehouse", "exec", "-T", "trino"),
            *("odp-trino", "--output-format", "TSV", "--execute", sql),
        ],
        cwd=ROOT,
        check=True,
        capture_output=True,
        text=True,
    ).stdout
    return [line.split("\t") for line in out.splitlines() if line]


def check(name: str, ok: bool, note: str = "") -> None:
    print(f"{'PASS' if ok else 'FAIL'} {name}{': ' + note if note else ''}", flush=True)
    if not ok:
        FAILED.append(name)


def differing(left: dict, right: dict) -> int:
    return sum(
        1 for key in left.keys() | right.keys() if left.get(key) != right.get(key)
    )


def epoch(stamp: str) -> int:
    return int(datetime.fromisoformat(stamp.replace("Z", "+00:00")).timestamp())


def restarts() -> list[tuple[int, int]]:
    """(last checkpoint, restart) of each gateway restart record in Bronze."""
    rows = trino(
        "SELECT DISTINCT json_extract_scalar(p, '$.last_checkpoint'),"
        " json_extract_scalar(p, '$.restart_at') FROM (SELECT"
        " json_parse(from_utf8(payload)) AS p"
        " FROM iceberg.bronze.bioguardia_telemetry__gateway)"
        " WHERE json_extract_scalar(p, '$.record_type') = 'restart' ORDER BY 2"
    )
    return [(epoch(a), epoch(b)) for a, b in rows]


def model(day: date, stops: Iterable[tuple[int, int]]):
    """Per device: generated per stream, dropped, outage seconds, skipped."""
    config = WorldConfig.from_env(os.environ)
    schedule = telemetry.Schedule(telemetry.fleet_for(build_world(config)))
    plan = schedule.plan(day)
    generated: dict[str, tuple[int, int, int]] = {}
    dropped: dict[str, int] = {}
    outage: dict[str, int] = {}
    zone: dict[str, int] = {}
    for device_day in plan.devices:
        device = device_day.device.device_id
        r, h, a, lost, seconds = plan.counters(device_day, schedule.buffer)
        generated[device] = (r, h, a)
        dropped[device] = lost
        outage[device] = seconds
        zone[device] = device_day.zone
    skipped: set[str] = set()
    for checkpoint, restart in stops:
        cut = restart - schedule.buffer
        lo = checkpoint
        while lo < restart:
            hi = min(restart, lo - lo % 3600 + 3600)
            # Only stops that can hold events of the day: an upload arrives
            # at most the buffer after its event.
            if hi > plan.start and lo < plan.end + schedule.buffer + 3600:
                skipped.update(
                    d.event_id
                    for d in schedule.deliveries(lo, hi)
                    if d.day == day and d.emitted < cut and not d.duplicate
                )
            lo = hi
    fires = {f.zone for f in plan.fires}
    return generated, dropped, outage, zone, fires, skipped


def per_device(events: Iterable[str]) -> Counter:
    return Counter(event.rsplit("-", 2)[0] for event in events)


def sent_after_checkpoint(stops: Iterable[tuple[int, int]]) -> set[str]:
    """Event ids that landed around each stop's last checkpoint.

    The producer saves its checkpoint every 5 seconds. What it sent between
    the last one and the stop landed, and after a stop longer than the device
    buffer the restart also counts it as skipped.
    """
    found: set[str] = set()
    ordered = sorted(stops)
    windows = [(checkpoint - 30, checkpoint + 60) for checkpoint, _ in ordered]
    # A stop that repeats the last checkpoint: the first replay may have sent
    # events that the second one, with a later cut, counted as skipped.
    windows += [
        (first[1] - 30, second[1] + 60)
        for first, second in pairwise(ordered)
        if first[0] == second[0]
    ]
    for low, high in windows:
        for stream in STREAMS:
            found.update(
                row[0]
                for row in trino(
                    "SELECT DISTINCT event_id FROM"
                    f" iceberg.bronze.bioguardia_telemetry__{stream} WHERE kafka_ts"
                    f" BETWEEN from_unixtime({low}) AND from_unixtime({high})"
                )
            )
    return found


def wrong_clocks(day: date) -> dict[str, int]:
    """Per device, the readings and health of the day whose first copy in
    Bronze has a clock outside Silver's window around the gateway's."""
    ahead = int(AHEAD_LIMIT.total_seconds())
    behind = int(BEHIND_LIMIT.total_seconds())
    out: dict[str, int] = {}
    for stream in ("readings", "health"):
        mark = f"-{day:%Y%m%d}-{STREAMS[stream]}"
        for device, events in trino(
            f"SELECT split_part(event_id, '{mark}', 1), count(*) FROM ("
            " SELECT event_id, min_by(to_unixtime(event_time), kafka_ts) AS clock,"
            " min_by(to_unixtime(from_iso8601_timestamp(json_extract_scalar("
            "json_parse(from_utf8(payload)), '$.gateway_time'))), kafka_ts) AS sent"
            f" FROM iceberg.bronze.bioguardia_telemetry__{stream}"
            f" WHERE event_id LIKE '%{mark}%' GROUP BY event_id)"
            f" WHERE clock > sent + {ahead} OR clock < sent - {behind} GROUP BY 1"
        ):
            out[device] = out.get(device, 0) + int(events)
    return out


def bronze(day: date) -> dict[tuple[str, str], tuple[int, int]]:
    """Distinct events and records per device and stream, from Bronze."""
    out: dict[tuple[str, str], tuple[int, int]] = {}
    for stream, letter in STREAMS.items():
        mark = f"-{day:%Y%m%d}-{letter}"
        for device, events, records in trino(
            f"SELECT split_part(event_id, '{mark}', 1), count(DISTINCT event_id),"
            f" count(*) FROM iceberg.bronze.bioguardia_telemetry__{stream}"
            f" WHERE event_id LIKE '%{mark}%' GROUP BY 1"
        ):
            out[(device, stream)] = (int(events), int(records))
    return out


def planted(day: date) -> dict:
    client = client_from_env(os.environ)
    bucket = os.environ.get("ODP_EVALUATION_BUCKET", "odp-evaluation")
    key = f"bioguardia_telemetry/utc_date={day.isoformat()}/planted.json"
    return json.loads(client.get_object(Bucket=bucket, Key=key)["Body"].read())


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--day", required=True, type=date.fromisoformat)
    day = parser.parse_args().day

    names = (
        "device_id day_status readings_generated health_generated alerts_generated"
        " readings_landed health_landed alerts_landed readings_copies health_copies"
        " alerts_copies missing_events device_dropped gateway_skipped unexplained"
        " explained_above_missing clock_skew_events outage_seconds"
    ).split()
    rows = {
        row[0]: dict(zip(names[1:], row[1:], strict=True))
        for row in trino(
            f"SELECT {', '.join(names)} FROM {R}.mart_bioguardia_stream_completeness"
            f" WHERE utc_date = DATE '{day.isoformat()}'"
        )
    }
    status = Counter(r["day_status"] for r in rows.values())
    check("the day is compared", set(status) == {"compared"}, str(dict(status)))
    if set(status) != {"compared"}:
        return 1
    n = {
        device: {k: int(v) for k, v in r.items() if k != "day_status"}
        for device, r in rows.items()
    }

    def column(name: str) -> dict[str, int]:
        return {device: r[name] for device, r in n.items()}

    stops = restarts()
    generated, dropped, outage, zone, fires, skipped = model(day, stops)
    landed = {
        device: tuple(r[f"{s}_landed"] for s in STREAMS) for device, r in n.items()
    }
    source = {
        device: tuple(r[f"{s}_generated"] for s in STREAMS) for device, r in n.items()
    }
    check(
        "generated counts equal the simulator's",
        differing(source, generated) == 0,
        f"{len(source)} devices, {sum(map(sum, source.values())):,} events",
    )

    held = bronze(day)
    r2 = {
        (device, s): (r[f"{s}_landed"], r[f"{s}_landed"] + r[f"{s}_copies"])
        for device, r in n.items()
        for s in STREAMS
        if r[f"{s}_landed"]
    }
    check(
        "landed events and copies equal Bronze's",
        differing(r2, held) == 0,
        f"{len(held)} device streams, {sum(v[0] for v in held.values()):,} events,"
        f" {sum(b - a for a, b in held.values()):,} copies",
    )

    missing = {d: sum(generated[d]) - sum(landed.get(d, (0, 0, 0))) for d in generated}
    check(
        "missing events equal generated less landed",
        differing(column("missing_events"), missing) == 0,
        f"{sum(missing.values()):,} events on {sum(1 for v in missing.values() if v)}"
        " devices",
    )
    check(
        "dropped events equal the simulator's",
        differing(column("device_dropped"), dropped) == 0,
        f"{sum(dropped.values()):,} on {sum(1 for v in dropped.values() if v)} devices",
    )
    twice = skipped & sent_after_checkpoint(stops)
    lost, both = per_device(skipped - twice), per_device(twice)
    check(
        "skipped events equal the ones recomputed from the restarts",
        differing(column("gateway_skipped"), {d: lost[d] for d in generated}) == 0,
        f"{sum(lost.values()):,} on {len(lost)} devices, {len(stops)} restarts",
    )
    check(
        "the excess equals the events that landed and were reported skipped",
        differing(column("explained_above_missing"), {d: both[d] for d in generated})
        == 0,
        f"{sum(both.values()):,} on {len(both)} devices",
    )
    total = sum(column("unexplained").values())
    check("unexplained is 0", total == 0, f"{total}")

    found: dict[str, set[str]] = {}
    duplicates: dict[str, int] = {}
    for reason, key, records in trino(
        "SELECT reason, business_key, records"
        f" FROM {R}.fct_bioguardia_stream_findings"
        f" WHERE utc_date = DATE '{day.isoformat()}'"
    ):
        # business_key: device/date, or date/stream for a stream's finding.
        head, tail = key.rsplit("/", 1)
        found.setdefault(reason, set()).add(head)
        if reason == "duplicate_events":
            duplicates[tail] = int(records)
    print("findings", {k: len(v) for k, v in sorted(found.items())}, flush=True)

    lists = planted(day)
    out = {o["device_id"] for o in lists["outages"]}
    # The list also holds outages that ended on the stroke of the day's start.
    offline = {d for d, seconds in outage.items() if seconds}
    reported = found.get("device_dropped", set()) | found.get("device_outage", set())
    check("every planted outage is a finding", offline <= reported, f"{len(offline)}")
    check("every outage finding was planted", reported <= out, f"{len(reported)}")
    lists_dropped: Counter = Counter()
    for o in lists["outages"]:
        lists_dropped[o["device_id"]] = max(
            lists_dropped[o["device_id"]], o["dropped_today"]
        )
    check(
        "planted dropped counts equal device_dropped",
        differing(
            {d: v for d, v in column("device_dropped").items() if v},
            {d: v for d, v in lists_dropped.items() if v},
        )
        == 0,
    )

    skewed = {x["device_id"] for x in lists["clock_skew_devices"]}
    seen = found.get("clock_skew", set())
    # A planted device can lack one for a reason: nothing of its window
    # landed, or a fast clock arrived in a late replay (ODP-191). Then this
    # fails, and the day does not prove the class.
    check(
        "the clock_skew findings are the planted devices",
        seen == skewed,
        f"planted {len(skewed)}, found {len(seen & skewed)}, other"
        f" {len(seen - skewed)}",
    )
    wrong = wrong_clocks(day)
    check(
        "clock_skew events equal the wrong clocks in Bronze",
        differing({d: v for d, v in column("clock_skew_events").items() if v}, wrong)
        == 0,
        f"{sum(wrong.values()):,} events",
    )

    copies = {
        s: sum(records - events for (_, x), (events, records) in held.items() if x == s)
        for s in STREAMS
    }
    check(
        "duplicate_events findings equal Bronze's extra copies",
        duplicates == {s: v for s, v in copies.items() if v},
        ", ".join(f"{s} {v:,}" for s, v in copies.items()),
    )

    chatter = {x["device_id"] for x in lists["chattering_devices"]}
    burst = found.get("reading_burst", set())
    emitted = {d for d in chatter if generated.get(d, (0,))[0]}
    check(
        "every chattering device that emitted is a burst",
        emitted <= burst,
        f"planted {len(chatter)}, emitting {len(emitted)}",
    )
    other = burst - chatter
    check(
        "every other burst is a sensor in a planted fire zone",
        all(zone.get(d) in fires for d in other),
        f"{len(other)}",
    )
    check("no unexplained_loss finding", "unexplained_loss" not in found)
    # An equality between two empty sets proves nothing.
    exercised = {
        "dropped events": sum(dropped.values()),
        "skipped events": sum(lost.values()),
        "extra copies": sum(copies.values()),
        "outages": len(offline),
        "clock skew": len(skewed),
        "chattering": len(emitted),
    }
    empty = [name for name, size in exercised.items() if not size]
    check("the day holds every class", not empty, ", ".join(empty))
    print(f"{day}: {len(FAILED)} checks failed at {datetime.now(UTC):%H:%M}Z")
    return 1 if FAILED else 0


if __name__ == "__main__":
    sys.exit(main())

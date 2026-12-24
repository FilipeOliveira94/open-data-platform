"""Rules of telemetry Silver (ODP-99): skew window, hours, the device diff."""

from __future__ import annotations

import random
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from itertools import pairwise

import pytest

from open_data_platform.lakehouse.silver import drops
from open_data_platform.streaming import telemetry_silver_rules as r
from open_data_platform.streaming.telemetry_silver_rules import (
    LastRun,
    Snapshots,
    Version,
)

T0 = datetime(2026, 12, 20, 0, 0, tzinfo=UTC)


# -- clock-skew window ----------------------------------------------------------


@pytest.mark.parametrize(
    ("event_offset", "expected"),
    [
        (timedelta(seconds=1), None),  # normal: at most 1 s ahead
        (timedelta(minutes=5), None),  # bound, inclusive
        (timedelta(minutes=5, microseconds=1000), r.CLOCK_AHEAD),
        (timedelta(hours=2), r.CLOCK_AHEAD),  # planted: 2 h ahead
        (-timedelta(hours=12), None),  # a device-buffer upload
        (-timedelta(hours=23), None),  # a gateway replay of an upload
        (-timedelta(hours=25), None),  # bound, inclusive
        (-timedelta(hours=25, milliseconds=1), r.CLOCK_BEHIND),
    ],
)
def test_clock_window(event_offset: timedelta, expected: str | None) -> None:
    gateway = datetime(2026, 12, 20, 12, 0, tzinfo=UTC)
    assert r.clock_reason(gateway + event_offset, gateway) == expected


def test_clock_counted_from_2000_is_behind() -> None:
    gateway = datetime(2026, 12, 20, 12, 0, tzinfo=UTC)
    planted = datetime(2000, 1, 1, 4, 0, tzinfo=UTC)
    assert r.clock_reason(planted, gateway) == r.CLOCK_BEHIND


# -- hours and local days ---------------------------------------------------------


def test_local_offset_is_the_drops_offset() -> None:
    assert r.LOCAL_OFFSET == drops.LOCAL_OFFSET
    assert r.LOCAL.utcoffset(None) == timedelta(hours=int(drops.LOCAL_OFFSET[:3]))


def test_a_utc_hour_never_straddles_local_midnight() -> None:
    for n in range(48):
        hour = T0 + n * r.HOUR
        assert r.local_day(hour) == r.local_day(
            hour + r.HOUR - timedelta(microseconds=1)
        )


def test_end_of_local_day_near_midnight() -> None:
    # 02:59 UTC is 23:59 local of the previous day; 03:00 UTC starts a day.
    before = datetime(2026, 12, 20, 2, 59, tzinfo=UTC)
    after = datetime(2026, 12, 20, 3, 0, tzinfo=UTC)
    assert r.local_day(before) == date(2026, 12, 19)
    assert r.end_of_local_day(before) == after
    assert r.end_of_local_day(after) == after + r.DAY


def test_calibrated_matches_the_source_formula() -> None:
    assert r.calibrated(10.0, Decimal("1.5"), Decimal("-2")) == 13.0
    assert r.calibrated(None, Decimal("1"), Decimal("0")) is None
    assert r.calibrated(1.0, None, Decimal("0")) is None


def test_watermark_never_moves_back() -> None:
    gw = datetime(2026, 12, 20, 12, tzinfo=UTC)
    assert r.next_watermark(None, gw) == gw - r.BUFFER
    assert r.next_watermark(gw, gw) == gw
    assert r.next_watermark(gw, None) == gw
    assert r.next_watermark(None, None) is None


# -- device diff: case tests --------------------------------------------------------


def _v(start: int, end: int | None, gain="1.0", offset="0", zone="Z1") -> Version:
    """A version from hour ``start`` to ``end`` after T0."""
    return Version(
        T0 + start * r.HOUR,
        None if end is None else T0 + end * r.HOUR,
        None if gain is None else Decimal(gain),
        None if offset is None else Decimal(offset),
        zone,
    )


HELD = [T0 + n * r.HOUR for n in range(96)]


def _hours(*numbers: int) -> set[datetime]:
    return {T0 + n * r.HOUR for n in numbers}


def test_equal_histories_touch_nothing() -> None:
    old = [_v(0, 10), _v(10, None, gain="1.1")]
    assert r.changed_hours(old, list(old), HELD) == set()


def test_a_new_calibration_touches_only_hours_after_it() -> None:
    old = [_v(0, None)]
    new = [_v(0, 30), _v(30, None, gain="1.2")]
    assert r.changed_hours(old, new, HELD) == _hours(*range(30, 96))


def test_a_late_calibration_inside_an_hour_touches_that_hour() -> None:
    old = [_v(0, None)]
    split = T0 + 30 * r.HOUR + timedelta(minutes=20)
    new = [
        Version(T0, split, Decimal("1.0"), Decimal("0"), "Z1"),
        Version(split, None, Decimal("1.3"), Decimal("0"), "Z1"),
    ]
    assert r.changed_hours(old, new, HELD) == _hours(*range(30, 96))


def test_a_split_with_the_same_values_touches_nothing() -> None:
    old = [_v(0, None)]
    new = [_v(0, 30), _v(30, None)]
    assert r.changed_hours(old, new, HELD) == set()


def test_a_relocation_touches_the_whole_local_day_it_ends() -> None:
    # The device moves at hour 40 (13:00 local on 12-21): the local day
    # 12-21 (hours 27..50) ends in the new zone, and so does every later day.
    old = [_v(0, None)]
    new = [_v(0, 40), _v(40, None, zone="Z2")]
    assert r.changed_hours(old, new, HELD) == _hours(*range(27, 96))


def test_a_move_exactly_at_local_midnight_belongs_to_the_next_day() -> None:
    # Hour 27 is 00:00 local of 12-21: the day 12-20 ends at it, in the old
    # zone (the version ending at the midnight holds the instant before it).
    old = [_v(0, None)]
    new = [_v(0, 27), _v(27, None, zone="Z2")]
    assert r.changed_hours(old, new, HELD) == _hours(*range(27, 96))


def test_first_sight_and_a_closed_life() -> None:
    # A version that holds no local midnight changes no day's zone.
    assert r.changed_hours([], [_v(10, 20)], HELD) == _hours(*range(10, 20))
    # Closing at hour 20 removes the calibration from then on, and every
    # local day from 12-20 (hours 3..26) on now ends without a version.
    assert r.changed_hours([_v(10, None)], [_v(10, 20)], HELD) == _hours(*range(3, 96))


def test_no_held_hours_touch_nothing() -> None:
    assert r.changed_hours([], [_v(0, None)], []) == set()


# -- device diff: property test against a brute-force reading --------------------


STEP = timedelta(minutes=15)
SPAN_STEPS = 4 * 24 * 4  # four days of 15-minute steps
GAINS = (None, "1.0", "1.1")
ZONES = (None, "Z1", "Z2")


def _random_versions(rng: random.Random) -> list[Version]:
    count = rng.choice((0, 1, 1, 2, 3, 4, 6))
    cuts = sorted(rng.sample(range(SPAN_STEPS), k=2 * count))
    versions: list[Version] = []
    previous_end = None
    for i in range(count):
        start, end = cuts[2 * i], cuts[2 * i + 1]
        if previous_end is not None and rng.random() < 0.4:
            start = previous_end  # adjacent to the one before
        versions.append(_version(rng, start, end))
        previous_end = end
    if versions and rng.random() < 0.6:
        last = versions[-1]
        versions[-1] = Version(
            last.valid_from, None, last.gain, last.offset, last.zone_id
        )
    return versions


def _version(rng: random.Random, start: int, end: int | None) -> Version:
    gain = rng.choice(GAINS)
    return Version(
        T0 + start * STEP,
        None if end is None else T0 + end * STEP,
        None if gain is None else Decimal(gain),
        None if gain is None else Decimal(rng.choice(("0", "0.5"))),
        rng.choice(ZONES),
    )


def _edit(rng: random.Random, old: list[Version]) -> list[Version]:
    """A new history the Type 2 writer could produce from ``old``."""
    new = list(old)
    for _ in range(rng.randint(0, 3)):
        kind = rng.choice(("split", "value", "close", "drop", "append", "independent"))
        if kind == "independent":
            return _random_versions(rng)
        if not new:
            new = _random_versions(rng)
            continue
        i = rng.randrange(len(new))
        v = new[i]
        if kind == "split":
            end_step = SPAN_STEPS if v.valid_to is None else (v.valid_to - T0) // STEP
            start_step = (v.valid_from - T0) // STEP
            if end_step - start_step < 2:
                continue
            cut = T0 + rng.randrange(start_step + 1, end_step) * STEP
            other = _version(rng, 0, 0)
            new[i : i + 1] = [
                Version(v.valid_from, cut, v.gain, v.offset, v.zone_id),
                Version(cut, v.valid_to, other.gain, other.offset, other.zone_id),
            ]
        elif kind == "value":
            other = _version(rng, 0, 0)
            new[i] = Version(
                v.valid_from, v.valid_to, other.gain, other.offset, v.zone_id
            )
        elif kind == "close" and v.valid_to is None:
            new[i] = Version(
                v.valid_from, v.valid_from + STEP, v.gain, v.offset, v.zone_id
            )
        elif kind == "drop":
            del new[i]
        elif kind == "append" and new[-1].valid_to is not None:
            tail = (new[-1].valid_to - T0) // STEP
            new.append(_version(rng, tail, None))
    return new


def _brute(old, new, held) -> set[datetime]:
    out = set()
    for hour in held:
        instants = [hour + k * STEP for k in range(4)]
        if any(r.calibration_at(old, t) != r.calibration_at(new, t) for t in instants):
            out.add(hour)
        midnight = r.end_of_local_day(hour)
        if r.zone_at_end(old, midnight) != r.zone_at_end(new, midnight):
            out.add(hour)
    return out


def _shapes(old: list[Version], new: list[Version]) -> set[str]:
    shapes = set()
    if old == new:
        shapes.add("equal")
    if not old:
        shapes.add("old_empty")
    if not new:
        shapes.add("new_empty")
    for versions in (old, new):
        if any(v.valid_to is None for v in versions):
            shapes.add("open_end")
        if any(v.gain is None for v in versions):
            shapes.add("no_calibration")
        if any(v.zone_id is None for v in versions):
            shapes.add("no_zone")
        if any(a.valid_to == b.valid_from for a, b in pairwise(versions)):
            shapes.add("adjacent")
        if any(
            a.valid_to is not None and a.valid_to < b.valid_from
            for a, b in pairwise(versions)
        ):
            shapes.add("gap")
        if any(
            a.valid_to == b.valid_from
            and (a.gain, a.offset, a.zone_id) == (b.gain, b.offset, b.zone_id)
            for a, b in pairwise(versions)
        ):
            shapes.add("equal_neighbours")
        if any(
            v.valid_from == r.end_of_local_day(v.valid_from - STEP) for v in versions
        ):
            shapes.add("boundary_at_local_midnight")
    return shapes


def test_changed_hours_equal_a_brute_force_reading() -> None:
    """Exact: every hour whose calibration or end-of-day zone differs, and
    no other, over 3,000 random pairs of histories (lesson L302: the shapes
    seen are asserted, so the generator cannot silently stop making one)."""
    rng = random.Random(99)
    held_all = [T0 - r.DAY + n * r.HOUR for n in range(6 * 24)]
    seen: set[str] = set()
    for case in range(3000):
        old = _random_versions(rng)
        new = _edit(rng, old) if rng.random() < 0.85 else list(old)
        held = sorted(rng.sample(held_all, k=rng.randint(0, len(held_all))))
        seen |= _shapes(old, new)
        expected = _brute(old, new, held)
        assert r.changed_hours(old, new, held) == expected, case
    assert seen >= {
        "equal",
        "old_empty",
        "new_empty",
        "open_end",
        "no_calibration",
        "no_zone",
        "adjacent",
        "gap",
        "equal_neighbours",
        "boundary_at_local_midnight",
    }


# -- run decision ---------------------------------------------------------------------


def _now(readings=1, health=2, alerts=4, devices=3) -> Snapshots:
    return Snapshots(readings, health, alerts, devices)


def _last(**snapshots) -> LastRun:
    return LastRun("r1", _now(**snapshots), None)


def test_nothing_new_skips() -> None:
    d = r.decide(_last(), _now(), devices_check_open=False)
    assert d.action == r.SKIP


def test_new_bronze_or_devices_runs() -> None:
    assert r.decide(_last(), _now(readings=5), devices_check_open=False).action == r.RUN
    d = r.decide(_last(), _now(devices=9), devices_check_open=False)
    assert (d.action, d.devices) == (r.RUN, 9)


@pytest.mark.parametrize("stream", r.STREAMS)
def test_new_rows_of_any_stream_run(stream) -> None:
    d = r.decide(_last(), _now(**{stream: 9}), devices_check_open=False)
    assert d.action == r.RUN


def test_a_last_run_without_alerts_runs_until_they_are_read() -> None:
    # A run recorded before ODP-203 has no alerts snapshot.
    before = _last(alerts=None)
    assert r.decide(before, _now(), devices_check_open=False).action == r.RUN
    # No alerts table in Bronze: nothing to catch up on.
    d = r.decide(before, _now(alerts=None), devices_check_open=False)
    assert d.action == r.SKIP


def test_an_open_devices_check_keeps_the_last_snapshot() -> None:
    d = r.decide(_last(), _now(readings=5, devices=9), devices_check_open=True)
    assert (d.action, d.devices) == (r.RUN, 3)
    d = r.decide(_last(), _now(devices=9), devices_check_open=True)
    assert d.action == r.SKIP


def test_an_open_devices_check_with_no_run_waits() -> None:
    assert r.decide(None, _now(), devices_check_open=True).action == r.WAIT
    # No devices table yet: nothing to wait for.
    d = r.decide(None, _now(devices=None), devices_check_open=True)
    assert (d.action, d.devices) == (r.RUN, None)


def test_no_bronze_skips_and_rebuild_always_runs() -> None:
    assert (
        r.decide(None, _now(None, None, None), devices_check_open=False).action
        == r.SKIP
    )
    d = r.decide(_last(), _now(), devices_check_open=False, full_rebuild=True)
    assert d.action == r.RUN
    d = r.decide(_last(), _now(), devices_check_open=False, backfill=True)
    assert d.action == r.RUN


# -- plan and statements ---------------------------------------------------------


def _plan(**extra) -> r.JobPlan:
    fields = {
        "run_label": "r1",
        "bucket": "odp-warehouse",
        "readings_table": "bronze.bioguardia_telemetry__readings",
        "health_table": "bronze.bioguardia_telemetry__health",
        "alerts_table": "bronze.bioguardia_telemetry__alerts",
        "devices_table": r.DEVICES_TABLE,
        "silver_namespace": "silver",
        "audit_namespace": "silver_audit",
        "start": dict.fromkeys((*r.STREAMS, "devices")),
        "end": {"readings": 1, "health": 2, "alerts": 4, "devices": 3},
    }
    return r.JobPlan(
        **{**fields, **extra},
    )


def test_plan_round_trips() -> None:
    plan = _plan(
        backfill_from="2026-12-20T01:00:00+00:00",
        backfill_to="2026-12-20T03:00:00+00:00",
    )
    again = r.JobPlan.from_json(plan.to_json())
    assert again == plan
    assert again.backfill() == (T0 + r.HOUR, T0 + 3 * r.HOUR)


@pytest.mark.parametrize(
    "bad",
    [
        {"run_label": "r1; DROP"},
        {"readings_table": "bronze.x;y"},
        {"silver_namespace": "gold"},
        {"alerts_table": "bronze.x;y"},
        {"streams": ["gateway"]},
        {"end": {"alerts": "4 OR 1"}},
    ],
)
def test_plan_refuses_unexpected_names(bad) -> None:
    with pytest.raises(r.TelemetrySilverError):
        _plan(**bad)


def test_each_stream_reads_its_own_bronze_table() -> None:
    plan = _plan()
    assert {s: plan.table(s) for s in r.STREAMS} == {
        s: r.bronze_table(s) for s in r.STREAMS
    }
    with pytest.raises(r.TelemetrySilverError):
        plan.table("gateway")


def test_alerts_have_their_fields_and_no_zone_or_calibration() -> None:
    assert r.stream_tables("alerts") == ("alerts_quarantine", "alerts")
    names = [c.name for c in r.COLUMNS["alerts"]]
    assert {"event_id", "alert_type", "severity", "confidence", "_copies"} <= set(names)
    assert not {"zone_id", "calibration_gain", "battery_pct"} & set(names)
    # Every device type can raise tamper and low_battery.
    assert set(r.DEVICE_TYPES["alerts"]) == set(r.DEVICE_TYPES["health"])


def test_backfill_bounds_are_whole_hours() -> None:
    with pytest.raises(r.TelemetrySilverError):
        _plan(
            backfill_from="2026-12-20T01:30:00+00:00",
            backfill_to="2026-12-20T03:00:00+00:00",
        ).backfill()


def test_statements_hold_names_only() -> None:
    """The planted values never reach a statement: statements are built from
    names and types, and refuse anything else (AGENTS.md §8)."""
    planted = ("SMK-000123-20261220-R000042", "SMK-000123")
    statements = (
        [r.create_table_sql("odp-warehouse", "silver", d) for d in r.COLUMNS]
        + [
            r.replace_table_sql("odp-warehouse", "silver", d, "fresh_rows")
            for d in r.COLUMNS
        ]
        + [r.create_changed_hours_sql("odp-warehouse", "silver_audit")]
    )
    for statement in statements:
        assert not any(p in statement for p in planted)
    for value in planted:
        with pytest.raises(r.TelemetrySilverError):
            r.replace_table_sql("odp-warehouse", "silver", "readings", value)
        with pytest.raises(r.TelemetrySilverError):
            r.require_table(f"silver.{value}")


def test_every_dataset_has_an_event_hour_partition() -> None:
    for dataset, columns in r.COLUMNS.items():
        assert columns[0].name == "event_hour", dataset
        assert "PARTITIONED BY (`event_hour`)" in r.create_table_sql(
            "b-1", "silver", dataset
        )


def test_created_and_rebuilt_tables_are_written_without_fanout() -> None:
    """With Iceberg's fanout writer a task keeps a file open per event hour,
    and a run over many hours runs out of heap (ODP-207)."""
    wanted = "'write.spark.fanout.enabled' = 'false'"
    for dataset in r.COLUMNS:
        assert wanted in r.create_table_sql("b-1", "silver", dataset), dataset
        assert wanted in r.replace_table_sql("b-1", "silver", dataset, "v"), dataset

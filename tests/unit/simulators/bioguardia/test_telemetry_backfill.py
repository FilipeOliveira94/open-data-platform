"""Telemetry backfill (ODP-199): same messages as live, each sent once."""

from __future__ import annotations

import json
import random
from collections import Counter
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import pytest

from open_data_platform.simulators.bioguardia import telemetry_backfill as tb
from open_data_platform.simulators.bioguardia.clock import utc_midnight
from open_data_platform.simulators.bioguardia.fleet import fleet_for
from open_data_platform.simulators.bioguardia.telemetry import (
    Checkpoint,
    Schedule,
    active_fires,
    payload,
)
from open_data_platform.simulators.bioguardia.world import WorldConfig, build_world
from open_data_platform.streaming.telemetry_silver_rules import (
    BEHIND_LIMIT,
    CLOCK_AHEAD,
    CLOCK_BEHIND,
    clock_reason,
)

DAY = date(2026, 11, 29)
NEXT = DAY + timedelta(days=1)
AFTER = NEXT + timedelta(days=1)
NOW = utc_midnight(date(2026, 12, 23))
SMALL = WorldConfig(seed=13, scale=0.002)
PARTITIONS = {
    "bioguardia.telemetry.readings.v1": 6,
    "bioguardia.telemetry.health.v1": 3,
    "bioguardia.telemetry.alerts.v1": 3,
    "bioguardia.telemetry.gateway.v1": 1,
}


class Killed(Exception):
    """The process stopped here."""


class FakeBroker:
    """Partition logs in memory; ``kill_after`` stops the sender."""

    def __init__(self) -> None:
        self.logs: dict[tb.Part, list[tb.Message]] = {
            (topic, p): [] for topic, n in PARTITIONS.items() for p in range(n)
        }
        self.retention = dict.fromkeys(PARTITIONS, -1)
        self.sent = 0
        self.kill_after: int | None = None

    def ends(self) -> dict[tb.Part, int]:
        return {part: len(log) for part, log in self.logs.items()}

    def retention_ms(self) -> dict[str, int]:
        return self.retention

    def last(self, part: tb.Part) -> tb.Message:
        return self.logs[part][-1]

    def send(self, message: tb.Message) -> None:
        if self.kill_after is not None and self.sent >= self.kill_after:
            raise Killed
        self.logs[message.part].append(message)
        self.sent += 1

    def flush(self) -> None: ...


def _backfill(broker: FakeBroker, folder: Path, first: date, last: date, **kw) -> int:
    config = kw.pop("config", SMALL)
    return tb.backfill(config, first, last, broker, folder, now=kw.pop("now", NOW))


@pytest.fixture(scope="module")
def whole(tmp_path_factory: pytest.TempPathFactory) -> FakeBroker:
    """Two days sent in one uninterrupted run."""
    broker = FakeBroker()
    _backfill(broker, tmp_path_factory.mktemp("whole"), DAY, NEXT)
    return broker


# -- the messages -------------------------------------------------------------


def test_the_messages_are_the_ones_the_live_loop_builds_minute_by_minute() -> None:
    schedule = Schedule(fleet_for(build_world(SMALL)))
    live = []
    # telemetry.run without lag: one window per minute, a second's messages
    # sent when the second is over.
    for lo in range(utc_midnight(DAY), utc_midnight(NEXT), 60):
        fires = active_fires(schedule, DAY)
        for d in schedule.deliveries(lo, lo + 60):
            sent_ms = (d.at + 1) * 1000
            live.append((d.event_id, sent_ms, payload(d, sent_ms, fires)))
    sent = list(tb.day_messages(schedule, DAY, PARTITIONS))
    assert len(sent) > 10_000
    assert [
        (json.loads(m.value)["event_id"], m.timestamp_ms, json.loads(m.value))
        for m in sent
    ] == live
    for message in sent:
        body = json.loads(message.value)
        assert message.key.decode() == body["device_id"]
        assert datetime.fromisoformat(body["gateway_time"]).timestamp() * 1000 == (
            message.timestamp_ms
        )


def test_a_device_keeps_its_partition_and_time_never_goes_back(
    whole: FakeBroker,
) -> None:
    where: dict[tuple[str, bytes], set[int]] = {}
    for (topic, partition), log in whole.logs.items():
        times = [m.timestamp_ms for m in log]
        assert times == sorted(times)
        for message in log:
            where.setdefault((topic, message.key), set()).add(partition)
    assert where and all(len(found) == 1 for found in where.values())
    assert not whole.logs[(tb.GATEWAY_TOPIC, 0)]


def test_events_match_the_device_counters_once_the_next_day_is_sent(
    whole: FakeBroker,
) -> None:
    ids = Counter(
        json.loads(m.value)["event_id"] for log in whole.logs.values() for m in log
    )
    assert max(ids.values()) == 2  # a retransmission
    landed: Counter[tuple[str, str]] = Counter()
    for event_id in ids:
        device, day, mark = event_id.rsplit("-", 2)
        if day == f"{DAY:%Y%m%d}":
            landed[(device, mark[0])] += 1
    world = build_world(SMALL)
    plan = fleet_for(world).plan(DAY)
    dropped_total = 0
    for device_day in plan.devices:
        device = device_day.device.device_id
        *generated, dropped, _ = plan.counters(device_day, 12 * 3600)
        got = [landed[(device, stream)] for stream in "RHA"]
        assert sum(got) == sum(generated) - dropped
        if not dropped:
            assert got == generated
        dropped_total += dropped
    assert sum(landed.values()) > 10_000


def test_planted_skews_get_the_live_reasons_and_late_uploads_are_accepted() -> None:
    # Seed 7, scale 0.1: a clock two hours ahead on 30 October, and one that
    # counts from 2000-01-01 on the 31st (planted.json names both devices).
    schedule = Schedule(fleet_for(build_world(WorldConfig(seed=7, scale=0.1))))
    for day, reason in (
        (date(2026, 10, 30), CLOCK_AHEAD),
        (date(2026, 10, 31), CLOCK_BEHIND),
    ):
        plan = schedule.plan(day)
        (planted,) = [d for d in plan.devices if d.skew]
        others = [d for d in plan.devices if d.outages and not d.skew][:20]
        device_ids = {d.device.device_id for d in (planted, *others)}
        # Only these devices: a full day of the fleet takes a minute.
        plan.devices[:] = [d for d in plan.devices if d.device.device_id in device_ids]
        schedule._index.clear()
        begin, end, _ = planted.skew[0]
        expected = sum(planted.count(s, begin, end) for s in "RHA")
        reasons: Counter[tuple[str, str | None]] = Counter()
        latest = timedelta(0)
        for message in tb.day_messages(schedule, day, PARTITIONS):
            body = json.loads(message.value)
            if body["device_id"] not in device_ids:
                continue  # an upload of the day before
            clock = datetime.fromisoformat(body["event_time"])
            sent = datetime.fromisoformat(body["gateway_time"])
            found = clock_reason(clock, sent)
            reasons[(body["device_id"], found)] += 1
            if found is None:
                latest = max(latest, sent - clock)
        bad = {k: n for k, n in reasons.items() if k[1] is not None}
        assert set(bad) == {(planted.device.device_id, reason)}
        assert sum(bad.values()) >= expected == 135
        assert timedelta(hours=2) < latest < BEHIND_LIMIT


# -- once each ------------------------------------------------------------------


@pytest.mark.parametrize("seed", range(6))
def test_a_killed_backfill_resumes_without_a_hole_or_a_repeat(
    seed: int, tmp_path: Path, whole: FakeBroker
) -> None:
    rng = random.Random(seed)
    broker = FakeBroker()
    broker.kill_after = rng.randrange(1, sum(whole.ends().values()))
    with pytest.raises(Killed):
        _backfill(broker, tmp_path, DAY, NEXT)
    # What a partition holds of the messages in flight is a prefix, and each
    # partition's is of its own length.
    state = tb.State.load(tmp_path / tb.STATE_NAME)
    assert state is not None and state.next_day in (DAY, NEXT)
    # A live producer started now would record the stop.
    live = Checkpoint(tmp_path / "telemetry-checkpoint.json").load()
    assert live == utc_midnight(state.next_day)
    for part, log in broker.logs.items():
        keep = max(state.offsets[part], len(log) - rng.randrange(0, 200))
        del log[keep:]
    held = sum(broker.ends().values())
    assert 0 < held < sum(whole.ends().values())
    broker.kill_after = None
    sent = _backfill(broker, tmp_path, DAY, NEXT)
    assert sent == sum(whole.ends().values()) - held
    assert broker.logs == whole.logs


def test_ranges_join_and_a_finished_range_sends_nothing(
    tmp_path: Path, whole: FakeBroker, capsys: pytest.CaptureFixture[str]
) -> None:
    broker = FakeBroker()
    _backfill(broker, tmp_path, DAY, DAY)
    assert broker.logs != whole.logs
    assert _backfill(broker, tmp_path, DAY, DAY) == 0
    assert _backfill(broker, tmp_path, DAY, NEXT) > 0  # sends only the new day
    assert broker.logs == whole.logs
    assert _backfill(broker, tmp_path, NEXT, NEXT) == 0
    assert broker.logs == whole.logs
    # The live producer would resume where the backfill ended.
    live = Checkpoint(tmp_path / "telemetry-checkpoint.json")
    assert live.load() == utc_midnight(AFTER)
    # Once it has run, a finished range is still finished.
    live.save(NOW)
    assert _backfill(broker, tmp_path, DAY, NEXT) == 0
    assert live.load() == NOW
    out = capsys.readouterr().out
    assert "already sent" in out
    for word in ("event_id", "device_id", "metrics", "SMK-"):
        assert word not in out


def test_a_kill_before_the_first_message_of_a_day_is_resumed(
    tmp_path: Path, whole: FakeBroker
) -> None:
    broker = FakeBroker()
    broker.kill_after = 0
    with pytest.raises(Killed):
        _backfill(broker, tmp_path, DAY, NEXT)
    broker.kill_after = None
    _backfill(broker, tmp_path, DAY, NEXT)
    assert broker.logs == whole.logs


# -- refusals ---------------------------------------------------------------------


def _refused(broker: FakeBroker, folder: Path, match: str, *days: date, **kw) -> None:
    before = {part: list(log) for part, log in broker.logs.items()}
    with pytest.raises(tb.BackfillError, match=match):
        _backfill(broker, folder, *days, **kw)
    assert broker.logs == before


def test_a_day_that_is_not_over_is_refused(tmp_path: Path) -> None:
    broker = FakeBroker()
    midnight = utc_midnight(NEXT)
    _refused(broker, tmp_path, "not over", DAY, DAY, now=midnight - 1)
    _refused(broker, tmp_path, "before the first", NEXT, DAY)
    assert _backfill(broker, tmp_path, DAY, DAY, now=midnight) > 0


def test_topics_with_messages_of_another_producer_are_refused(tmp_path: Path) -> None:
    broker = FakeBroker()
    part = (tb.GATEWAY_TOPIC, 0)
    broker.logs[part].append(tb.Message(*part, b"gw-1", b"{}", 0))
    _refused(broker, tmp_path, "another producer", DAY, DAY)
    broker.logs[part].clear()
    Checkpoint(tmp_path / "telemetry-checkpoint.json").save(NOW)
    _refused(broker, tmp_path, "another producer", DAY, DAY)


def test_a_day_after_the_live_producer_ran_is_refused(tmp_path: Path) -> None:
    broker = FakeBroker()
    _backfill(broker, tmp_path, DAY, DAY)
    Checkpoint(tmp_path / "telemetry-checkpoint.json").save(utc_midnight(NEXT) + 5)
    _refused(broker, tmp_path, "live producer has run", DAY, NEXT)


@pytest.mark.parametrize(
    "other",
    [
        WorldConfig(seed=14, scale=0.002),
        WorldConfig(seed=13, scale=0.003),
        WorldConfig(seed=13, scale=0.002, rate_scale=0.5),
        WorldConfig(seed=13, scale=0.002, buffer_hours=6),
    ],
)
def test_another_world_is_refused(tmp_path: Path, other: WorldConfig) -> None:
    broker = FakeBroker()
    _backfill(broker, tmp_path, DAY, DAY)
    _refused(broker, tmp_path, "another world", NEXT, NEXT, config=other)


def test_a_hole_between_ranges_and_an_earlier_start_are_refused(tmp_path: Path) -> None:
    broker = FakeBroker()
    _backfill(broker, tmp_path, DAY, DAY)
    _refused(broker, tmp_path, "does not join", AFTER, AFTER)
    _refused(broker, tmp_path, "does not join", DAY - timedelta(days=1), DAY)


def test_retention_shorter_than_the_age_of_the_day_is_refused(tmp_path: Path) -> None:
    broker = FakeBroker()
    age = (NOW - utc_midnight(DAY) + tb.DRAIN_SECONDS) * 1000
    broker.retention["bioguardia.telemetry.alerts.v1"] = age - 1
    _refused(broker, tmp_path, "ODP_KAFKA_RETENTION_HOURS", DAY, DAY)
    assert not (tmp_path / tb.STATE_NAME).exists()
    broker.retention["bioguardia.telemetry.alerts.v1"] = age
    assert _backfill(broker, tmp_path, DAY, DAY) > 0


def test_more_days_than_one_piece_are_refused(tmp_path: Path) -> None:
    last = DAY + timedelta(days=tb.MAX_DAYS)
    _refused(FakeBroker(), tmp_path, "at a time", DAY, last)


def test_records_that_are_not_the_expected_ones_are_refused(tmp_path: Path) -> None:
    broker = FakeBroker()
    broker.kill_after = 5_000
    with pytest.raises(Killed):
        _backfill(broker, tmp_path, DAY, DAY)
    broker.kill_after = None
    part = max(broker.logs, key=lambda p: len(broker.logs[p]))
    lost = broker.logs[part].pop(-2)  # a hole: the newest record is one early
    _refused(broker, tmp_path, "are not the ones", DAY, DAY)
    broker.logs[part].insert(-1, lost)
    broker.logs[part] += broker.logs[part][-1:] * 100_000  # more than the day has
    _refused(broker, tmp_path, "are not the ones", DAY, DAY)


def test_recreated_topics_and_a_damaged_state_are_refused(tmp_path: Path) -> None:
    broker = FakeBroker()
    _backfill(broker, tmp_path, DAY, DAY)
    _refused(FakeBroker(), tmp_path, "not the ones this backfill wrote", NEXT, NEXT)
    (tmp_path / tb.STATE_NAME).write_text("{", encoding="utf-8")
    _refused(broker, tmp_path, "unreadable", NEXT, NEXT)


def test_a_second_writer_during_the_day_fails_it(tmp_path: Path) -> None:
    broker = FakeBroker()
    part = (tb.GATEWAY_TOPIC, 0)

    def other_writer() -> None:
        broker.logs[part].append(tb.Message(*part, b"gw-1", b"{}", 0))

    broker.flush = other_writer  # type: ignore[method-assign]
    with pytest.raises(tb.BackfillError, match="exactly the messages"):
        _backfill(broker, tmp_path, DAY, DAY)
    state = tb.State.load(tmp_path / tb.STATE_NAME)
    assert state is not None and state.next_day == DAY


def test_two_backfills_at_once_are_refused(tmp_path: Path) -> None:
    with (
        tb._only_one(tmp_path),
        pytest.raises(tb.BackfillError, match="another backfill"),
    ):
        _backfill(FakeBroker(), tmp_path, DAY, DAY)


def test_now_is_utc() -> None:
    assert datetime.fromtimestamp(NOW, UTC).hour == 0

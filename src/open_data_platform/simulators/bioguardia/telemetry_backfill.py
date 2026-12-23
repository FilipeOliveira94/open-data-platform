"""Publish past UTC days of telemetry to Kafka, once each (ODP-199).

The messages of a day are the ones the live producer (``telemetry.run``)
sends in that UTC day when it never stops or lags: same schedule, same
payloads, late uploads and retransmissions included. ``gateway_time`` and the
Kafka timestamp are the scheduled send time, so telemetry Silver and R2 read
a backfilled day like a live one. An event uploaded after midnight belongs to
the next day's messages, so consecutive ranges join without a hole or a
repeat, and the last day sent stays incomplete until the next one is.

Every partition's sequence is fixed by the seed, so a resumed day counts what
each partition already holds and sends the rest: nothing is sent twice. The
state file has the next day to send and the offsets where it starts. The
command refuses topics with messages it did not write.

Logs carry counts, dates and names, never payloads (AGENTS.md section 8).
"""

from __future__ import annotations

import fcntl
import json
import os
import sys
import time
import zlib
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import date, timedelta
from pathlib import Path
from typing import Any, Protocol

from open_data_platform.simulators.bioguardia.clock import DAY_SECONDS, utc_midnight
from open_data_platform.simulators.bioguardia.fleet import fleet_for
from open_data_platform.simulators.bioguardia.telemetry import (
    GATEWAY_TOPIC,
    TOPICS,
    Checkpoint,
    CheckpointError,
    Schedule,
    _kafka_config,
    active_fires,
    payload,
)
from open_data_platform.simulators.bioguardia.world import WorldConfig, build_world

STATE_NAME = "telemetry-backfill.json"
LOCK_NAME = "telemetry-backfill.lock"
ALL_TOPICS = (*TOPICS.values(), GATEWAY_TOPIC)
# Bronze has to read what was published before more follows: Kafka also deletes
# by size, and one telemetry Silver run holds its new rows on disk.
MAX_DAYS = 7
# Time to drain a published range before Kafka may expire its first message.
DRAIN_SECONDS = DAY_SECONDS

Part = tuple[str, int]  # topic, partition


class BackfillError(RuntimeError):
    """The backfill cannot go on. Names dates, topics and counts, never values."""


@dataclass(frozen=True, slots=True)
class Message:
    topic: str
    partition: int
    key: bytes
    value: bytes
    timestamp_ms: int

    @property
    def part(self) -> Part:
        return (self.topic, self.partition)


class Broker(Protocol):
    """What the backfill needs from Kafka."""

    def ends(self) -> dict[Part, int]:
        """The offset of the next record, for every partition of ALL_TOPICS."""

    def retention_ms(self) -> dict[str, int]:
        """``retention.ms`` per topic; -1 keeps messages for ever."""

    def last(self, part: Part) -> Message:
        """The newest record of a partition that has one."""

    def send(self, message: Message) -> None: ...

    def flush(self) -> None:
        """Wait until everything sent is acknowledged; raise when it is not."""


# -- messages -------------------------------------------------------------------


def day_messages(
    schedule: Schedule, day: date, partitions: Mapping[str, int]
) -> Iterator[Message]:
    """The messages the gateway sends during UTC ``day``, in sending order.

    The partition is the producer's default for a keyed message (CRC32 of the
    key), so a live producer started later keeps each device's partition.
    """
    start = utc_midnight(day)
    fires = active_fires(schedule, day)
    for lo in range(start, start + DAY_SECONDS, 3600):
        for delivery in schedule.deliveries(lo, lo + 3600):
            topic = TOPICS[delivery.stream]
            key = delivery.device_day.device.device_id.encode("utf-8")
            # The live producer sends a second's messages once it is over.
            sent_ms = (delivery.at + 1) * 1000
            body = payload(delivery, sent_ms, fires)
            yield Message(
                topic,
                zlib.crc32(key) % partitions[topic],
                key,
                json.dumps(body, separators=(",", ":")).encode("utf-8"),
                sent_ms,
            )


# -- state ----------------------------------------------------------------------


def world_of(config: WorldConfig) -> dict[str, float]:
    """The settings that decide the messages."""
    return {
        "seed": config.seed,
        "scale": config.scale,
        "rate_scale": config.rate_scale,
        "buffer_hours": config.buffer_hours,
    }


@dataclass(slots=True)
class State:
    """Days before ``next_day`` are in Kafka; ``offsets`` is where it starts."""

    world: dict[str, float]
    start: date
    next_day: date
    offsets: dict[Part, int] = field(default_factory=dict)

    @classmethod
    def load(cls, path: Path) -> State | None:
        if not path.exists():
            return None
        try:
            body = json.loads(path.read_text(encoding="utf-8"))
            return cls(
                world=dict(body["world"]),
                start=date.fromisoformat(body["start"]),
                next_day=date.fromisoformat(body["next_day"]),
                offsets={
                    (topic, int(partition)): int(offset)
                    for topic, parts in body["offsets"].items()
                    for partition, offset in parts.items()
                },
            )
        except (OSError, ValueError, KeyError, TypeError, AttributeError) as exc:
            msg = f"{path.name} is unreadable: {type(exc).__name__}"
            raise BackfillError(msg) from exc

    def save(self, path: Path) -> None:
        offsets: dict[str, dict[str, int]] = {}
        for (topic, partition), offset in sorted(self.offsets.items()):
            offsets.setdefault(topic, {})[str(partition)] = offset
        body = {
            "world": self.world,
            "start": self.start.isoformat(),
            "next_day": self.next_day.isoformat(),
            "offsets": offsets,
        }
        temporary = path.with_suffix(".tmp")
        with temporary.open("w", encoding="utf-8") as handle:
            handle.write(json.dumps(body, indent=2) + "\n")
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, path)


@contextmanager
def _only_one(folder: Path) -> Iterator[None]:
    """One backfill at a time; the lock goes with the process."""
    with (folder / LOCK_NAME).open("a") as handle:
        try:
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise BackfillError("another backfill is running") from None
        yield


# -- the backfill ---------------------------------------------------------------


def _hand_over(checkpoint: Checkpoint, state: State) -> None:
    """A live producer started later resumes where the backfill stands.

    It then records the stop on the gateway topic, also after a backfill that
    failed, instead of leaving a gap without a cause.
    """
    cursor, sent_to = _live_cursor(checkpoint), utc_midnight(state.next_day)
    if cursor is None or cursor < sent_to:
        checkpoint.save(sent_to)


def _live_cursor(checkpoint: Checkpoint) -> int | None:
    try:
        return checkpoint.load()
    except CheckpointError as exc:
        raise BackfillError(str(exc)) from exc


def _open_state(
    path: Path,
    checkpoint: Checkpoint,
    config: WorldConfig,
    first: date,
    ends: Mapping[Part, int],
) -> State:
    """The saved state, or a new one on empty topics."""
    state = State.load(path)
    if state is None:
        if any(ends.values()) or _live_cursor(checkpoint) is not None:
            raise BackfillError(
                "the topics hold messages of another producer; a backfill starts on"
                " empty topics and before the live producer"
            )
        return State(world_of(config), first, first, dict(ends))
    if state.world != world_of(config):
        raise BackfillError(
            f"the topics hold another world: {state.world}, not {world_of(config)}"
        )
    if set(ends) != set(state.offsets) or any(
        ends[part] < offset for part, offset in state.offsets.items()
    ):
        raise BackfillError("the topics are not the ones this backfill wrote")
    if not state.start <= first <= state.next_day:
        raise BackfillError(
            f"{first} does not join the range sent so far,"
            f" {state.start} to {state.next_day - timedelta(days=1)}"
        )
    return state


def _require_retention(broker: Broker, day: date, now: int) -> None:
    """Kafka expires by message timestamp, so a past day can expire at once."""
    needed = (now - utc_midnight(day) + DRAIN_SECONDS) * 1000
    for topic, held in broker.retention_ms().items():
        if 0 <= held < needed:
            raise BackfillError(
                f"{topic} keeps messages for {held // 3_600_000} h, and {day} needs"
                f" {needed // 3_600_000 + 1} h; set ODP_KAFKA_RETENTION_HOURS"
            )


def _send_day(
    schedule: Schedule, day: date, state: State, broker: Broker
) -> tuple[int, int]:
    """Send what is missing of ``day``; return the sent and the held counts.

    Leaves ``state`` at the start of the next day.
    """
    partitions: dict[str, int] = {}
    for topic, _ in state.offsets:
        partitions[topic] = partitions.get(topic, 0) + 1
    held = {
        part: end - state.offsets[part]
        for part, end in broker.ends().items()
        if end > state.offsets[part]
    }
    if held:
        # A run stopped inside this day. Before sending anything, the newest
        # record of each partition has to be the one the model puts there.
        waiting = dict(held)
        for message in day_messages(schedule, day, partitions):
            if message.part in waiting:
                waiting[message.part] -= 1
                if waiting[message.part] == 0:
                    if broker.last(message.part) != message:
                        break
                    del waiting[message.part]
                    if not waiting:
                        break
        if waiting:
            topic, partition = min(waiting)
            raise BackfillError(
                f"{topic} partition {partition} holds records that are not the"
                f" ones of {day}; load this range on empty topics"
            )
    counts = dict.fromkeys(state.offsets, 0)
    sent = 0
    for message in day_messages(schedule, day, partitions):
        counts[message.part] += 1
        if counts[message.part] > held.get(message.part, 0):
            broker.send(message)
            sent += 1
    broker.flush()
    expected = {part: state.offsets[part] + n for part, n in counts.items()}
    if broker.ends() != expected:
        raise BackfillError(f"the topics do not hold exactly the messages of {day}")
    state.offsets = expected
    state.next_day = day + timedelta(days=1)
    return sent, sum(held.values())


def backfill(
    config: WorldConfig,
    first: date,
    last: date,
    broker: Broker,
    folder: Path,
    *,
    now: int,
) -> int:
    """Publish UTC days ``first`` to ``last``; return the messages sent."""
    if last < first:
        raise BackfillError("the last day is before the first")
    if utc_midnight(last + timedelta(days=1)) > now:
        raise BackfillError(f"UTC day {last} is not over yet")
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / STATE_NAME
    checkpoint = Checkpoint(folder / "telemetry-checkpoint.json")
    with _only_one(folder):
        state = _open_state(path, checkpoint, config, first, broker.ends())
        cursor = _live_cursor(checkpoint)
        total = 0
        if state.next_day <= last:
            if cursor is not None and cursor > utc_midnight(state.next_day):
                raise BackfillError("the live producer has run since the last backfill")
            if (last - state.next_day).days >= MAX_DAYS:
                raise BackfillError(
                    f"at most {MAX_DAYS} days at a time; drain them to Bronze first"
                )
            _require_retention(broker, state.next_day, now)
            # Before the first message, so that a stopped first day is known.
            state.save(path)
            _hand_over(checkpoint, state)
            schedule = Schedule(fleet_for(build_world(config)))
            while state.next_day <= last:
                day, began = state.next_day, time.monotonic()
                sent, held = _send_day(schedule, day, state, broker)
                state.save(path)
                _hand_over(checkpoint, state)
                total += sent
                print(
                    f"telemetry backfill {day}: sent {sent:,}, already in Kafka"
                    f" {held:,}, {time.monotonic() - began:.0f} s",
                    flush=True,
                )
        else:
            print(f"telemetry backfill {first} to {last}: already sent", flush=True)
            _hand_over(checkpoint, state)
    return total


# -- Kafka ----------------------------------------------------------------------


class KafkaBroker:
    """The telemetry topics of a real broker."""

    def __init__(self, env: Mapping[str, str]) -> None:
        from confluent_kafka import Consumer, Producer

        config = _kafka_config(env)
        self._servers = {"bootstrap.servers": config["bootstrap.servers"]}
        self._producer = Producer(config)
        self._consumer = Consumer(
            {
                **self._servers,
                "group.id": "bioguardia-backfill",
                "enable.auto.commit": False,
            }
        )
        self._failures = 0

    def ends(self) -> dict[Part, int]:
        from confluent_kafka import TopicPartition

        out: dict[Part, int] = {}
        for topic in ALL_TOPICS:
            found = self._consumer.list_topics(topic, timeout=30).topics[topic]
            if found.error is not None or not found.partitions:
                raise BackfillError(f"topic {topic} does not exist")
            for partition in found.partitions:
                offsets = self._consumer.get_watermark_offsets(
                    TopicPartition(topic, partition), timeout=30
                )
                if offsets is None:
                    raise BackfillError(f"no offsets for {topic}")
                out[(topic, partition)] = offsets[1]
        return out

    def retention_ms(self) -> dict[str, int]:
        from confluent_kafka.admin import AdminClient, ConfigResource

        resources = [ConfigResource(ConfigResource.Type.TOPIC, t) for t in ALL_TOPICS]
        # Named: a client that is collected cancels the answers it still owes.
        admin = AdminClient(self._servers)
        answers = admin.describe_configs(resources)
        return {
            resource.name: int(answer.result(timeout=30)["retention.ms"].value)
            for resource, answer in answers.items()
        }

    def last(self, part: Part) -> Message:
        from confluent_kafka import TopicPartition

        where = TopicPartition(*part)
        _, end = self._consumer.get_watermark_offsets(where, timeout=30)
        self._consumer.assign([TopicPartition(*part, end - 1)])
        try:
            record = self._consumer.poll(30)
        finally:
            self._consumer.unassign()
        if record is None or record.error():
            raise BackfillError(f"cannot read {part[0]} partition {part[1]}")
        return Message(*part, record.key(), record.value(), record.timestamp()[1])

    def _delivered(self, error: Any, _message: Any) -> None:
        if error is not None:
            self._failures += 1

    def send(self, message: Message) -> None:
        if self._failures:
            self.flush()
        while True:
            try:
                self._producer.produce(
                    message.topic,
                    key=message.key,
                    value=message.value,
                    partition=message.partition,
                    timestamp=message.timestamp_ms,
                    on_delivery=self._delivered,
                )
                break
            except BufferError:
                self._producer.poll(0.2)
        self._producer.poll(0)

    def flush(self) -> None:
        remaining = self._producer.flush(120)
        if remaining or self._failures:
            raise BackfillError(
                f"{self._failures} delivery failures, {remaining} unacknowledged"
            )


def main(config: WorldConfig, env: Mapping[str, str], first: date, last: date) -> int:
    folder = Path(env.get("ODP_TELEMETRY_STATE_DIR", "/var/lib/bioguardia"))
    print(f"telemetry backfill {first} to {last}: {world_of(config)}", flush=True)
    try:
        backfill(config, first, last, KafkaBroker(env), folder, now=int(time.time()))
    except BackfillError as exc:
        print(f"telemetry backfill: FAIL {exc}", file=sys.stderr, flush=True)
        return 1
    return 0

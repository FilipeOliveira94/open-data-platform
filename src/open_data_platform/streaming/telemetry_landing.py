"""Hourly landing report of the telemetry stream to Bronze (ODP-98).

The ``telemetry_bronze_hourly`` DAG runs ``report`` once an hour. It reads,
without Spark or a query engine:

- each Bronze table's Iceberg metadata (catalog row and ``metadata.json``):
  per UTC hour, the snapshots committed, rows and data files added, and the
  bytes of those files (``added-records``, ``added-data-files``,
  ``added-files-size`` of each snapshot summary);
- each query's progress file on the checkpoint volume, written by the
  service after every batch and idle report: the committed end offset and
  the broker's latest offset per partition when the batch was planned. Their
  difference is the consumer lag at that moment.

It stores both in ``lakehouse_state``: ``telemetry_landing`` (one row per
hour and dataset; R2 reads rows per window here) and ``telemetry_offsets``
(one row per run, dataset and partition). Hours are re-derived from snapshot
history, so a missed or re-run hour gets the same numbers; a run reports
every hour since the last one it stored, at most ``MAX_HOURS`` back.

The run ends with :data:`STALE_EXIT_CODE` and a failure line when a query has
not reported for ``--stale-minutes`` or readings or health committed nothing in
that time; the DAG then emits no Asset. Output is counts, offsets and times.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import TYPE_CHECKING

from open_data_platform import step_failure
from open_data_platform.lakehouse.promotion_registry import SCHEMA, state_transaction
from open_data_platform.step_failure import StepError
from open_data_platform.streaming.telemetry_bronze import (
    CHECKPOINT_ROOT,
    NAMESPACE,
    SOURCE_ID,
    TOPICS,
    progress_path,
    table_name,
)

if TYPE_CHECKING:
    from botocore.client import BaseClient

STALE_EXIT_CODE = 78
STEP = "landing-report"
MAX_HOURS = 72
DEFAULT_STALE_MINUTES = 15
# Topics that always carry data while the producer runs; alerts and gateway
# records come in bursts, so only their queries' progress is checked.
ALWAYS_BUSY = ("readings", "health")

DDL = (
    f"CREATE SCHEMA IF NOT EXISTS {SCHEMA}",
    f"""CREATE TABLE IF NOT EXISTS {SCHEMA}.telemetry_landing (
        hour_start timestamptz NOT NULL,
        dataset text NOT NULL,
        snapshots integer NOT NULL CHECK (snapshots >= 0),
        rows_added bigint NOT NULL CHECK (rows_added >= 0),
        files_added integer NOT NULL CHECK (files_added >= 0),
        bytes_added bigint NOT NULL CHECK (bytes_added >= 0),
        last_snapshot_id bigint,
        recorded_at timestamptz NOT NULL,
        PRIMARY KEY (hour_start, dataset)
    )""",
    f"""CREATE TABLE IF NOT EXISTS {SCHEMA}.telemetry_offsets (
        observed_at timestamptz NOT NULL,
        dataset text NOT NULL,
        kafka_partition integer NOT NULL,
        committed_end bigint,
        broker_latest bigint,
        lag bigint,
        batch_id bigint,
        progress_at timestamptz,
        PRIMARY KEY (observed_at, dataset, kafka_partition)
    )""",
)


class StreamStale(StepError):
    """The stream made no progress; the message names the datasets and ages."""


@dataclass(frozen=True, slots=True)
class HourStats:
    snapshots: int = 0
    rows_added: int = 0
    files_added: int = 0
    bytes_added: int = 0
    last_snapshot_id: int | None = None


def hour_floor(moment: datetime) -> datetime:
    return moment.astimezone(UTC).replace(minute=0, second=0, microsecond=0)


def hours_to_report(
    last_reported: datetime | None, interval_end: datetime
) -> list[datetime]:
    """Hour starts from the hour after the last stored one to ``interval_end``.

    Without a stored hour, only the hour that ends at ``interval_end``. The
    hour before ``interval_end`` is always included, so a re-run of a run
    rewrites its own hour. At most :data:`MAX_HOURS` hours.
    """
    end = hour_floor(interval_end)
    last_hour = end - timedelta(hours=1)
    first = last_hour if last_reported is None else hour_floor(last_reported)
    first = min(first + timedelta(hours=1), last_hour)
    first = max(first, end - timedelta(hours=MAX_HOURS))
    hours = []
    hour = first
    while hour < end:
        hours.append(hour)
        hour += timedelta(hours=1)
    return hours


def appends(metadata: Mapping[str, object] | None) -> list[dict]:
    """The stream's own snapshots: ``append`` only.

    A later compaction or expiry (ODP-104, ODP-60) commits ``replace`` or
    ``delete`` snapshots; counting those would add rewritten rows again and
    hide a stalled stream behind a maintenance commit.
    """
    snapshots = (metadata or {}).get("snapshots")
    if not isinstance(snapshots, list):
        return []
    return [
        s
        for s in snapshots
        if isinstance(s, dict)
        and isinstance(s.get("summary"), dict)
        and s["summary"].get("operation") == "append"
    ]


def snapshot_hours(
    metadata: Mapping[str, object], hours: Sequence[datetime]
) -> dict[datetime, HourStats]:
    """Per hour start, the append snapshots the table committed in that hour."""
    wanted = set(hours)
    out = {hour: HourStats() for hour in hours}
    ordered = sorted(appends(metadata), key=lambda s: int(s.get("timestamp-ms", 0)))
    for snapshot in ordered:
        committed = datetime.fromtimestamp(
            int(snapshot.get("timestamp-ms", 0)) / 1000, UTC
        )
        hour = hour_floor(committed)
        if hour not in wanted:
            continue
        summary = (
            snapshot.get("summary") if isinstance(snapshot.get("summary"), dict) else {}
        )
        prev = out[hour]
        out[hour] = HourStats(
            snapshots=prev.snapshots + 1,
            rows_added=prev.rows_added + _int(summary.get("added-records")),
            files_added=prev.files_added + _int(summary.get("added-data-files")),
            bytes_added=prev.bytes_added + _int(summary.get("added-files-size")),
            last_snapshot_id=int(snapshot["snapshot-id"])
            if "snapshot-id" in snapshot
            else prev.last_snapshot_id,
        )
    return out


def last_commit(metadata: Mapping[str, object] | None) -> datetime | None:
    stamps = [int(s["timestamp-ms"]) for s in appends(metadata) if "timestamp-ms" in s]
    return datetime.fromtimestamp(max(stamps) / 1000, UTC) if stamps else None


@dataclass(frozen=True, slots=True)
class OffsetRow:
    partition: int
    committed_end: int | None
    broker_latest: int | None

    @property
    def lag(self) -> int | None:
        if self.committed_end is None or self.broker_latest is None:
            return None
        return self.broker_latest - self.committed_end


def offset_rows(progress: Mapping[str, object] | None) -> list[OffsetRow]:
    if not progress:
        return []
    end = progress.get("end") if isinstance(progress.get("end"), dict) else {}
    latest = progress.get("latest") if isinstance(progress.get("latest"), dict) else {}
    partitions = sorted({int(p) for p in (*end, *latest)})
    return [
        OffsetRow(p, _opt_int(end.get(str(p))), _opt_int(latest.get(str(p))))
        for p in partitions
    ]


def progress_time(progress: Mapping[str, object] | None) -> datetime | None:
    if not progress or not isinstance(progress.get("written_at"), str):
        return None
    try:
        return datetime.fromisoformat(str(progress["written_at"])).astimezone(UTC)
    except ValueError:
        return None


def staleness(
    progress: Mapping[str, Mapping[str, object] | None],
    commits: Mapping[str, datetime | None],
    now: datetime,
    stale: timedelta,
) -> list[str]:
    """Why the stream is stale, one line per dataset; empty when fresh."""
    problems = []
    for dataset in TOPICS:
        written = progress_time(progress.get(dataset))
        if written is None:
            problems.append(f"{dataset}: no progress recorded")
        elif now - written > stale:
            problems.append(f"{dataset}: last progress {_minutes(now - written)} ago")
        if dataset in ALWAYS_BUSY:
            committed = commits.get(dataset)
            if committed is None:
                problems.append(f"{dataset}: no Bronze commit")
            elif now - committed > stale:
                problems.append(
                    f"{dataset}: last Bronze commit {_minutes(now - committed)} ago"
                )
    return problems


def read_progress(root: Path, namespace: str, dataset: str) -> dict | None:
    path = progress_path(root, namespace, dataset)
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    return value if isinstance(value, dict) else None


def report(
    client: BaseClient,
    env: Mapping[str, str],
    interval_end: datetime,
    *,
    checkpoint_root: Path = CHECKPOINT_ROOT,
    namespace: str = NAMESPACE,
    stale: timedelta = timedelta(minutes=DEFAULT_STALE_MINUTES),
    now: Callable[[], datetime] = lambda: datetime.now(UTC),
    metadata_of: Callable[..., dict | None] | None = None,
) -> None:
    """Store the hours and offsets; raise :class:`StreamStale` after that."""
    from open_data_platform.lakehouse.iceberg_catalog import table_metadata

    read_metadata = metadata_of or table_metadata
    observed = now()
    with state_transaction(env, "telemetry landing") as conn:
        for statement in DDL:
            conn.execute(statement)
        row = conn.execute(
            f"SELECT max(hour_start) FROM {SCHEMA}.telemetry_landing"
        ).fetchone()
    hours = hours_to_report(row[0] if row else None, interval_end)
    metadata = {d: read_metadata(client, env, namespace, table_name(d)) for d in TOPICS}
    progress = {d: read_progress(checkpoint_root, namespace, d) for d in TOPICS}
    stats = {d: snapshot_hours(metadata[d] or {}, hours) for d in TOPICS}
    with state_transaction(env, "telemetry landing") as conn:
        for dataset in TOPICS:
            for hour, s in stats[dataset].items():
                conn.execute(
                    f"INSERT INTO {SCHEMA}.telemetry_landing (hour_start, dataset,"
                    " snapshots, rows_added, files_added, bytes_added,"
                    " last_snapshot_id, recorded_at)"
                    " VALUES (%s, %s, %s, %s, %s, %s, %s, %s)"
                    " ON CONFLICT (hour_start, dataset) DO UPDATE SET"
                    " snapshots = EXCLUDED.snapshots, rows_added = EXCLUDED.rows_added,"
                    " files_added = EXCLUDED.files_added,"
                    " bytes_added = EXCLUDED.bytes_added,"
                    " last_snapshot_id = EXCLUDED.last_snapshot_id,"
                    " recorded_at = EXCLUDED.recorded_at",
                    (
                        hour,
                        dataset,
                        s.snapshots,
                        s.rows_added,
                        s.files_added,
                        s.bytes_added,
                        s.last_snapshot_id,
                        observed,
                    ),
                )
            p = progress[dataset]
            for o in offset_rows(p):
                conn.execute(
                    f"INSERT INTO {SCHEMA}.telemetry_offsets (observed_at, dataset,"
                    " kafka_partition, committed_end, broker_latest, lag, batch_id,"
                    " progress_at) VALUES (%s, %s, %s, %s, %s, %s, %s, %s)",
                    (
                        observed,
                        dataset,
                        o.partition,
                        o.committed_end,
                        o.broker_latest,
                        o.lag,
                        _opt_int(p.get("batch_id")) if p else None,
                        progress_time(p),
                    ),
                )
    commits = {d: last_commit(metadata[d]) for d in TOPICS}
    for dataset in TOPICS:
        last = hours[-1]
        s = stats[dataset][last]
        lags = [o.lag for o in offset_rows(progress[dataset]) if o.lag is not None]
        written = progress_time(progress[dataset])
        _say(
            f"{dataset} hour {last:%Y-%m-%dT%H}Z: rows {s.rows_added}, files"
            f" {s.files_added}, snapshots {s.snapshots}; lag"
            f" {sum(lags) if lags else 'unknown'} messages; last progress"
            f" {_minutes(observed - written) if written else 'never'} ago"
        )
    if len(hours) > 1:
        _say(f"reported {len(hours)} hours from {hours[0]:%Y-%m-%dT%H}Z")
    problems = staleness(progress, commits, observed, stale)
    for problem in problems:
        _say(f"STALE {problem}")
    if problems:
        raise StreamStale("; ".join(problems))


def _minutes(delta: timedelta) -> str:
    return f"{max(delta.total_seconds(), 0) / 60:.1f} min"


def _int(value: object) -> int:
    parsed = _opt_int(value)
    return 0 if parsed is None else parsed


def _opt_int(value: object) -> int | None:
    if isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, str) and value.lstrip("-").isdigit():
        return int(value)
    return None


def _say(message: str) -> None:
    print(f"telemetry_landing: {message}", flush=True)


def _parse_time(value: str) -> datetime:
    if not value:
        raise argparse.ArgumentTypeError("a run without a data interval")
    moment = datetime.fromisoformat(value)
    if moment.tzinfo is None:
        raise argparse.ArgumentTypeError("the time needs a UTC offset")
    return moment.astimezone(UTC)


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="telemetry_landing")
    modes = parser.add_subparsers(dest="mode", required=True)
    run = modes.add_parser("report")
    run.add_argument("--interval-end", type=_parse_time, required=True)
    run.add_argument(
        "--stale-minutes",
        type=int,
        default=int(
            os.environ.get("ODP_TELEMETRY_STALE_MINUTES", str(DEFAULT_STALE_MINUTES))
        ),
    )
    args = parser.parse_args(sys.argv[1:] if argv is None else argv)
    from open_data_platform.object_storage import client_from_env

    try:
        report(
            client_from_env(os.environ),
            os.environ,
            args.interval_end,
            stale=timedelta(minutes=args.stale_minutes),
        )
    except StepError as exc:
        _say(f"FAIL {exc}")
        return _failed(exc)
    except (Exception, KeyboardInterrupt) as exc:  # noqa: BLE001
        return _failed(exc)
    return 0


def _failed(exc: BaseException) -> int:
    step_failure.report(exc, step=STEP, layer="bronze", source_id=SOURCE_ID)
    return STALE_EXIT_CODE if isinstance(exc, StreamStale) else 1


if __name__ == "__main__":
    sys.exit(main())

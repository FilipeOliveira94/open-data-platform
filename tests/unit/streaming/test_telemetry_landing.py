"""The hourly landing report of the telemetry stream (ODP-98)."""

from __future__ import annotations

from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from open_data_platform.streaming import telemetry_bronze as tb
from open_data_platform.streaming import telemetry_landing as tl

H = datetime(2026, 12, 20, 13, tzinfo=UTC)


def _ms(moment: datetime) -> int:
    return int(moment.timestamp() * 1000)


def _snapshot(sid: int, at: datetime, rows: int, files: int, size: int) -> dict:
    return {
        "snapshot-id": sid,
        "timestamp-ms": _ms(at),
        "summary": {
            "operation": "append",
            "added-records": str(rows),
            "added-data-files": str(files),
            "added-files-size": str(size),
            "spark.sql.streaming.epochId": str(sid),
        },
    }


def test_hours_to_report_fill_missed_hours_and_rewrite_their_own() -> None:
    hours = tl.hours_to_report(None, H)
    assert hours == [H - timedelta(hours=1)]
    # Last stored 09:00; Airflow was away; the 13:00 run reports 10, 11, 12.
    assert tl.hours_to_report(H - timedelta(hours=4), H) == [
        H - timedelta(hours=3),
        H - timedelta(hours=2),
        H - timedelta(hours=1),
    ]
    # A re-run of the 13:00 run after 12:00 was stored rewrites 12:00.
    assert tl.hours_to_report(H - timedelta(hours=1), H) == [H - timedelta(hours=1)]
    # A re-run of an older run rewrites only its own hour.
    assert tl.hours_to_report(H, H - timedelta(hours=2)) == [H - timedelta(hours=3)]
    # Never more than 72 hours back.
    long = tl.hours_to_report(H - timedelta(days=30), H)
    assert len(long) == tl.MAX_HOURS and long[-1] == H - timedelta(hours=1)


def test_snapshot_hours_sum_each_hours_commits() -> None:
    h12 = H - timedelta(hours=1)
    metadata = {
        "snapshots": [
            _snapshot(1, h12 - timedelta(minutes=1), 999, 9, 9999),  # 11:59, other hour
            _snapshot(2, h12, 100, 1, 1000),
            _snapshot(3, h12 + timedelta(minutes=30), 50, 2, 700),
            _snapshot(4, H, 7, 1, 10),  # 13:00 belongs to the next hour
        ]
    }
    # A compaction (ODP-104) rewrites rows: not landed, not a stream commit.
    compaction = _snapshot(5, h12 + timedelta(minutes=40), 150, 1, 1500)
    compaction["summary"]["operation"] = "replace"
    later = _snapshot(6, H + timedelta(minutes=5), 0, 0, 0)
    later["summary"]["operation"] = "replace"
    metadata["snapshots"] += [compaction, later]
    stats = tl.snapshot_hours(metadata, [h12])
    assert stats == {
        h12: tl.HourStats(
            snapshots=2,
            rows_added=150,
            files_added=3,
            bytes_added=1700,
            last_snapshot_id=3,
        )
    }
    assert tl.snapshot_hours({}, [h12]) == {h12: tl.HourStats()}
    assert tl.last_commit(metadata) == H
    assert tl.last_commit(None) is None


def test_offset_rows_give_the_lag_per_partition() -> None:
    rows = tl.offset_rows({"end": {"0": 110, "1": 220}, "latest": {"0": 150, "1": 220}})
    assert [(r.partition, r.committed_end, r.broker_latest, r.lag) for r in rows] == [
        (0, 110, 150, 40),
        (1, 220, 220, 0),
    ]
    assert tl.offset_rows(None) == []
    assert tl.offset_rows({"end": {"0": 5}})[0].lag is None


def _progress(at: datetime) -> dict:
    return {"written_at": at.isoformat(), "end": {"0": 1}, "latest": {"0": 1}}


def test_staleness_checks_every_query_and_busy_commits() -> None:
    stale = timedelta(minutes=15)
    fresh = {d: _progress(H - timedelta(minutes=1)) for d in tb.TOPICS}
    commits = {"readings": H - timedelta(minutes=2), "health": H - timedelta(minutes=2)}
    assert tl.staleness(fresh, commits, H, stale) == []
    # Alerts and gateway need no commit; their progress is enough.
    assert tl.staleness(fresh, {**commits, "alerts": None}, H, stale) == []
    old = {**fresh, "gateway": _progress(H - timedelta(minutes=20))}
    assert tl.staleness(old, commits, H, stale) == [
        "gateway: last progress 20.0 min ago"
    ]
    quiet = {**commits, "readings": H - timedelta(minutes=30)}
    assert tl.staleness(fresh, quiet, H, stale) == [
        "readings: last Bronze commit 30.0 min ago"
    ]
    assert tl.staleness({**fresh, "health": None}, commits, H, stale) == [
        "health: no progress recorded"
    ]


class FakeConn:
    def __init__(self, store: dict) -> None:
        self.store = store

    def execute(self, sql: str, params: tuple = ()):
        self.store.setdefault("sql", []).append((sql, params))
        store = self.store

        class Result:
            def fetchone(self):
                return (store.get("last_hour"),)

        return Result()


def _report(tmp_path: Path, monkeypatch, metadata: dict, progress: dict, now: datetime):
    store: dict = {}

    @contextmanager
    def transaction(env, label):
        yield FakeConn(store)

    monkeypatch.setattr(tl, "state_transaction", transaction)
    for dataset, record in progress.items():
        tb.write_progress(tb.progress_path(tmp_path, "bronze", dataset), record)
    tl.report(
        None,
        {},
        H,
        checkpoint_root=tmp_path,
        now=lambda: now,
        metadata_of=lambda client, env, ns, table: metadata.get(table),
    )
    return store


def test_report_stores_hours_and_offsets_and_flags_a_stale_stream(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys
) -> None:
    h12 = H - timedelta(hours=1)
    busy = {"snapshots": [_snapshot(5, h12 + timedelta(minutes=58), 9000, 1, 400_000)]}
    metadata = {
        tb.table_name("readings"): busy,
        tb.table_name("health"): busy,
        tb.table_name("alerts"): None,  # not created yet
        tb.table_name("gateway"): {"snapshots": []},
    }
    progress = {d: _progress(H - timedelta(minutes=1)) for d in tb.TOPICS}
    store = _report(tmp_path, monkeypatch, metadata, progress, H)
    inserts = [p for s, p in store["sql"] if "telemetry_landing (hour_start" in s]
    assert sorted((p[1], p[3], p[4]) for p in inserts) == [
        ("alerts", 0, 0),
        ("gateway", 0, 0),
        ("health", 9000, 1),
        ("readings", 9000, 1),
    ]
    offsets = [p for s, p in store["sql"] if "telemetry_offsets (observed_at" in s]
    assert len(offsets) == 4 and all(p[5] == 0 for p in offsets)
    out = capsys.readouterr().out
    assert "readings hour 2026-12-20T12Z: rows 9000, files 1" in out

    # The consumer stopped 20 minutes ago: the run fails, so no Asset.
    old = {d: _progress(H - timedelta(minutes=20)) for d in tb.TOPICS}
    later = H + timedelta(minutes=5)
    with pytest.raises(tl.StreamStale, match=r"readings: last progress 25\.0 min ago"):
        _report(tmp_path, monkeypatch, metadata, old, later)
    assert "STALE readings: last progress 25.0 min ago" in capsys.readouterr().out


def test_report_sql_is_parameterized() -> None:
    source = Path(tl.__file__).read_text(encoding="utf-8")
    assert "VALUES (%s, %s, %s, %s, %s, %s, %s, %s)" in source
    assert ".format(" not in source

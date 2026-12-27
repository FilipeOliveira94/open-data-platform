"""The telemetry Silver run wrapper (ODP-99): gate, plan, record, checks."""

from __future__ import annotations

import json
import random
from collections import Counter
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from open_data_platform.streaming import telemetry_silver as ts
from open_data_platform.streaming import telemetry_silver_rules as r

NOW = datetime(2026, 12, 21, 10, tzinfo=UTC)


class FakeState:
    """The few statements the wrapper sends to the catalog database."""

    def __init__(self, runs: list[dict] | None = None) -> None:
        self.statements: list[str] = []
        self.runs = list(runs or [])
        self.locked = False
        self.pending: dict[str, tuple] = {}
        self.started: list[str] = []

    @contextmanager
    def transaction(self, _env, _label):
        yield self

    def execute(self, statement: str, params=()):
        text = " ".join(statement.split())
        rows: list[tuple] = []
        self.statements.append(text)
        if text.startswith("SELECT pg_try_advisory_lock"):
            rows = [(not self.locked,)]
            self.locked = True
        elif text.startswith("SELECT pg_advisory_unlock"):
            self.locked = False
        elif text.startswith("SELECT 1 FROM"):
            rows = [(1,)] if any(x["run_label"] == params[0] for x in self.runs) else []
        elif text.startswith("SELECT run_label, readings_snapshot_id"):
            ordered = sorted(self.runs, key=lambda x: x["finished_at"], reverse=True)
            rows = [
                (
                    x["run_label"],
                    x["readings_snapshot_id"],
                    x["health_snapshot_id"],
                    x["alerts_snapshot_id"],
                    x["devices_snapshot_id"],
                    x["watermark"],
                )
                for x in ordered[:1]
            ]
        elif text.startswith("INSERT INTO lakehouse_state.telemetry_silver_runs"):
            keys = (
                "run_label started_at finished_at readings_snapshot_id"
                " health_snapshot_id alerts_snapshot_id devices_snapshot_id"
                " full_rebuild watermark"
                " result check_status"
            ).split()
            self.runs.append(dict(zip(keys, params, strict=True)))
        elif text.startswith("SELECT kind, hours_from"):
            rows = [(k, *v) for k, v in self.pending.items()]
        elif text.startswith("INSERT INTO lakehouse_state.telemetry_silver_pending"):
            self.pending[params[0]] = (params[1], params[2])
        elif text.startswith("DELETE FROM lakehouse_state.telemetry_silver_pending"):
            for kind in params[0]:
                self.pending.pop(kind, None)
        elif text.startswith("INSERT INTO lakehouse_state.telemetry_silver_started"):
            self.started.append(params[0])
        elif text == "DELETE FROM lakehouse_state.telemetry_silver_started":
            self.started.clear()
        return _Cursor(rows)


class _Cursor:
    def __init__(self, rows: list[tuple]) -> None:
        self.rows = rows

    def fetchone(self):
        return self.rows[0] if self.rows else None

    def fetchall(self):
        return self.rows


def _metadata(snapshots: dict[str, int | None]):
    def read(namespace: str, table: str):
        value = snapshots.get(f"{namespace}.{table}")
        return None if value is None else {"current-snapshot-id": value}

    return read


CURRENT = {
    "bronze.bioguardia_telemetry__readings": 11,
    "bronze.bioguardia_telemetry__health": 12,
    "bronze.bioguardia_telemetry__alerts": 14,
    "silver.bioguardia_ops__devices_scd2": 13,
}


def _run(state: FakeState, tmp_path: Path, monkeypatch, *, spark_status=0, **kw):
    monkeypatch.setattr(ts, "state_transaction", state.transaction)
    calls: list[list[str]] = []

    def spark(command, _env):
        calls.append(list(command))
        if spark_status == 0:
            plan = r.JobPlan.from_json(Path(command[4]).read_text(encoding="utf-8"))
            Path(command[6]).write_text(
                json.dumps(
                    {"run_label": plan.run_label, "watermark": None, "streams": {}}
                ),
                encoding="utf-8",
            )
        return spark_status

    check_open = kw.pop("check_open", False)
    status = ts.run(
        {"ODP_WAREHOUSE_BUCKET": "odp-warehouse", "ODP_SPARK_DIR": "/spark"},
        run_label=kw.pop("run_label", "r2"),
        work_root=tmp_path,
        run_command=spark,
        metadata_of=_metadata(kw.pop("current", CURRENT)),
        devices_check_open=lambda: check_open,
        now=lambda: NOW,
        **kw,
    )
    return status, calls


def _recorded(label: str, readings=11, health=12, devices=13, alerts=14) -> dict:
    return {
        "run_label": label,
        "finished_at": NOW,
        "readings_snapshot_id": readings,
        "health_snapshot_id": health,
        "alerts_snapshot_id": alerts,
        "devices_snapshot_id": devices,
        "watermark": None,
    }


def test_nothing_new_starts_no_spark(tmp_path, monkeypatch) -> None:
    state = FakeState([_recorded("r1")])
    status, calls = _run(state, tmp_path, monkeypatch)
    assert status == ts.SKIP_EXIT_CODE
    assert calls == []
    assert [x["run_label"] for x in state.runs] == ["r1"]


def test_a_run_reads_from_the_last_snapshots_and_records_the_new(
    tmp_path, monkeypatch
) -> None:
    state = FakeState([_recorded("r1", readings=5, health=6, devices=7, alerts=8)])
    status, calls = _run(state, tmp_path, monkeypatch)
    assert status == 0
    assert calls[0][:3] == ["bash", "/spark/run_spark_kafka.sh", "telemetry_silver.py"]
    plan = r.JobPlan.from_json(Path(calls[0][4]).read_text(encoding="utf-8"))
    assert plan.start == {"readings": 5, "health": 6, "alerts": 8, "devices": 7}
    assert plan.end == {"readings": 11, "health": 12, "alerts": 14, "devices": 13}
    new = state.runs[-1]
    assert (new["run_label"], new["readings_snapshot_id"], new["check_status"]) == (
        "r2",
        11,
        ts.CHECK_OPEN,
    )
    assert new["alerts_snapshot_id"] == 14
    assert not state.locked


def test_a_stack_from_before_alerts_reads_them_all_once(tmp_path, monkeypatch) -> None:
    """The last run predates ODP-203: its alerts snapshot is NULL."""
    earlier = {"finished_at": NOW - timedelta(hours=1)}
    state = FakeState([_recorded("r1", alerts=None) | earlier])
    # Invalid input leaves no state row behind.
    bad = ("2026-12-20T05:00:00+00:00", "2026-12-20T05:00:00+00:00")
    with pytest.raises(r.TelemetrySilverError):
        _run(state, tmp_path, monkeypatch, run_label="bad", backfill=bad)
    assert [x["run_label"] for x in state.runs] == ["r1"] and state.pending == {}
    # A killed job neither: the next run still starts without an alerts snapshot.
    with pytest.raises(r.TelemetrySilverError):
        _run(state, tmp_path, monkeypatch, run_label="killed", spark_status=1)
    assert [x["run_label"] for x in state.runs] == ["r1"]

    status, calls = _run(state, tmp_path, monkeypatch, run_label="r2")
    assert status == 0
    plan = r.JobPlan.from_json(Path(calls[0][4]).read_text(encoding="utf-8"))
    assert (plan.start["alerts"], plan.end["alerts"]) == (None, 14)
    for name in ("readings", "health", "devices"):
        assert plan.start[name] == plan.end[name], name  # nothing read twice
    assert state.runs[-1]["alerts_snapshot_id"] == 14
    status, calls = _run(state, tmp_path, monkeypatch, run_label="r3")
    assert (status, calls) == (ts.SKIP_EXIT_CODE, [])


def test_the_state_table_gains_the_alerts_column_before_it_is_read(
    tmp_path, monkeypatch
) -> None:
    state = FakeState([_recorded("r1")])
    _run(state, tmp_path, monkeypatch)
    added = next(
        i
        for i, s in enumerate(state.statements)
        if s.startswith("ALTER TABLE lakehouse_state.telemetry_silver_runs")
    )
    assert (
        "ADD COLUMN IF NOT EXISTS alerts_snapshot_id bigint" in state.statements[added]
    )
    created = [i for i, s in enumerate(state.statements) if "runs ( run_label" in s]
    read = [
        i for i, s in enumerate(state.statements) if s.startswith("SELECT run_label")
    ]
    assert created[0] < added < read[0]


def test_a_failed_job_records_nothing(tmp_path, monkeypatch) -> None:
    state = FakeState([_recorded("r1", readings=5)])
    with pytest.raises(r.TelemetrySilverError, match="status 1"):
        _run(state, tmp_path, monkeypatch, spark_status=1)
    assert [x["run_label"] for x in state.runs] == ["r1"]
    assert not state.locked


def test_an_open_devices_check_keeps_the_devices_snapshot(
    tmp_path, monkeypatch
) -> None:
    state = FakeState([_recorded("r1", readings=5, devices=7)])
    status, calls = _run(state, tmp_path, monkeypatch, check_open=True)
    assert status == 0
    plan = r.JobPlan.from_json(Path(calls[0][4]).read_text(encoding="utf-8"))
    assert plan.start["devices"] == plan.end["devices"] == 7
    assert state.runs[-1]["devices_snapshot_id"] == 7


def test_a_run_label_runs_once_and_a_held_lock_refuses(tmp_path, monkeypatch) -> None:
    state = FakeState([_recorded("r1", readings=5)])
    # A retry of a recorded run (the task failed after recording) succeeds
    # without Spark.
    assert _run(state, tmp_path, monkeypatch, run_label="r1") == (0, [])
    assert [x["run_label"] for x in state.runs] == ["r1"]
    state.locked = True
    with pytest.raises(r.TelemetrySilverError, match="holds the lock"):
        _run(state, tmp_path, monkeypatch)


@pytest.mark.parametrize("before", [[], ["r1"]])
def test_a_killed_run_stays_started_until_a_run_is_recorded(
    before, tmp_path, monkeypatch
) -> None:
    # Also the first run of a stack: nothing else says its tables are partial.
    state = FakeState([_recorded(label, readings=5) for label in before])
    with pytest.raises(r.TelemetrySilverError):
        _run(state, tmp_path, monkeypatch, run_label="killed", spark_status=1)
    assert state.started == ["killed"]
    assert state.pending == {}
    status, _calls = _run(state, tmp_path, monkeypatch, run_label="r2")
    assert status == 0
    assert state.started == []


def test_a_skipped_run_is_not_started(tmp_path, monkeypatch) -> None:
    state = FakeState([_recorded("r1")])
    status, calls = _run(state, tmp_path, monkeypatch, run_label="r2")
    assert (status, calls) == (ts.SKIP_EXIT_CODE, [])
    assert state.started == []


def test_a_killed_rebuild_is_redone_by_the_next_run(tmp_path, monkeypatch) -> None:
    state = FakeState([_recorded("r1", readings=5)])
    with pytest.raises(r.TelemetrySilverError):
        _run(
            state,
            tmp_path,
            monkeypatch,
            run_label="rb",
            full_rebuild=True,
            spark_status=1,
        )
    assert set(state.pending) == {ts.REBUILD}
    status, calls = _run(state, tmp_path, monkeypatch, run_label="r2")
    assert status == 0
    plan = r.JobPlan.from_json(Path(calls[0][4]).read_text(encoding="utf-8"))
    assert plan.full_rebuild
    assert state.runs[-1]["full_rebuild"] is True
    assert state.pending == {}


def test_a_killed_backfill_widens_the_next_one(tmp_path, monkeypatch) -> None:
    state = FakeState([_recorded("r1")])
    first = ("2026-12-20T01:00:00+00:00", "2026-12-20T05:00:00+00:00")
    with pytest.raises(r.TelemetrySilverError):
        _run(
            state, tmp_path, monkeypatch, run_label="b1", backfill=first, spark_status=1
        )
    assert state.pending == {ts.BACKFILL: first}
    second = ("2026-12-20T03:00:00+00:00", "2026-12-20T09:00:00+00:00")
    _status, calls = _run(state, tmp_path, monkeypatch, run_label="b2", backfill=second)
    plan = r.JobPlan.from_json(Path(calls[0][4]).read_text(encoding="utf-8"))
    assert (plan.backfill_from, plan.backfill_to) == (first[0], second[1])
    assert state.pending == {}


@pytest.mark.parametrize(
    "hours",
    [
        ("2026-12-20T01:30:00+00:00", "2026-12-20T05:00:00+00:00"),
        ("2026-12-20T05:00:00+00:00", "2026-12-20T05:00:00+00:00"),
        ("2026-12-20T01:00:00", "2026-12-20T05:00:00+00:00"),
        ("yesterday", "2026-12-20T05:00:00+00:00"),
        ("0001-01-01T00:00:00+01:00", "2026-12-20T05:00:00+00:00"),
    ],
)
def test_a_bad_backfill_range_is_refused_before_it_is_stored(
    hours, tmp_path, monkeypatch
) -> None:
    state = FakeState([_recorded("r1")])
    with pytest.raises(r.TelemetrySilverError):
        _run(state, tmp_path, monkeypatch, run_label="b1", backfill=hours)
    assert state.pending == {}
    # The next plain run is not wedged by it.
    status, _calls = _run(state, tmp_path, monkeypatch, run_label="r2")
    assert status in (0, ts.SKIP_EXIT_CODE)


# -- property test: every Bronze commit is read, whatever happened before ----------


class _Lake:
    """Bronze as commits per stream, Silver as the commits each stream holds,
    and the Spark job as a reader of the plan's snapshot range."""

    def __init__(self) -> None:
        self.commits: dict[str, list[int]] = {s: [] for s in r.STREAMS}
        self.silver: dict[str, set[int]] = {s: set() for s in r.STREAMS}
        self.reads: Counter[tuple[str, int]] = Counter()
        self.devices: int | None = None
        self.next = 100
        self.kill_after: int | None = None  # streams committed before a kill
        self.plan: r.JobPlan | None = None

    def commit(self, stream: str) -> None:
        self.next += 1
        self.commits[stream].append(self.next)

    def metadata(self, namespace: str, table: str):
        if table == r.DEVICES_TABLE.split(".")[1]:
            value = self.devices
        else:
            held = self.commits[table.removeprefix(f"{r.SOURCE_ID}__")]
            value = held[-1] if held else None
        return None if value is None else {"current-snapshot-id": value}

    def spark(self, command, _env) -> int:
        plan = r.JobPlan.from_json(Path(command[4]).read_text(encoding="utf-8"))
        self.plan = plan
        for done, stream in enumerate(plan.streams):
            if self.kill_after is not None and done >= self.kill_after:
                return 137
            start, end = plan.start[stream], plan.end[stream]
            if end is None:
                continue
            fresh = plan.full_rebuild or start is None
            held = {c for c in self.commits[stream] if c <= end}
            new = held if fresh else {c for c in held if c > start}
            if self.kill_after is None and not plan.full_rebuild:
                self.reads.update((stream, c) for c in new)
            self.silver[stream] = (
                held if plan.full_rebuild else self.silver[stream] | new
            )
        if self.kill_after is not None:
            return 137  # killed after its last commit, before the wrapper knew
        Path(command[6]).write_text(
            json.dumps({"run_label": plan.run_label, "watermark": None, "streams": {}}),
            encoding="utf-8",
        )
        return 0


def test_every_commit_reaches_silver_once_over_random_histories(
    tmp_path, monkeypatch
) -> None:
    """300 random histories of commits, runs, kills, rebuilds, backfills and
    open devices checks, half of them on a stack whose first runs predate the
    alerts stream. After every recorded run, Silver holds each commit of each
    stream; no recorded run but a rebuild reads a commit twice (L302: the
    shapes seen are asserted)."""
    seen: set[str] = set()
    for case in range(300):
        rng = random.Random(case)
        lake, state = _Lake(), FakeState()
        monkeypatch.setattr(ts, "state_transaction", state.transaction)
        if rng.random() < 0.5:
            # What the job before ODP-203 left: alerts in Bronze, not in Silver.
            for stream in rng.choices(r.STREAMS, k=rng.randint(1, 8)):
                lake.commit(stream)
            old = {
                s: lake.commits[s][-1] if lake.commits[s] else None for s in r.STREAMS
            }
            if old["readings"] is not None or old["health"] is not None:
                for stream in ("readings", "health"):
                    lake.silver[stream] = set(lake.commits[stream])
                    lake.reads.update((stream, c) for c in lake.commits[stream])
                state.runs.append(
                    _recorded("old", old["readings"], old["health"], None, None)
                    | {"finished_at": NOW - timedelta(days=1)}
                )
                seen.add("upgrade" if old["alerts"] else "upgrade_without_alerts_table")
        for step in range(rng.randint(3, 12)):
            for stream in rng.sample(r.STREAMS, k=rng.randint(0, 3)):
                lake.commit(stream)
            if rng.random() < 0.3:
                lake.next += 1
                lake.devices = lake.next
            check_open = rng.random() < 0.2
            lake.kill_after = rng.choice((None, None, None, 0, 1, 2, 3))
            rebuild = rng.random() < 0.1
            backfill = None
            if rng.random() < 0.15:
                backfill = ("2026-12-20T01:00:00+00:00", "2026-12-20T05:00:00+00:00")
            before = len(state.runs)
            lake.plan = None
            moment = NOW + timedelta(minutes=step)
            try:
                status = ts.run(
                    {"ODP_WAREHOUSE_BUCKET": "odp-warehouse"},
                    run_label=f"c{case}-{step}",
                    work_root=tmp_path,
                    full_rebuild=rebuild,
                    backfill=backfill,
                    run_command=lake.spark,
                    metadata_of=lake.metadata,
                    devices_check_open=lambda check_open=check_open: check_open,
                    now=lambda moment=moment: moment,
                )
            except r.TelemetrySilverError:
                assert len(state.runs) == before
                seen.add(f"killed_after_{lake.kill_after}")
                continue
            if status == ts.SKIP_EXIT_CODE:
                assert lake.plan is None and len(state.runs) == before
                if state.runs and not check_open:
                    # A skip never leaves a commit of any stream behind.
                    for stream in r.STREAMS:
                        assert lake.silver[stream] == set(lake.commits[stream]), case
                    seen.add("nothing_new")
                else:
                    seen.add("waits")
                continue
            assert len(state.runs) == before + 1
            for stream in r.STREAMS:
                assert lake.silver[stream] == set(lake.commits[stream]), (case, stream)
            if lake.plan.full_rebuild:
                seen.add("rebuild")
            if lake.plan.backfill_from:
                seen.add("backfill")
            if not lake.commits["alerts"]:
                seen.add("no_alerts_table")
            starts = lake.plan.start
            if starts["alerts"] == lake.plan.end["alerts"] is not None:
                seen.add("alerts_unchanged")
            if starts["alerts"] and not lake.plan.full_rebuild:
                seen.add("alerts_incremental")
        assert max(lake.reads.values(), default=0) <= 1, case
    assert seen == {
        "upgrade",
        "upgrade_without_alerts_table",
        "killed_after_0",
        "killed_after_1",
        "killed_after_2",
        "killed_after_3",
        "nothing_new",
        "waits",
        "rebuild",
        "backfill",
        "no_alerts_table",
        "alerts_unchanged",
        "alerts_incremental",
    }


def test_widen_keeps_the_hull() -> None:
    a = ("2026-12-20T01:00:00+00:00", "2026-12-20T05:00:00+00:00")
    assert ts.widen(None, None) is None
    assert ts.widen(a, None) == a
    assert ts.widen(None, a) == a
    # Offsets differ, the instants decide.
    b = ("2026-12-19T23:00:00-03:00", "2026-12-20T03:00:00+00:00")
    assert ts.widen(b, a) == ("2026-12-20T01:00:00+00:00", "2026-12-20T05:00:00+00:00")


def test_rebuild_reads_everything_and_backfill_names_its_hours(
    tmp_path, monkeypatch
) -> None:
    state = FakeState([_recorded("r1")])
    _status, calls = _run(state, tmp_path, monkeypatch, full_rebuild=True)
    plan = r.JobPlan.from_json(Path(calls[0][4]).read_text(encoding="utf-8"))
    assert plan.full_rebuild
    assert [plan.start[s] for s in r.STREAMS] == [None, None, None]
    hours = ("2026-12-20T01:00:00+00:00", "2026-12-20T05:00:00+00:00")
    _status, calls = _run(state, tmp_path, monkeypatch, run_label="r3", backfill=hours)
    plan = r.JobPlan.from_json(Path(calls[0][4]).read_text(encoding="utf-8"))
    assert (plan.backfill_from, plan.backfill_to) == hours
    assert plan.start["readings"] == 11


def test_checks_name_tables_and_labels_only() -> None:
    planted = ("SMK-000123-20261220-R000042", "SMK-000123", "ZONE-0042")
    label = "asset_triggered__2026-12-21T10:00:05+00:00"
    assert len(ts.check_statements([label])) == 11
    snapshots = r.Snapshots(readings=11, health=12, alerts=14, devices=13)
    statements = ts.check_statements([label], snapshots)
    assert len(statements) == 14
    complete = [s for n, s in statements if "every Bronze event" in n]
    for statement, stream, snapshot in zip(
        complete, r.STREAMS, (11, 12, 14), strict=True
    ):
        assert f"{r.bronze_table(stream)} FOR VERSION AS OF {snapshot}" in statement
        assert f"dataset = '{stream}'" in statement
        assert r.qualified(f"{stream}_quarantine") in statement
    for name, statement in statements:
        assert not any(p in statement for p in planted), name
        assert "silver_audit.telemetry_changed_hours" in statement, name
    with pytest.raises(r.TelemetrySilverError):
        ts.check_statements(["r1' OR '1'='1"])


def test_checks_before_alerts_were_read_do_not_ask_for_their_tables() -> None:
    """A run recorded before ODP-203 still waits for its check: the alerts
    tables do not exist until the next run, and Trino would fail on them."""
    before = r.Snapshots(readings=11, health=12, alerts=None, devices=13)
    statements = ts.check_statements(["r1"], before)
    assert len(statements) == 10
    assert not any("alerts" in name or "alerts" in s for name, s in statements)


def test_check_records_the_outcome(monkeypatch) -> None:
    class Checked(FakeState):
        def execute(self, statement, params=()):
            text = " ".join(statement.split())
            if text.startswith("SELECT run_label FROM"):
                return _Cursor([("r1",), ("r2",)])
            if text.startswith("UPDATE"):
                self.updated = params
                return _Cursor([])
            return super().execute(statement, params)

    state = Checked([_recorded("r2")])
    monkeypatch.setattr(ts, "state_transaction", state.transaction)
    seen: list[str] = []

    def scalar(statement, _env):
        seen.append(statement)
        return "0"

    assert ts.check({}, scalar=scalar, now=lambda: NOW) == 0
    assert state.updated[0] == ts.CHECK_PASSED and state.updated[2] == ["r1", "r2"]
    # The completeness checks read Bronze at the last run's snapshots.
    assert sum("FOR VERSION AS OF 11" in s for s in seen) == 1
    with pytest.raises(r.TelemetrySilverError, match=r"14 of 14 checks failed: rea"):
        ts.check({}, scalar=lambda _s, _e: "3", now=lambda: NOW)
    assert state.updated[0] == ts.CHECK_FAILED
    assert not state.locked
    state.locked = True
    with pytest.raises(r.TelemetrySilverError, match="holds the lock"):
        ts.check({}, scalar=scalar, now=lambda: NOW)


@pytest.mark.parametrize(
    ("tables", "unfinished", "passed"),
    [
        ((None, None, None), 9, True),  # a batch-only stack never ran it
        (("runs", "pending", "started"), 0, True),
        (("runs", "pending", "started"), 1, False),
        # The last Silver run was before the started table existed.
        (("runs", "pending", None), 0, True),
        (("runs", "pending", None), 1, False),
    ],
)
def test_checks_passed_needs_every_run_checked(
    monkeypatch, tables, unfinished, passed
) -> None:
    class Asked(FakeState):
        def execute(self, statement, params=()):
            text = " ".join(statement.split())
            if text.startswith("SELECT to_regclass"):
                return _Cursor([tables])
            assert "check_status <> %s" in text and params == (ts.CHECK_PASSED,)
            assert "telemetry_silver_pending" in text
            assert ("telemetry_silver_started" in text) is (tables[2] is not None)
            return _Cursor([(unfinished,)])

    monkeypatch.setattr(ts, "state_transaction", Asked().transaction)
    assert ts.checks_passed({}) is passed

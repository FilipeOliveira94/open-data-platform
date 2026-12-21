"""The telemetry Silver run wrapper (ODP-99): gate, plan, record, checks."""

from __future__ import annotations

import json
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path

import pytest

from open_data_platform.streaming import telemetry_silver as ts
from open_data_platform.streaming import telemetry_silver_rules as r

NOW = datetime(2026, 12, 21, 10, tzinfo=UTC)


class FakeState:
    """The few statements the wrapper sends to the catalog database."""

    def __init__(self, runs: list[dict] | None = None) -> None:
        self.runs = list(runs or [])
        self.locked = False

    @contextmanager
    def transaction(self, _env, _label):
        yield self

    def execute(self, statement: str, params=()):
        text = " ".join(statement.split())
        rows: list[tuple] = []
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
                    x["devices_snapshot_id"],
                    x["watermark"],
                )
                for x in ordered[:1]
            ]
        elif text.startswith("INSERT INTO lakehouse_state.telemetry_silver_runs"):
            keys = (
                "run_label started_at finished_at readings_snapshot_id"
                " health_snapshot_id devices_snapshot_id full_rebuild watermark"
                " result check_status"
            ).split()
            self.runs.append(dict(zip(keys, params, strict=True)))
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


def _recorded(label: str, readings=11, health=12, devices=13) -> dict:
    return {
        "run_label": label,
        "finished_at": NOW,
        "readings_snapshot_id": readings,
        "health_snapshot_id": health,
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
    state = FakeState([_recorded("r1", readings=5, health=6, devices=7)])
    status, calls = _run(state, tmp_path, monkeypatch)
    assert status == 0
    assert calls[0][:3] == ["bash", "/spark/run_spark_kafka.sh", "telemetry_silver.py"]
    plan = r.JobPlan.from_json(Path(calls[0][4]).read_text(encoding="utf-8"))
    assert plan.start == {"readings": 5, "health": 6, "devices": 7}
    assert plan.end == {"readings": 11, "health": 12, "devices": 13}
    new = state.runs[-1]
    assert (new["run_label"], new["readings_snapshot_id"], new["check_status"]) == (
        "r2",
        11,
        ts.CHECK_OPEN,
    )
    assert not state.locked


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
    with pytest.raises(r.TelemetrySilverError, match="already recorded"):
        _run(state, tmp_path, monkeypatch, run_label="r1")
    state.locked = True
    with pytest.raises(r.TelemetrySilverError, match="holds the lock"):
        _run(state, tmp_path, monkeypatch)


def test_rebuild_reads_everything_and_backfill_names_its_hours(
    tmp_path, monkeypatch
) -> None:
    state = FakeState([_recorded("r1")])
    _status, calls = _run(state, tmp_path, monkeypatch, full_rebuild=True)
    plan = r.JobPlan.from_json(Path(calls[0][4]).read_text(encoding="utf-8"))
    assert plan.full_rebuild
    assert (plan.start["readings"], plan.start["health"]) == (None, None)
    hours = ("2026-12-20T01:00:00+00:00", "2026-12-20T05:00:00+00:00")
    _status, calls = _run(state, tmp_path, monkeypatch, run_label="r3", backfill=hours)
    plan = r.JobPlan.from_json(Path(calls[0][4]).read_text(encoding="utf-8"))
    assert (plan.backfill_from, plan.backfill_to) == hours
    assert plan.start["readings"] == 11


def test_checks_name_tables_and_labels_only() -> None:
    planted = ("SMK-000123-20261220-R000042", "SMK-000123", "ZONE-0042")
    statements = ts.check_statements(["asset_triggered__2026-12-21T10:00:05+00:00"])
    assert len(statements) == 8
    for name, statement in statements:
        assert not any(p in statement for p in planted), name
        assert "silver_audit.telemetry_changed_hours" in statement, name
    with pytest.raises(r.TelemetrySilverError):
        ts.check_statements(["r1' OR '1'='1"])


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

    state = Checked()
    monkeypatch.setattr(ts, "state_transaction", state.transaction)
    assert ts.check({}, scalar=lambda _s, _e: "0", now=lambda: NOW) == 0
    assert state.updated[0] == ts.CHECK_PASSED and state.updated[2] == ["r1", "r2"]
    assert ts.check({}, scalar=lambda _s, _e: "3", now=lambda: NOW) == 1
    assert state.updated[0] == ts.CHECK_FAILED

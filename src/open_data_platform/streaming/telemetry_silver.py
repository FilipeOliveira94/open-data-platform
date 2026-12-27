"""Telemetry Silver and hourly aggregates (ODP-99): run, check, status.

``python -m open_data_platform.streaming.telemetry_silver <mode>``; the
``telemetry_silver_hourly`` DAG runs ``run`` then ``check`` on each
``bronze_bioguardia_telemetry`` Asset event, and ``make telemetry-silver
ARGS=…`` runs any mode.

- ``run``: under a PostgreSQL advisory lock (one run at a time, DAG or
  ``make``), read the current snapshot of the Bronze tables and of the
  devices Type 2 table from the catalog, without Spark, and decide with
  :func:`telemetry_silver_rules.decide`. With nothing new it exits
  :data:`SKIP_EXIT_CODE` and starts no Spark. Otherwise it writes the plan,
  runs the Spark job (``run_spark_kafka.sh telemetry_silver.py``) and, on
  success, records the run in ``lakehouse_state.telemetry_silver_runs``
  with its check ``open``. A failed job records nothing, so the next run
  starts from the same snapshots and recomputes a superset of hours.
- ``check``: Trino counts that must be 0 over the hours recorded for every
  run whose check is not ``passed``; each run then turns ``passed`` or
  ``failed``. Nothing to check exits :data:`SKIP_EXIT_CODE`.
- ``status``: the last runs with their counts.

Output is counts, snapshot ids, hours and run labels only.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from collections.abc import Callable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path

from open_data_platform.lakehouse.child_failure import (
    job_cause,
    left_cause,
    run_process,
    silence_children,
)
from open_data_platform.lakehouse.promotion_registry import SCHEMA, state_transaction
from open_data_platform.step_failure import StepError, report
from open_data_platform.streaming.telemetry_silver_rules import (
    AHEAD_LIMIT,
    AUDIT_NAMESPACE,
    BEHIND_LIMIT,
    BRONZE_NAMESPACE,
    CAUSE_SUFFIX,
    DEVICES_CHECK,
    DEVICES_SOURCE,
    DEVICES_TABLE,
    RUN,
    SILVER_NAMESPACE,
    SKIP,
    SOURCE_ID,
    STREAMS,
    JobPlan,
    LastRun,
    Snapshots,
    TelemetrySilverError,
    bronze_table,
    changed_hours_table,
    decide,
    parse_hour,
    qualified,
    require_run_label,
    stream_tables,
)

SKIP_EXIT_CODE = 99
TRINO_CATALOG = "iceberg"
LOCK_KEY = 990_099  # pg advisory lock: one telemetry Silver run at a time
CHECK_OPEN = "open"
CHECK_PASSED = "passed"
CHECK_FAILED = "failed"

DDL = (
    f"CREATE SCHEMA IF NOT EXISTS {SCHEMA}",
    f"""CREATE TABLE IF NOT EXISTS {SCHEMA}.telemetry_silver_runs (
        run_label text PRIMARY KEY,
        started_at timestamptz NOT NULL,
        finished_at timestamptz NOT NULL,
        readings_snapshot_id bigint,
        health_snapshot_id bigint,
        devices_snapshot_id bigint,
        full_rebuild boolean NOT NULL,
        watermark timestamptz,
        result jsonb NOT NULL,
        check_status text NOT NULL
            CHECK (check_status IN ('open', 'passed', 'failed')),
        checked_at timestamptz
    )""",
    # The alerts stream came later (ODP-203). NULL in the runs before it, so
    # the next run reads every alert in Bronze.
    f"ALTER TABLE {SCHEMA}.telemetry_silver_runs"
    " ADD COLUMN IF NOT EXISTS alerts_snapshot_id bigint",
    # A rebuild or backfill that started and did not finish: the next run
    # redoes it, so an unfinished one is never left behind silently.
    f"""CREATE TABLE IF NOT EXISTS {SCHEMA}.telemetry_silver_pending (
        kind text PRIMARY KEY CHECK (kind IN ('rebuild', 'backfill')),
        hours_from text,
        hours_to text,
        run_label text NOT NULL,
        started_at timestamptz NOT NULL
    )""",
    # A run whose Spark job started and that is not recorded yet: in flight, or
    # killed between two table commits. checks_passed reads it (ODP-142). The
    # next recorded run starts from the same snapshots, so it clears them all.
    f"""CREATE TABLE IF NOT EXISTS {SCHEMA}.telemetry_silver_started (
        run_label text PRIMARY KEY,
        started_at timestamptz NOT NULL
    )""",
)
REBUILD = "rebuild"
BACKFILL = "backfill"

# The step in the failure line, by mode: the Airflow task, with hyphens.
STEPS = {
    "run": "telemetry-silver",
    "check": "telemetry-silver-checks",
    "status": "telemetry-silver-status",
}

ProcessRunner = Callable[[Sequence[str], Mapping[str, str]], int]


def _say(message: str) -> None:
    print(f"telemetry_silver: {message}", flush=True)


# -- state ------------------------------------------------------------------------


def last_run(conn) -> LastRun | None:
    row = conn.execute(
        f"SELECT run_label, readings_snapshot_id, health_snapshot_id,"
        f" alerts_snapshot_id, devices_snapshot_id, watermark"
        f" FROM {SCHEMA}.telemetry_silver_runs"
        " ORDER BY finished_at DESC LIMIT 1"
    ).fetchone()
    if row is None:
        return None
    snapshots = Snapshots(readings=row[1], health=row[2], alerts=row[3], devices=row[4])
    return LastRun(row[0], snapshots, row[5])


def pending(conn) -> dict[str, tuple[str | None, str | None]]:
    """Unfinished rebuild or backfill: kind -> (hours_from, hours_to)."""
    rows = conn.execute(
        f"SELECT kind, hours_from, hours_to FROM {SCHEMA}.telemetry_silver_pending"
    ).fetchall()
    return {row[0]: (row[1], row[2]) for row in rows}


def check_hours(hours: tuple[str, str] | None) -> None:
    """Reject a backfill range the job would refuse, before it is stored as
    pending (a stored bad range would fail every later run)."""
    if hours is None:
        return
    try:
        low, high = parse_hour(hours[0]), parse_hour(hours[1])
    except (ValueError, OverflowError) as error:
        raise TelemetrySilverError("a backfill bound is not an ISO time") from error
    if high <= low:
        raise TelemetrySilverError("backfill end must be after its start")


def widen(
    asked: tuple[str, str] | None, left: tuple[str | None, str | None] | None
) -> tuple[str, str] | None:
    """The smallest hour range holding both backfills."""
    if left is None or left[0] is None or left[1] is None:
        return asked
    if asked is None:
        return (left[0], left[1])
    low = min((asked[0], left[0]), key=parse_hour)
    high = max((asked[1], left[1]), key=parse_hour)
    return (low, high)


def _snapshot(metadata: Mapping[str, object] | None) -> int | None:
    if not metadata:
        return None
    value = metadata.get("current-snapshot-id")
    if isinstance(value, int) and value >= 0:
        return value
    return None


def current_snapshots(
    metadata_of: Callable[[str, str], Mapping[str, object] | None],
) -> Snapshots:
    """The tables' current snapshot ids from the catalog, without Spark."""
    devices_ns, devices_table = DEVICES_TABLE.split(".")
    return Snapshots(
        readings=_snapshot(metadata_of(BRONZE_NAMESPACE, f"{SOURCE_ID}__readings")),
        health=_snapshot(metadata_of(BRONZE_NAMESPACE, f"{SOURCE_ID}__health")),
        alerts=_snapshot(metadata_of(BRONZE_NAMESPACE, f"{SOURCE_ID}__alerts")),
        devices=_snapshot(metadata_of(devices_ns, devices_table)),
    )


def build_plan(
    run_label: str,
    bucket: str,
    last: LastRun | None,
    current: Snapshots,
    devices: int | None,
    *,
    full_rebuild: bool,
    backfill: tuple[str, str] | None,
) -> JobPlan:
    """The Spark job's plan: from the last run's snapshots to the current. A
    stream the last run did not read starts from nothing."""
    fresh = full_rebuild or last is None
    start = {s: None if fresh else getattr(last.snapshots, s) for s in STREAMS}
    start["devices"] = None if last is None else last.snapshots.devices
    end = {s: getattr(current, s) for s in STREAMS} | {"devices": devices}
    watermark = None if fresh or last.watermark is None else last.watermark.isoformat()
    return JobPlan(
        run_label=run_label,
        bucket=bucket,
        readings_table=bronze_table("readings"),
        health_table=bronze_table("health"),
        alerts_table=bronze_table("alerts"),
        devices_table=DEVICES_TABLE,
        silver_namespace=SILVER_NAMESPACE,
        audit_namespace=AUDIT_NAMESPACE,
        start=start,
        end=end,
        full_rebuild=full_rebuild,
        backfill_from=None if backfill is None else backfill[0],
        backfill_to=None if backfill is None else backfill[1],
        watermark=watermark,
    )


def run(
    env: Mapping[str, str],
    *,
    run_label: str,
    work_root: Path,
    full_rebuild: bool = False,
    backfill: tuple[str, str] | None = None,
    run_command: ProcessRunner = run_process,
    metadata_of: Callable[[str, str], Mapping[str, object] | None] | None = None,
    devices_check_open: Callable[[], bool] | None = None,
    now: Callable[[], datetime] = lambda: datetime.now(UTC),
) -> int:
    require_run_label(run_label)
    check_hours(backfill)
    started = now()
    with _locked(env, "run"):
        return _locked_run(
            env,
            run_label=run_label,
            work_root=work_root,
            full_rebuild=full_rebuild,
            backfill=backfill,
            run_command=run_command,
            metadata_of=metadata_of or _catalog_metadata(env),
            devices_check_open=devices_check_open or _devices_check(env),
            started=started,
            now=now,
        )


@contextmanager
def _locked(env: Mapping[str, str], mode: str) -> Iterator[None]:
    """Hold the advisory lock (one run or check at a time) and create the
    state tables under it. The lock lives as long as its session: through
    the Spark job."""
    with state_transaction(env, f"telemetry silver {mode} lock") as lock:
        held = lock.execute("SELECT pg_try_advisory_lock(%s)", (LOCK_KEY,)).fetchone()
        if not held or not held[0]:
            raise TelemetrySilverError(
                "another telemetry Silver run holds the lock",
                failure_type="unexpected",
            )
        try:
            with state_transaction(env, "telemetry silver") as conn:
                for statement in DDL:
                    conn.execute(statement)
            yield
        finally:
            try:
                lock.execute("SELECT pg_advisory_unlock(%s)", (LOCK_KEY,))
            except Exception as exc:  # noqa: BLE001 - the session's end frees it
                _say(
                    f"lock release failed ({type(exc).__name__});"
                    " the session's end frees it"
                )


def _locked_run(
    env: Mapping[str, str],
    *,
    run_label: str,
    work_root: Path,
    full_rebuild: bool,
    backfill: tuple[str, str] | None,
    run_command: ProcessRunner,
    metadata_of: Callable[[str, str], Mapping[str, object] | None],
    devices_check_open: Callable[[], bool],
    started: datetime,
    now: Callable[[], datetime],
) -> int:
    with state_transaction(env, "telemetry silver") as conn:
        known = conn.execute(
            f"SELECT 1 FROM {SCHEMA}.telemetry_silver_runs WHERE run_label = %s",
            (run_label,),
        ).fetchone()
        last = last_run(conn)
        left = pending(conn)
    if known is not None:
        # A retry of a run that finished (the task failed after recording it).
        _say(f"run label {run_label} is already recorded; nothing to do")
        return 0
    if REBUILD in left and not full_rebuild:
        _say(f"an unfinished rebuild ({left[REBUILD]}) is redone by this run")
        full_rebuild = True
    if BACKFILL in left:
        wider = widen(backfill, left[BACKFILL])
        if wider != backfill:
            _say("an unfinished backfill is redone by this run")
        backfill = wider
    current = current_snapshots(metadata_of)
    decision = decide(
        last,
        current,
        devices_check_open=devices_check_open(),
        full_rebuild=full_rebuild,
        backfill=backfill is not None,
    )
    _say(
        f"{decision.action}: {decision.reason}; bronze readings {current.readings},"
        f" health {current.health}, alerts {current.alerts};"
        f" devices {decision.devices}"
        f" (current {current.devices}); last run"
        f" {'none' if last is None else last.run_label}"
    )
    if decision.action != RUN:
        return SKIP_EXIT_CODE
    plan = build_plan(
        run_label,
        env.get("ODP_WAREHOUSE_BUCKET", ""),
        last,
        current,
        decision.devices,
        full_rebuild=full_rebuild,
        backfill=backfill,
    )
    work = work_root / f"telemetry-silver-{run_label.replace(':', '_')}"
    work.mkdir(parents=True, exist_ok=True)
    plan_path, result_path = work / "plan.json", work / "result.json"
    plan_path.write_text(plan.to_json() + "\n", encoding="utf-8")
    cause_path = result_path.with_suffix(CAUSE_SUFFIX)
    for path in (result_path, cause_path):
        path.unlink(missing_ok=True)
    kinds = ([REBUILD] if full_rebuild else []) + ([BACKFILL] if backfill else [])
    with state_transaction(env, "telemetry silver") as conn:
        conn.execute(
            f"INSERT INTO {SCHEMA}.telemetry_silver_started (run_label, started_at)"
            " VALUES (%s, %s) ON CONFLICT (run_label) DO UPDATE SET"
            " started_at = EXCLUDED.started_at",
            (run_label, started),
        )
        for kind in kinds:
            low, high = (None, None) if kind == REBUILD else backfill  # type: ignore[misc]
            conn.execute(
                f"INSERT INTO {SCHEMA}.telemetry_silver_pending (kind, hours_from,"
                " hours_to, run_label, started_at) VALUES (%s, %s, %s, %s, %s)"
                " ON CONFLICT (kind) DO UPDATE SET"
                " hours_from = EXCLUDED.hours_from,"
                " hours_to = EXCLUDED.hours_to, run_label = EXCLUDED.run_label,"
                " started_at = EXCLUDED.started_at",
                (kind, low, high, run_label, started),
            )
    spark_dir = env.get("ODP_SPARK_DIR", "/opt/odp/spark")
    status = run_command(
        [
            "bash",
            f"{spark_dir}/run_spark_kafka.sh",
            "telemetry_silver.py",
            "--plan",
            str(plan_path),
            "--result",
            str(result_path),
        ],
        env,
    )
    if status != 0:
        error_type, message = job_cause(status, left_cause(cause_path))
        raise TelemetrySilverError(message, failure_type=error_type)
    result = json.loads(result_path.read_text(encoding="utf-8"))
    watermark = result.get("watermark")
    with state_transaction(env, "telemetry silver") as conn:
        conn.execute(
            f"INSERT INTO {SCHEMA}.telemetry_silver_runs (run_label, started_at,"
            " finished_at, readings_snapshot_id, health_snapshot_id,"
            " alerts_snapshot_id, devices_snapshot_id, full_rebuild, watermark,"
            " result, check_status)"
            " VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
            (
                run_label,
                started,
                now(),
                current.readings,
                current.health,
                current.alerts,
                decision.devices,
                full_rebuild,
                None if watermark is None else datetime.fromisoformat(watermark),
                json.dumps(result, sort_keys=True),
                CHECK_OPEN,
            ),
        )
        # A full rebuild also covers any backfill.
        done = [REBUILD, BACKFILL] if full_rebuild else kinds
        if done:
            conn.execute(
                f"DELETE FROM {SCHEMA}.telemetry_silver_pending WHERE kind = ANY(%s)",
                (done,),
            )
        conn.execute(f"DELETE FROM {SCHEMA}.telemetry_silver_started")
    _say(f"recorded run {run_label}; check open")
    return 0


def _catalog_metadata(env: Mapping[str, str]):
    from open_data_platform.lakehouse.iceberg_catalog import table_metadata
    from open_data_platform.object_storage import client_from_env

    client = client_from_env(env)

    def read(namespace: str, table: str):
        return table_metadata(client, env, namespace, table)

    return read


def _devices_check(env: Mapping[str, str]) -> Callable[[], bool]:
    def is_open() -> bool:
        from open_data_platform.lakehouse.promotion_registry import (
            SILVER,
            PostgresPromotionRegistry,
        )

        checks = PostgresPromotionRegistry(env).open_checks(SILVER)
        return (DEVICES_SOURCE, DEVICES_CHECK) in checks

    return is_open


# -- checks ---------------------------------------------------------------------


def _t(dataset: str) -> str:
    return f"{TRINO_CATALOG}.{qualified(dataset)}"


def _labels(run_labels: Sequence[str]) -> str:
    if not run_labels:
        raise TelemetrySilverError("no run to check")
    return ", ".join(f"'{require_run_label(label)}'" for label in run_labels)


def _both_ways(left: str, right: str) -> str:
    return (
        f"SELECT (SELECT count(*) FROM ({left} EXCEPT {right}))"
        f" + (SELECT count(*) FROM ({right} EXCEPT {left}))"
    )


def check_statements(
    run_labels: Sequence[str], snapshots: Snapshots | None = None
) -> list[tuple[str, str]]:
    """``(name, statement)`` pairs; each statement's value must be 0.

    They read only the hours that the runs recorded in the changed-hours
    audit. ``snapshots``, the last run's, add the completeness checks: every
    Bronze event of those hours at that snapshot is one Silver or quarantine
    row. An hour an earlier run wrote and the last did not got no Bronze row
    in between, so the last run's snapshot holds for it too. Names, snapshot
    ids and run labels only; no row value.
    """
    labels = _labels(run_labels)
    audit = f"{TRINO_CATALOG}.{changed_hours_table()}"
    ahead = int(AHEAD_LIMIT.total_seconds())
    behind = int(BEHIND_LIMIT.total_seconds())
    out: list[tuple[str, str]] = []
    for stream in STREAMS:
        if stream == "alerts" and snapshots is not None and snapshots.alerts is None:
            # The last run predates ODP-203, or Bronze has no alerts table:
            # Silver may not have the alerts tables, and no run wrote to them.
            continue
        quarantine_ds, silver_ds = stream_tables(stream)[:2]
        hours = (
            f"SELECT DISTINCT event_hour FROM {audit} WHERE dataset = '{stream}'"
            f" AND run_label IN ({labels})"
        )
        silver = f"{_t(silver_ds)} WHERE event_hour IN ({hours})"
        out += [
            (
                f"{stream}: one row per event_id",
                f"SELECT count(*) FROM (SELECT event_id FROM {silver}"
                " GROUP BY event_id HAVING count(*) > 1)",
            ),
            (
                f"{stream}: hour, keys and clock window",
                f"SELECT count(*) FROM {silver} AND (event_id IS NULL"
                " OR device_id IS NULL OR gateway_time IS NULL"
                " OR event_hour <> date_trunc('hour', event_time)"
                f" OR to_unixtime(event_time) > to_unixtime(gateway_time) + {ahead}"
                f" OR to_unixtime(event_time) < to_unixtime(gateway_time) - {behind})",
            ),
            (
                f"{stream}: no event both in Silver and quarantined",
                f"SELECT count(*) FROM {_t(silver_ds)} s JOIN {_t(quarantine_ds)} q"
                " ON q.event_id = s.event_id AND q.event_hour = s.event_hour"
                f" WHERE s.event_hour IN ({hours})",
            ),
        ]
        snapshot = None if snapshots is None else getattr(snapshots, stream)
        if snapshot is not None:
            bronze = (
                f"{TRINO_CATALOG}.{bronze_table(stream)}"
                f" FOR VERSION AS OF {int(snapshot)}"
            )
            key = (
                "coalesce(event_id, topic || ':' || CAST(kafka_partition AS varchar)"
                " || ':' || CAST(kafka_offset AS varchar))"
            )
            out.append(
                (
                    f"{stream}: every Bronze event is in Silver or quarantine",
                    f"SELECT (SELECT count(DISTINCT {key}) FROM {bronze}"
                    " WHERE event_time IS NOT NULL AND event_day IN"
                    " (SELECT DISTINCT CAST(event_hour AT TIME ZONE 'UTC' AS date)"
                    f" FROM ({hours}))"
                    f" AND date_trunc('hour', event_time) IN ({hours}))"
                    f" - (SELECT count(*) FROM {silver})"
                    f" - (SELECT count(*) FROM {_t(quarantine_ds)}"
                    f" WHERE event_hour IN ({hours}))",
                )
            )
    readings_hours = (
        f"SELECT DISTINCT event_hour FROM {audit} WHERE dataset = 'readings'"
        f" AND run_label IN ({labels})"
    )
    where = f"WHERE event_hour IN ({readings_hours})"
    device_hour, zone_hour = _t("readings_device_hour"), _t("readings_zone_hour")
    out += [
        (
            "readings: device-hour counts equal Silver",
            _both_ways(
                f"SELECT event_hour, device_id, count(*) FROM {_t('readings')} {where}"
                " GROUP BY event_hour, device_id",
                f"SELECT event_hour, device_id, max(reading_count) FROM {device_hour}"
                f" {where} GROUP BY event_hour, device_id",
            ),
        ),
        (
            "readings: zone-hour sums equal device-hour sums",
            _both_ways(
                "SELECT event_hour, device_type, metric, count(*), sum(reading_count),"
                f" sum(value_count), sum(value_sum) FROM {device_hour} {where}"
                " GROUP BY event_hour, device_type, metric",
                "SELECT event_hour, device_type, metric, sum(device_count),"
                " sum(reading_count), sum(value_count), sum(value_sum)"
                f" FROM {zone_hour} {where} GROUP BY event_hour, device_type, metric",
            ),
        ),
    ]
    return out


def check(
    env: Mapping[str, str],
    *,
    scalar: Callable[[str, Mapping[str, str]], str] | None = None,
    now: Callable[[], datetime] = lambda: datetime.now(UTC),
) -> int:
    if scalar is None:
        from open_data_platform.lakehouse.medallion_build import trino_scalar

        scalar = trino_scalar
    # Under the run lock: a run in flight would make the checks read a
    # half-written state.
    with _locked(env, "check"):
        return _locked_check(env, scalar, now)


def _locked_check(
    env: Mapping[str, str],
    scalar: Callable[[str, Mapping[str, str]], str],
    now: Callable[[], datetime],
) -> int:
    with state_transaction(env, "telemetry silver") as conn:
        rows = conn.execute(
            f"SELECT run_label FROM {SCHEMA}.telemetry_silver_runs"
            " WHERE check_status <> %s ORDER BY finished_at",
            (CHECK_PASSED,),
        ).fetchall()
        last = last_run(conn)
    labels = [r[0] for r in rows]
    if not labels or last is None:
        _say("check: no run to check")
        return SKIP_EXIT_CODE
    statements = check_statements(labels, last.snapshots)
    failed = []
    for name, statement in statements:
        value = scalar(statement, env)
        if value.strip() != "0":
            failed.append(name)
            _say(f"check FAILED {name}: {value.strip()}")
    status = CHECK_FAILED if failed else CHECK_PASSED
    with state_transaction(env, "telemetry silver") as conn:
        conn.execute(
            f"UPDATE {SCHEMA}.telemetry_silver_runs SET check_status = %s,"
            " checked_at = %s WHERE run_label = ANY(%s)",
            (status, now(), labels),
        )
    _say(f"check {status}: {len(labels)} runs, {len(statements)} checks")
    if failed:
        raise TelemetrySilverError(
            f"{len(failed)} of {len(statements)} checks failed: {'; '.join(failed)}",
            failure_type="check_failed",
        )
    return 0


def checks_passed(env: Mapping[str, str]) -> bool:
    """Whether every run so far passed its checks and none left work undone:
    no rebuild or backfill to redo, no run in flight or killed halfway.

    True on a stack that never ran telemetry Silver. ``dbt-build`` asks this
    before the stream reconciliation reads the tables (ODP-142).
    """
    with state_transaction(env, "telemetry silver") as conn:
        found = conn.execute(
            f"SELECT to_regclass('{SCHEMA}.telemetry_silver_runs'),"
            f" to_regclass('{SCHEMA}.telemetry_silver_pending'),"
            f" to_regclass('{SCHEMA}.telemetry_silver_started')"
        ).fetchone()
        if found is None or found[0] is None:
            return True
        undone = [
            f"(SELECT count(*) FROM {SCHEMA}.{table})"
            for table, held in (
                ("telemetry_silver_pending", found[1]),
                # Added by ODP-142: absent until the next Silver run.
                ("telemetry_silver_started", found[2]),
            )
            if held is not None
        ]
        row = conn.execute(
            f"SELECT (SELECT count(*) FROM {SCHEMA}.telemetry_silver_runs"
            " WHERE check_status <> %s)" + "".join(f" + {count}" for count in undone),
            (CHECK_PASSED,),
        ).fetchone()
    return row is not None and row[0] == 0


def status(env: Mapping[str, str], limit: int = 10) -> int:
    with state_transaction(env, "telemetry silver") as conn:
        for statement in DDL:
            conn.execute(statement)
        rows = conn.execute(
            f"SELECT run_label, finished_at, readings_snapshot_id,"
            f" health_snapshot_id, alerts_snapshot_id, devices_snapshot_id,"
            f" watermark, check_status, result FROM {SCHEMA}.telemetry_silver_runs"
            " ORDER BY finished_at DESC LIMIT %s",
            (limit,),
        ).fetchall()
    for row in rows:
        result = row[8] if isinstance(row[8], dict) else json.loads(row[8])
        streams = result.get("streams", {})
        parts = []
        for stream, stats in streams.items():
            parts.append(
                f"{stream} new {stats.get('new_rows')} hours"
                f" {stats.get('hours_written')} rows {stats.get('rows_written')}"
                f" quarantined {stats.get('quarantined')}"
            )
        _say(
            f"{row[0]} at {row[1]:%Y-%m-%dT%H:%M}Z: snapshots {row[2]}/{row[3]}/"
            f"{row[4]}/{row[5]}, watermark {row[6]}, check {row[7]}; "
            + "; ".join(parts)
        )
    return 0


def _default_label() -> str:
    return "manual__" + datetime.now(UTC).strftime("%Y%m%dT%H%M%S")


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="telemetry_silver")
    modes = parser.add_subparsers(dest="mode", required=True)
    run_mode = modes.add_parser("run")
    run_mode.add_argument("--run-label", default=None)
    run_mode.add_argument(
        "--work-root",
        type=Path,
        default=Path(os.environ.get("ODP_WORK_ROOT", "/opt/odp/work")),
    )
    run_mode.add_argument("--full-rebuild", action="store_true")
    run_mode.add_argument(
        "--hours", default=None, help="backfill FROM..TO, ISO hours with an offset"
    )
    modes.add_parser("check")
    status_mode = modes.add_parser("status")
    status_mode.add_argument("--limit", type=int, default=10)
    args = parser.parse_args(sys.argv[1:] if argv is None else argv)
    env = os.environ
    try:
        if args.mode == "run":
            backfill = None
            if args.hours:
                low, sep, high = args.hours.partition("..")
                if not sep:
                    raise TelemetrySilverError("--hours takes FROM..TO")
                backfill = (low, high)
            return run(
                env,
                run_label=args.run_label or _default_label(),
                work_root=args.work_root,
                full_rebuild=args.full_rebuild,
                backfill=backfill,
            )
        if args.mode == "check":
            return check(env)
        return status(env, args.limit)
    except StepError as exc:
        # TelemetrySilverError, RegistryError and the Trino client's
        # MedallionBuildError: their messages name the cause, never a value.
        _say(f"FAIL {exc}")
        return _failed(exc, args)
    except (Exception, KeyboardInterrupt) as exc:  # noqa: BLE001
        return _failed(exc, args)


def _failed(exc: BaseException, args: argparse.Namespace) -> int:
    silence_children()
    report(
        exc,
        step=STEPS[args.mode],
        layer="silver",
        source_id=SOURCE_ID,
        run_id=getattr(args, "run_label", None) or "",
    )
    return 1


if __name__ == "__main__":
    sys.exit(main())


__all__ = ["SKIP", "main"]

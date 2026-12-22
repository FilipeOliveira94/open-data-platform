"""Task defaults for thin DAG wrappers (ingestion and transform).

``run_python_args`` executes ``python`` with an argument vector. The
arguments are not passed through a shell. The child starts in its own
session, and the whole process group is stopped when the task ends, times
out, or is killed. This module is not a DAG. ``airflow/dags/.airflowignore``
keeps the dag processor from parsing it.
"""

from __future__ import annotations

import os
import signal
import subprocess
import time
from datetime import timedelta

from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import Asset, Param
from airflow.sdk.exceptions import AirflowFailException, AirflowSkipException

REPO = "/opt/odp/repo"

# Empty uses the Airflow run id, so a new run keeps the previous raw object.
# A non-empty value overwrites the keys of that execution.
EXECUTION_ID = "{{ params.execution_id or run_id }}"

# Three DAGs extract the same PostgreSQL source, and Airflow run ids repeat
# across DAGs: the daily and weekly runs at Monday 00:00Z are both
# ``scheduled__<W>T00:00:00+00:00``, and a backfill of each gives
# ``backfill__<date>``. The same execution id puts both extracts in one raw
# prefix: the second clears the first's ``_COMPLETE`` marker and lists only its
# own object, so Bronze sees the prefix as incomplete. The DAG id keeps the
# executions apart (P3-06).
POSTGRES_EXECUTION_ID = "{{ params.execution_id or (dag.dag_id ~ '__' ~ run_id) }}"

# A daily window [D-1, D) is read only after D + SETTLE_LAG (P3-16), so a
# transaction that wrote just before midnight has committed. Must equal
# ``open_data_platform.ingestion.coverage.SETTLE_LAG`` (a unit test checks).
SETTLE_LAG = timedelta(minutes=15)

# A run-stable ingestion timestamp: every try of a run, and a cleared run,
# writes under the same ``dt=`` prefix, so a retry after midnight does not
# add a second complete prefix for the same execution (P3-16).
RUN_INGESTION_TS = "{{ dag_run.run_after.isoformat() }}"

# One slot: tasks that write lakehouse tables and the reconciliation tests
# never run at the same time. Compose ``airflow-init`` creates the pool.
LAKEHOUSE_GOLD_POOL = "lakehouse_gold"

OLIST_SYNTH_CDC = "open_data_platform.ingestion.olist_synth_cdc"

# ``medallion_build --skip-exit-code``: a step with nothing to do exits with
# this status and the task ends as skipped (ADR-0024).
SKIP_EXIT_CODE = 99

# Raw sources that ingestion DAGs land. Each one is an Airflow Asset; a
# successful ingestion emits an event for the sources it wrote, and
# ``transform_lakehouse`` is scheduled on any of them (ADR-0024).
RAW_SOURCES = (
    "demo_storefront",
    "dummyjson_products",
    "ibge_localidades",
    "olist_brazilian_ecommerce",
    "olist_marketing_funnel",
    "olist_synth_cdc",
    # BioGuardia drops (ODP-95): Bronze only until ODP-149 builds Silver.
    "bioguardia_ops",
    "bioguardia_finance",
)

BIOGUARDIA_LANDING = "open_data_platform.ingestion.bioguardia.landing"
# Exit statuses of the BioGuardia landing CLI; a unit test checks they equal
# ``open_data_platform.ingestion.bioguardia.landing``.
DROP_WAIT_EXIT_CODE = 75
DROP_OVERDUE_EXIT_CODE = 76
DROP_REJECTED_EXIT_CODE = 77


def raw_asset(source_id: str) -> Asset:
    """The Asset that stands for new raw objects of one source."""
    if source_id not in RAW_SOURCES:
        msg = f"unknown raw source: {source_id}"
        raise ValueError(msg)
    return Asset(name=f"raw_{source_id}", uri=f"odp-raw://{source_id}")


# The telemetry stream's Bronze tables (ODP-98). The hourly landing report
# emits it after an hour in which the stream was fresh; the hourly telemetry
# Silver work (ODP-99) is scheduled on it.
BRONZE_TELEMETRY_ASSET = Asset(
    name="bronze_bioguardia_telemetry", uri="odp-bronze://bioguardia_telemetry"
)
TELEMETRY_LANDING = "open_data_platform.streaming.telemetry_landing"
# ``telemetry_landing report`` exit status when the stream is stale; a unit
# test checks it equals ``telemetry_landing.STALE_EXIT_CODE``.
STREAM_STALE_EXIT_CODE = 78
# Telemetry Silver and hourly aggregates (ODP-99), emitted after their checks
# pass; Gold telemetry (ODP-102) and R2 (ODP-142) will be scheduled on it.
SILVER_TELEMETRY_ASSET = Asset(
    name="silver_bioguardia_telemetry", uri="odp-silver://bioguardia_telemetry"
)
TELEMETRY_SILVER = "open_data_platform.streaming.telemetry_silver"


# Seconds between SIGTERM and SIGKILL for the child process group.
KILL_GRACE_SECONDS = 10.0

DEFAULT_ARGS: dict[str, object] = {
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
    "execution_timeout": timedelta(minutes=30),
}


def run_python_args(
    *args: object,
    skip_exit_code: int | None = None,
    fail_exit_code: int | None = None,
) -> None:
    """Run ``python`` with ``args`` and fail when the process exits non-zero.

    An exception while waiting (Airflow timeout, SIGTERM, or any other) and a
    normal exit both end with the child's process group stopped, so Spark,
    Java, and dbt descendants do not outlive the task. ``skip_exit_code``
    turns that status into a skipped task; ``fail_exit_code`` into a failure
    without retries (a deterministic rejection).
    """
    returncode = _run_python(args)
    if skip_exit_code is not None and returncode == skip_exit_code:
        msg = "entrypoint had nothing to do"
        raise AirflowSkipException(msg)
    if fail_exit_code is not None and returncode == fail_exit_code:
        msg = f"entrypoint rejected its input (status {returncode}); no retry"
        raise AirflowFailException(msg)
    if returncode != 0:
        msg = f"entrypoint exited with status {returncode}"
        raise RuntimeError(msg)


def poke_python_args(
    *args: object,
    wait_exit_code: int,
    fail_exit_codes: tuple[int, ...] = (),
) -> bool:
    """A sensor poke: ``python`` with ``args``; status 0 is done.

    ``wait_exit_code`` means not yet (poke again). A status in
    ``fail_exit_codes`` fails the sensor without retries; any other non-zero
    status fails the try, and the task's retries apply.
    """
    returncode = _run_python(args)
    if returncode == 0:
        return True
    if returncode == wait_exit_code:
        return False
    if returncode in fail_exit_codes:
        msg = f"sensor entrypoint gave up (status {returncode}); no retry"
        raise AirflowFailException(msg)
    msg = f"sensor entrypoint exited with status {returncode}"
    raise RuntimeError(msg)


def _run_python(args: tuple[object, ...]) -> int:
    command = ["python", *(str(arg) for arg in args)]
    process = subprocess.Popen(command, cwd=REPO, start_new_session=True)
    try:
        return process.wait()
    finally:
        _stop_process_group(process)


def _stop_process_group(process: subprocess.Popen[bytes]) -> None:
    """SIGTERM the child's group, then SIGKILL what is left after the grace."""
    pgid = process.pid
    if not _signal_group(pgid, signal.SIGTERM):
        process.wait()
        return
    deadline = time.monotonic() + KILL_GRACE_SECONDS
    while time.monotonic() < deadline:
        if process.poll() is not None and not _signal_group(pgid, 0):
            return
        time.sleep(0.1)
    _signal_group(pgid, signal.SIGKILL)
    process.wait()


def _signal_group(pgid: int, sig: int) -> bool:
    """Send ``sig`` to the group. Return False when the group is gone."""
    try:
        os.killpg(pgid, sig)
    except ProcessLookupError:
        return False
    return True


def execution_id_param() -> Param:
    """Return the optional raw execution id."""
    return Param(
        "",
        type="string",
        description=(
            "Raw execution id. Empty uses the Airflow run id, so a new run "
            "keeps the previous object. A repeated id overwrites that object."
        ),
    )


def python_task(
    task_id: str,
    op_args: list[str],
    *,
    pool: str | None = None,
    outlets: list[Asset] | None = None,
    skip_exit_code: int | None = None,
    trigger_rule: str | None = None,
    retries: int | None = None,
    fail_exit_code: int | None = None,
    execution_timeout: timedelta | None = None,
) -> PythonOperator:
    """Return a task that runs ``python`` with the rendered argument vector.

    ``retries`` overrides ``DEFAULT_ARGS``; a deterministic check passes 0.
    """
    extra: dict[str, object] = {}
    if retries is not None:
        extra["retries"] = retries
    if execution_timeout is not None:
        extra["execution_timeout"] = execution_timeout
    if pool is not None:
        extra["pool"] = pool
    if outlets:
        extra["outlets"] = outlets
    if trigger_rule is not None:
        extra["trigger_rule"] = trigger_rule
    return PythonOperator(
        task_id=task_id,
        python_callable=run_python_args,
        op_args=op_args,
        op_kwargs={
            "skip_exit_code": skip_exit_code,
            **({"fail_exit_code": fail_exit_code} if fail_exit_code else {}),
        },
        show_return_value_in_logs=False,
        **extra,
    )


# A BioGuardia run's data interval is its export date; the empty bound of a run
# without one fails the CLI before it reads anything.
DROP_WINDOW_START = (
    "{{ data_interval_start.isoformat() if data_interval_start else '' }}"
)
# Sensor pokes every five minutes; the CLI fails it at the release deadline,
# and ``timeout`` is the hard backstop (36 hours after the first poke).
DROP_POKE_INTERVAL = timedelta(minutes=5)
DROP_SENSOR_TIMEOUT = timedelta(hours=36)
# Verifying and landing a scale-1 drop, plus a version 2 from the lookback.
DROP_LAND_TIMEOUT = timedelta(minutes=90)


def bioguardia_landing_tasks(source_id: str) -> PythonOperator:
    """``wait_for_drop >> land_drop`` for one BioGuardia source (ODP-94).

    ``wait_for_drop`` pokes ``landing status``: done when the date's drop is
    complete and released, failed without retries when the release deadline
    passed (the date stays a gap in the coverage ledger). ``land_drop`` runs
    ``landing land``; a drop that fails its manifest checks fails the task
    without retries. Returns the landing task.
    """
    from airflow.providers.standard.sensors.python import PythonSensor

    when = ["--source", source_id, "--window-start", DROP_WINDOW_START]
    wait = PythonSensor(
        task_id="wait_for_drop",
        python_callable=poke_python_args,
        op_args=["-m", BIOGUARDIA_LANDING, "status", *when],
        op_kwargs={
            "wait_exit_code": DROP_WAIT_EXIT_CODE,
            "fail_exit_codes": (DROP_OVERDUE_EXIT_CODE, DROP_REJECTED_EXIT_CODE),
        },
        mode="reschedule",
        poke_interval=DROP_POKE_INTERVAL,
        timeout=DROP_SENSOR_TIMEOUT,
    )
    land = python_task(
        "land_drop",
        [
            "-m",
            BIOGUARDIA_LANDING,
            "land",
            *when,
            "--dag-id",
            "{{ dag.dag_id }}",
            "--airflow-run-id",
            "{{ run_id }}",
            "--ingestion-ts",
            RUN_INGESTION_TS,
        ],
        outlets=[raw_asset(source_id)],
        fail_exit_code=DROP_REJECTED_EXIT_CODE,
        execution_timeout=DROP_LAND_TIMEOUT,
    )
    wait >> land
    return land


def postgres_extract_task(
    window_start: str, window_end: str, frequency: str
) -> PythonOperator:
    """Return the P1-06 extract task for the given (templated) window bounds.

    ``frequency`` (``daily``, ``weekly``, or ``manual``) is recorded with the
    DAG id and run id in the coverage ledger (P3-06). A successful extract
    emits the ``olist_synth_cdc`` raw Asset.
    """
    return python_task(
        "extract",
        [
            "-m",
            OLIST_SYNTH_CDC,
            "extract",
            "--window-start",
            window_start,
            "--window-end",
            window_end,
            "--execution-id",
            POSTGRES_EXECUTION_ID,
            "--frequency",
            frequency,
            "--dag-id",
            "{{ dag.dag_id }}",
            "--airflow-run-id",
            "{{ run_id }}",
            "--ingestion-ts",
            RUN_INGESTION_TS,
        ],
        outlets=[raw_asset("olist_synth_cdc")],
    )

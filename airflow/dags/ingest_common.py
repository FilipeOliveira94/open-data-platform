"""Task defaults for thin DAG wrappers (ingestion and transform).

``run_python_args`` executes ``python`` with an argument vector. The
arguments are not passed through a shell. The child starts in its own
session, and the whole process group is stopped when the task ends, times
out, or is stopped from Airflow (ODP-221). This module is not a DAG.
``airflow/dags/.airflowignore`` keeps the dag processor from parsing it.
"""

from __future__ import annotations

import fcntl
import os
import signal
import subprocess
import time
import uuid
from collections.abc import Iterator, Mapping
from contextlib import contextmanager, nullcontext
from datetime import timedelta
from pathlib import Path

from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.standard.sensors.python import PythonSensor
from airflow.sdk import Asset, Param
from airflow.sdk.exceptions import AirflowFailException, AirflowSkipException
from step_guard import stop_group
from step_line import step_line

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
# Airflow frees the slot of a stopped task at once, before its step has ended.
# The pooled tasks also share this lock, held until then. All of them run in the
# scheduler's container (LocalExecutor). The file holds the token of the running
# step, and of each step before it that may have left statements in Trino: the
# next one cancels those before it starts (ODP-223).
LAKEHOUSE_LOCK = "/tmp/odp-lakehouse-gold.lock"  # noqa: S108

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
# pass; the hourly watershed refresh (ODP-205) is scheduled on it.
SILVER_TELEMETRY_ASSET = Asset(
    name="silver_bioguardia_telemetry", uri="odp-silver://bioguardia_telemetry"
)
TELEMETRY_SILVER = "open_data_platform.streaming.telemetry_silver"


# Seconds between SIGTERM and SIGKILL for the child process group. Airflow kills
# the task process 60 seconds after its own SIGTERM, but 5 seconds after it when
# the API server is out of reach. ``STEP_GUARD`` then finishes the stop.
KILL_GRACE_SECONDS = 10.0
STEP_GUARD = str(Path(__file__).with_name("step_guard.py"))
# How soon a stop is noticed.
STOP_POLL_SECONDS = 0.2
# dbt marks its queries with this variable (query-comment in dbt_project.yml),
# so ``trino_stop`` finds the ones that a step left in Trino.
STEP_TOKEN_ENV = "ODP_STEP_TOKEN"
TRINO_STOP = "open_data_platform.lakehouse.trino_stop"
# With the stop of the processes, this fits in the 60 seconds after which
# Airflow kills the task process.
TRINO_STOP_SECONDS = 30.0

DEFAULT_ARGS: dict[str, object] = {
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
    "execution_timeout": timedelta(minutes=30),
}


# Set when Airflow stops this task process, which runs one task and ends.
_stop_requested = False


class _StopsItsStep:
    """Pass a stop from Airflow (marked failed, cleared, ...) on to the step.

    Airflow's SIGTERM handler only calls ``on_kill``. It interrupts the wait
    for the step, where ``Popen.poll`` and ``wait`` do not work, and an
    exception from it could cut a clean-up short: it only leaves a note.
    Airflow also calls it after a time limit, when the step has ended.
    """

    def on_kill(self) -> None:
        global _stop_requested
        _stop_requested = True


class StepOperator(_StopsItsStep, PythonOperator):
    """A ``PythonOperator`` whose step ends with it."""


class StepSensor(_StopsItsStep, PythonSensor):
    """A ``PythonSensor`` whose step ends with it."""


def _raise_if_stopped() -> None:
    # Not AirflowTaskTerminated, which Airflow never retries: an outage of its
    # API server ends in the same signal. A task marked failed stays failed.
    if _stop_requested:
        msg = "stopped by Airflow"
        raise RuntimeError(msg)


def run_python_args(
    *args: object,
    skip_exit_code: int | None = None,
    fail_exit_code: int | None = None,
    lakehouse: bool = False,
) -> None:
    """Run ``python`` with ``args`` and fail when the process exits non-zero.

    A stop from Airflow, an exception while waiting (Airflow timeout or any
    other) and a normal exit all end with the child's process group stopped,
    so Spark, Java, and dbt descendants do not outlive the task.
    What a pooled step that did not end well still runs in Trino is cancelled
    (ODP-223).
    A step that ends without its failure line gets one here (``step_line``).
    ``skip_exit_code`` turns that status into a skipped task;
    ``fail_exit_code`` into a failure without retries (a deterministic
    rejection). ``lakehouse`` is for the tasks of ``LAKEHOUSE_GOLD_POOL``: one
    such step at a time, also while a stopped one is ending.
    """
    with step_line(args, {0, skip_exit_code}, lambda: _stop_requested) as line:
        line.status = returncode = _run_python(args, line.env, lakehouse=lakehouse)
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
    with step_line(args, {0, wait_exit_code}, lambda: _stop_requested) as line:
        line.status = returncode = _run_python(args, line.env)
    if returncode == 0:
        return True
    if returncode == wait_exit_code:
        return False
    if returncode in fail_exit_codes:
        msg = f"sensor entrypoint gave up (status {returncode}); no retry"
        raise AirflowFailException(msg)
    msg = f"sensor entrypoint exited with status {returncode}"
    raise RuntimeError(msg)


def _run_python(
    args: tuple[object, ...], env: Mapping[str, str], *, lakehouse: bool = False
) -> int:
    command = ["python", *(str(arg) for arg in args)]
    with _lakehouse_lock() if lakehouse else nullcontext() as lock:
        _raise_if_stopped()
        token = uuid.uuid4().hex
        if lock is not None:
            _cancel_trino_statements(lock)
            _raise_if_stopped()
            env = {**env, STEP_TOKEN_ENV: token}
            _write_tokens(lock, [*_read_tokens(lock), token])
        process = subprocess.Popen(
            command,
            cwd=REPO,
            env=env,
            start_new_session=True,
            # For the moment before the guard has it.
            pass_fds=() if lock is None else (lock,),
        )
        guard = None
        returncode = None
        try:
            try:
                guard = _start_guard(process.pid, lock)
                while (returncode := process.poll()) is None:
                    _raise_if_stopped()
                    time.sleep(STOP_POLL_SECONDS)
                return returncode
            finally:
                # The time limit must not interrupt the clean-up. Its timer
                # fires once, so an alarm on this line changes nothing.
                signal.setitimer(signal.ITIMER_REAL, 0)
        finally:
            gone = stop_group(process.pid, KILL_GRACE_SECONDS, process.poll)
            if guard is not None and gone:
                guard.communicate(b"\n")
                if guard.returncode != 0:
                    print(
                        f"the step guard failed (status {guard.returncode})",
                        flush=True,
                    )
            if lock is not None and returncode in (0, SKIP_EXIT_CODE):
                _write_tokens(lock, [t for t in _read_tokens(lock) if t != token])
            elif lock is not None and gone:
                _cancel_trino_statements(lock)


def _start_guard(pgid: int, lock: int | None) -> subprocess.Popen[bytes]:
    return subprocess.Popen(
        ["python", STEP_GUARD, str(pgid), str(KILL_GRACE_SECONDS)],
        stdin=subprocess.PIPE,
        # Airflow waits until nothing holds the output of the task process.
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        start_new_session=True,
        pass_fds=() if lock is None else (lock,),
    )


@contextmanager
def _lakehouse_lock() -> Iterator[int]:
    """Wait until no other pooled step runs, then keep the next one out."""
    lock = os.open(LAKEHOUSE_LOCK, os.O_CREAT | os.O_RDWR, 0o600)
    try:
        waiting = False
        while True:
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except BlockingIOError:
                if not waiting:
                    print(
                        "waiting for the previous lakehouse_gold step to end",
                        flush=True,
                    )
                waiting = True
            _raise_if_stopped()
            time.sleep(STOP_POLL_SECONDS)
        if waiting:
            print("the previous lakehouse_gold step has ended", flush=True)
        yield lock
    finally:
        os.close(lock)


def _cancel_trino_statements(lock: int) -> None:
    """Cancel what the steps named in the lock file still run in Trino.

    They stay in the file until Trino confirms, so the next step tries again.
    """
    tokens = _read_tokens(lock)
    if not tokens:
        return
    try:
        status = subprocess.run(
            ["python", "-m", TRINO_STOP],
            cwd=REPO,
            env={**os.environ, STEP_TOKEN_ENV: " ".join(tokens)},
            check=False,
            timeout=TRINO_STOP_SECONDS,
        ).returncode
    except subprocess.TimeoutExpired:
        status = None
    if status == 0:
        _write_tokens(lock, [])
    else:
        print(
            "statements of a stopped step may still run in Trino "
            "(docs/architecture/airflow-local.md)",
            flush=True,
        )


def _read_tokens(lock: int) -> list[str]:
    return os.pread(lock, os.fstat(lock).st_size, 0).decode().split()


def _write_tokens(lock: int, tokens: list[str]) -> None:
    data = "".join(f"{token}\n" for token in tokens).encode()
    os.pwrite(lock, data, 0)
    os.ftruncate(lock, len(data))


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
    A task in ``LAKEHOUSE_GOLD_POOL`` also takes the lock of the pool.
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
    return StepOperator(
        task_id=task_id,
        python_callable=run_python_args,
        op_args=op_args,
        op_kwargs={
            "skip_exit_code": skip_exit_code,
            **({"fail_exit_code": fail_exit_code} if fail_exit_code else {}),
            **({"lakehouse": True} if pool == LAKEHOUSE_GOLD_POOL else {}),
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
    when = ["--source", source_id, "--window-start", DROP_WINDOW_START]
    wait = StepSensor(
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

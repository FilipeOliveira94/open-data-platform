"""Run one medallion step inside the platform runtime image.

``make live-bronze``, ``make live-silver``, ``make live-gold``, the dbt Make
targets, and the Airflow transform DAGs all call this module. Each step
renders SQL with the layer module, runs the mounted Spark script once per
file, or runs dbt. The check steps compare Trino results with the expected
values that the layer modules already compute.

Since P3-13 (ADR-0024) the write steps are incremental. ``bronze`` promotes
only new raw objects, ``silver`` rebuilds only the datasets pending for it,
and ``stage-quarantine`` and ``dbt-build`` run only while Gold is pending.
Since ODP-147 Gold is pending per Silver dataset, and ``dbt-build`` builds
only the models downstream of the pending datasets, plus the ``gold_static``
models (no Silver parent) while ``gold_shared`` has no table.
``gold-watershed`` (ODP-205) builds the two watershed marts between ops drops
and leaves the pending Gold work alone.
A step with nothing to do writes no table, prints that, and exits with
``--skip-exit-code`` (0 by default; the Airflow DAG maps its code to a
skipped task). ``--full-rebuild`` rebuilds every table from all complete raw
objects; it is for a contract version change or recovery, never scheduled.

The process runs in the ``odp-runtime`` image (Airflow, Spark, and dbt in one
image). Credentials come from the container environment. They are never
command arguments. Output names steps, files, and counts. It does not print
record values.

A failed step ends with one line, ``event=step_failed …`` (ODP-54,
``docs/architecture/failure-log.md``), also when it is stopped by SIGTERM.
"""

from __future__ import annotations

import argparse
import functools
import json
import os
import re
import signal
import sys
import threading
import time
import urllib.error
import urllib.request
from collections.abc import Callable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING

from open_data_platform import trino_auth
from open_data_platform.lakehouse.child_failure import (
    DbtRun,
    run_process,
    silence_children,
    spark_cause,
    trino_type,
)
from open_data_platform.step_failure import (
    Failure,
    StepError,
    current_dataset,
    describe,
    frames,
    line_written,
    working_on,
    write_line,
)

if TYPE_CHECKING:
    from open_data_platform.contracts.model import DataContract
    from open_data_platform.lakehouse.promotion_registry import (
        OpenCheck,
        PromotionRegistry,
    )
    from open_data_platform.lakehouse.quarantine_stage import StageIO
    from open_data_platform.lakehouse.run_log import RunLog
    from open_data_platform.lakehouse.silver.common import DedupPolicy
    from open_data_platform.lakehouse.silver.scd2_checks import TableState
    from open_data_platform.lakehouse.silver.scd2_spark import TableInput
    from open_data_platform.lakehouse.spark_metrics import SparkMetrics
    from open_data_platform.lakehouse.table_lineage import TableLineage

DEFAULT_SPARK_DIR = "/opt/odp/spark"
DEFAULT_DBT_BIN = "/opt/dbt-venv/bin/dbt"
DEFAULT_REPO = "/opt/odp/repo"
# dbt source that Gold models read Silver through (ODP-147 selection).
GOLD_SILVER_SOURCE = "silver"
# Schema of the ``gold_static`` models: no Silver parent, so no source
# selection reaches them; they build on a full rebuild or a fresh stack.
GOLD_STATIC_SCHEMA = "gold_shared"
# ``gold_static`` models outside ``gold_shared``: the BioGuardia time spines
# (ODP-140) live in ``bioguardia_shared`` so the read-only metrics user reads
# them. ``dbt-build`` adds ``tag:gold_static`` while one is missing.
GOLD_STATIC_TABLES = (
    ("bioguardia_shared", "bioguardia_time_spine_day"),
    ("bioguardia_shared", "bioguardia_time_spine_hour"),
)

_IDENTIFIER = re.compile(r"^[a-z0-9_]+$")
_RUN_LABEL = re.compile(r"[^A-Za-z0-9._-]")

STEPS = (
    "ensure-catalog",
    "bronze",
    "bronze-checks",
    "silver",
    "silver-checks",
    "silver-scd2",
    "stage-quarantine",
    "dbt-parse",
    "dbt-build",
    "dbt-reconcile",
    "dbt-unit",
    "gold-watershed",
    "prune-work",
    "storage",
)

# ``layer`` of the failure line; a step of no single layer has none.
STEP_LAYERS = {
    "bronze": "bronze",
    "bronze-checks": "bronze",
    "silver": "silver",
    "silver-checks": "silver",
    "silver-scd2": "silver",
    "stage-quarantine": "gold",
    "dbt-parse": "gold",
    "dbt-build": "gold",
    "dbt-reconcile": "gold",
    "dbt-unit": "gold",
    "gold-watershed": "gold",
}


class MedallionBuildError(StepError):
    """A step failed. The message names the step, not record values."""


ProcessRunner = Callable[[Sequence[str], Mapping[str, str]], int]


def parse_dataset_names(values: Sequence[str]) -> frozenset[tuple[str, str]]:
    """``source.dataset`` arguments as identities; reject any other shape."""
    names: set[tuple[str, str]] = set()
    for value in values:
        source, dot, dataset = value.partition(".")
        if not dot or not source or not dataset or "." in dataset:
            msg = f"expected SOURCE.DATASET, got {value!r}"
            raise MedallionBuildError(msg)
        names.add((source, dataset))
    return frozenset(names)


def run_dir(work_root: str | Path, run_label: str) -> Path:
    """Return ``work_root/<label>`` with unsafe path characters replaced."""
    label = _RUN_LABEL.sub("_", run_label).strip("._")
    if not label:
        msg = "run label is empty"
        raise MedallionBuildError(msg)
    return Path(work_root) / label


def catalog_db(env: Mapping[str, str]) -> str:
    """Return ``ICEBERG_CATALOG_DB`` after the simple-identifier check."""
    name = env.get("ICEBERG_CATALOG_DB", "iceberg")
    if not _IDENTIFIER.fullmatch(name):
        msg = "ICEBERG_CATALOG_DB must be a simple identifier"
        raise MedallionBuildError(msg)
    return name


def ensure_catalog_database(env: Mapping[str, str]) -> None:
    """Create the Iceberg JDBC catalog database when it is missing."""
    import psycopg
    from psycopg import sql

    name = catalog_db(env)
    with psycopg.connect(
        host=env.get("POSTGRES_HOST", "postgres"),
        port=int(env.get("POSTGRES_PORT", "5432")),
        user=env["POSTGRES_USER"],
        password=env["POSTGRES_PASSWORD"],
        dbname="postgres",
        autocommit=True,
    ) as conn:
        found = conn.execute(
            "SELECT 1 FROM pg_database WHERE datname = %s", (name,)
        ).fetchone()
        if found is None:
            conn.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))
            # Platform state: closed to PUBLIC from the start, so the source
            # roles (ODP-43) cannot connect even before `make source-roles`.
            conn.execute(
                sql.SQL("REVOKE CONNECT, TEMPORARY ON DATABASE {} FROM PUBLIC").format(
                    sql.Identifier(name)
                )
            )
            print(f"catalog database created: {name}")
        else:
            print(f"catalog database present: {name}")


def run_spark_scripts(
    sql_dir: Path,
    script: str,
    env: Mapping[str, str],
    run_command: ProcessRunner = run_process,
) -> int:
    """Run ``script`` once per ``*.sql`` file in name order. Return the count."""
    files = sorted(sql_dir.glob("*.sql"))
    if not files:
        msg = f"no Spark SQL files in {sql_dir}"
        raise MedallionBuildError(msg)
    spark_dir = env.get("ODP_SPARK_DIR", DEFAULT_SPARK_DIR)
    for path in files:
        print(f"spark {script}: {path.name}", flush=True)
        status = run_command(
            ["bash", f"{spark_dir}/{script}"],
            {**env, "ODP_SPARK_SQL": str(path)},
        )
        if status != 0:
            msg = f"spark {script} failed for {path.name} with status {status}"
            kind, detail = spark_cause(status)
            raise MedallionBuildError(msg, failure_type=kind, failure_detail=detail)
    return len(files)


class SparkScriptError(MedallionBuildError):
    """A Spark script exited non-zero. ``metrics`` is what it measured."""

    def __init__(self, message: str, metrics: SparkMetrics, status: int = 1) -> None:
        kind, detail = spark_cause(status)
        super().__init__(message, failure_type=kind, failure_detail=detail)
        self.metrics = metrics


def spark_runner(
    script: str,
    env: Mapping[str, str],
    run_command: ProcessRunner = run_process,
) -> Callable[[Path], SparkMetrics]:
    """Return a callable that runs ``script`` for one SQL file or raises.

    Each run captures the Spark event log and the Iceberg commit reports in
    a mode-700 directory next to the SQL file and returns the measured table
    counts (P3-08). A failure raises ``SparkScriptError`` with the counts
    measured before it. Unreadable metrics are reported and give empty
    counts; they do not fail a write that Spark committed.
    """
    from open_data_platform.lakehouse.spark_metrics import (
        MetricsCapture,
        SparkMetrics,
        SparkMetricsError,
    )

    spark_dir = env.get("ODP_SPARK_DIR", DEFAULT_SPARK_DIR)

    def run(path: Path) -> SparkMetrics:
        capture = MetricsCapture(path.parent / f".metrics-{path.stem}")
        status = run_command(
            ["bash", f"{spark_dir}/{script}"],
            {**env, "ODP_SPARK_SQL": str(path), **capture.prepare()},
        )
        try:
            metrics = capture.collect()
        except SparkMetricsError as exc:
            print(f"{path.name}: {exc}", file=sys.stderr, flush=True)
            metrics = SparkMetrics()
        if status != 0:
            msg = f"spark {script} failed for {path.name} with status {status}"
            raise SparkScriptError(msg, metrics, status)
        return metrics

    return run


TRINO_TIMEOUT_SECONDS = 600.0
_TRINO_STATUS = {
    401: "trino_login",
    403: "trino_login",
    502: "trino_unavailable",
    503: "trino_unavailable",
    504: "trino_unavailable",
}


class TrinoQueryError(MedallionBuildError):
    """Trino rejected a query. Carries the error name, type, and code only.

    ``text``, Trino's message, is searched for a known phrase and not kept.
    """

    def __init__(
        self, name: str, error_type: str, code: object, text: str = ""
    ) -> None:
        name, error_type, code = (
            value if re.fullmatch(r"[A-Z0-9_]+", str(value)) else "UNKNOWN"
            for value in (name, error_type, code)
        )
        super().__init__(
            f"trino query failed: errorName={name} errorType={error_type} "
            f"errorCode={code}",
            failure_type=trino_type(name, error_type, text),
        )
        self.error_name = name
        self.error_type = error_type
        self.error_code = code


def trino_scalar(
    statement: str,
    env: Mapping[str, str],
    *,
    opener: Callable[..., object] | None = None,
    clock: Callable[[], float] = time.monotonic,
) -> str:
    """Return the first column of the last row of ``statement`` as text.

    Uses the Trino client protocol (``/v1/statement``) with the standard
    library. The value is the same text the Trino CLI prints, without quotes.

    Every request goes over HTTPS with the password in
    ``ODP_TRINO_PASSWORD_FILE`` and trusts only the certificate in
    ``ODP_TRINO_CA_FILE`` (ODP-141). The credential is sent only to the
    origin of the first request: a ``nextUri`` elsewhere fails the call.

    ``ODP_TRINO_QUERY_TIMEOUT`` (seconds, default 600) bounds the whole
    ``nextUri`` loop, not each request. When it runs out, the query is
    cancelled with a ``DELETE`` on its ``nextUri`` and the call fails. An
    error names Trino's ``errorName``, ``errorType``, and ``errorCode``;
    Trino's message is not repeated because it can quote values.
    """
    host = env.get("ODP_TRINO_HOST", "trino")
    port = env.get("ODP_TRINO_PORT", "8443")
    user = env.get("ODP_TRINO_USER", "odp")
    try:
        budget = float(env.get("ODP_TRINO_QUERY_TIMEOUT", TRINO_TIMEOUT_SECONDS))
    except ValueError as exc:
        msg = "ODP_TRINO_QUERY_TIMEOUT must be a number of seconds"
        raise MedallionBuildError(msg, failure_type="configuration") from exc
    if budget <= 0:
        msg = "ODP_TRINO_QUERY_TIMEOUT must be positive"
        raise MedallionBuildError(msg, failure_type="configuration")
    try:
        password = trino_auth.read_password(env)
        if opener is None:
            opener = functools.partial(
                urllib.request.urlopen, context=trino_auth.ssl_context(env)
            )
    except trino_auth.TrinoAuthError as exc:
        raise MedallionBuildError(str(exc)) from exc
    origin = f"https://{host}:{port}/"
    headers = {
        "X-Trino-User": user,
        "Authorization": trino_auth.basic_auth(user, password),
    }
    deadline = clock() + budget
    request = urllib.request.Request(
        f"{origin}v1/statement",
        data=statement.encode("utf-8"),
        headers=headers,
        method="POST",
    )
    last: object = None
    while True:
        remaining = deadline - clock()
        if remaining <= 0:
            _cancel_trino(request, headers, opener)
            msg = f"trino query exceeded ODP_TRINO_QUERY_TIMEOUT={budget:g}s"
            raise MedallionBuildError(msg, failure_type="trino_timeout")
        try:
            with opener(request, timeout=min(remaining, 300.0)) as response:  # type: ignore[attr-defined]
                payload = json.loads(response.read().decode("utf-8"))
        except urllib.error.HTTPError as exc:
            msg = f"trino request failed: HTTPError status={exc.code}"
            kind = _TRINO_STATUS.get(exc.code, "trino_internal")
            raise MedallionBuildError(msg, failure_type=kind) from exc
        except OSError as exc:
            if clock() >= deadline:
                _cancel_trino(request, headers, opener)
                msg = f"trino query exceeded ODP_TRINO_QUERY_TIMEOUT={budget:g}s"
                raise MedallionBuildError(msg, failure_type="trino_timeout") from exc
            msg = f"trino request failed: {type(exc).__name__}"
            raise MedallionBuildError(msg, failure_type="trino_unavailable") from exc
        error = payload.get("error")
        if error:
            raise TrinoQueryError(
                str(error.get("errorName", "UNKNOWN")),
                str(error.get("errorType", "UNKNOWN")),
                error.get("errorCode", "UNKNOWN"),
                str(error.get("message", "")),
            )
        for row in payload.get("data") or ():
            last = row[0] if row else None
        next_uri = payload.get("nextUri")
        if not next_uri:
            break
        if not str(next_uri).startswith(origin):
            msg = "trino nextUri left the server origin; credential not sent"
            raise MedallionBuildError(msg)
        request = urllib.request.Request(next_uri, headers=headers)
    return "" if last is None else str(last)


def _cancel_trino(
    request: urllib.request.Request,
    headers: Mapping[str, str],
    opener: Callable[..., object],
) -> None:
    """Best-effort ``DELETE`` of a running query's ``nextUri``."""
    if request.get_method() != "GET":
        return
    cancel = urllib.request.Request(
        request.full_url, headers=dict(headers), method="DELETE"
    )
    try:
        with opener(cancel, timeout=10):  # type: ignore[attr-defined]
            pass
    except OSError:
        print("trino cancel request failed", file=sys.stderr, flush=True)


def run_checks(
    checks: Sequence[tuple[str, str]],
    query: Callable[[str], str],
) -> int:
    """Compare each expected value with the Trino result. Return the count."""
    if not checks:
        msg = "no live checks"
        raise MedallionBuildError(msg)
    for expected, statement in checks:
        got = query(statement)
        if got != expected:
            print("live check failed", file=sys.stderr)
            print(statement, file=sys.stderr)
            print(f"expected {expected}", file=sys.stderr)
            print(f"got {got}", file=sys.stderr)
            msg = "live check failed"
            raise MedallionBuildError(msg, failure_type="check_failed")
        print(f"{statement} -> {got}", flush=True)
    return len(checks)


def dbt_command(
    action: str,
    work: Path,
    env: Mapping[str, str],
    select: Sequence[str] | None = None,
    *,
    telemetry_checked: bool = True,
    telemetry_tables: str = "ready",
) -> list[str]:
    """Return the dbt argument vector for a ``parse``, ``build``, ``reconcile``,
    or ``unit`` action.

    ``build`` excludes reconciliation and dbt unit tests: a logic test on a
    fixture does not gate promotion of live Gold. ``unit`` runs them alone.
    ``select`` (``build`` only) limits the build to those dbt selectors;
    ``None`` builds every model. ``telemetry_checked`` (``build`` only) is
    false while a telemetry Silver run has not passed its checks: the stream
    reconciliation then changes nothing (ODP-142, bioguardia_stream.sql), and
    neither do the telemetry marts (ODP-204, bioguardia_telemetry.sql).
    ``telemetry_tables`` is the answer of :func:`telemetry_mart_tables`.
    """
    if select is not None and action != "build":
        msg = f"dbt {action} takes no selection"
        raise MedallionBuildError(msg)
    if select is not None and not select:
        msg = "dbt build selection is empty"
        raise MedallionBuildError(msg)
    repo = env.get("ODP_REPO", DEFAULT_REPO)
    base = [env.get("ODP_DBT_BIN", DEFAULT_DBT_BIN)]
    tail = [
        "--project-dir",
        f"{repo}/dbt",
        "--profiles-dir",
        f"{repo}/dbt",
        "--target-path",
        str(work / "dbt-target"),
        "--log-path",
        str(work / "dbt-logs"),
        # child_failure.DbtRun reads why dbt stopped from the log file.
        "--log-format-file",
        "json",
    ]
    if action == "parse":
        return [*base, "parse", *tail]
    if action == "build":
        return [
            *base,
            "build",
            *tail,
            *_dbt_vars(
                telemetry_checked=telemetry_checked, telemetry_tables=telemetry_tables
            ),
            *(("--select", *select) if select is not None else ()),
            "--exclude",
            "tag:reconciliation",
            "test_type:unit",
            "tag:test_control",
        ]
    if action == "reconcile":
        return [*base, "test", *tail, "--select", "tag:reconciliation"]
    if action == "unit":
        return [*base, "test", *tail, "--select", "test_type:unit", "tag:test_control"]
    msg = f"unknown dbt action: {action}"
    raise MedallionBuildError(msg)


def _registry(env: Mapping[str, str]) -> PromotionRegistry:
    from open_data_platform.lakehouse.promotion_registry import (
        PostgresPromotionRegistry,
    )

    return PostgresPromotionRegistry(env)


def run_step(
    step: str,
    work: Path,
    env: Mapping[str, str],
    run_command: ProcessRunner = run_process,
    *,
    full_rebuild: bool = False,
    registry: PromotionRegistry | None = None,
    allow_volume_drop: frozenset[tuple[str, str]] = frozenset(),
    run_log: RunLog | None = None,
    artifact_client: object | None = None,
    quarantine_io: StageIO | None = None,
    run_id: str | None = None,
    lineage: TableLineage | None = None,
) -> bool:
    """Run one named step with ``work`` as the scratch directory.

    ``run_id`` is the Airflow run id unchanged; ``work.name`` is its safe
    spelling for paths, registry tables and the Iceberg audit tables.

    Return ``False`` when the step had nothing to do and wrote nothing.
    ``allow_volume_drop`` applies to the ``silver`` and ``silver-scd2`` steps
    only; ``silver-scd2`` reads its ``bioguardia_ops`` pairs.
    ``artifact_client`` is the S3 client ``dbt-build`` publishes the dbt
    artifacts with (default: built from ``env``). ``quarantine_io`` is the
    object storage, registry and catalog access of ``stage-quarantine``
    (default: built from ``env``).

    With a ``run_log``, the step records one ``step_runs`` row for this
    attempt (ran, skipped, or failed with the ``error_type`` and ``message``
    of the failure line), and the write steps record their datasets (P3-08).
    ``lineage`` gets the names of the tables they read and write (ODP-241).
    """
    from open_data_platform.lakehouse.promotion_registry import RegistryError
    from open_data_platform.lakehouse.refresh import RefreshError
    from open_data_platform.lakehouse.run_log import (
        STEP_FAILED,
        STEP_RAN,
        STEP_SKIPPED,
        StepRun,
    )

    run_id = run_id or work.name
    started = datetime.now(UTC)

    def record(status: str, exc: BaseException | None = None) -> None:
        if run_log is None:
            return
        failure = None if exc is None else describe(exc, env)
        run_log.record_step(
            StepRun(
                run_label=run_id,
                step=step,
                started_at=started,
                finished_at=datetime.now(UTC),
                status=status,
                full_rebuild=full_rebuild,
                error_type=None if failure is None else failure.error_type,
                error_message=None if failure is None else failure.message,
            )
        )

    try:
        work.mkdir(parents=True, exist_ok=True)
        wrote = _run_step(
            step,
            work,
            env,
            run_command,
            full_rebuild,
            registry,
            allow_volume_drop,
            run_log,
            artifact_client,
            quarantine_io,
            run_id,
            lineage,
        )
    except (RefreshError, RegistryError) as exc:
        error = MedallionBuildError(f"{step}: {exc}")
        error.__cause__ = exc
        record(STEP_FAILED, error)
        raise error from exc
    except BaseException as exc:
        record(STEP_FAILED, exc)
        raise
    record(STEP_RAN if wrote else STEP_SKIPPED)
    return wrote


def _bronze_checks(
    work: Path,
    env: Mapping[str, str],
    registry: PromotionRegistry,
    lineage: TableLineage | None = None,
) -> bool:
    """Run every open Bronze check; record each result; fail if any failed.

    The expected count is the registry row total stored with the write that
    opened the check, so a check left open by an earlier run runs again
    without that run's work dir.
    """
    from open_data_platform.contracts.load import load_bronze_contracts
    from open_data_platform.lakehouse.promotion_registry import BRONZE
    from open_data_platform.lakehouse.reconciliation import bronze_count_checks

    contracts = load_bronze_contracts()
    open_checks = registry.open_checks(BRONZE)
    if not open_checks:
        print("bronze checks: no bronze check is open")
        return False

    def checks_for(dataset: tuple[str, str]) -> Sequence[tuple[str, str]]:
        expected = open_checks[dataset].expected_rows
        if expected is None:
            msg = f"bronze check of {dataset[0]}.{dataset[1]} has no expected count"
            raise MedallionBuildError(msg)
        return bronze_count_checks({f"{dataset[0]}.{dataset[1]}": expected}, contracts)

    return _record_checks(
        BRONZE, open_checks, checks_for, work.name, env, registry, lineage=lineage
    )


def _silver_checks(
    work: Path,
    env: Mapping[str, str],
    registry: PromotionRegistry,
    lineage: TableLineage | None = None,
) -> bool:
    """Run every open Silver check; record each result; fail if any failed.

    A ``batch`` check (ODP-133) covers the objects merged since the last
    passed check, against the Silver snapshot that check read. Without that
    snapshot (first check, or the snapshot expired) it runs the full check.
    Each check pins the Silver snapshot it read; a pass stores it as the
    next baseline.
    """
    from open_data_platform.lakehouse.promotion_registry import SCOPE_BATCH, SILVER
    from open_data_platform.lakehouse.reconciliation import (
        silver_batch_checks,
        silver_live_checks,
        silver_snapshot_exists_sql,
        silver_snapshot_sql,
    )
    from open_data_platform.lakehouse.silver import cli as silver
    from open_data_platform.lakehouse.silver.scd2_checks import check_entity

    open_checks = registry.open_checks(SILVER)
    if not open_checks:
        print("silver checks: no silver check is open")
        return False
    entries = {
        (entry[0].source_id, entry[0].dataset): entry
        for entry in silver.selected_entries(
            source_id=None, datasets=(), all_sources=True
        )
    }
    snapshots: dict[tuple[str, str], int | None] = {}

    def checks_for(dataset: tuple[str, str]) -> Sequence[tuple[str, str]]:
        entity = check_entity(*dataset)
        if entity is not None:
            snapshots[dataset] = None
            return _scd2_checks(entity, env, registry)
        if dataset not in entries:
            msg = f"silver check of {dataset[0]}.{dataset[1]} has no silver contract"
            raise MedallionBuildError(msg)
        contract, policy = entries[dataset]
        current = trino_scalar(silver_snapshot_sql(contract), env)
        snapshot = int(current) if current.isdecimal() else None
        snapshots[dataset] = snapshot
        check = open_checks[dataset]
        if policy.drop is not None:
            return _drop_checks(
                contract, policy, check, registry, full=check.scope != SCOPE_BATCH
            )
        baseline = check.baseline_snapshot_id
        if (
            check.scope == SCOPE_BATCH
            and baseline is not None
            and snapshot is not None
            and trino_scalar(silver_snapshot_exists_sql(contract, baseline), env) == "1"
        ):
            objects = registry.unchecked_applied(*dataset, check.marked_at)
            print(
                f"silver check {dataset[0]}.{dataset[1]}: batch of "
                f"{len(objects)} objects since snapshot {baseline}",
                flush=True,
            )
            return silver_batch_checks(
                contract,
                policy,
                objects,
                snapshot_id=snapshot,
                baseline_snapshot_id=baseline,
            )
        print(f"silver check {dataset[0]}.{dataset[1]}: full table", flush=True)
        return silver_live_checks((entries[dataset],))

    return _record_checks(
        SILVER, open_checks, checks_for, work.name, env, registry, snapshots, lineage
    )


def _scd2_checks(
    entity: str, env: Mapping[str, str], registry: PromotionRegistry
) -> Sequence[tuple[str, str]]:
    """Checks of one Type 2 table (ODP-96); fails when it is behind.

    "Behind" is the job's own plan over the executions in force: a gate
    that skipped a waiting execution, or a job that stopped, shows here.
    """
    from open_data_platform.lakehouse.silver.scd2 import SPECS
    from open_data_platform.lakehouse.silver.scd2_checks import (
        table_checks,
        table_plan,
    )
    from open_data_platform.lakehouse.silver.scd2_spark import executions_in_force

    try:
        plan = table_plan(
            executions_in_force(registry.promoted), _scd2_state(entity, env)
        )
    except ValueError as exc:  # Scd2Error is a ValueError
        # The check fails and stays open; the other open checks still run.
        raise MedallionBuildError(
            f"{entity} SCD2 state unreadable: {type(exc).__name__}",
            failure_type="check_failed",
        ) from exc
    print(
        f"silver check {entity} SCD2: watermark "
        f"{'none' if plan.watermark is None else plan.watermark.id}",
        flush=True,
    )
    if plan.steps:
        msg = (
            f"{entity} SCD2 is behind: {len(plan.steps)} executions in force "
            f"not applied, first {plan.steps[0].execution.id}"
        )
        print(msg, file=sys.stderr, flush=True)
        raise MedallionBuildError(msg, failure_type="check_failed")
    return table_checks(SPECS[entity], plan.watermark)


def _drop_checks(
    contract: DataContract,
    policy: DedupPolicy,
    check: OpenCheck,
    registry: PromotionRegistry,
    *,
    full: bool,
) -> Sequence[tuple[str, str]]:
    """Checks of a drop table (ODP-149): its objects in force since the mark.

    A full check reads every applied object in force, and an append table
    also checks the whole table for one row per key.
    """
    from open_data_platform.lakehouse.drop_checks import (
        drop_batch_checks,
        full_key_check,
    )
    from open_data_platform.lakehouse.silver.drop_plan import (
        latest_in_force,
        objects_in_force,
    )
    from open_data_platform.lakehouse.silver.drops import (
        APPEND,
        MANIFEST_DATASET,
        object_execution,
    )

    identity = (contract.source_id, contract.dataset)
    manifest = registry.promoted(contract.source_id, MANIFEST_DATASET)
    applied = registry.applied(*identity)
    batch = applied if full else registry.unchecked_applied(*identity, check.marked_at)
    objects = objects_in_force(contract, batch, manifest)
    latest = latest_in_force(contract, applied, manifest)
    print(
        f"silver check {identity[0]}.{identity[1]}: drop table, "
        f"{'full' if full else 'batch'} of {len(objects)} objects in force",
        flush=True,
    )
    executions = sorted(
        {
            object_execution(contract, key)[1]
            for key in objects_in_force(contract, applied, manifest)
        }
    )
    checks = tuple(
        drop_batch_checks(
            contract, policy, objects, latest_key=latest, in_force=executions
        )
    )
    if full and contract.update_pattern == APPEND:
        checks += (("ok", full_key_check(contract, policy)),)
    return checks


def _record_checks(
    layer: str,
    open_checks: Mapping[tuple[str, str], OpenCheck],
    checks_for: Callable[[tuple[str, str]], Sequence[tuple[str, str]]],
    run_label: str,
    env: Mapping[str, str],
    registry: PromotionRegistry,
    snapshots: Mapping[tuple[str, str], int | None] | None = None,
    lineage: TableLineage | None = None,
) -> bool:
    """Run and record each open check. ``snapshots``: Silver snapshots read."""
    if lineage:
        lineage.reads({layer: open_checks})
    failed: list[tuple[str, str]] = []
    first: MedallionBuildError | None = None
    passed = 0
    for dataset in sorted(open_checks):
        name = f"{dataset[0]}.{dataset[1]}"
        try:
            with working_on(*dataset):
                count = run_checks(
                    checks_for(dataset), lambda statement: trino_scalar(statement, env)
                )
        except MedallionBuildError as exc:
            first = first or exc
            registry.record_check(
                layer,
                dataset,
                open_checks[dataset].marked_at,
                passed=False,
                run_label=run_label,
            )
            print(f"{layer} check failed: {name}", file=sys.stderr, flush=True)
            failed.append(dataset)
            continue
        registry.record_check(
            layer,
            dataset,
            open_checks[dataset].marked_at,
            passed=True,
            run_label=run_label,
            snapshot_id=None if snapshots is None else snapshots.get(dataset),
        )
        passed += count
        print(f"{layer} check passed: {name} ({count} checks)", flush=True)
    if failed:
        if lineage:
            lineage.reads({layer: failed})
        msg = f"{layer} checks failed for {', '.join(map('.'.join, failed))}"
        raise MedallionBuildError(msg) from first
    print(f"{layer} checks passed: {passed}")
    return True


def _silver_scd2(
    work: Path,
    env: Mapping[str, str],
    run_command: ProcessRunner,
    registry: PromotionRegistry,
    *,
    full_rebuild: bool,
    allow_volume_drop: frozenset[tuple[str, str]],
    lineage: TableLineage | None = None,
) -> bool:
    """Write the SCD Type 2 tables (ODP-174): plan file, then the Spark job.

    The plan names the executions in force and their Bronze objects; the
    job reads its own watermark per table. ODP-96 wires it into the refresh:

    - It fails while a Bronze check of the five tables or of the manifest is
      open, as Silver does for its datasets.
    - The gate (``scd2_checks``) plans each table from Trino with the job's
      rule and starts no Spark when no table has an execution to apply. A
      Trino error, or ``--full-rebuild``, runs the job.
    - Before the job it opens the Silver check of each Type 2 table; without
      the job, of each one whose Silver snapshot table has an open check.

    Return ``True`` when the job ran or a Silver check is open, so the check
    task runs; ``False`` only with nothing to write and nothing to check.
    """
    from open_data_platform.lakehouse.promotion_registry import BRONZE, SILVER
    from open_data_platform.lakehouse.refresh import RefreshError
    from open_data_platform.lakehouse.silver.drops import MANIFEST_DATASET
    from open_data_platform.lakehouse.silver.scd2 import SOURCE_ID, SPECS, Scd2Error
    from open_data_platform.lakehouse.silver.scd2_checks import check_dataset
    from open_data_platform.lakehouse.silver.scd2_spark import build_plan

    unchecked = registry.open_checks(BRONZE)
    blocking = [
        identity
        for dataset in (MANIFEST_DATASET, *SPECS)
        if (identity := (SOURCE_ID, dataset)) in unchecked
    ]
    held = sorted(f"{s}.{d} ({unchecked[s, d].status})" for s, d in blocking)
    if held:
        if lineage:
            lineage.reads({BRONZE: blocking})
        msg = f"silver-scd2 blocked: bronze check not passed for {', '.join(held)}"
        raise RefreshError(msg, failure_type="blocked_by_check")
    ensure_catalog_database(env)
    try:
        plan = build_plan(
            registry.promoted,
            run_label=work.name,
            warehouse_bucket=env["ODP_WAREHOUSE_BUCKET"],
            full_rebuild=full_rebuild,
            allow_empty=frozenset(d for s, d in allow_volume_drop if s == SOURCE_ID),
        )
    except Scd2Error as exc:
        raise MedallionBuildError(f"silver-scd2: {exc}") from None
    silver_open = registry.open_checks(SILVER)
    if not any(table.in_force for table in plan.tables):
        print("silver-scd2: no whole BioGuardia execution in Bronze; no table written")
        return bool(silver_open)
    waiting = tuple(SPECS) if full_rebuild else _scd2_waiting(plan.tables, env)
    if not waiting:
        reopen = [d for d in SPECS if (SOURCE_ID, d) in silver_open]
        for dataset in reopen:
            registry.mark_check(
                SILVER, (SOURCE_ID, check_dataset(dataset)), run_label=work.name
            )
        print(
            "silver-scd2: no execution past the watermark; no Spark started"
            + (f"; checks opened for {', '.join(reopen)}" if reopen else ""),
            flush=True,
        )
        return bool(silver_open) or bool(reopen)
    print(f"silver-scd2: executions to apply for {', '.join(waiting)}", flush=True)
    if lineage:
        lineage.versioning(SOURCE_ID, {check_dataset(d): d for d in waiting})
    # Opened before the job: a job killed after some commits leaves them open.
    for dataset in SPECS:
        registry.mark_check(
            SILVER, (SOURCE_ID, check_dataset(dataset)), run_label=work.name
        )
    path = work / "scd2-plan.json"
    path.write_text(plan.to_json() + "\n", encoding="utf-8")
    spark_dir = env.get("ODP_SPARK_DIR", DEFAULT_SPARK_DIR)
    status = run_command(
        ["bash", f"{spark_dir}/run_spark_kafka.sh", "scd2_job.py", "--plan", str(path)],
        env,
    )
    if status != 0:
        msg = f"silver-scd2 exited with status {status}"
        kind, detail = spark_cause(status)
        # One job writes the five tables, so the line names the source only.
        with working_on(SOURCE_ID):
            raise MedallionBuildError(msg, failure_type=kind, failure_detail=detail)
    if lineage:
        lineage.recorded()
    return True


def _scd2_state(entity: str, env: Mapping[str, str]) -> TableState:
    """One Type 2 table's audit, written executions and commits, from Trino."""
    from open_data_platform.lakehouse.silver.scd2 import SPECS
    from open_data_platform.lakehouse.silver.scd2_checks import (
        TableState,
        state_statements,
    )

    applied, written, commits = state_statements(SPECS[entity])
    return TableState.from_text(
        trino_scalar(applied, env),
        trino_scalar(written, env),
        trino_scalar(commits, env),
    )


def _scd2_waiting(
    tables: Sequence[TableInput], env: Mapping[str, str]
) -> tuple[str, ...]:
    """The Type 2 tables with an execution to apply, by the job's own plan.

    A table Trino cannot read (missing, no audit yet, Trino down) counts as
    waiting: the job, which reads the same state, decides.
    """
    from open_data_platform.lakehouse.silver.scd2 import Scd2Error
    from open_data_platform.lakehouse.silver.scd2_checks import table_plan

    waiting: list[str] = []
    for table in tables:
        try:
            state = _scd2_state(table.dataset, env)
        except (MedallionBuildError, Scd2Error, ValueError) as exc:
            print(
                f"silver-scd2: cannot read the state of {table.dataset} "
                f"({type(exc).__name__}); the job decides",
                flush=True,
            )
            waiting.append(table.dataset)
            continue
        if table_plan(table.in_force, state).steps:
            waiting.append(table.dataset)
    return tuple(waiting)


def _run_step(
    step: str,
    work: Path,
    env: Mapping[str, str],
    run_command: ProcessRunner,
    full_rebuild: bool,
    registry: PromotionRegistry | None,
    allow_volume_drop: frozenset[tuple[str, str]] = frozenset(),
    run_log: RunLog | None = None,
    artifact_client: object | None = None,
    quarantine_io: StageIO | None = None,
    run_id: str = "",
    lineage: TableLineage | None = None,
) -> bool:
    from open_data_platform.lakehouse import refresh

    if step == "ensure-catalog":
        ensure_catalog_database(env)
        return True
    if step == "bronze":
        from open_data_platform.contracts.load import load_bronze_contracts
        from open_data_platform.object_storage import client_from_env

        ensure_catalog_database(env)
        registry = registry or _registry(env)
        client = client_from_env(env)
        result = refresh.refresh_bronze(
            client,
            contracts=load_bronze_contracts(),
            registry=registry,
            run_label=work.name,
            work=work,
            raw_bucket=env["ODP_RAW_BUCKET"],
            warehouse_bucket=env["ODP_WAREHOUSE_BUCKET"],
            run_spark=spark_runner("run_bronze.sh", env, run_command),
            full_rebuild=full_rebuild,
            run_log=run_log,
            run_id=run_id,
            partition_columns=_bronze_partition_reader(client, env),
            table_shape=_bronze_shape_reader(client, env),
            lineage=lineage,
        )
        if result.wrote:
            return True
        # Nothing new in raw. Later layers or their checks may still be open
        # after a failed run, so the step is skipped only when they are not.
        if (
            refresh.silver_pending(registry)
            or refresh.gold_marks(registry)
            or refresh.open_checks_summary(registry)
        ):
            print("bronze: no new raw objects; downstream work is pending")
            return True
        print("bronze: no new raw objects and nothing pending; no table written")
        return False
    if step == "bronze-checks":
        return _bronze_checks(work, env, registry or _registry(env), lineage)
    if step == "silver":
        from open_data_platform.lakehouse.promotion_registry import SILVER

        ensure_catalog_database(env)
        registry = registry or _registry(env)
        done = refresh.refresh_silver(
            registry=registry,
            run_label=work.name,
            work=work,
            warehouse_bucket=env["ODP_WAREHOUSE_BUCKET"],
            run_spark=spark_runner("run_silver.sh", env, run_command),
            full_rebuild=full_rebuild,
            allow_volume_drop=allow_volume_drop,
            run_log=run_log,
            run_id=run_id,
            lineage=lineage,
        )
        if done:
            return True
        # A Silver check left open by an earlier run still has to run, and
        # the check task only runs after this one succeeds.
        if registry.open_checks(SILVER):
            print("silver: no dataset pending; silver checks are open")
            return True
        print("silver: no dataset pending; no table written")
        return False
    if step == "silver-checks":
        return _silver_checks(work, env, registry or _registry(env), lineage)
    if step == "silver-scd2":
        return _silver_scd2(
            work,
            env,
            run_command,
            registry or _registry(env),
            full_rebuild=full_rebuild,
            allow_volume_drop=allow_volume_drop,
            lineage=lineage,
        )
    if step == "stage-quarantine":
        registry = registry or _registry(env)
        if not full_rebuild and not refresh.gold_marks(registry):
            print("stage-quarantine: Gold is not pending; no table written")
            return False
        refresh.require_gold_inputs_checked(registry, lineage)
        ensure_catalog_database(env)
        io = quarantine_io or _quarantine_io(env)
        return _stage_quarantine(work, env, run_command, full_rebuild, io, lineage)
    if step == "dbt-build":
        registry = registry or _registry(env)
        marks = refresh.gold_marks(registry)
        if not full_rebuild and not marks:
            print("dbt-build: Gold is not pending; no model built")
            return False
        refresh.require_gold_inputs_checked(registry, lineage)
        select = _gold_select(marks, env, full_rebuild=full_rebuild)
        if select == ():
            # Only datasets no Gold model reads are pending: nothing to build.
            refresh.complete_gold(registry, work.name, marks)
            print("dbt-build: no Gold model reads the pending datasets; no model built")
            return False
        print(
            "dbt-build: building "
            + ("every model" if select is None else " ".join(select)),
            flush=True,
        )
        checked = telemetry_checked(env)
        tables = telemetry_mart_tables(env)
        if not checked:
            print(
                "dbt-build: a telemetry Silver run has not passed its checks; "
                "the stream reconciliation (R2) and the telemetry marts keep "
                "their last result",
                flush=True,
            )
        try:
            _run_dbt(
                step,
                work,
                env,
                run_command,
                select,
                telemetry_checked=checked,
                telemetry_tables=tables,
                lineage=lineage,
            )
        finally:
            if run_log is not None:
                run_log.record_datasets(
                    run_id,
                    refresh.read_dbt_runs(work / "dbt-target" / "run_results.json"),
                )
        # Only a build that exited 0 reaches here. A publish error fails the
        # step before Gold completes, so the retry builds and publishes again.
        client = _publish_dbt_artifacts(work, env, artifact_client, run_id)
        refresh.complete_gold(registry, work.name, marks)
        _prune_dbt_artifacts(client, env)
        return True
    if step in {"dbt-parse", "dbt-reconcile", "dbt-unit"}:
        _run_dbt(step, work, env, run_command, lineage=lineage)
        return True
    if step == "gold-watershed":
        if full_rebuild:
            msg = "gold-watershed takes no --full-rebuild; use dbt-build"
            raise MedallionBuildError(msg)
        registry = registry or _registry(env)
        return _gold_watershed(
            work, env, run_command, registry, run_log, run_id, lineage
        )
    if step == "prune-work":
        return _prune_work(work, env)
    if step == "storage":
        from open_data_platform.lakehouse.storage import record_storage_safely
        from open_data_platform.object_storage import client_from_env

        return record_storage_safely(client_from_env(env), env, work.name)
    msg = f"unknown step: {step}"
    raise MedallionBuildError(msg)


def _prune_work(work: Path, env: Mapping[str, str]) -> bool:
    """Delete run scratch folders past ``ODP_WORK_RETENTION_DAYS`` (P3-10)."""
    from open_data_platform.lakehouse.work_retention import (
        DEFAULT_RETENTION_DAYS,
        prune_work,
    )

    raw = env.get("ODP_WORK_RETENTION_DAYS", "").strip()
    if not raw:
        days = DEFAULT_RETENTION_DAYS
    elif raw.isascii() and raw.isdecimal() and int(raw) >= 1:
        days = int(raw)
    else:
        msg = "ODP_WORK_RETENTION_DAYS must be a positive integer"
        raise MedallionBuildError(msg, failure_type="configuration")
    result = prune_work(work.parent, work.name, days)
    print(
        f"prune-work: removed {result.removed} run folders older than {days} days "
        f"({result.bytes_freed} bytes), kept {result.kept} and this run's folder"
    )
    if result.failed:
        msg = f"prune-work could not remove {len(result.failed)} run folders: " + (
            ", ".join(result.failed)
        )
        raise MedallionBuildError(msg)
    return result.removed > 0


def _bronze_partition_reader(
    client: object, env: Mapping[str, str]
) -> Callable[[str], tuple[str, ...] | None]:
    """Read a Bronze table's identity partition columns from the catalog."""
    from open_data_platform.lakehouse.iceberg_catalog import (
        CatalogMetadataError,
        table_partition_columns,
    )
    from open_data_platform.lakehouse.refresh import RefreshError

    def read(table: str) -> tuple[str, ...] | None:
        try:
            return table_partition_columns(client, env, "bronze", table)  # type: ignore[arg-type]
        except CatalogMetadataError as exc:
            raise RefreshError(str(exc)) from exc

    return read


def _stage_quarantine(
    work: Path,
    env: Mapping[str, str],
    run_command: ProcessRunner,
    full_rebuild: bool,
    io: StageIO,
    lineage: TableLineage | None = None,
) -> bool:
    """Stage new, replaced and removed sidecars in one commit (ODP-148).

    The registry is written only after Spark has committed. A run with
    nothing new runs no Spark and returns ``True``: Gold is still pending, so
    ``dbt-build`` runs.
    """
    from open_data_platform.lakehouse import quarantine_stage

    sql_dir = work / "quarantine-sql"

    def planned(sidecars: Sequence[str] = ()) -> None:
        if lineage:
            lineage.staging(quarantine_stage.SCHEMA, quarantine_stage.TABLE, sidecars)

    planned()  # the table, until the sidecars are listed
    try:
        staged = quarantine_stage.prepare_staging(
            io,
            raw_bucket=env.get("ODP_RAW_BUCKET", "odp-raw"),
            warehouse_bucket=env.get("ODP_WAREHOUSE_BUCKET", "odp-warehouse"),
            run_label=work.name,
            full_rebuild=full_rebuild,
            planned=planned,
        )
        quarantine_stage.write_sql(sql_dir, staged.sql)
    except quarantine_stage.QuarantineStageError as exc:
        msg = f"stage-quarantine: {exc}"
        raise MedallionBuildError(msg) from exc
    print(quarantine_stage.summary(staged), flush=True)
    if staged.sql is None:
        print("stage-quarantine: no new, replaced or removed sidecar; table unchanged")
        return True
    run_spark_scripts(sql_dir, "run_bronze.sh", env, run_command)
    io.state.record(
        staged.staged,
        staged.plan.removed,
        run_label=work.name,
        replace_all=staged.plan.full,
    )
    if lineage:
        lineage.recorded()
    return True


def _quarantine_io(env: Mapping[str, str]) -> StageIO:
    """Object storage, staging registry and catalog access from ``env``."""
    from urllib.parse import urlparse

    from open_data_platform.lakehouse import quarantine_stage
    from open_data_platform.lakehouse.iceberg_catalog import (
        CatalogMetadataError,
        table_shape,
    )
    from open_data_platform.lakehouse.quarantine_state import PostgresQuarantineState
    from open_data_platform.object_storage import client_from_env

    endpoint = env.get("MINIO_ENDPOINT_URL", "")
    if urlparse(endpoint).scheme not in {"http", "https"}:
        msg = "stage-quarantine: MINIO_ENDPOINT_URL must be http(s)"
        raise MedallionBuildError(msg)
    client = client_from_env(env)

    def columns() -> tuple[str, ...] | None:
        try:
            shape = table_shape(
                client, env, quarantine_stage.SCHEMA, quarantine_stage.TABLE
            )
        except CatalogMetadataError as exc:
            msg = f"stage-quarantine: {exc}"
            raise MedallionBuildError(msg) from exc
        return None if shape is None else shape.columns

    return quarantine_stage.StageIO(
        client=client, state=PostgresQuarantineState(env), table_columns=columns
    )


def _bronze_shape_reader(client: object, env: Mapping[str, str]) -> Callable:
    """Read a Bronze table's columns and partitions from the catalog (ODP-95)."""
    from open_data_platform.lakehouse.iceberg_catalog import (
        CatalogMetadataError,
        table_shape,
    )
    from open_data_platform.lakehouse.refresh import RefreshError

    def read(table: str):  # noqa: ANN202 - TableShape | None
        try:
            return table_shape(client, env, "bronze", table)  # type: ignore[arg-type]
        except CatalogMetadataError as exc:
            raise RefreshError(str(exc)) from exc

    return read


def _publish_dbt_artifacts(
    work: Path, env: Mapping[str, str], client: object | None, run_id: str
) -> object:
    """Publish the build's dbt artifacts (ODP-139); return the S3 client used."""
    from open_data_platform.lakehouse import dbt_artifacts
    from open_data_platform.object_storage import client_from_env

    bucket = env.get("ODP_DBT_ARTIFACTS_BUCKET", "").strip()
    if not bucket:
        msg = "ODP_DBT_ARTIFACTS_BUCKET is not set; dbt artifacts not published"
        raise MedallionBuildError(msg, failure_type="configuration")
    dbt_artifacts.keep_runs(env)  # refuse a bad setting before writing
    client = client or client_from_env(env)
    try:
        result = dbt_artifacts.publish(
            client,  # type: ignore[arg-type]
            bucket,
            work / "dbt-target",
            work.name,
            # The secret scan also covers the Trino password dbt was given.
            dbt_env(env, required=False),
            run_id=run_id,
        )
    except dbt_artifacts.ArtifactPublishError as exc:
        raise MedallionBuildError(f"dbt-build: {exc}") from exc
    print(f"dbt-build: published dbt artifacts to {bucket}/{result.run_prefix}")
    return client


def _prune_dbt_artifacts(client: object, env: Mapping[str, str]) -> None:
    """Keep the newest per-run copies; a failure warns and leaves Gold built."""
    from open_data_platform.lakehouse import dbt_artifacts

    bucket = env["ODP_DBT_ARTIFACTS_BUCKET"].strip()
    keep = dbt_artifacts.keep_runs(env)
    try:
        result = dbt_artifacts.prune_runs(client, bucket, keep)  # type: ignore[arg-type]
    except Exception as exc:  # noqa: BLE001 - housekeeping must not fail Gold
        print(
            f"dbt-build: warning: pruning dbt artifact runs failed "
            f"({type(exc).__name__}); the next publish prunes again",
            file=sys.stderr,
            flush=True,
        )
        return
    print(
        f"dbt-build: kept {result.kept} dbt artifact runs (limit {keep}), "
        f"deleted {len(result.deleted)}"
    )


def dbt_silver_sources(env: Mapping[str, str]) -> frozenset[str]:
    """Table names of the dbt ``silver`` source in ``dbt/models/sources.yml``.

    A missing or unreadable file fails the step: treating it as "no source
    declared" would clear every Gold mark without a build.
    """
    import yaml

    path = Path(env.get("ODP_REPO", DEFAULT_REPO)) / "dbt" / "models" / "sources.yml"
    try:
        loaded = yaml.safe_load(path.read_text(encoding="utf-8"))
        tables = next(
            source["tables"]
            for source in loaded["sources"]
            if source.get("name") == GOLD_SILVER_SOURCE
        )
        names = frozenset(str(table["name"]) for table in tables)
    except (OSError, yaml.YAMLError, KeyError, TypeError, StopIteration) as exc:
        msg = f"dbt-build: cannot read the dbt silver sources in {path}"
        raise MedallionBuildError(msg) from exc
    if not names:
        msg = f"dbt-build: {path} declares no silver source table"
        raise MedallionBuildError(msg)
    return names


def gold_static_missing(env: Mapping[str, str]) -> bool:
    """True while ``gold_shared`` has no table (a fresh stack) or a
    ``gold_static`` model outside it (:data:`GOLD_STATIC_TABLES`) is missing.

    The query names only schemas and tables; a Trino error fails the step
    before dbt runs, so the Gold marks stay pending. It returns 1 or 0, not a
    boolean: :func:`trino_scalar` renders a JSON ``true`` as ``True``.
    """
    tables = ", ".join(f"('{s}', '{t}')" for s, t in GOLD_STATIC_TABLES)
    schemas = ", ".join(
        f"'{s}'"
        for s in sorted({GOLD_STATIC_SCHEMA, *(s for s, _ in GOLD_STATIC_TABLES)})
    )
    statement = (
        f"SELECT CASE WHEN count_if(table_schema = '{GOLD_STATIC_SCHEMA}') = 0 "
        f"OR count_if((table_schema, table_name) IN ({tables})) "
        f"< {len(GOLD_STATIC_TABLES)} THEN 1 ELSE 0 END "
        "FROM iceberg.information_schema.tables "
        f"WHERE table_schema IN ({schemas})"
    )
    return trino_scalar(statement, env) == "1"


def _gold_select(
    marks: Mapping[tuple[str, str], datetime],
    env: Mapping[str, str],
    *,
    full_rebuild: bool,
) -> tuple[str, ...] | None:
    """The ``dbt build`` selection for ``marks``; ``None`` builds every model."""
    from open_data_platform.lakehouse import refresh

    selection = refresh.gold_selection(
        marks, dbt_silver_sources(env), full_rebuild=full_rebuild
    )
    for table in selection.unread:
        print(f"dbt-build: no Gold model reads silver.{table}; its mark clears")
    if selection.select is None:
        return None
    if gold_static_missing(env):
        print("dbt-build: a gold_static table is missing; adding tag:gold_static")
        return (*selection.select, "tag:gold_static")
    return selection.select


def telemetry_checked(env: Mapping[str, str]) -> bool:
    """Whether Gold (R2, ODP-142, and the telemetry marts, ODP-204) can read
    the telemetry Silver tables."""
    from open_data_platform.streaming.telemetry_silver import checks_passed

    return checks_passed(env)


# The telemetry Silver tables the Gold marts read: the dbt source
# silver_telemetry_marts (ODP-204).
TELEMETRY_MART_TABLES = (
    "bioguardia_telemetry__readings_device_hour",
    "bioguardia_telemetry__readings_zone_hour",
    "bioguardia_telemetry__alerts",
)
TELEMETRY_READY = "ready"


def telemetry_mart_tables(env: Mapping[str, str]) -> str:
    """``ready``, ``partial`` or ``absent``: how many of
    :data:`TELEMETRY_MART_TABLES` exist.

    Asked once per build, and passed to dbt: the marts and the record of
    loaded days must agree on it, although telemetry Silver may create a table
    while the build runs. A Trino error fails the step before dbt runs.
    """
    names = ", ".join(f"'{name}'" for name in TELEMETRY_MART_TABLES)
    found = trino_scalar(
        "SELECT count(*) FROM iceberg.information_schema.tables "
        f"WHERE table_schema = 'silver' AND table_name IN ({names})",
        env,
    )
    if found == str(len(TELEMETRY_MART_TABLES)):
        return TELEMETRY_READY
    if found == "0":
        return "absent"
    print(
        f"dbt-build: {found} of {len(TELEMETRY_MART_TABLES)} telemetry Silver "
        "tables exist; the telemetry marts keep their last result",
        flush=True,
    )
    return "partial"


WATERSHED_SCHEMA = "bioguardia_watershed"
WATERSHED_MARTS = (
    "mart_bioguardia_river_gauge_hours",
    "mart_bioguardia_soil_drought",
)
# The calendar of landed drops the marts read during a build (ODP-201).
EXPORT_CALENDAR = ("gold_audit", "gold_bioguardia_export_days")


def _gold_watershed(
    work: Path,
    env: Mapping[str, str],
    run_command: ProcessRunner,
    registry: PromotionRegistry,
    run_log: RunLog | None,
    run_id: str,
    lineage: TableLineage | None = None,
) -> bool:
    """Build the two watershed marts between ops drops (ODP-205).

    ``dbt-build`` builds them with each ops drop; this step brings in the
    telemetry hours that landed since. It writes those two marts and nothing
    else: it leaves the Gold marks, publishes no dbt artifact (a published
    manifest describes a whole Gold build) and builds neither the findings nor
    the record of loaded days.

    It ends skipped, without dbt, while an input is not ready. That is a state
    the next run finds changed, not an error, so unlike ``dbt-build`` an open
    check does not fail it. The marts compare file fingerprints, so the next
    run or ``dbt-build`` catches up whatever a run left out.
    """
    from open_data_platform.lakehouse import refresh

    held = _watershed_held(env, registry)
    if held:
        print(f"gold-watershed: {held}; no model built", flush=True)
        return False
    command = dbt_command("build", work, env, WATERSHED_MARTS)
    try:
        name = "gold-watershed: dbt build"
        _call_dbt(name, command, work, env, run_command, lineage)
    finally:
        if run_log is not None:
            run_log.record_datasets(
                run_id,
                refresh.read_dbt_runs(work / "dbt-target" / "run_results.json"),
            )
    return True


def _watershed_held(env: Mapping[str, str], registry: PromotionRegistry) -> str:
    """Why the watershed marts cannot be refreshed now; empty when they can."""
    from open_data_platform.lakehouse import refresh

    unchecked = refresh.open_checks_summary(registry)
    if unchecked:
        return f"check not passed for {', '.join(unchecked)}"
    if not telemetry_checked(env):
        return "a telemetry Silver run has not passed its checks"
    needed = (*((WATERSHED_SCHEMA, mart) for mart in WATERSHED_MARTS), EXPORT_CALENDAR)
    schemas = ", ".join(f"'{s}'" for s in sorted({s for s, _ in needed}))
    tables = ", ".join(f"('{s}', '{t}')" for s, t in needed)
    found = trino_scalar(
        "SELECT count(*) FROM iceberg.information_schema.tables "
        f"WHERE table_schema IN ({schemas}) "
        f"AND (table_schema, table_name) IN ({tables})",
        env,
    )
    if found != str(len(needed)):
        return "the first Gold build has not created the marts yet"
    telemetry = telemetry_mart_tables(env)
    if telemetry != TELEMETRY_READY:
        return f"the telemetry Silver tables are {telemetry}"
    return ""


def _dbt_vars(*, telemetry_checked: bool, telemetry_tables: str) -> tuple[str, ...]:
    """The ``--vars`` of a build that cannot read telemetry Silver as usual."""
    given: dict[str, object] = {}
    if not telemetry_checked:
        given["bioguardia_stream_checked"] = False
    if telemetry_tables != TELEMETRY_READY:
        given["bioguardia_telemetry_tables"] = telemetry_tables
    return ("--vars", json.dumps(given)) if given else ()


DBT_TRINO_PASSWORD_ENV = "DBT_ENV_SECRET_TRINO_PASSWORD"


def dbt_env(env: Mapping[str, str], *, required: bool = True) -> dict[str, str]:
    """``env`` plus the Trino password for ``dbt/profiles.yml`` (ODP-141).

    The name has dbt's ``DBT_ENV_SECRET_`` prefix: dbt scrubs those values from
    its logs and never writes them into an artifact. The value is read from
    ``ODP_TRINO_PASSWORD_FILE`` for the dbt process only, never from Compose.
    Without that variable ``env`` is returned as is, and dbt itself stops on
    the missing ``env_var``; a set but unreadable or empty file fails here.
    """
    out = dict(env)
    if not env.get("ODP_TRINO_PASSWORD_FILE", "").strip():
        return out
    try:
        out[DBT_TRINO_PASSWORD_ENV] = trino_auth.read_password(env)
    except trino_auth.TrinoAuthError as exc:
        if required:
            raise MedallionBuildError(str(exc)) from exc
    return out


def _run_dbt(
    step: str,
    work: Path,
    env: Mapping[str, str],
    run_command: ProcessRunner,
    select: Sequence[str] | None = None,
    *,
    telemetry_checked: bool = True,
    telemetry_tables: str = "ready",
    lineage: TableLineage | None = None,
) -> None:
    command = dbt_command(
        step.removeprefix("dbt-"),
        work,
        env,
        select,
        telemetry_checked=telemetry_checked,
        telemetry_tables=telemetry_tables,
    )
    _call_dbt(step, command, work, env, run_command, lineage)


def _call_dbt(
    name: str,
    command: Sequence[str],
    work: Path,
    env: Mapping[str, str],
    run_command: ProcessRunner,
    lineage: TableLineage | None = None,
) -> None:
    """Run dbt; a failure names its first failed node and why (ODP-54)."""
    child_env = dbt_env(env)
    run = DbtRun(work, Path(env.get("ODP_REPO", DEFAULT_REPO)) / "dbt")
    status = run_command(command, child_env)
    if lineage:
        lineage.dbt_ended(run.results.parent)
    if status == 0:
        return
    failure = run.failure(status)
    error = MedallionBuildError(
        f"{name} exited with status {status}",
        failure_type=failure.error_type,
        failure_detail=failure.detail,
    )
    if not failure.model:
        raise error
    with working_on(failure.schema, failure.model):
        raise error


# How long a stopped step may wait for PostgreSQL. Airflow sends SIGKILL 10
# seconds after SIGTERM (airflow/dags/ingest_common.py).
STOP_RECORD_SECONDS = 5.0


@contextmanager
def _line_on_sigterm(
    step: str,
    run_id: str,
    started: datetime,
    full_rebuild: bool,
    run_log: RunLog,
    lineage: TableLineage | None = None,
) -> Iterator[None]:
    """Write the failure line when SIGTERM stops the step, then die of it.

    The handler raises nothing: an exception would run ``except`` and
    ``finally`` blocks of a table write that SIGTERM never ran before. The
    ``step_runs`` row waits for PostgreSQL in a thread of its own, because the
    interrupted code may hold locks there. The lineage events are uploaded
    meanwhile and then the line is written, so a lost event is counted before
    it. All of it ends within ``STOP_RECORD_SECONDS``, or shortly after.
    """
    from open_data_platform.lakehouse.run_log import STEP_FAILED, StepRun

    def stop(_signum: int, _frame: object) -> None:
        signal.signal(signal.SIGTERM, signal.SIG_IGN)
        now = datetime.now(UTC)
        seconds = (now - started).total_seconds()
        source_id, dataset = current_dataset()
        failure = Failure(
            error_type="terminated",
            message=f"stopped by SIGTERM after {seconds:.0f} seconds",
            run_id=run_id,
            step=step,
            layer=STEP_LAYERS.get(step, ""),
            source_id=source_id,
            dataset=dataset,
        )
        silence_children()
        # "run log: … not recorded" must not follow the line.
        sys.stderr = open(os.devnull, "w", encoding="utf-8")  # noqa: SIM115
        row = StepRun(
            run_label=run_id,
            step=step,
            started_at=started,
            finished_at=now,
            status=STEP_FAILED,
            full_rebuild=full_rebuild,
            error_type=failure.error_type,
            error_message=failure.message,
        )
        record = threading.Thread(target=run_log.record_step, args=(row,), daemon=True)
        deadline = time.monotonic() + STOP_RECORD_SECONDS
        record.start()
        if lineage:
            lineage.stopped()
        # Not ``print``: the signal may have interrupted a write to stderr.
        os.write(2, f"{failure.line()}\n".encode())
        line_written()
        record.join(max(0.0, deadline - time.monotonic()))
        signal.signal(signal.SIGTERM, signal.SIG_DFL)
        os.kill(os.getpid(), signal.SIGTERM)
        os._exit(128 + signal.SIGTERM)  # PID 1 ignores a default SIGTERM

    previous = signal.signal(signal.SIGTERM, stop)
    try:
        yield
    finally:
        signal.signal(signal.SIGTERM, previous)


def _report(
    exc: BaseException, step: str, run_id: str, lineage: TableLineage | None
) -> None:
    """Say what failed; ``event=step_failed`` is the last line written."""
    sys.stdout.flush()
    if isinstance(exc, StepError):
        print(str(exc), file=sys.stderr)
    else:
        print(frames(exc), file=sys.stderr)
    failure = describe(
        exc, os.environ, run_id=run_id, step=step, layer=STEP_LAYERS.get(step, "")
    )
    silence_children()
    if lineage:
        lineage.failed(exc)
    write_line(failure)


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description=(
            "Run one medallion step in the platform runtime image. "
            "Make and the Airflow transform DAGs call this entrypoint."
        ),
    )
    parser.add_argument("step", choices=STEPS)
    parser.add_argument(
        "--work-root",
        default=os.environ.get("ODP_WORK_ROOT", "/opt/odp/work"),
        help="Scratch root for rendered SQL, counts, and dbt output.",
    )
    parser.add_argument(
        "--run-label",
        required=True,
        help=(
            "Subdirectory under --work-root and the staging key segment. "
            "Airflow passes the run id."
        ),
    )
    parser.add_argument(
        "--full-rebuild",
        action="store_true",
        help=(
            "Rebuild every table from all complete raw objects and run Gold. "
            "For a contract version change or recovery; never scheduled."
        ),
    )
    parser.add_argument(
        "--allow-volume-drop",
        action="append",
        default=[],
        metavar="SOURCE.DATASET",
        help=(
            "Skip the Silver volume guard of one snapshot or full_refresh "
            "dataset for this run, to accept a real shrink. Repeatable."
        ),
    )
    parser.add_argument(
        "--skip-exit-code",
        type=int,
        default=0,
        help="Exit status when the step had nothing to do (Airflow passes 99).",
    )
    args = parser.parse_args(argv)
    from open_data_platform.lakehouse.run_log import BestEffortRunLog
    from open_data_platform.lakehouse.table_lineage import TableLineage

    run_log = BestEffortRunLog(os.environ)
    lineage = TableLineage(
        os.environ,
        step=args.step,
        run_id=args.run_label,
        layer=STEP_LAYERS.get(args.step, ""),
    )
    try:
        started = time.monotonic()
        with _line_on_sigterm(
            args.step,
            args.run_label,
            datetime.now(UTC),
            args.full_rebuild,
            run_log,
            lineage,
        ):
            lineage.start()
            wrote = run_step(
                args.step,
                run_dir(args.work_root, args.run_label),
                os.environ,
                full_rebuild=args.full_rebuild,
                allow_volume_drop=parse_dataset_names(args.allow_volume_drop),
                run_log=run_log,
                run_id=args.run_label,
                lineage=lineage,
            )
            lineage.ended(wrote=wrote)
        print(
            f"step {args.step}: {'ran' if wrote else 'skipped'} "
            f"in {time.monotonic() - started:.1f}s",
            flush=True,
        )
    except (Exception, KeyboardInterrupt, SystemExit) as exc:  # noqa: BLE001
        _report(exc, args.step, args.run_label, lineage)
        return 130 if isinstance(exc, KeyboardInterrupt) else 1
    return 0 if wrote else args.skip_exit_code


if __name__ == "__main__":
    sys.exit(main())

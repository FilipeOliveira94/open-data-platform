"""Extract a half-open ``updated_at`` window from the local olist-synth schema.

One function serves every cadence. A daily run passes a one-day window and a
weekly run passes a seven-day window. Both bounds are timezone-aware and must
fall on UTC midnight, so the raw object name stays unique:

``{dataset}_{start_date}_{end_date}.json``

The predicate is ``updated_at >= start AND updated_at < end``. An empty
window is stored as a JSON array. A null or a value of the wrong type stays
in that array and is copied to the quarantine key. A value that cannot be
encoded, including a naive timestamp or a non-finite number, fails the batch
before the write. Scheduling and catchup stay outside this module. The
synthetic seed replaces the four ``olist_synth`` tables.

P3-16:

- The datasets of one window are read in one ``REPEATABLE READ READ ONLY``
  transaction, so ``orders`` and ``order_items`` come from one snapshot.
- The extract refuses to run before ``window_end + SETTLE_LAG``. A writer
  whose transaction is still open then lands in the weekly re-extract.
- A ``BEFORE UPDATE`` trigger on each table (``schema.sql``) sets
  ``updated_at`` when an UPDATE does not change it. The extract checks the
  triggers exist and fails when one is missing (an old schema).
"""

from __future__ import annotations

import argparse
import json
import os
import re
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import TYPE_CHECKING, Protocol

import psycopg

from open_data_platform.contracts import decimals
from open_data_platform.contracts.load import load_contracts
from open_data_platform.ingestion.coverage import (
    FREQUENCIES,
    MANUAL,
    SETTLE_LAG,
    CoverageError,
    CoverageRecord,
    CoverageSink,
    PostgresCoverageLedger,
    validate_frequency,
)
from open_data_platform.ingestion.olist_synth_cdc.roles import (
    SourceRolesError,
    libpq_encrypt,
    reader_user,
    role_settings,
    setup_source_roles,
)
from open_data_platform.ingestion.paths import build_raw_object_key
from open_data_platform.ingestion.pipeline_log import (
    configure_cli_logging,
    finding_count,
    log_failure,
    log_stage,
)
from open_data_platform.ingestion.quarantine import (
    prepare_quarantine,
    write_quarantine_object,
)
from open_data_platform.ingestion.writer import (
    RawWriteResult,
    clear_completion_marker,
    object_name_of,
    write_completion_marker,
    write_raw_object,
)
from open_data_platform.object_storage import client_from_env

if TYPE_CHECKING:
    from botocore.client import BaseClient

    from open_data_platform.contracts.model import ContractField, DataContract

SOURCE_ID = "olist_synth_cdc"
SCHEMA = "olist_synth"
WATERMARK = "updated_at"
DATASETS: tuple[str, ...] = ("sellers", "customers", "orders", "order_items")
_IDENT_RE = re.compile(r"^[a-z][a-z0-9_]*$")
_FIXTURE_NAME = "synthetic.json"
# BEFORE UPDATE trigger that maintains the watermark (schema.sql).
UPDATED_AT_TRIGGER = "set_updated_at"
SNAPSHOT_SQL = "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY"
TRIGGER_CHECK_SQL = (
    "SELECT c.relname FROM pg_catalog.pg_trigger t "
    "JOIN pg_catalog.pg_class c ON c.oid = t.tgrelid "
    "JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace "
    "WHERE n.nspname = %s AND t.tgname = %s "
    "AND NOT t.tgisinternal AND t.tgenabled <> 'D'"
)


class OlistSynthCdcError(ValueError):
    """A PostgreSQL window could not be seeded or landed."""


class DbCursor(Protocol):
    """The cursor methods the extract and seed paths call."""

    description: Sequence[object] | None

    def execute(
        self,
        query: str,
        params: Sequence[object] | None = None,
    ) -> object: ...

    def fetchall(self) -> Sequence[Sequence[object]]: ...

    def __enter__(self) -> DbCursor: ...

    def __exit__(self, exc_type: object, exc: object, tb: object) -> object: ...


class DbConnection(Protocol):
    """The connection methods the extract and seed paths call."""

    def cursor(self) -> DbCursor: ...

    def commit(self) -> None: ...

    def rollback(self) -> None: ...


def validate_window(
    window_start: datetime, window_end: datetime
) -> tuple[datetime, datetime]:
    """Return UTC bounds for a half-open midnight window."""
    if window_start.tzinfo is None or window_end.tzinfo is None:
        msg = "window bounds must include a timezone"
        raise OlistSynthCdcError(msg)
    start = window_start.astimezone(UTC)
    end = window_end.astimezone(UTC)
    if end <= start:
        msg = "window end must be after window start"
        raise OlistSynthCdcError(msg)
    if not _is_utc_midnight(start) or not _is_utc_midnight(end):
        msg = "window bounds must fall on UTC midnight"
        raise OlistSynthCdcError(msg)
    return start, end


def window_object_name(
    dataset: str,
    window_start: datetime,
    window_end: datetime,
) -> str:
    """Return the raw object name for one dataset window."""
    start, end = validate_window(window_start, window_end)
    if dataset not in DATASETS:
        msg = f"unknown dataset: {dataset}"
        raise OlistSynthCdcError(msg)
    return f"{dataset}_{start.date().isoformat()}_{end.date().isoformat()}.json"


def schema_sql() -> str:
    """Return the olist-synth DDL shipped next to this module."""
    path = Path(__file__).resolve().parent / "schema.sql"
    try:
        return path.read_text(encoding="utf-8")
    except OSError as exc:
        msg = "olist-synth schema script could not be read"
        raise OlistSynthCdcError(msg) from exc


def default_fixture_path() -> Path:
    """Find the synthetic fixture by walking parents of this module.

    The fixture stays a repository file under ``tests/fixtures``. It is not
    packaged into the wheel, matching the contract loader.
    """
    for parent in Path(__file__).resolve().parents:
        candidate = parent / "tests" / "fixtures" / "olist_synth_cdc" / _FIXTURE_NAME
        if candidate.is_file():
            return candidate
    msg = "synthetic PostgreSQL fixture was not found"
    raise OlistSynthCdcError(msg)


def apply_olist_synth_schema(
    connection: DbConnection,
    *,
    script: str | None = None,
) -> None:
    """Create the ``olist_synth`` schema and tables when they are missing."""
    statements = _statements(schema_sql() if script is None else script)
    try:
        with connection.cursor() as cursor:
            for statement in statements:
                cursor.execute(statement)
        connection.commit()
    except psycopg.Error as exc:
        _rollback(connection)
        msg = "PostgreSQL schema apply failed"
        raise OlistSynthCdcError(msg) from exc


def seed_synthetic(
    connection: DbConnection,
    *,
    fixture_path: Path | None = None,
    contracts: tuple[DataContract, ...] | None = None,
) -> None:
    """Replace the four olist-synth tables with the synthetic fixture.

    The load runs in one transaction: a failed insert rolls the truncate back.
    """
    path = default_fixture_path() if fixture_path is None else fixture_path
    loaded = _load_fixture(path, contracts)
    log_stage("seed_started", schema="olist_synth", dataset_count=len(DATASETS))
    try:
        by_dataset = _contracts_by_dataset(contracts)
        with connection.cursor() as cursor:
            cursor.execute(_truncate_sql())
            for dataset in DATASETS:
                statement = _insert_sql(by_dataset[dataset])
                for row in loaded[dataset]:
                    cursor.execute(statement, row)
        connection.commit()
        log_stage(
            "seed_finished",
            **{dataset: len(loaded[dataset]) for dataset in DATASETS},
        )
    except psycopg.Error as exc:
        _rollback(connection)
        msg = "PostgreSQL seed failed"
        raise OlistSynthCdcError(msg) from exc


def extract_olist_synth_cdc(
    client: BaseClient,
    connection: DbConnection,
    *,
    bucket: str,
    execution_id: str,
    window_start: datetime,
    window_end: datetime,
    ingestion_ts: datetime | None = None,
    datasets: Sequence[str] | None = None,
    contracts: tuple[DataContract, ...] | None = None,
    coverage: CoverageSink | None = None,
    frequency: str = MANUAL,
    dag_id: str | None = None,
    airflow_run_id: str | None = None,
    now: datetime | None = None,
    settle_lag: timedelta = SETTLE_LAG,
) -> tuple[RawWriteResult, ...]:
    """Extract each selected dataset for ``[window_start, window_end)``.

    The same ``execution_id``, ingestion date, and window overwrite the same
    keys. Every dataset is read first, in one read-only snapshot; a read
    failure writes nothing. A structural failure stops the remaining
    datasets. Objects already written for this execution stay in place.
    ``connection`` must have no open transaction.

    The window is read only once ``now`` (default: the current time) is at
    least ``window_end + settle_lag``.

    After every dataset has its completion marker, ``coverage`` receives one
    record per dataset in one call (P3-06). A failed extract records nothing,
    so its window shows as a gap until a retry succeeds.
    """
    _require_token("bucket", bucket)
    _require_execution_id(execution_id)
    start, end = validate_window(window_start, window_end)
    try:
        validate_frequency(frequency, start, end)
    except CoverageError as exc:
        raise OlistSynthCdcError(str(exc)) from exc
    _require_settled(end, settle_lag, now)
    selected = _resolve_datasets(datasets)
    written_at = _require_ingestion_ts(ingestion_ts)
    by_dataset = _contracts_by_dataset(contracts)
    for dataset in selected:
        _require_extract_contract(by_dataset[dataset])
    results: list[RawWriteResult] = []
    covered: list[CoverageRecord] = []
    log_stage(
        "extract_started",
        source_id=SOURCE_ID,
        execution_id=execution_id,
        window_start=start.date().isoformat(),
        window_end=end.date().isoformat(),
        dataset_count=len(selected),
    )
    fetched = _fetch_snapshot(
        connection, [by_dataset[dataset] for dataset in selected], start, end
    )
    for dataset in selected:
        contract = by_dataset[dataset]
        columns, rows = fetched[dataset]
        body, records = _encode_rows(dataset, contract, columns, rows)
        object_name = window_object_name(dataset, start, end)
        try:
            sidecar = prepare_quarantine(contract, records)
            clear_completion_marker(
                client,
                bucket=bucket,
                source_id=SOURCE_ID,
                dataset=dataset,
                execution_id=execution_id,
                ingestion_ts=written_at,
            )
            result = write_raw_object(
                client,
                bucket=bucket,
                body=body,
                source_id=SOURCE_ID,
                dataset=dataset,
                execution_id=execution_id,
                object_name=object_name,
                ingestion_ts=written_at,
                content_type="application/json",
            )
            write_quarantine_object(
                client,
                bucket=bucket,
                source_id=SOURCE_ID,
                dataset=dataset,
                execution_id=execution_id,
                object_name=object_name,
                ingestion_ts=result.metadata.ingestion_ts,
                body=sidecar,
            )
            write_completion_marker(
                client,
                bucket=bucket,
                source_id=SOURCE_ID,
                dataset=dataset,
                execution_id=execution_id,
                ingestion_ts=written_at,
                object_names=(object_name_of(result.key),),
            )
        except ValueError as exc:
            raise OlistSynthCdcError(str(exc)) from exc
        log_stage(
            "wrote",
            source_id=SOURCE_ID,
            dataset=dataset,
            object_key=result.key,
            byte_count=len(body),
            record_count=len(records),
            finding_count=finding_count(sidecar),
        )
        results.append(result)
        covered.append(
            CoverageRecord(
                source_id=SOURCE_ID,
                dataset=dataset,
                execution_id=execution_id,
                frequency=frequency,
                window_start=start,
                window_end=end,
                row_count=len(records),
                dag_id=dag_id,
                airflow_run_id=airflow_run_id,
            )
        )
    if coverage is not None:
        try:
            coverage.record(covered)
        except CoverageError as exc:
            raise OlistSynthCdcError(str(exc)) from exc
        log_stage(
            "coverage_recorded",
            source_id=SOURCE_ID,
            frequency=frequency,
            dataset_count=len(covered),
        )
    log_stage("extract_finished", source_id=SOURCE_ID, object_count=len(results))
    return tuple(results)


def reader_settings(env: Mapping[str, str]) -> dict[str, object]:
    """Connection settings of the read-only extract role (ODP-43).

    The user is ``ODP_SOURCE_READER_USER`` (default ``odp_source_reader``) with
    ``ODP_SOURCE_READER_PASSWORD``. There is no fallback to ``POSTGRES_USER``.
    """
    try:
        user = reader_user(env)
    except SourceRolesError as exc:
        raise OlistSynthCdcError(str(exc)) from None
    return _postgres_settings(
        {**env, "ODP_SOURCE_READER_USER": user},
        user_name="ODP_SOURCE_READER_USER",
        password_name="ODP_SOURCE_READER_PASSWORD",
    )


def connect_reader_from_env(env: Mapping[str, str]) -> psycopg.Connection:
    """Open the extract's read-only connection to ``POSTGRES_DB``."""
    return _connect(reader_settings(env))


def connect_from_env(env: Mapping[str, str]) -> psycopg.Connection:
    """Open a platform-admin connection from ``POSTGRES_*`` settings.

    Seed, schema and role setup only; the extract uses
    :func:`connect_reader_from_env`.
    """
    return _connect(_postgres_settings(env))


def _connect(settings: Mapping[str, object]) -> psycopg.Connection:
    try:
        return psycopg.connect(**settings, connect_timeout=5)
    except psycopg.Error as exc:
        msg = "PostgreSQL connection failed"
        raise OlistSynthCdcError(msg) from exc


def main(argv: list[str] | None = None) -> int:
    """CLI entrypoint. Settings and the window are checked before connecting."""
    parser = argparse.ArgumentParser(
        description="Seed or extract the local olist-synth-cdc window.",
    )
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser(
        "seed",
        help="Replace the olist_synth tables with the synthetic fixture.",
    )
    commands.add_parser(
        "setup-roles",
        help=(
            "Create or update the read-only extract role, the CDC replication "
            "role and the CDC publication (ODP-43)."
        ),
    )
    commands.add_parser(
        "apply-schema",
        help=(
            "Create missing olist_synth tables and (re)create the updated_at triggers."
        ),
    )
    extract = commands.add_parser(
        "extract",
        help="Write one JSON array per dataset for a half-open window.",
    )
    extract.add_argument("--window-start", required=True)
    extract.add_argument("--window-end", required=True)
    extract.add_argument("--execution-id", required=True)
    extract.add_argument(
        "--ingestion-ts",
        default=None,
        help="UTC ISO-8601 timestamp. The same value overwrites the same keys.",
    )
    extract.add_argument(
        "--frequency",
        default=MANUAL,
        choices=FREQUENCIES,
        help="Cadence recorded in the coverage ledger (P3-06).",
    )
    extract.add_argument("--dag-id", default="", help="Airflow DAG id, if any.")
    extract.add_argument("--airflow-run-id", default="", help="Airflow run id, if any.")
    args = parser.parse_args(argv)
    configure_cli_logging()
    try:
        if args.command == "seed":
            _run_seed()
        elif args.command == "apply-schema":
            _run_apply_schema()
        elif args.command == "setup-roles":
            _run_setup_roles()
        else:
            _run_extract(
                window_start=args.window_start,
                window_end=args.window_end,
                execution_id=args.execution_id,
                ingestion_ts=args.ingestion_ts,
                frequency=args.frequency,
                dag_id=args.dag_id,
                airflow_run_id=args.airflow_run_id,
            )
    except (OlistSynthCdcError, SourceRolesError, KeyError) as exc:
        log_failure(exc)
        return 1
    return 0


def _run_seed() -> None:
    env = os.environ
    _postgres_settings(env)
    connection = connect_from_env(env)
    try:
        apply_olist_synth_schema(connection)
        seed_synthetic(connection)
    finally:
        connection.close()


def _run_apply_schema() -> None:
    env = os.environ
    _postgres_settings(env)
    connection = connect_from_env(env)
    try:
        apply_olist_synth_schema(connection)
    finally:
        connection.close()
    log_stage("schema_applied", source_id=SOURCE_ID)


def _run_setup_roles() -> None:
    env = os.environ
    settings = role_settings(env)
    _postgres_settings(env)
    connection = connect_from_env(env)
    try:
        apply_olist_synth_schema(connection)
        setup_source_roles(connection, settings, encrypt=libpq_encrypt(connection))
    finally:
        connection.close()


def _run_extract(
    *,
    window_start: str,
    window_end: str,
    execution_id: str,
    ingestion_ts: str | None,
    frequency: str = MANUAL,
    dag_id: str = "",
    airflow_run_id: str = "",
) -> None:
    env = os.environ
    bucket = env.get("ODP_RAW_BUCKET", "").strip()
    if not bucket:
        msg = "ODP_RAW_BUCKET is required"
        raise OlistSynthCdcError(msg)
    reader_settings(env)
    start = _parse_instant(window_start, "window bound")
    end = _parse_instant(window_end, "window bound")
    validate_window(start, end)
    _require_execution_id(execution_id)
    parsed_ts = _parse_instant(ingestion_ts, "ingestion-ts") if ingestion_ts else None
    try:
        validate_frequency(frequency, start, end)
        ledger = PostgresCoverageLedger(env)
    except CoverageError as exc:
        raise OlistSynthCdcError(str(exc)) from exc
    connection = connect_reader_from_env(env)
    try:
        client = client_from_env(env)
        extract_olist_synth_cdc(
            client,
            connection,
            bucket=bucket,
            execution_id=execution_id,
            window_start=start,
            window_end=end,
            ingestion_ts=parsed_ts,
            coverage=ledger,
            frequency=frequency,
            dag_id=dag_id.strip() or None,
            airflow_run_id=airflow_run_id.strip() or None,
        )
    finally:
        connection.close()


def _parse_instant(value: str, label: str) -> datetime:
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as exc:
        msg = f"{label} must be ISO-8601"
        raise OlistSynthCdcError(msg) from exc
    if parsed.tzinfo is None:
        msg = f"{label} must include a timezone"
        raise OlistSynthCdcError(msg)
    return parsed


def _postgres_settings(
    env: Mapping[str, str],
    *,
    user_name: str = "POSTGRES_USER",
    password_name: str = "POSTGRES_PASSWORD",
) -> dict[str, object]:
    missing = [
        name
        for name in (user_name, password_name, "POSTGRES_DB")
        if not env.get(name, "").strip()
    ]
    if missing:
        names = ", ".join(missing)
        msg = f"PostgreSQL settings are required: {names}"
        raise OlistSynthCdcError(msg)
    port_text = env.get("POSTGRES_PORT", "").strip() or "5432"
    try:
        port = int(port_text)
    except ValueError as exc:
        msg = "POSTGRES_PORT must be an integer"
        raise OlistSynthCdcError(msg) from exc
    if port < 1:
        msg = "POSTGRES_PORT must be an integer"
        raise OlistSynthCdcError(msg)
    host = env.get("POSTGRES_HOST", "").strip() or "localhost"
    return {
        "host": host,
        "port": port,
        "user": env[user_name].strip(),
        "password": env[password_name],
        "dbname": env["POSTGRES_DB"].strip(),
    }


def _contracts_by_dataset(
    contracts: tuple[DataContract, ...] | None,
) -> dict[str, DataContract]:
    loaded = load_contracts() if contracts is None else contracts
    found: dict[str, DataContract] = {}
    for contract in loaded:
        if contract.source_id != SOURCE_ID or contract.dataset not in DATASETS:
            continue
        if contract.dataset in found:
            msg = f"duplicate contract for {SOURCE_ID}.{contract.dataset}"
            raise OlistSynthCdcError(msg)
        found[contract.dataset] = contract
    missing = [name for name in DATASETS if name not in found]
    if missing:
        names = ", ".join(missing)
        msg = f"missing contract for {SOURCE_ID}: {names}"
        raise OlistSynthCdcError(msg)
    return found


def _require_extract_contract(contract: DataContract) -> None:
    if contract.payload_format != "json":
        msg = f"{contract.dataset}: contract payload must be JSON"
        raise OlistSynthCdcError(msg)
    if contract.update_pattern != "incremental_window":
        msg = f"{contract.dataset}: contract must use an incremental window"
        raise OlistSynthCdcError(msg)
    if not contract.primary_key:
        msg = f"{contract.dataset}: contract has no primary key"
        raise OlistSynthCdcError(msg)
    watermark = next(
        (field for field in contract.fields if field.name == WATERMARK),
        None,
    )
    if watermark is None or watermark.nullable or watermark.field_type != "timestamp":
        msg = f"{contract.dataset}: contract is missing a non-null updated_at timestamp"
        raise OlistSynthCdcError(msg)


def _resolve_datasets(datasets: Sequence[str] | None) -> tuple[str, ...]:
    if datasets is None:
        return DATASETS
    if isinstance(datasets, str) or not isinstance(datasets, Sequence):
        msg = "datasets must be a sequence of names"
        raise OlistSynthCdcError(msg)
    unknown = [name for name in datasets if name not in DATASETS]
    if unknown:
        names = ", ".join(unknown)
        msg = f"unknown dataset: {names}"
        raise OlistSynthCdcError(msg)
    if not datasets:
        msg = "at least one dataset is required"
        raise OlistSynthCdcError(msg)
    selected = set(datasets)
    return tuple(name for name in DATASETS if name in selected)


def _require_settled(
    window_end: datetime, settle_lag: timedelta, now: datetime | None
) -> None:
    current = datetime.now(UTC) if now is None else now
    if current.tzinfo is None:
        msg = "now must include a timezone"
        raise OlistSynthCdcError(msg)
    ready = window_end + settle_lag
    if current < ready:
        msg = (
            f"window ending {window_end.isoformat()} is read from "
            f"{ready.isoformat()} (settle lag {settle_lag})"
        )
        raise OlistSynthCdcError(msg)


def _fetch_snapshot(
    connection: DbConnection,
    contracts: Sequence[DataContract],
    window_start: datetime,
    window_end: datetime,
) -> dict[str, tuple[list[str], list[Sequence[object]]]]:
    """Read every dataset in one ``REPEATABLE READ`` read-only transaction."""
    # Identifier checks run before the first statement reaches the database.
    for item in contracts:
        _select_sql(item)
    try:
        with connection.cursor() as cursor:
            cursor.execute(SNAPSHOT_SQL)
            cursor.execute(TRIGGER_CHECK_SQL, (SCHEMA, UPDATED_AT_TRIGGER))
            guarded = {str(row[0]) for row in cursor.fetchall()}
    except psycopg.Error as exc:
        _rollback(connection)
        msg = "PostgreSQL snapshot setup failed"
        raise OlistSynthCdcError(msg) from exc
    missing = [item.dataset for item in contracts if item.dataset not in guarded]
    if missing:
        _rollback(connection)
        msg = (
            f"olist_synth tables without the {UPDATED_AT_TRIGGER} trigger: "
            f"{', '.join(missing)}; run the apply-schema command"
        )
        raise OlistSynthCdcError(msg)
    fetched = {
        item.dataset: _fetch_window(connection, item, window_start, window_end)
        for item in contracts
    }
    # Read-only: ending the transaction releases the snapshot.
    _rollback(connection)
    return fetched


def _fetch_window(
    connection: DbConnection,
    contract: DataContract,
    window_start: datetime,
    window_end: datetime,
) -> tuple[list[str], list[Sequence[object]]]:
    query = _select_sql(contract)
    try:
        with connection.cursor() as cursor:
            cursor.execute(query, (window_start, window_end))
            description = cursor.description
            rows = cursor.fetchall()
    except psycopg.Error as exc:
        _rollback(connection)
        msg = "PostgreSQL extract failed"
        raise OlistSynthCdcError(msg) from exc
    if not description:
        msg = f"{contract.dataset}: query result is missing column names"
        raise OlistSynthCdcError(msg)
    return [_column_name(column) for column in description], list(rows)


def _encode_rows(
    dataset: str,
    contract: DataContract,
    columns: Sequence[str],
    rows: Sequence[Sequence[object]],
) -> tuple[bytes, tuple[dict[str, object], ...]]:
    expected = [field.name for field in contract.fields]
    if list(columns) != expected:
        msg = f"{dataset}: result columns do not match the contract"
        raise OlistSynthCdcError(msg)
    payload = [_encode_row(dataset, contract, row) for row in rows]
    try:
        encoded = decimals.json_dumps(payload)
    except (TypeError, ValueError) as exc:
        msg = f"{dataset}: row could not be encoded as JSON"
        raise OlistSynthCdcError(msg) from exc
    return encoded.encode("utf-8") + b"\n", tuple(payload)


def _encode_row(
    dataset: str,
    contract: DataContract,
    row: Sequence[object],
) -> dict[str, object]:
    if not isinstance(row, tuple | list) or len(row) != len(contract.fields):
        msg = f"{dataset}: query row does not match the contract"
        raise OlistSynthCdcError(msg)
    encoded: dict[str, object] = {}
    for field, value in zip(contract.fields, row, strict=True):
        encoded[field.name] = _json_value(dataset, field, value)
    return encoded


def _json_value(dataset: str, field: ContractField, value: object) -> object:
    if value is None:
        return None
    if isinstance(value, datetime):
        return _format_timestamp(dataset, field.name, value)
    if isinstance(value, Decimal):
        if field.field_type == "decimal":
            return _exact_decimal(dataset, field.name, value)
        if field.field_type != "number":
            msg = f"{dataset}: field {field.name} has an unexpected type"
            raise OlistSynthCdcError(msg)
        return _json_number(dataset, field.name, value)
    if isinstance(value, float):
        if not _finite_float(value):
            msg = f"{dataset}: field {field.name} must be a finite number"
            raise OlistSynthCdcError(msg)
        return value
    if isinstance(value, bool | int | str | list | dict):
        return value
    msg = f"{dataset}: field {field.name} has an unexpected type"
    raise OlistSynthCdcError(msg)


def _format_timestamp(dataset: str, field_name: str, value: datetime) -> str:
    if value.tzinfo is None:
        msg = f"{dataset}: field {field_name} must include a timezone"
        raise OlistSynthCdcError(msg)
    return value.astimezone(UTC).isoformat().replace("+00:00", "Z")


def _json_number(dataset: str, field_name: str, value: object) -> int | float:
    if isinstance(value, bool):
        msg = f"{dataset}: field {field_name} has an unexpected type"
        raise OlistSynthCdcError(msg)
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        if not _finite_float(value):
            msg = f"{dataset}: field {field_name} must be a finite number"
            raise OlistSynthCdcError(msg)
        return value
    if isinstance(value, Decimal):
        if not value.is_finite():
            msg = f"{dataset}: field {field_name} must be a finite number"
            raise OlistSynthCdcError(msg)
        rendered = float(value)
        if not _finite_float(rendered):
            msg = f"{dataset}: field {field_name} must be a finite number"
            raise OlistSynthCdcError(msg)
        return rendered
    msg = f"{dataset}: field {field_name} has an unexpected type"
    raise OlistSynthCdcError(msg)


def _exact_decimal(dataset: str, field_name: str, value: Decimal) -> Decimal:
    """Keep a ``numeric`` value as is: the payload writes its exact text."""
    if not value.is_finite():
        msg = f"{dataset}: field {field_name} must be a finite number"
        raise OlistSynthCdcError(msg)
    return value


def _finite_float(value: float) -> bool:
    return value == value and value not in {float("inf"), float("-inf")}


def _load_fixture(
    path: Path,
    contracts: tuple[DataContract, ...] | None,
) -> dict[str, list[tuple[object, ...]]]:
    if not path.is_file():
        msg = "synthetic fixture does not exist"
        raise OlistSynthCdcError(msg)
    try:
        payload = decimals.json_loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError) as exc:
        msg = "synthetic fixture is not valid JSON"
        raise OlistSynthCdcError(msg) from exc
    if not isinstance(payload, dict):
        msg = "synthetic fixture must be a JSON object"
        raise OlistSynthCdcError(msg)
    if set(payload) != set(DATASETS):
        msg = "synthetic fixture datasets do not match the olist-synth tables"
        raise OlistSynthCdcError(msg)
    by_dataset = _contracts_by_dataset(contracts)
    loaded: dict[str, list[tuple[object, ...]]] = {}
    for dataset in DATASETS:
        rows = payload[dataset]
        if not isinstance(rows, list):
            msg = f"{dataset}: fixture rows must be a list"
            raise OlistSynthCdcError(msg)
        contract = by_dataset[dataset]
        _require_extract_contract(contract)
        parsed = [_fixture_row(dataset, contract, item) for item in rows]
        _require_unique_keys(dataset, contract, parsed)
        loaded[dataset] = parsed
    return loaded


def _fixture_row(
    dataset: str,
    contract: DataContract,
    item: object,
) -> tuple[object, ...]:
    if not isinstance(item, dict):
        msg = f"{dataset}: fixture row must be an object"
        raise OlistSynthCdcError(msg)
    expected = {field.name for field in contract.fields}
    if set(item) != expected:
        msg = f"{dataset}: fixture row fields do not match the contract"
        raise OlistSynthCdcError(msg)
    return tuple(
        _fixture_value(dataset, field, item[field.name]) for field in contract.fields
    )


def _fixture_value(dataset: str, field: ContractField, value: object) -> object:
    if value is None:
        if field.nullable:
            return None
        msg = f"{dataset}: field {field.name} is null"
        raise OlistSynthCdcError(msg)
    if field.field_type == "timestamp":
        if not isinstance(value, str):
            msg = f"{dataset}: field {field.name} has an unexpected type"
            raise OlistSynthCdcError(msg)
        return _parse_instant(value, f"{dataset}.{field.name}")
    if field.field_type == "string":
        if not isinstance(value, str):
            msg = f"{dataset}: field {field.name} has an unexpected type"
            raise OlistSynthCdcError(msg)
        return value
    if field.field_type == "integer":
        if isinstance(value, bool) or not isinstance(value, int):
            msg = f"{dataset}: field {field.name} has an unexpected type"
            raise OlistSynthCdcError(msg)
        return value
    if field.field_type in {"number", "decimal"}:
        if isinstance(value, bool) or not isinstance(value, int | Decimal):
            msg = f"{dataset}: field {field.name} has an unexpected type"
            raise OlistSynthCdcError(msg)
        return value
    msg = f"{dataset}: field {field.name} has an unexpected type"
    raise OlistSynthCdcError(msg)


def _require_unique_keys(
    dataset: str,
    contract: DataContract,
    rows: Sequence[tuple[object, ...]],
) -> None:
    positions = [
        next(index for index, field in enumerate(contract.fields) if field.name == name)
        for name in contract.primary_key
    ]
    seen: set[tuple[object, ...]] = set()
    for row in rows:
        key = tuple(row[index] for index in positions)
        if key in seen:
            msg = f"{dataset}: fixture primary key is duplicated"
            raise OlistSynthCdcError(msg)
        seen.add(key)


def _select_sql(contract: DataContract) -> str:
    columns = ", ".join(_quote_ident(field.name) for field in contract.fields)
    order_by = ", ".join(_quote_ident(name) for name in contract.primary_key)
    return (
        f"SELECT {columns} FROM {_table(contract.dataset)} "
        f"WHERE {_quote_ident(WATERMARK)} >= %s AND {_quote_ident(WATERMARK)} < %s "
        f"ORDER BY {order_by}"
    )


def _insert_sql(contract: DataContract) -> str:
    columns = ", ".join(_quote_ident(field.name) for field in contract.fields)
    placeholders = ", ".join(["%s"] * len(contract.fields))
    return f"INSERT INTO {_table(contract.dataset)} ({columns}) VALUES ({placeholders})"


def _truncate_sql() -> str:
    tables = ", ".join(_table(name) for name in DATASETS)
    return f"TRUNCATE TABLE {tables}"


def _table(dataset: str) -> str:
    if dataset not in DATASETS:
        msg = f"unknown dataset: {dataset}"
        raise OlistSynthCdcError(msg)
    return f"{_quote_ident(SCHEMA)}.{_quote_ident(dataset)}"


def _statements(script: str) -> tuple[str, ...]:
    """Split on ``;`` outside ``$$``-quoted bodies (the trigger function)."""
    parts = script.split("$$")
    if len(parts) % 2 == 0:
        msg = "schema script has an unterminated $$ body"
        raise OlistSynthCdcError(msg)
    found: list[str] = []
    current = ""
    for index, part in enumerate(parts):
        if index % 2:
            current += f"$${part}$$"
            continue
        pieces = part.split(";")
        current += pieces[0]
        for piece in pieces[1:]:
            found.append(current)
            current = piece
    found.append(current)
    statements = tuple(item.strip() for item in found if item.strip())
    if not statements:
        msg = "schema script is empty"
        raise OlistSynthCdcError(msg)
    return statements


def _quote_ident(name: str) -> str:
    if not _IDENT_RE.fullmatch(name):
        msg = f"invalid SQL identifier: {name!r}"
        raise OlistSynthCdcError(msg)
    return f'"{name}"'


def _column_name(column: object) -> str:
    name = getattr(column, "name", None)
    if isinstance(name, str):
        return name
    if isinstance(column, tuple) and column and isinstance(column[0], str):
        return column[0]
    msg = "query result is missing column names"
    raise OlistSynthCdcError(msg)


def _is_utc_midnight(value: datetime) -> bool:
    return (
        value.hour == 0
        and value.minute == 0
        and value.second == 0
        and value.microsecond == 0
    )


def _require_token(name: str, value: str) -> str:
    if not isinstance(value, str) or not value or value.strip() != value:
        msg = f"{name} must be a non-empty token"
        raise OlistSynthCdcError(msg)
    return value


def _require_execution_id(execution_id: str) -> str:
    _require_token("execution_id", execution_id)
    try:
        build_raw_object_key(
            source_id=SOURCE_ID,
            dataset=DATASETS[0],
            execution_id=execution_id,
            object_name="sellers_2026-10-17_2026-10-18.json",
            ingestion_date=datetime.now(UTC).date(),
        )
    except ValueError as exc:
        msg = "execution_id has invalid characters"
        raise OlistSynthCdcError(msg) from exc
    return execution_id


def _require_ingestion_ts(value: datetime | None) -> datetime:
    if value is None:
        return datetime.now(UTC)
    if value.tzinfo is None:
        msg = "ingestion_ts must include a timezone"
        raise OlistSynthCdcError(msg)
    return value.astimezone(UTC)


def _rollback(connection: DbConnection) -> None:
    try:
        connection.rollback()
    except psycopg.Error:
        return

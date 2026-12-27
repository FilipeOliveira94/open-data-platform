"""Promotion registry and pending-layer flags for the incremental refresh.

ADR-0024. The registry lives in the PostgreSQL database of the Iceberg JDBC
catalog, schema ``lakehouse_state``:

- ``bronze_promotions``: one row per raw object promoted into Bronze, keyed
  by ``raw_object_key``, with the ETag that was read and the rows it gave.
  An object is new when its key is absent or its ETag differs.
- ``pending_layers``: a dataset that Bronze changed stays pending for
  ``silver`` until a Silver write of it succeeds; a Silver write marks
  ``gold`` pending until ``dbt build`` succeeds. A failed or skipped
  downstream step therefore runs on the next refresh even when no new raw
  object arrives.
- ``bronze_refreshes``: one row per dataset per Bronze run with the objects
  listed, promoted, and waiting for a marker, and the rows appended. A
  refresh that writes no table still records its rows here.
- ``layer_checks`` (P3-16): the quality gate. A Bronze write marks the
  ``bronze`` check of the dataset ``pending`` in the transaction that
  registers its objects, with the expected row total; a Silver write marks
  the ``silver`` check ``pending`` in the transaction that clears its Silver
  flag. A check step records ``passed`` or ``failed``. A pending or failed
  check is open: the check step runs it again on the next refresh, and no
  write step builds the next layer on it. A dataset with no row has never
  been written since the gate existed and has no open check.
- ``silver_applied_objects`` (ODP-133): the Bronze objects (key, ETag, and
  the ``dt`` and ``execution_id`` of the key) that an ``INCREMENTAL_MERGE``
  Silver table has applied, written in the transaction that clears its
  Silver flag. The next merge reads only the promoted objects not in it. A
  replace rewrites the dataset's rows. ``checked_at`` is set when a Silver
  check that covered the object passes.
- A Silver check has a ``scope``: ``full`` after a replace, ``batch`` after a
  merge (unless a ``full`` check is still open). ``baseline_snapshot_id`` is
  the Silver snapshot the last passed check read; a batch check compares
  the table with it. Marking a check again keeps the baseline.

The registry is written only after Spark has committed the Bronze table. A
crash between the commit and the registry write leaves the objects
unregistered; the next run stages them again and the Bronze ``MERGE`` inserts
nothing for rows already present.

Every statement is parameterized. Object keys and ETags are values, never
SQL text. No row values are stored.
"""

from __future__ import annotations

import re
from collections.abc import Iterator, Mapping, Sequence
from contextlib import AbstractContextManager, contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Protocol

from open_data_platform.step_failure import StepError

if TYPE_CHECKING:
    import psycopg

SCHEMA = "lakehouse_state"
BRONZE = "bronze"
SILVER = "silver"
GOLD = "gold"
# Gold is pending per Silver dataset (ODP-147): completing a Silver dataset
# marks ``(gold, source_id, dataset)``. This single row is the flag written
# before ODP-147; a stack that still has it pending builds every model once.
GOLD_DATASET: tuple[str, str] = ("dbt", "gold")
LAYERS = (SILVER, GOLD)
# Layers whose writes are checked before the next layer builds on them.
CHECK_LAYERS = (BRONZE, SILVER)
CHECK_PENDING = "pending"
CHECK_FAILED = "failed"
CHECK_PASSED = "passed"
# What a Silver check covers: the whole table, or the merged batches.
SCOPE_FULL = "full"
SCOPE_BATCH = "batch"

_IDENTIFIER = re.compile(r"^[a-z0-9_]+$")

DDL = (
    f"CREATE SCHEMA IF NOT EXISTS {SCHEMA}",
    f"""CREATE TABLE IF NOT EXISTS {SCHEMA}.bronze_promotions (
        raw_object_key text PRIMARY KEY,
        etag text NOT NULL,
        source_id text NOT NULL,
        dataset text NOT NULL,
        row_count bigint NOT NULL CHECK (row_count >= 0),
        run_label text NOT NULL,
        promoted_at timestamptz NOT NULL
    )""",
    f"""CREATE INDEX IF NOT EXISTS bronze_promotions_dataset
        ON {SCHEMA}.bronze_promotions (source_id, dataset)""",
    f"""CREATE TABLE IF NOT EXISTS {SCHEMA}.pending_layers (
        layer text NOT NULL CHECK (layer IN ('silver', 'gold')),
        source_id text NOT NULL,
        dataset text NOT NULL,
        marked_by_run text NOT NULL,
        marked_at timestamptz NOT NULL,
        PRIMARY KEY (layer, source_id, dataset)
    )""",
    f"""CREATE TABLE IF NOT EXISTS {SCHEMA}.bronze_refreshes (
        run_label text NOT NULL,
        source_id text NOT NULL,
        dataset text NOT NULL,
        mode text NOT NULL,
        objects_listed integer NOT NULL,
        objects_incomplete integer NOT NULL,
        objects_promoted integer NOT NULL,
        rows_appended bigint NOT NULL,
        table_rows bigint,
        recorded_at timestamptz NOT NULL,
        PRIMARY KEY (run_label, source_id, dataset)
    )""",
    f"""CREATE TABLE IF NOT EXISTS {SCHEMA}.layer_checks (
        layer text NOT NULL CHECK (layer IN ('bronze', 'silver')),
        source_id text NOT NULL,
        dataset text NOT NULL,
        status text NOT NULL CHECK (status IN ('pending', 'failed', 'passed')),
        expected_rows bigint CHECK (expected_rows >= 0),
        marked_by_run text NOT NULL,
        marked_at timestamptz NOT NULL,
        checked_by_run text,
        checked_at timestamptz,
        PRIMARY KEY (layer, source_id, dataset)
    )""",
    f"""ALTER TABLE {SCHEMA}.layer_checks
        ADD COLUMN IF NOT EXISTS scope text
        CHECK (scope IN ('{SCOPE_FULL}', '{SCOPE_BATCH}'))""",
    f"""ALTER TABLE {SCHEMA}.layer_checks
        ADD COLUMN IF NOT EXISTS baseline_snapshot_id bigint""",
    f"""CREATE TABLE IF NOT EXISTS {SCHEMA}.silver_applied_objects (
        source_id text NOT NULL,
        dataset text NOT NULL,
        raw_object_key text NOT NULL,
        etag text NOT NULL,
        dt date NOT NULL,
        execution_id text NOT NULL,
        run_label text NOT NULL,
        applied_at timestamptz NOT NULL,
        checked_at timestamptz,
        PRIMARY KEY (source_id, dataset, raw_object_key)
    )""",
    f"""CREATE INDEX IF NOT EXISTS silver_applied_objects_partition
        ON {SCHEMA}.silver_applied_objects (source_id, dataset, dt, execution_id)""",
)


class RegistryError(StepError):
    """The registry cannot be read or written. Names the step, not values."""


@dataclass(frozen=True, slots=True)
class PromotedObject:
    """One raw object promoted into Bronze."""

    raw_object_key: str
    etag: str
    row_count: int


@dataclass(frozen=True, slots=True)
class AppliedObject:
    """One Bronze object that a Silver write applied.

    ``dt`` and ``execution_id`` are the partition values of its raw key.
    """

    raw_object_key: str
    etag: str
    dt: str
    execution_id: str


@dataclass(frozen=True, slots=True)
class SilverApply:
    """What a Silver write applied, recorded when its flag is cleared.

    ``replace`` is a full replace: the dataset's applied objects become
    ``objects`` and the Silver check covers the whole table. Otherwise
    ``objects`` are added and the check covers the merged batches.
    """

    objects: tuple[AppliedObject, ...]
    replace: bool


@dataclass(frozen=True, slots=True)
class RefreshRecord:
    """Counts for one dataset in one Bronze run."""

    source_id: str
    dataset: str
    mode: str
    objects_listed: int
    objects_incomplete: int
    objects_promoted: int
    rows_appended: int
    table_rows: int | None


@dataclass(frozen=True, slots=True)
class OpenCheck:
    """A check that is pending or failed for one dataset.

    ``expected_rows`` is the Bronze row total registered with the write that
    marked the check; Silver checks carry ``None``. ``scope`` and
    ``baseline_snapshot_id`` are those of a Silver check (ODP-133).
    """

    status: str
    marked_at: datetime
    expected_rows: int | None
    scope: str = SCOPE_FULL
    baseline_snapshot_id: int | None = None


class PromotionRegistry(Protocol):
    """What Bronze, Silver, and Gold need from the registry."""

    def promoted(self, source_id: str, dataset: str) -> dict[str, str]:
        """Return ``raw_object_key -> etag`` for one dataset."""
        ...

    def record_promotion(
        self,
        source_id: str,
        dataset: str,
        objects: Sequence[PromotedObject],
        *,
        run_label: str,
        replace_dataset: bool,
    ) -> int:
        """Register objects, mark Silver and the Bronze check pending.

        Return the dataset total. ``replace_dataset`` first removes every
        registered object of the dataset (a full rebuild).
        """
        ...

    def pending(self, layer: str) -> dict[tuple[str, str], datetime]:
        """Return the pending datasets of ``layer`` with their mark time."""
        ...

    def complete(
        self,
        layer: str,
        dataset: tuple[str, str],
        marked_at: datetime | None,
        *,
        run_label: str,
        mark_next: str | None,
        silver_apply: SilverApply | None = None,
    ) -> None:
        """Clear one pending flag if unchanged, and mark ``mark_next`` pending
        for the same dataset (``gold`` is pending per Silver dataset).

        ``marked_at`` is the mark read before the write started; ``None``
        clears nothing (a full rebuild of a dataset that was not pending).
        Completing ``silver`` also marks the Silver check of the dataset
        pending, because the table was written. ``silver_apply`` records the
        Bronze objects an ``INCREMENTAL_MERGE`` dataset's write applied, in
        the same transaction; without it the check scope is ``full``.
        """
        ...

    def applied(self, source_id: str, dataset: str) -> dict[str, str]:
        """Return ``raw_object_key -> etag`` of the objects Silver applied."""
        ...

    def unchecked_applied(
        self, source_id: str, dataset: str, marked_at: datetime
    ) -> tuple[str, ...]:
        """Applied objects no passed check covered, applied by ``marked_at``."""
        ...

    def open_checks(self, layer: str) -> dict[tuple[str, str], OpenCheck]:
        """Return the datasets whose ``layer`` check is pending or failed."""
        ...

    def mark_check(
        self, layer: str, dataset: tuple[str, str], *, run_label: str
    ) -> None:
        """Open a full check of ``dataset`` that no Silver write marks.

        The SCD Type 2 step (ODP-96) opens the check of each table it may
        write, before its job runs, so a job killed after some commits
        leaves the check open.
        """
        ...

    def record_check(
        self,
        layer: str,
        dataset: tuple[str, str],
        marked_at: datetime,
        *,
        passed: bool,
        run_label: str,
        snapshot_id: int | None = None,
    ) -> None:
        """Store a check result if no write marked the check again meanwhile.

        A write that lands while the check runs leaves the check pending. A
        passed Silver check stores ``snapshot_id`` (the Silver snapshot it
        read) as the next baseline, and marks the applied objects it covered
        checked.
        """
        ...

    def record_refresh(self, run_label: str, records: Sequence[RefreshRecord]) -> None:
        """Store the per-dataset counts of one Bronze run."""
        ...


def catalog_db(env: Mapping[str, str]) -> str:
    """Return ``ICEBERG_CATALOG_DB`` after the simple-identifier check."""
    name = env.get("ICEBERG_CATALOG_DB", "iceberg")
    if not _IDENTIFIER.fullmatch(name):
        msg = "ICEBERG_CATALOG_DB must be a simple identifier"
        raise RegistryError(msg)
    return name


@contextmanager
def state_transaction(
    env: Mapping[str, str], label: str
) -> Iterator[psycopg.Connection]:
    """One transaction on the catalog database. Errors name ``label`` only."""
    import psycopg

    for name in ("POSTGRES_USER", "POSTGRES_PASSWORD"):
        if name not in env:
            msg = f"{label} needs {name}"
            raise RegistryError(msg, failure_type="configuration")
    try:
        conn = psycopg.connect(
            host=env.get("POSTGRES_HOST", "postgres"),
            port=int(env.get("POSTGRES_PORT", "5432")),
            user=env["POSTGRES_USER"],
            password=env["POSTGRES_PASSWORD"],
            dbname=catalog_db(env),
        )
    except psycopg.Error as exc:
        msg = f"cannot connect to the {label}"
        raise RegistryError(msg) from exc
    try:
        with conn, conn.transaction():
            yield conn
    except psycopg.Error as exc:
        msg = f"{label} statement failed: {type(exc).__name__}"
        raise RegistryError(msg) from exc


def _require_layer(layer: str) -> None:
    if layer not in LAYERS:
        msg = f"unknown layer: {layer!r}"
        raise RegistryError(msg)


def _require_check_layer(layer: str) -> None:
    if layer not in CHECK_LAYERS:
        msg = f"unknown check layer: {layer!r}"
        raise RegistryError(msg)


class PostgresPromotionRegistry:
    """Registry in the catalog database. One short transaction per call."""

    def __init__(self, env: Mapping[str, str]) -> None:
        missing = [
            name for name in ("POSTGRES_USER", "POSTGRES_PASSWORD") if name not in env
        ]
        if missing:
            msg = f"promotion registry needs {', '.join(missing)}"
            raise RegistryError(msg, failure_type="configuration")
        self._env = dict(env)
        catalog_db(env)
        with self._connect() as conn:
            for statement in DDL:
                conn.execute(statement)

    def _connect(self) -> AbstractContextManager[psycopg.Connection]:
        return state_transaction(self._env, "promotion registry")

    def promoted(self, source_id: str, dataset: str) -> dict[str, str]:
        with self._connect() as conn:
            rows = conn.execute(
                f"SELECT raw_object_key, etag FROM {SCHEMA}.bronze_promotions "
                "WHERE source_id = %s AND dataset = %s",
                (source_id, dataset),
            ).fetchall()
        return {str(key): str(etag) for key, etag in rows}

    def record_promotion(
        self,
        source_id: str,
        dataset: str,
        objects: Sequence[PromotedObject],
        *,
        run_label: str,
        replace_dataset: bool,
    ) -> int:
        now = datetime.now(UTC)
        with self._connect() as conn:
            if replace_dataset:
                conn.execute(
                    f"DELETE FROM {SCHEMA}.bronze_promotions "
                    "WHERE source_id = %s AND dataset = %s",
                    (source_id, dataset),
                )
            with conn.cursor() as cursor:
                cursor.executemany(
                    f"INSERT INTO {SCHEMA}.bronze_promotions "
                    "(raw_object_key, etag, source_id, dataset, row_count, "
                    "run_label, promoted_at) VALUES (%s, %s, %s, %s, %s, %s, %s) "
                    "ON CONFLICT (raw_object_key) DO UPDATE SET "
                    "etag = EXCLUDED.etag, row_count = EXCLUDED.row_count, "
                    "run_label = EXCLUDED.run_label, "
                    "promoted_at = EXCLUDED.promoted_at",
                    [
                        (
                            item.raw_object_key,
                            item.etag,
                            source_id,
                            dataset,
                            item.row_count,
                            run_label,
                            now,
                        )
                        for item in objects
                    ],
                )
            _mark(conn, SILVER, (source_id, dataset), run_label, now)
            row = conn.execute(
                f"SELECT COALESCE(SUM(row_count), 0) FROM {SCHEMA}.bronze_promotions "
                "WHERE source_id = %s AND dataset = %s",
                (source_id, dataset),
            ).fetchone()
            total = int(row[0]) if row is not None else 0
            _mark_check(conn, BRONZE, (source_id, dataset), run_label, now, total)
        return total

    def pending(self, layer: str) -> dict[tuple[str, str], datetime]:
        _require_layer(layer)
        with self._connect() as conn:
            rows = conn.execute(
                f"SELECT source_id, dataset, marked_at FROM {SCHEMA}.pending_layers "
                "WHERE layer = %s",
                (layer,),
            ).fetchall()
        return {(str(source), str(name)): marked for source, name, marked in rows}

    def complete(
        self,
        layer: str,
        dataset: tuple[str, str],
        marked_at: datetime | None,
        *,
        run_label: str,
        mark_next: str | None,
        silver_apply: SilverApply | None = None,
    ) -> None:
        _require_layer(layer)
        _require_apply_layer(layer, silver_apply)
        now = datetime.now(UTC)
        with self._connect() as conn:
            if marked_at is not None:
                conn.execute(
                    f"DELETE FROM {SCHEMA}.pending_layers WHERE layer = %s "
                    "AND source_id = %s AND dataset = %s AND marked_at = %s",
                    (layer, dataset[0], dataset[1], marked_at),
                )
            if silver_apply is not None:
                _record_apply(conn, dataset, silver_apply, run_label, now)
            if layer == SILVER:
                _mark_check(
                    conn, SILVER, dataset, run_label, now, None, _scope(silver_apply)
                )
            if mark_next is not None:
                _require_layer(mark_next)
                _mark(conn, mark_next, dataset, run_label, now)

    def applied(self, source_id: str, dataset: str) -> dict[str, str]:
        with self._connect() as conn:
            rows = conn.execute(
                f"SELECT raw_object_key, etag FROM {SCHEMA}.silver_applied_objects "
                "WHERE source_id = %s AND dataset = %s",
                (source_id, dataset),
            ).fetchall()
        return {str(key): str(etag) for key, etag in rows}

    def unchecked_applied(
        self, source_id: str, dataset: str, marked_at: datetime
    ) -> tuple[str, ...]:
        with self._connect() as conn:
            rows = conn.execute(
                f"SELECT raw_object_key FROM {SCHEMA}.silver_applied_objects "
                "WHERE source_id = %s AND dataset = %s AND checked_at IS NULL "
                "AND applied_at <= %s ORDER BY raw_object_key",
                (source_id, dataset, marked_at),
            ).fetchall()
        return tuple(str(key) for (key,) in rows)

    def open_checks(self, layer: str) -> dict[tuple[str, str], OpenCheck]:
        _require_check_layer(layer)
        with self._connect() as conn:
            rows = conn.execute(
                f"SELECT source_id, dataset, status, marked_at, expected_rows, "
                f"scope, baseline_snapshot_id "
                f"FROM {SCHEMA}.layer_checks WHERE layer = %s AND status <> %s",
                (layer, CHECK_PASSED),
            ).fetchall()
        return {
            (str(source), str(name)): OpenCheck(
                status=str(status),
                marked_at=marked,
                expected_rows=None if expected is None else int(expected),
                scope=SCOPE_FULL if scope is None else str(scope),
                baseline_snapshot_id=None if baseline is None else int(baseline),
            )
            for source, name, status, marked, expected, scope, baseline in rows
        }

    def mark_check(
        self, layer: str, dataset: tuple[str, str], *, run_label: str
    ) -> None:
        _require_check_layer(layer)
        with self._connect() as conn:
            _mark_check(
                conn, layer, dataset, run_label, datetime.now(UTC), None, SCOPE_FULL
            )

    def record_check(
        self,
        layer: str,
        dataset: tuple[str, str],
        marked_at: datetime,
        *,
        passed: bool,
        run_label: str,
        snapshot_id: int | None = None,
    ) -> None:
        _require_check_layer(layer)
        now = datetime.now(UTC)
        with self._connect() as conn:
            updated = conn.execute(
                f"UPDATE {SCHEMA}.layer_checks SET status = %s, "
                "checked_by_run = %s, checked_at = %s "
                "WHERE layer = %s AND source_id = %s AND dataset = %s "
                "AND marked_at = %s",
                (
                    CHECK_PASSED if passed else CHECK_FAILED,
                    run_label,
                    now,
                    layer,
                    dataset[0],
                    dataset[1],
                    marked_at,
                ),
            ).rowcount
            if not (passed and layer == SILVER and updated):
                return
            # The check covered the table up to this mark: keep the snapshot
            # it read as the next baseline, and its objects as checked.
            conn.execute(
                f"UPDATE {SCHEMA}.layer_checks SET baseline_snapshot_id = %s "
                "WHERE layer = %s AND source_id = %s AND dataset = %s",
                (snapshot_id, SILVER, dataset[0], dataset[1]),
            )
            conn.execute(
                f"UPDATE {SCHEMA}.silver_applied_objects SET checked_at = %s "
                "WHERE source_id = %s AND dataset = %s AND checked_at IS NULL "
                "AND applied_at <= %s",
                (now, dataset[0], dataset[1], marked_at),
            )

    def record_refresh(self, run_label: str, records: Sequence[RefreshRecord]) -> None:
        if not records:
            return
        now = datetime.now(UTC)
        with self._connect() as conn, conn.cursor() as cursor:
            cursor.executemany(
                f"INSERT INTO {SCHEMA}.bronze_refreshes "
                "(run_label, source_id, dataset, mode, objects_listed, "
                "objects_incomplete, objects_promoted, rows_appended, table_rows, "
                "recorded_at) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s) "
                "ON CONFLICT (run_label, source_id, dataset) DO UPDATE SET "
                "mode = EXCLUDED.mode, objects_listed = EXCLUDED.objects_listed, "
                "objects_incomplete = EXCLUDED.objects_incomplete, "
                "objects_promoted = EXCLUDED.objects_promoted, "
                "rows_appended = EXCLUDED.rows_appended, "
                "table_rows = EXCLUDED.table_rows, "
                "recorded_at = EXCLUDED.recorded_at",
                [
                    (
                        run_label,
                        item.source_id,
                        item.dataset,
                        item.mode,
                        item.objects_listed,
                        item.objects_incomplete,
                        item.objects_promoted,
                        item.rows_appended,
                        item.table_rows,
                        now,
                    )
                    for item in records
                ],
            )


def _mark(
    conn: psycopg.Connection,
    layer: str,
    dataset: tuple[str, str],
    run_label: str,
    now: datetime,
) -> None:
    conn.execute(
        f"INSERT INTO {SCHEMA}.pending_layers "
        "(layer, source_id, dataset, marked_by_run, marked_at) "
        "VALUES (%s, %s, %s, %s, %s) "
        "ON CONFLICT (layer, source_id, dataset) DO UPDATE SET "
        "marked_by_run = EXCLUDED.marked_by_run, marked_at = EXCLUDED.marked_at",
        (layer, dataset[0], dataset[1], run_label, now),
    )


def _mark_check(
    conn: psycopg.Connection,
    layer: str,
    dataset: tuple[str, str],
    run_label: str,
    now: datetime,
    expected_rows: int | None,
    scope: str | None = None,
) -> None:
    # A batch write keeps a full check that is still open: the batch check
    # would not cover the replace it has not checked yet.
    conn.execute(
        f"INSERT INTO {SCHEMA}.layer_checks "
        "(layer, source_id, dataset, status, expected_rows, marked_by_run, "
        "marked_at, scope) VALUES (%s, %s, %s, %s, %s, %s, %s, %s) "
        "ON CONFLICT (layer, source_id, dataset) DO UPDATE SET "
        "status = EXCLUDED.status, expected_rows = EXCLUDED.expected_rows, "
        "marked_by_run = EXCLUDED.marked_by_run, marked_at = EXCLUDED.marked_at, "
        "checked_by_run = NULL, checked_at = NULL, "
        f"scope = CASE WHEN EXCLUDED.scope = '{SCOPE_BATCH}' "
        f"AND {SCHEMA}.layer_checks.status <> '{CHECK_PASSED}' "
        f"AND {SCHEMA}.layer_checks.scope IS DISTINCT FROM '{SCOPE_BATCH}' "
        f"THEN '{SCOPE_FULL}' ELSE EXCLUDED.scope END",
        (
            layer,
            dataset[0],
            dataset[1],
            CHECK_PENDING,
            expected_rows,
            run_label,
            now,
            scope,
        ),
    )


def _scope(silver_apply: SilverApply | None) -> str:
    if silver_apply is None or silver_apply.replace:
        return SCOPE_FULL
    return SCOPE_BATCH


def _next_scope(current: OpenCheck | None, scope: str) -> str:
    """``_mark_check``'s scope rule, for the in-memory registry."""
    if scope != SCOPE_BATCH or current is None or current.status == CHECK_PASSED:
        return scope
    return SCOPE_BATCH if current.scope == SCOPE_BATCH else SCOPE_FULL


def _require_apply_layer(layer: str, silver_apply: SilverApply | None) -> None:
    if silver_apply is not None and layer != SILVER:
        msg = f"applied objects are recorded for silver only, not {layer!r}"
        raise RegistryError(msg)


def _record_apply(
    conn: psycopg.Connection,
    dataset: tuple[str, str],
    silver_apply: SilverApply,
    run_label: str,
    now: datetime,
) -> None:
    if silver_apply.replace:
        conn.execute(
            f"DELETE FROM {SCHEMA}.silver_applied_objects "
            "WHERE source_id = %s AND dataset = %s",
            dataset,
        )
    if not silver_apply.objects:
        return
    with conn.cursor() as cursor:
        cursor.executemany(
            f"INSERT INTO {SCHEMA}.silver_applied_objects "
            "(source_id, dataset, raw_object_key, etag, dt, execution_id, "
            "run_label, applied_at, checked_at) "
            "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, NULL) "
            "ON CONFLICT (source_id, dataset, raw_object_key) DO UPDATE SET "
            "etag = EXCLUDED.etag, dt = EXCLUDED.dt, "
            "execution_id = EXCLUDED.execution_id, run_label = EXCLUDED.run_label, "
            "applied_at = EXCLUDED.applied_at, checked_at = NULL",
            [
                (
                    dataset[0],
                    dataset[1],
                    item.raw_object_key,
                    item.etag,
                    item.dt,
                    item.execution_id,
                    run_label,
                    now,
                )
                for item in silver_apply.objects
            ],
        )


class InMemoryPromotionRegistry:
    """Same contract as :class:`PostgresPromotionRegistry`, in memory.

    Unit tests and local dry runs use it. Nothing persists.
    """

    def __init__(self) -> None:
        self.objects: dict[str, tuple[str, str, str, int, str]] = {}
        self.pending_rows: dict[tuple[str, str, str], tuple[str, datetime]] = {}
        self.refreshes: dict[tuple[str, str, str], RefreshRecord] = {}
        self.checks: dict[tuple[str, str, str], tuple[OpenCheck, str]] = {}
        # (source_id, dataset, key) -> (object, applied_at, checked_at)
        self.applied_rows: dict[
            tuple[str, str, str], tuple[AppliedObject, datetime, datetime | None]
        ] = {}
        self._clock = 0

    def _now(self) -> datetime:
        self._clock += 1
        return datetime(2026, 1, 1, tzinfo=UTC).replace(microsecond=self._clock)

    def promoted(self, source_id: str, dataset: str) -> dict[str, str]:
        return {
            key: etag
            for key, (etag, source, name, _rows, _run) in self.objects.items()
            if (source, name) == (source_id, dataset)
        }

    def record_promotion(
        self,
        source_id: str,
        dataset: str,
        objects: Sequence[PromotedObject],
        *,
        run_label: str,
        replace_dataset: bool,
    ) -> int:
        if replace_dataset:
            for key in list(self.promoted(source_id, dataset)):
                del self.objects[key]
        for item in objects:
            self.objects[item.raw_object_key] = (
                item.etag,
                source_id,
                dataset,
                item.row_count,
                run_label,
            )
        now = self._now()
        self.pending_rows[(SILVER, source_id, dataset)] = (run_label, now)
        total = sum(
            rows
            for _etag, source, name, rows, _run in self.objects.values()
            if (source, name) == (source_id, dataset)
        )
        self._mark_check(BRONZE, (source_id, dataset), run_label, now, total)
        return total

    def _mark_check(
        self,
        layer: str,
        dataset: tuple[str, str],
        run_label: str,
        now: datetime,
        expected_rows: int | None,
        scope: str = SCOPE_FULL,
    ) -> None:
        key = (layer, *dataset)
        current = self.checks.get(key)
        previous = None if current is None else current[0]
        self.checks[key] = (
            OpenCheck(
                status=CHECK_PENDING,
                marked_at=now,
                expected_rows=expected_rows,
                scope=_next_scope(previous, scope),
                baseline_snapshot_id=(
                    None if previous is None else previous.baseline_snapshot_id
                ),
            ),
            run_label,
        )

    def pending(self, layer: str) -> dict[tuple[str, str], datetime]:
        _require_layer(layer)
        return {
            (source, name): marked
            for (row_layer, source, name), (_run, marked) in self.pending_rows.items()
            if row_layer == layer
        }

    def complete(
        self,
        layer: str,
        dataset: tuple[str, str],
        marked_at: datetime | None,
        *,
        run_label: str,
        mark_next: str | None,
        silver_apply: SilverApply | None = None,
    ) -> None:
        _require_layer(layer)
        _require_apply_layer(layer, silver_apply)
        key = (layer, dataset[0], dataset[1])
        current = self.pending_rows.get(key)
        if current is not None and marked_at is not None and current[1] == marked_at:
            del self.pending_rows[key]
        now = self._now()
        if silver_apply is not None:
            if silver_apply.replace:
                for applied_key in list(self.applied(*dataset)):
                    del self.applied_rows[(*dataset, applied_key)]
            for item in silver_apply.objects:
                self.applied_rows[(*dataset, item.raw_object_key)] = (item, now, None)
        if layer == SILVER:
            self._mark_check(
                SILVER, dataset, run_label, now, None, _scope(silver_apply)
            )
        if mark_next is not None:
            _require_layer(mark_next)
            self.pending_rows[(mark_next, *dataset)] = (run_label, now)

    def applied(self, source_id: str, dataset: str) -> dict[str, str]:
        return {
            item.raw_object_key: item.etag
            for (source, name, _key), (item, _at, _checked) in self.applied_rows.items()
            if (source, name) == (source_id, dataset)
        }

    def unchecked_applied(
        self, source_id: str, dataset: str, marked_at: datetime
    ) -> tuple[str, ...]:
        return tuple(
            sorted(
                key
                for (source, name, key), (
                    _item,
                    at,
                    checked,
                ) in self.applied_rows.items()
                if (source, name) == (source_id, dataset)
                and checked is None
                and at <= marked_at
            )
        )

    def open_checks(self, layer: str) -> dict[tuple[str, str], OpenCheck]:
        _require_check_layer(layer)
        return {
            (source, name): check
            for (row_layer, source, name), (check, _run) in self.checks.items()
            if row_layer == layer and check.status != CHECK_PASSED
        }

    def mark_check(
        self, layer: str, dataset: tuple[str, str], *, run_label: str
    ) -> None:
        _require_check_layer(layer)
        self._mark_check(layer, dataset, run_label, self._now(), None, SCOPE_FULL)

    def record_check(
        self,
        layer: str,
        dataset: tuple[str, str],
        marked_at: datetime,
        *,
        passed: bool,
        run_label: str,
        snapshot_id: int | None = None,
    ) -> None:
        _require_check_layer(layer)
        key = (layer, *dataset)
        current = self.checks.get(key)
        if current is None or current[0].marked_at != marked_at:
            return
        status = CHECK_PASSED if passed else CHECK_FAILED
        baseline = current[0].baseline_snapshot_id
        if passed and layer == SILVER:
            baseline = snapshot_id
            now = self._now()
            for row_key, (item, at, checked) in list(self.applied_rows.items()):
                if row_key[:2] == dataset and checked is None and at <= marked_at:
                    self.applied_rows[row_key] = (item, at, now)
        self.checks[key] = (
            OpenCheck(
                status=status,
                marked_at=marked_at,
                expected_rows=current[0].expected_rows,
                scope=current[0].scope,
                baseline_snapshot_id=baseline,
            ),
            run_label,
        )

    def record_refresh(self, run_label: str, records: Sequence[RefreshRecord]) -> None:
        for item in records:
            self.refreshes[(run_label, item.source_id, item.dataset)] = item

"""The SCD Type 2 step's gate and its Silver checks, in Trino (ODP-96).

The refresh runs ``silver-scd2`` after ``silver``. Before starting Spark it
reads, per table, the same three inputs the job reads (the audit's
``applied`` executions, the table's distinct ``_written_execution``, its
snapshot count) and plans with the job's own ``plan_table``: no table with
an execution to apply, no Spark.

``silver-checks`` then checks each Type 2 table whose check is open
(registry identity ``bioguardia_ops.<entity>_scd2``): valid and
non-overlapping intervals, ``is_current`` against the end of the latest
applied export date, the open versions against the Silver snapshot table,
and that no execution in force is left past the watermark. ``is_current``
and "not behind" share ``plan_table`` with the writer; the comparison with
Silver does not.

Statements carry table and column names, the source and dataset, and one
instant computed from an execution id: never a row value (AGENTS.md
section 8). Each returns a count; the expected value is ``0``.
"""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass
from datetime import UTC, datetime

from open_data_platform.lakehouse.reconciliation import CATALOG, trino_ident
from open_data_platform.lakehouse.silver.common import silver_table_name
from open_data_platform.lakehouse.silver.scd2 import (
    SOURCE_ID,
    SPECS,
    Execution,
    Plan,
    Scd2Spec,
)
from open_data_platform.lakehouse.silver.scd2_writer import (
    APPLIED,
    AUDIT_SCHEMA,
    AUDIT_TABLE,
    IS_CURRENT,
    VALID_FROM,
    VALID_TO,
    WRITTEN,
    plan_table,
)

SUFFIX = "_scd2"


def check_dataset(entity: str) -> str:
    """The registry dataset of a Type 2 table's Silver check."""
    if entity not in SPECS:
        msg = f"{entity} is not an SCD2 table"
        raise ValueError(msg)
    return f"{entity}{SUFFIX}"


def check_entity(source_id: str, dataset: str) -> str | None:
    """The entity a registry check identity names, or ``None``."""
    if source_id != SOURCE_ID or not dataset.endswith(SUFFIX):
        return None
    entity = dataset[: -len(SUFFIX)]
    return entity if entity in SPECS else None


# -- the gate ----------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class TableState:
    """What the job reads before planning a table, as Trino gives it."""

    applied: tuple[str, ...]
    written: tuple[str, ...]
    commits: int

    @classmethod
    def from_text(cls, applied: str, written: str, commits: str) -> TableState:
        """The three scalars of ``state_statements``, parsed."""
        return cls(_ids(applied), _ids(written), int(commits or "0"))


def _ids(text: str) -> tuple[str, ...]:
    ids = tuple(sorted(part for part in text.split(",") if part))
    for execution in ids:
        Execution.parse(execution)  # refuses anything but <date>-v<N>
    return ids


def table_plan(in_force: Iterable[str], state: TableState) -> Plan:
    """The job's plan of one table (``scd2_spark.run_table``).

    A table with no commit ignores the audit's watermark, as the job does:
    it was never written or was dropped and recreated.
    """
    applied = state.applied if state.commits else ()
    return plan_table(in_force, applied=applied, written=state.written)


def _table(spec: Scd2Spec) -> str:
    return f"{CATALOG}.silver.{trino_ident(spec.table_name)}"


def _literal(text: str) -> str:
    return "'" + text.replace("'", "''") + "'"


def state_statements(spec: Scd2Spec) -> tuple[str, str, str]:
    """Trino: the audit's applied executions, the written ones, the commits.

    The first two are comma-joined text, empty when there is none.
    """
    audit = f"{CATALOG}.{AUDIT_SCHEMA}.{trino_ident(AUDIT_TABLE)}"
    applied = (
        f"SELECT array_join(array_agg(DISTINCT execution_id), ',') FROM {audit} "
        f"WHERE source_id = {_literal(SOURCE_ID)} "
        f"AND dataset = {_literal(spec.dataset)} AND outcome = {_literal(APPLIED)}"
    )
    written = (
        f"SELECT array_join(array_agg(DISTINCT {trino_ident(WRITTEN)}), ',') "
        f"FROM {_table(spec)}"
    )
    commits = (
        f"SELECT count(*) FROM {CATALOG}.silver."
        f"{trino_ident(spec.table_name + '$snapshots')}"
    )
    return applied, written, commits


# -- the checks ---------------------------------------------------------------


def _instant(moment: datetime) -> str:
    utc = moment.astimezone(UTC)
    return f"TIMESTAMP '{utc:%Y-%m-%d %H:%M:%S.%f} UTC'"


def table_checks(
    spec: Scd2Spec, watermark: Execution | None
) -> tuple[tuple[str, str], ...]:
    """``(expected, statement)`` pairs for one Type 2 table.

    ``watermark`` is the table's latest applied execution; ``is_current``
    holds at its end. With none, no row may be current.
    """
    table = _table(spec)
    silver = (
        f"{CATALOG}.silver.{trino_ident(silver_table_name(SOURCE_ID, spec.dataset))}"
    )
    key = trino_ident(spec.key)
    start, end, current = (
        trino_ident(VALID_FROM),
        trino_ident(VALID_TO),
        trino_ident(IS_CURRENT),
    )
    tracked = ", ".join(trino_ident(c) for c in (spec.key, *spec.tracked))
    if watermark is None:
        holds = "false"
    else:
        at = _instant(watermark.end)
        holds = f"({start} <= {at} AND ({end} IS NULL OR {at} < {end}))"
    open_versions = f"SELECT {tracked} FROM {table} WHERE {end} IS NULL"
    snapshot = f"SELECT {tracked} FROM {silver}"
    statements = (
        # A version starts before it ends.
        f"SELECT count(*) FROM {table} WHERE {start} IS NULL "
        f"OR ({end} IS NOT NULL AND {end} <= {start})",
        # One row per key and start.
        f"SELECT count(*) FROM (SELECT {key}, {start} FROM {table} "
        f"GROUP BY {key}, {start} HAVING count(*) > 1)",
        # No two versions of a key overlap.
        f"SELECT count(*) FROM (SELECT {end} AS ends, lead({start}) OVER "
        f"(PARTITION BY {key} ORDER BY {start}) AS next_start FROM {table}) "
        "WHERE next_start IS NOT NULL AND (ends IS NULL OR ends > next_start)",
        # is_current is the formula at the end of the latest applied date.
        f"SELECT count(*) FROM {table} WHERE {current} IS DISTINCT FROM {holds}",
        # At most one current version per key.
        f"SELECT count(*) FROM (SELECT {key} FROM {table} WHERE {current} "
        f"GROUP BY {key} HAVING count(*) > 1)",
        # The open versions are the Silver snapshot, both ways.
        f"SELECT count(*) FROM ({open_versions} EXCEPT {snapshot})",
        f"SELECT count(*) FROM ({snapshot} EXCEPT {open_versions})",
    )
    return tuple(("0", statement) for statement in statements)

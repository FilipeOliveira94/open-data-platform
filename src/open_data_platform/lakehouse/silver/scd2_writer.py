"""SCD Type 2 writer: run plan, driver keys, write rows and statements (ODP-174).

The rules are :mod:`open_data_platform.lakehouse.silver.scd2` (ODP-173). This
module decides what a run of one table moves, without Spark:

- :func:`plan_table` picks the executions after the watermark.
- :func:`driver_keys` and :func:`run_input` state the rule the Spark job
  implements in SQL (:class:`TableSql`): which keys go to the driver and
  which of their rows. Step 1 is compared with the table's last versions,
  each later step with the step before it, and every key with a stored
  version starting or ending inside the run's window joins. A key outside
  that set cannot change in this run, so the driver never sees it.
- :func:`expand` rebuilds each driver key's row per step from what Spark
  sent; :func:`apply_run` applies the steps with ``apply_snapshot``.
- :func:`write_rows` turns old and new versions into the ``MERGE`` rows:
  an upsert per new or changed ``(key, valid_from)``, a delete per one gone.

Statements name tables, columns, paths, execution ids and instants derived
from export dates. No row value is rendered (AGENTS.md section 8): rows
reach Spark as a DataFrame and leave it through ``collect``.
"""

from __future__ import annotations

import re
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from itertools import pairwise

from open_data_platform.lakehouse.silver.scd2 import (
    UPDATED_AT,
    Execution,
    Plan,
    Row,
    Scd2Error,
    Scd2Spec,
    Step,
    Version,
    apply_snapshot,
    plan_executions,
)

VALID_FROM = "valid_from"
VALID_TO = "valid_to"
IS_CURRENT = "is_current"
WRITTEN = "_written_execution"
OP = "_scd2_op"
UPSERT = "upsert"
DELETE = "delete"
STEP = "_scd2_step"
PRESENT = "_scd2_present"

AUDIT_SCHEMA = "silver_audit"
AUDIT_TABLE = "scd2_applied"
APPLIED = "applied"
BEHIND = "behind"
AUDIT_COLUMNS: tuple[tuple[str, str], ...] = (
    ("run_label", "STRING"),
    ("source_id", "STRING"),
    ("dataset", "STRING"),
    ("execution_id", "STRING"),
    ("outcome", "STRING"),
    ("keys_rewritten", "BIGINT"),
    ("recorded_at", "TIMESTAMP"),
)

# Merge-on-read, as every BioGuardia Silver table (ODP-149); compaction is
# ODP-60.
TABLE_PROPERTIES: tuple[tuple[str, str], ...] = (
    ("format-version", "2"),
    ("write.delete.mode", "merge-on-read"),
    ("write.merge.mode", "merge-on-read"),
    ("write.update.mode", "merge-on-read"),
)

# Temporary views of one table run.
ROWS = "scd2_rows"
STEPS = "scd2_steps"
SNAP = "scd2_snap"
CUR = "scd2_cur"
LAST = "scd2_last"
FIRST_KEYS = "scd2_first_keys"
DELTAS = "scd2_deltas"
BOUNDARY_KEYS = "scd2_boundary_keys"
KEYS = "scd2_keys"
WRITE = "scd2_write"
AUDIT_ROWS = "scd2_audit_rows"

_NAME = re.compile(r"[a-z_][a-z0-9_]{0,127}")
_TYPE = re.compile(r"[A-Z]+(\([0-9]{1,2}(,[0-9]{1,2})?\))?")
_BUCKET = re.compile(r"[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]")
_RUN_LABEL = re.compile(r"[A-Za-z0-9._-]{1,128}")
_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


class Scd2WriteError(Scd2Error):
    """A run cannot be written safely; the message names no row value."""


# -- plan -------------------------------------------------------------------


def plan_table(
    in_force: Iterable[str],
    *,
    applied: Iterable[str] = (),
    written: Iterable[str] = (),
    full_rebuild: bool = False,
) -> Plan:
    """The executions one table run applies.

    ``written`` are the table's distinct ``_written_execution`` values. They
    are parsed before taking the greatest: as text, ``2026-10-01-v10`` sorts
    before ``2026-10-01-v2``. A full rebuild plans from nothing.
    """
    if full_rebuild:
        return plan_executions(in_force)
    latest = max((Execution.parse(w) for w in written), default=None)
    return plan_executions(
        in_force, applied=applied, written=None if latest is None else latest.id
    )


def window(steps: Sequence[Step]) -> tuple[datetime | None, datetime]:
    """The run's whole window: the first step's start to the last step's end."""
    if not steps:
        msg = "a run applies at least one execution"
        raise Scd2WriteError(msg)
    return steps[0].window_start, steps[-1].execution.end


def _in(moment: datetime | None, start: datetime | None, end: datetime) -> bool:
    return moment is not None and (start is None or start < moment) and moment <= end


# -- the driver rule (the model the Spark SQL implements) --------------------


def read_values(spec: Scd2Spec, row: Row) -> tuple[object, ...]:
    """Every read column but the key: what a later step is compared on."""
    spec.values(row)  # every read column is present
    return tuple(row[c] for c in spec.read_columns if c != spec.key)


def _last(versions: Sequence[Version]) -> Version | None:
    return max(versions, key=lambda v: v.valid_from, default=None)


def driver_keys(
    spec: Scd2Spec,
    versions: Mapping[str, Sequence[Version]],
    snapshots: Sequence[tuple[Step, Mapping[str, Row]]],
) -> frozenset[str]:
    """The keys a run sends to the driver.

    A key whose first-step row disagrees with its last stored version (new,
    deleted, back, or changed tracked values), a key whose row or presence
    differs between two consecutive steps, and a key with a stored version
    starting or ending inside the run's window. Any other key keeps its
    versions through every step.
    """
    start, end = window([step for step, _rows in snapshots])
    first = snapshots[0][1]
    out: set[str] = set()
    for key in set(versions) | set(first):
        last = _last(versions.get(key, ()))
        is_open = last is not None and last.valid_to is None
        row = first.get(key)
        if row is None:
            if is_open:
                out.add(key)
        elif last is None or not is_open or last.values != spec.values(row):
            out.add(key)
    for (_s, before), (_t, after) in pairwise(snapshots):
        for key in set(before) | set(after):
            if (key in before) != (key in after) or (
                key in after
                and read_values(spec, before[key]) != read_values(spec, after[key])
            ):
                out.add(key)
    for key, known in versions.items():
        if any(
            _in(v.valid_from, start, end) or _in(v.valid_to, start, end) for v in known
        ):
            out.add(key)
    return frozenset(out)


@dataclass(frozen=True, slots=True)
class RunInput:
    """What the driver receives for one table run.

    ``versions``: the stored versions of the driver keys. ``first``: their
    rows in the first step. ``deltas``: ``(step index, key)`` to the key's
    row at that step, or ``None`` when the step lacks it, for every later
    step where the row or the presence differs from the step before.
    """

    versions: Mapping[str, Sequence[Version]]
    first: Mapping[str, Row]
    deltas: Mapping[tuple[int, str], Row | None]

    @property
    def keys(self) -> frozenset[str]:
        return (
            frozenset(self.versions)
            | frozenset(self.first)
            | frozenset(key for _index, key in self.deltas)
        )


def run_input(
    spec: Scd2Spec,
    versions: Mapping[str, Sequence[Version]],
    snapshots: Sequence[tuple[Step, Mapping[str, Row]]],
) -> RunInput:
    """What the Spark job collects for a run, computed in Python (tests)."""
    keys = driver_keys(spec, versions, snapshots)
    deltas: dict[tuple[int, str], Row | None] = {}
    for index in range(1, len(snapshots)):
        before, after = snapshots[index - 1][1], snapshots[index][1]
        for key in set(before) | set(after):
            if key not in after:
                deltas[(index, key)] = None
            elif key not in before or read_values(spec, before[key]) != read_values(
                spec, after[key]
            ):
                deltas[(index, key)] = after[key]
    return RunInput(
        versions={k: list(v) for k, v in versions.items() if k in keys},
        first={k: r for k, r in snapshots[0][1].items() if k in keys},
        deltas=deltas,
    )


def expand(steps: Sequence[Step], data: RunInput) -> list[tuple[Step, dict[str, Row]]]:
    """Each step's rows of the driver keys, rebuilt from the first and deltas."""
    by_step: dict[int, list[tuple[str, Row | None]]] = {}
    for (index, key), row in data.deltas.items():
        if not 0 < index < len(steps):
            msg = "a delta names a step outside the run"
            raise Scd2WriteError(msg)
        by_step.setdefault(index, []).append((key, row))
    current = dict(data.first)
    out: list[tuple[Step, dict[str, Row]]] = []
    for index, step in enumerate(steps):
        for key, row in by_step.get(index, ()):
            if row is None:
                current.pop(key, None)
            else:
                current[key] = row
        out.append((step, dict(current)))
    return out


def apply_run(
    spec: Scd2Spec, steps: Sequence[Step], data: RunInput
) -> tuple[dict[str, list[Version]], list[int]]:
    """The driver keys' versions after every step, and keys rewritten per step."""
    state = {key: list(vs) for key, vs in data.versions.items()}
    rewritten: list[int] = []
    for step, rows in expand(steps, data):
        changed = apply_snapshot(spec, state, rows, step)
        rewritten.append(sum(1 for k, vs in changed.items() if vs != state.get(k, [])))
        state.update(changed)
    return {key: state.get(key, []) for key in data.keys}, rewritten


def write_rows(
    old: Mapping[str, Sequence[Version]], new: Mapping[str, Sequence[Version]]
) -> tuple[list[Version], list[tuple[str, datetime]]]:
    """``MERGE`` rows: versions to upsert, ``(key, valid_from)`` to delete.

    A version equal to the stored one at its ``valid_from`` is not written,
    so it keeps its ``_written_execution``.
    """
    upserts: list[Version] = []
    deletes: list[tuple[str, datetime]] = []
    for key in sorted(set(old) | set(new)):
        before = {v.valid_from: v for v in old.get(key, ())}
        kept = set()
        for version in new.get(key, ()):
            if version.valid_from in kept:
                msg = "two versions of one key share a valid_from"
                raise Scd2WriteError(msg)
            kept.add(version.valid_from)
            if before.get(version.valid_from) != version:
                upserts.append(version)
        deletes.extend((key, at) for at in sorted(before) if at not in kept)
    return upserts, deletes


# -- values in and out of Spark ---------------------------------------------


def from_micros(value: int | None) -> datetime | None:
    """An instant from ``unix_micros``: aware UTC, never the driver's zone."""
    return None if value is None else _EPOCH + timedelta(microseconds=value)


def to_row(version: Version) -> tuple[object, ...]:
    """A version as a write row: :func:`table_columns` order, then the op."""
    return (
        version.key,
        *version.values,
        version.updated_at,
        version.valid_from,
        version.valid_to,
        version.is_current,
        version.written_execution,
        UPSERT,
    )


def delete_row(spec: Scd2Spec, key: str, valid_from: datetime) -> tuple[object, ...]:
    """A ``MERGE`` delete row: the key and ``valid_from``, nothing else."""
    empty = [None] * (len(spec.tracked) + 1)  # tracked values and updated_at
    return (key, *empty, valid_from, None, None, None, DELETE)


def version_of(spec: Scd2Spec, row: Mapping[str, object]) -> Version:
    """A stored version from a collected table row (timestamps converted)."""
    return Version(
        key=str(row[spec.key]),
        values=tuple(row[c] for c in spec.tracked),
        updated_at=row[UPDATED_AT],  # type: ignore[arg-type]
        valid_from=row[VALID_FROM],  # type: ignore[arg-type]
        valid_to=row[VALID_TO],  # type: ignore[arg-type]
        is_current=bool(row[IS_CURRENT]),
        written_execution=str(row[WRITTEN]),
    )


def table_columns(
    spec: Scd2Spec, types: Mapping[str, str]
) -> tuple[tuple[str, str], ...]:
    """The Type 2 table's columns and Iceberg types; source types from Silver."""
    try:
        source = [(spec.key, types[spec.key])]
        source += [(c, types[c]) for c in spec.tracked]
        source.append((UPDATED_AT, types[UPDATED_AT]))
    except KeyError as exc:
        msg = f"{spec.dataset}: Silver has no column {exc.args[0]}"
        raise Scd2WriteError(msg) from None
    return (
        *source,
        (VALID_FROM, "TIMESTAMP"),
        (VALID_TO, "TIMESTAMP"),
        (IS_CURRENT, "BOOLEAN"),
        (WRITTEN, "STRING"),
    )


# -- statements -------------------------------------------------------------


def _name(name: str) -> str:
    if _NAME.fullmatch(name) is None:
        msg = "an SCD2 identifier must be lower-case letters, digits and _"
        raise Scd2WriteError(msg)
    return name


def _ident(name: str) -> str:
    return f"`{_name(name)}`"


def _type(kind: str) -> str:
    if _TYPE.fullmatch(kind) is None:
        msg = "an SCD2 column type must look like STRING or DECIMAL(9,6)"
        raise Scd2WriteError(msg)
    return kind


def _micros(moment: datetime) -> str:
    delta = moment - _EPOCH
    return f"TIMESTAMP_MICROS({delta // timedelta(microseconds=1)})"


def _ddl(columns: Sequence[tuple[str, str]]) -> str:
    return ", ".join(f"{_ident(n)} {_type(t)}" for n, t in columns)


def ddl_schema(columns: Sequence[tuple[str, str]]) -> str:
    """A ``createDataFrame`` schema string for ``columns``."""
    return _ddl(columns)


def write_schema(columns: Sequence[tuple[str, str]]) -> str:
    """The schema of the rows :func:`to_row` and :func:`delete_row` build."""
    return _ddl([*columns, (OP, "STRING")])


@dataclass(frozen=True, slots=True)
class TableSql:
    """The statements of one table run; identifiers and instants only."""

    spec: Scd2Spec
    source_id: str
    bucket: str
    read_types: Mapping[str, str]

    def __post_init__(self) -> None:
        _ident(self.source_id)
        if _BUCKET.fullmatch(self.bucket) is None:
            msg = "warehouse bucket must be a plain bucket name"
            raise Scd2WriteError(msg)
        for col in self.spec.read_columns:
            if col not in self.read_types:
                msg = f"{self.spec.dataset}: Silver has no column {col}"
                raise Scd2WriteError(msg)

    @property
    def name(self) -> str:
        return f"{self.source_id}__{self.spec.dataset}_scd2"

    @property
    def target(self) -> str:
        return f"silver.{_ident(self.name)}"

    @property
    def location(self) -> str:
        return f"s3a://{self.bucket}/silver/{self.source_id}/{self.spec.dataset}_scd2"

    @property
    def columns(self) -> tuple[tuple[str, str], ...]:
        return table_columns(self.spec, self.read_types)

    @property
    def key(self) -> str:
        return _ident(self.spec.key)

    def _properties(self) -> str:
        return ", ".join(f"'{k}' = '{v}'" for k, v in TABLE_PROPERTIES)

    def _select(self, columns: Iterable[tuple[str, str]], alias: str = "") -> str:
        """Columns for ``collect``: a timestamp leaves as ``unix_micros``."""
        prefix = f"{alias}." if alias else ""
        return ", ".join(
            f"unix_micros({prefix}{_ident(n)}) AS {_ident(n)}"
            if t == "TIMESTAMP"
            else f"{prefix}{_ident(n)}"
            for n, t in columns
        )

    @property
    def read(self) -> tuple[tuple[str, str], ...]:
        return tuple((c, self.read_types[c]) for c in self.spec.read_columns)

    @property
    def compared(self) -> tuple[str, ...]:
        return tuple(c for c in self.spec.read_columns if c != self.spec.key)

    # -- tables -------------------------------------------------------------

    def create_table(self) -> list[str]:
        return [
            "CREATE NAMESPACE IF NOT EXISTS silver",
            f"CREATE TABLE IF NOT EXISTS {self.target} ({_ddl(self.columns)}) "
            f"USING iceberg LOCATION '{self.location}' "
            f"TBLPROPERTIES ({self._properties()})",
        ]

    def create_audit(self) -> list[str]:
        audit = f"{AUDIT_SCHEMA}.{_ident(AUDIT_TABLE)}"
        location = f"s3a://{self.bucket}/{AUDIT_SCHEMA}/{AUDIT_TABLE}"
        return [
            f"CREATE NAMESPACE IF NOT EXISTS {AUDIT_SCHEMA}",
            f"CREATE TABLE IF NOT EXISTS {audit} ({_ddl(AUDIT_COLUMNS)}) "
            f"USING iceberg LOCATION '{location}' "
            "TBLPROPERTIES ('format-version' = '2')",
        ]

    def written(self) -> str:
        return f"SELECT DISTINCT {_ident(WRITTEN)} FROM {self.target}"

    def commits(self) -> str:
        """The table's snapshot count: 0 for a table created and never written."""
        return f"SELECT COUNT(*) AS commits FROM {self.target}.snapshots"

    def applied(self) -> str:
        audit = f"{AUDIT_SCHEMA}.{_ident(AUDIT_TABLE)}"
        return (
            f"SELECT DISTINCT execution_id FROM {audit} "
            f"WHERE source_id = '{_name(self.source_id)}' "
            f"AND dataset = '{_name(self.spec.dataset)}' "
            f"AND outcome = '{APPLIED}'"
        )

    # -- the run's views ----------------------------------------------------

    def steps_view(self, steps: Sequence[Step]) -> str:
        values = ", ".join(
            f"('{Execution.parse(s.execution.id).id}', {index})"
            for index, s in enumerate(steps)
        )
        return (
            f"CREATE OR REPLACE TEMPORARY VIEW {_ident(STEPS)} AS "
            f"SELECT * FROM VALUES {values} AS steps(execution_id, step_no)"
        )

    def snap_view(self) -> str:
        cols = ", ".join(f"r.{_ident(c)}" for c in self.spec.read_columns)
        return (
            f"CREATE OR REPLACE TEMPORARY VIEW {_ident(SNAP)} AS "
            f"SELECT s.step_no AS {_ident(STEP)}, {cols} "
            f"FROM {_ident(ROWS)} r JOIN {_ident(STEPS)} s "
            "ON r.`execution_id` = s.execution_id"
        )

    def cache(self, view: str) -> str:
        return f"CACHE TABLE {_ident(view)}"

    def uncache(self, view: str) -> str:
        return f"UNCACHE TABLE IF EXISTS {_ident(view)}"

    def step_counts(self) -> str:
        return (
            f"SELECT s.execution_id, COUNT(r.{self.key}) AS row_count "
            f"FROM {_ident(STEPS)} s LEFT JOIN {_ident(SNAP)} r "
            f"ON r.{_ident(STEP)} = s.step_no GROUP BY s.execution_id"
        )

    def cur_view(self, *, rebuild: bool) -> str:
        if rebuild:
            nulls = ", ".join(
                f"CAST(NULL AS {_type(t)}) AS {_ident(n)}" for n, t in self.columns
            )
            body = f"SELECT {nulls} FROM range(0)"
        else:
            body = (
                f"SELECT {', '.join(_ident(n) for n, _t in self.columns)} "
                f"FROM {self.target}"
            )
        return f"CREATE OR REPLACE TEMPORARY VIEW {_ident(CUR)} AS {body}"

    def key_views(self, steps: Sequence[Step]) -> list[str]:
        """The driver key rule of :func:`driver_keys`, in Spark SQL."""
        key = self.key
        start, end = window(steps)
        last_step = len(steps) - 1
        tracked = " AND ".join(
            f"s.{_ident(c)} <=> l.{_ident(c)}" for c in self.spec.tracked
        )
        same = " AND ".join(f"n.{_ident(c)} <=> p.{_ident(c)}" for c in self.compared)
        read = ", ".join(f"n.{_ident(c)} AS {_ident(c)}" for c in self.compared)
        lower = "" if start is None else f"{{c}} > {_micros(start)} AND "
        bound = f"{lower}{{c}} <= {_micros(end)}"
        return [
            f"CREATE OR REPLACE TEMPORARY VIEW {_ident(LAST)} AS "
            f"SELECT * FROM (SELECT c.*, ROW_NUMBER() OVER (PARTITION BY c.{key} "
            f"ORDER BY c.{_ident(VALID_FROM)} DESC) AS _scd2_rn FROM {_ident(CUR)} c) "
            "WHERE _scd2_rn = 1",
            f"CREATE OR REPLACE TEMPORARY VIEW {_ident(FIRST_KEYS)} AS "
            f"SELECT COALESCE(s.{key}, l.{key}) AS {key} "
            f"FROM (SELECT * FROM {_ident(SNAP)} WHERE {_ident(STEP)} = 0) s "
            f"FULL OUTER JOIN {_ident(LAST)} l ON s.{key} = l.{key} "
            f"WHERE (s.{key} IS NULL AND l.{_ident(VALID_TO)} IS NULL) "
            f"OR (s.{key} IS NOT NULL AND (l.{key} IS NULL "
            f"OR l.{_ident(VALID_TO)} IS NOT NULL OR NOT ({tracked})))",
            f"CREATE OR REPLACE TEMPORARY VIEW {_ident(DELTAS)} AS "
            f"SELECT COALESCE(n.{_ident(STEP)}, p.{_ident(STEP)} + 1) "
            f"AS {_ident(STEP)}, COALESCE(n.{key}, p.{key}) AS {key}, "
            f"n.{key} IS NOT NULL AS {_ident(PRESENT)}, {read} "
            f"FROM (SELECT * FROM {_ident(SNAP)} WHERE {_ident(STEP)} > 0) n "
            f"FULL OUTER JOIN (SELECT * FROM {_ident(SNAP)} "
            f"WHERE {_ident(STEP)} < {last_step}) p "
            f"ON n.{key} = p.{key} AND n.{_ident(STEP)} = p.{_ident(STEP)} + 1 "
            f"WHERE n.{key} IS NULL OR p.{key} IS NULL OR NOT ({same})",
            f"CREATE OR REPLACE TEMPORARY VIEW {_ident(BOUNDARY_KEYS)} AS "
            f"SELECT DISTINCT {key} FROM {_ident(CUR)} "
            f"WHERE ({bound.format(c=_ident(VALID_FROM))}) "
            f"OR ({bound.format(c=_ident(VALID_TO))})",
            f"CREATE OR REPLACE TEMPORARY VIEW {_ident(KEYS)} AS "
            f"SELECT {key} FROM {_ident(FIRST_KEYS)} "
            f"UNION SELECT {key} FROM {_ident(DELTAS)} "
            f"UNION SELECT {key} FROM {_ident(BOUNDARY_KEYS)}",
        ]

    # -- what the driver collects -------------------------------------------

    def key_counts(self) -> str:
        return (
            f"SELECT (SELECT COUNT(*) FROM {_ident(FIRST_KEYS)}) AS first_keys, "
            f"(SELECT COUNT(DISTINCT {self.key}) FROM {_ident(DELTAS)}) AS delta_keys, "
            f"(SELECT COUNT(*) FROM {_ident(BOUNDARY_KEYS)}) AS boundary_keys, "
            f"(SELECT COUNT(*) FROM {_ident(KEYS)}) AS driver_keys"
        )

    def collect_versions(self) -> str:
        return (
            f"SELECT {self._select(self.columns, 'c')} FROM {_ident(CUR)} c "
            f"JOIN {_ident(KEYS)} k ON c.{self.key} = k.{self.key}"
        )

    def collect_first(self) -> str:
        return (
            f"SELECT {self._select(self.read, 's')} FROM {_ident(SNAP)} s "
            f"JOIN {_ident(KEYS)} k ON s.{self.key} = k.{self.key} "
            f"WHERE s.{_ident(STEP)} = 0"
        )

    def collect_deltas(self) -> str:
        cols = [(STEP, "INT"), (self.spec.key, "STRING"), (PRESENT, "BOOLEAN")]
        cols += [(c, self.read_types[c]) for c in self.compared]
        return f"SELECT {self._select(cols)} FROM {_ident(DELTAS)}"

    # -- writes -------------------------------------------------------------

    def merge(self) -> str:
        names = [n for n, _t in self.columns]
        sets = ", ".join(f"t.{_ident(n)} = s.{_ident(n)}" for n in names)
        cols = ", ".join(_ident(n) for n in names)
        vals = ", ".join(f"s.{_ident(n)}" for n in names)
        return (
            f"MERGE INTO {self.target} AS t USING {_ident(WRITE)} AS s "
            f"ON t.{self.key} = s.{self.key} "
            f"AND t.{_ident(VALID_FROM)} = s.{_ident(VALID_FROM)} "
            f"WHEN MATCHED AND s.{_ident(OP)} = '{DELETE}' THEN DELETE "
            f"WHEN MATCHED THEN UPDATE SET {sets} "
            f"WHEN NOT MATCHED AND s.{_ident(OP)} = '{UPSERT}' "
            f"THEN INSERT ({cols}) VALUES ({vals})"
        )

    def rebuild(self) -> list[str]:
        cols = ", ".join(_ident(n) for n, _t in self.columns)
        return [
            "CREATE NAMESPACE IF NOT EXISTS silver",
            f"CREATE OR REPLACE TABLE {self.target} USING iceberg "
            f"LOCATION '{self.location}' TBLPROPERTIES ({self._properties()}) "
            f"AS SELECT {cols} FROM {_ident(WRITE)}",
        ]

    def audit_merge(self) -> str:
        audit = f"{AUDIT_SCHEMA}.{_ident(AUDIT_TABLE)}"
        on = " AND ".join(
            f"t.{c} = s.{c}"
            for c in ("source_id", "dataset", "execution_id", "outcome")
        )
        return (
            f"MERGE INTO {audit} AS t USING {_ident(AUDIT_ROWS)} AS s ON {on} "
            "WHEN MATCHED THEN UPDATE SET t.run_label = s.run_label, "
            "t.keys_rewritten = s.keys_rewritten, t.recorded_at = s.recorded_at "
            "WHEN NOT MATCHED THEN INSERT *"
        )


def require_run_label(label: str) -> str:
    if _RUN_LABEL.fullmatch(label) is None:
        msg = "run label must be letters, digits, '.', '_' or '-'"
        raise Scd2WriteError(msg)
    return label

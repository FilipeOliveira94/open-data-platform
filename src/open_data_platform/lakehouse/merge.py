"""Guarded ``MERGE`` for Iceberg tables keyed by a primary key (ODP-46).

One statement upserts the rows of a source view into a target table:

- a source row whose key is not in the target is inserted;
- a source row whose key is in the target replaces it only when its guard
  tuple is greater than the target's, compared left to right. An equal or
  lower guard is a duplicate or a stale event and changes nothing, so the
  same statement run twice gives the same table;
- with ``delete_unmatched``, target rows whose key is not in the source are
  deleted in the same commit.

The CDC stream sink uses it with the event position as the guard. Batch
Silver (ODP-133) uses it with the whole order its rebuild ranks rows by, so
a merge keeps the same row per key that a rebuild would pick.

The statement names tables, a view and columns only. Rows reach it through
the source view, never as literals (AGENTS.md section 8). A plain guard
column must be non-null on both sides: a null comparison is not true, so the
row would never be replaced. A ``GuardColumn`` with ``nulls_low`` orders a
NULL below every value instead, as ``ORDER BY ... DESC`` does in Spark.
"""

from __future__ import annotations

import re
from collections.abc import Sequence
from dataclasses import dataclass

_TABLE_RE = re.compile(r"^[a-z][a-z0-9_]*\.[a-z][a-z0-9_]*$")
_NAME_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_CAST_RE = re.compile(r"^[A-Z]+(\([0-9]+(,[0-9]+)?\))?$")


class MergeError(ValueError):
    """A ``MERGE`` that cannot be rendered. The message names the argument."""


@dataclass(frozen=True, slots=True)
class GuardColumn:
    """One guard column, compared after an optional ``CAST``.

    ``nulls_low``: a NULL is lower than any value, and two NULLs are equal.
    ``ascending``: the lower value wins, as in a survivor order that keeps
    the first row (ODP-149: the first export date, the first record).
    """

    name: str
    cast: str | None = None
    nulls_low: bool = False
    ascending: bool = False


def render_guarded_merge_sql(
    *,
    target: str,
    source_view: str,
    keys: Sequence[str],
    guard: Sequence[str | GuardColumn],
    delete_unmatched: bool = False,
) -> str:
    """Spark SQL ``MERGE`` of ``source_view`` into ``target``.

    ``target`` is ``namespace.table``. ``source_view`` must have the target's
    columns: matched rows take every source column (``UPDATE SET *``).
    ``keys`` must identify at most one source row each; the caller reduces
    the source to one row per key first.
    """
    table = _table(target)
    view = _name("source_view", source_view)
    if not keys:
        msg = "keys must name at least one column"
        raise MergeError(msg)
    if not guard:
        msg = "guard must name at least one column"
        raise MergeError(msg)
    key_names = [_name("key", key) for key in keys]
    guard_names = [column.name for column in _guard_columns(guard)]
    overlap = sorted(set(key_names) & set(guard_names))
    if overlap:
        msg = f"guard repeats key columns: {', '.join(overlap)}"
        raise MergeError(msg)
    match = " AND ".join(f"t.`{key}` = s.`{key}`" for key in key_names)
    lines = [
        f"MERGE INTO {table} AS t",
        f"USING `{view}` AS s",
        f"ON {match}",
        f"WHEN MATCHED AND ({guard_greater(guard)}) THEN UPDATE SET *",
        "WHEN NOT MATCHED THEN INSERT *",
    ]
    if delete_unmatched:
        lines.append("WHEN NOT MATCHED BY SOURCE THEN DELETE")
    return "\n".join(lines)


def guard_greater(
    guard: Sequence[str | GuardColumn], source: str = "s", target: str = "t"
) -> str:
    """``source`` guard tuple greater than ``target``'s, compared left to right.

    ``(a, b)`` gives ``s.a > t.a OR (s.a = t.a AND s.b > t.b)``. A
    ``nulls_low`` column compares with ``IS NOT DISTINCT FROM`` for equality
    and counts a value above a NULL as greater.
    """
    columns = _guard_columns(guard)
    terms: list[str] = []
    for index, column in enumerate(columns):
        equal = [_equal(prior, source, target) for prior in columns[:index]]
        terms.append(" AND ".join([*equal, _greater(column, source, target)]))
    if len(terms) == 1:
        return terms[0]
    return " OR ".join(f"({term})" for term in terms)


def _guard_columns(guard: Sequence[str | GuardColumn]) -> list[GuardColumn]:
    if not guard:
        msg = "guard must name at least one column"
        raise MergeError(msg)
    columns: list[GuardColumn] = []
    for item in guard:
        column = GuardColumn(item) if isinstance(item, str) else item
        _name("guard", column.name)
        if column.cast is not None and _CAST_RE.fullmatch(column.cast) is None:
            msg = f"guard cast is not a plain type: {column.cast!r}"
            raise MergeError(msg)
        columns.append(column)
    return columns


def _ref(column: GuardColumn, alias: str) -> str:
    ref = f"{alias}.`{column.name}`"
    return ref if column.cast is None else f"CAST({ref} AS {column.cast})"


def _equal(column: GuardColumn, source: str, target: str) -> str:
    operator = "IS NOT DISTINCT FROM" if column.nulls_low else "="
    return f"{_ref(column, source)} {operator} {_ref(column, target)}"


def _greater(column: GuardColumn, source: str, target: str) -> str:
    left, right = _ref(column, source), _ref(column, target)
    operator = "<" if column.ascending else ">"
    if not column.nulls_low:
        return f"{left} {operator} {right}"
    return f"({left} {operator} {right} OR ({left} IS NOT NULL AND {right} IS NULL))"


def _table(value: str) -> str:
    if _TABLE_RE.fullmatch(value) is None:
        msg = f"target must be namespace.table in lower case: {value!r}"
        raise MergeError(msg)
    namespace, name = value.split(".")
    return f"{namespace}.`{name}`"


def _name(label: str, value: str) -> str:
    if _NAME_RE.fullmatch(value) is None:
        msg = f"{label} is not a plain identifier: {value!r}"
        raise MergeError(msg)
    return value

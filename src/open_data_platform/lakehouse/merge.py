"""Guarded ``MERGE`` for Iceberg tables keyed by a primary key (ODP-46).

One statement upserts the rows of a source view into a target table:

- a source row whose key is not in the target is inserted;
- a source row whose key is in the target replaces it only when its guard
  tuple is greater than the target's, compared left to right. An equal or
  lower guard is a duplicate or a stale event and changes nothing, so the
  same statement run twice gives the same table;
- with ``delete_unmatched``, target rows whose key is not in the source are
  deleted in the same commit.

The CDC stream sink uses it with the event position as the guard. The batch
Silver path can use it with ``updated_at`` (ODP-133).

The statement names tables, a view and columns only. Rows reach it through
the source view, never as literals (AGENTS.md section 8). The guard columns
must be non-null on both sides: a null comparison is not true, so the row
would never be replaced.
"""

from __future__ import annotations

import re
from collections.abc import Sequence

_TABLE_RE = re.compile(r"^[a-z][a-z0-9_]*\.[a-z][a-z0-9_]*$")
_NAME_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


class MergeError(ValueError):
    """A ``MERGE`` that cannot be rendered. The message names the argument."""


def render_guarded_merge_sql(
    *,
    target: str,
    source_view: str,
    keys: Sequence[str],
    guard: Sequence[str],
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
    guard_names = [_name("guard", name) for name in guard]
    overlap = sorted(set(key_names) & set(guard_names))
    if overlap:
        msg = f"guard repeats key columns: {', '.join(overlap)}"
        raise MergeError(msg)
    match = " AND ".join(f"t.`{key}` = s.`{key}`" for key in key_names)
    lines = [
        f"MERGE INTO {table} AS t",
        f"USING `{view}` AS s",
        f"ON {match}",
        f"WHEN MATCHED AND ({guard_greater(guard_names)}) THEN UPDATE SET *",
        "WHEN NOT MATCHED THEN INSERT *",
    ]
    if delete_unmatched:
        lines.append("WHEN NOT MATCHED BY SOURCE THEN DELETE")
    return "\n".join(lines)


def guard_greater(guard: Sequence[str], source: str = "s", target: str = "t") -> str:
    """``source`` guard tuple greater than ``target``'s, compared left to right.

    ``(a, b)`` gives ``s.a > t.a OR (s.a = t.a AND s.b > t.b)``.
    """
    names = [_name("guard", name) for name in guard]
    if not names:
        msg = "guard must name at least one column"
        raise MergeError(msg)
    terms: list[str] = []
    for index, name in enumerate(names):
        equal = [f"{source}.`{prior}` = {target}.`{prior}`" for prior in names[:index]]
        terms.append(" AND ".join([*equal, f"{source}.`{name}` > {target}.`{name}`"]))
    if len(terms) == 1:
        return terms[0]
    return " OR ".join(f"({term})" for term in terms)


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

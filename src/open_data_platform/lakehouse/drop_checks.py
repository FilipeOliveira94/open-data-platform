"""Silver checks of drop tables, one applied batch at a time (ODP-149).

Each check is one Trino statement whose expected value is ``ok``. It reads
the batch's Bronze objects (their ``dt`` partitions) and the part of Silver
the batch touched, never the rest of Bronze history:

- append: in the batch's event-day partitions, Silver has one row per key,
  and every present batch key is there once. A key whose row sits on
  another event day is not seen; ``full_key_check`` reads the whole table
  and finds it (the stated limit).
- change: each batch key is in Silver at most once; it is there unless a
  tombstone at or after its batch ``updated_at`` deleted it; its Silver
  ``updated_at`` is not older than the batch's; and no Silver row is at or
  before a tombstone of its key.
- snapshot: Silver rows = distinct Silver keys = distinct present keys of
  the latest execution in force.

Plus the quality-count check every Silver table has. A Silver key is
compared as text with the Bronze text. The statements name tables,
columns, object paths and dates only.
"""

from __future__ import annotations

from collections.abc import Sequence
from typing import TYPE_CHECKING

from open_data_platform.contracts.temporal import (
    DATE_PATTERN,
    TIMESTAMP_PATTERNS,
    TimestampStyle,
)
from open_data_platform.lakehouse.bronze import bronze_table_name
from open_data_platform.lakehouse.reconciliation import (
    ReconciliationError,
    _one_line,
    _qualified,
    _text,
    silver_quality_checks,
)
from open_data_platform.lakehouse.silver.common import (
    SilverError,
    _field_by_name,
    partition_key_names,
    silver_table_name,
)
from open_data_platform.lakehouse.silver.drops import (
    APPEND,
    CHANGE,
    DELETES_DATASET,
    EVENT_DAY_COLUMN,
    LOCAL_OFFSET,
    SNAPSHOT,
    UPDATED_AT,
    object_execution,
    require_drop_policy,
)

if TYPE_CHECKING:
    from open_data_platform.contracts.model import DataContract
    from open_data_platform.lakehouse.silver.common import DedupPolicy

# The text landing and Silver accept, so a check reads a value as Silver does.
_OFFSET_TIMESTAMP = TIMESTAMP_PATTERNS[TimestampStyle.OFFSET_REQUIRED]


def drop_batch_checks(
    contract: DataContract,
    policy: DedupPolicy,
    object_keys: Sequence[str],
    *,
    latest_key: str | None = None,
    in_force: Sequence[str] = (),
) -> tuple[tuple[str, str], ...]:
    """Checks of the batch ``object_keys`` (objects in force) of one table.

    ``latest_key`` is the snapshot's latest execution in force; a snapshot
    without one checks the quality counts only. ``in_force`` are the
    executions in force: no Silver row of a change or append table may come
    from another one, which a superseded row left behind would.
    """
    try:
        rules = require_drop_policy(contract, policy)
    except SilverError as exc:
        raise ReconciliationError(str(exc)) from exc
    quality = silver_quality_checks(contract, policy)[0]
    pattern = contract.update_pattern
    if pattern == SNAPSHOT:
        if latest_key is None:
            return (quality,)
        latest = object_execution(contract, latest_key)[1]
        return (
            ("ok", _snapshot_sql(contract, policy, latest_key)),
            ("ok", _out_of_force_sql(contract, (latest,))),
            quality,
        )
    if pattern not in (APPEND, CHANGE):
        msg = f"unsupported update_pattern: {pattern!r}"
        raise ReconciliationError(msg)
    checks: list[tuple[str, str]] = []
    if object_keys and pattern == APPEND:
        checks.append(("ok", _append_sql(contract, policy, object_keys)))
    if object_keys and pattern == CHANGE:
        checks.append(
            ("ok", _change_sql(contract, policy, object_keys, rules.tombstones))
        )
    if in_force:
        checks.append(("ok", _out_of_force_sql(contract, in_force)))
    return (*checks, quality)


def _out_of_force_sql(contract: DataContract, executions: Sequence[str]) -> str:
    """Trino: ``ok`` when every Silver row comes from ``executions``."""
    label = f"{contract.source_id}.{contract.dataset}"
    listed = ", ".join(_text(e) for e in sorted(set(executions)))
    return _one_line(
        "SELECT CASE WHEN stale = 0 THEN 'ok' "
        f"ELSE 'mismatch {label} rows_out_of_force=' || CAST(stale AS varchar) END "
        f"FROM (SELECT COUNT(*) AS stale FROM {_silver(contract)} "
        f"WHERE execution_id NOT IN ({listed}))"
    )


def _ident(name: str) -> str:
    """A quoted Trino identifier: drop columns include reserved words (``table``)."""
    return '"' + name.replace('"', '""') + '"'


def full_key_check(contract: DataContract, policy: DedupPolicy) -> str:
    """Trino: ``ok`` when the whole Silver table has one row per key."""
    keys = [_ident(name) for name in partition_key_names(contract, policy)]
    silver = _silver(contract)
    label = f"{contract.source_id}.{contract.dataset}"
    return _one_line(
        "SELECT CASE WHEN silver_rows = silver_keys THEN 'ok' "
        f"ELSE 'mismatch {label} silver_rows=' || CAST(silver_rows AS varchar) "
        "|| ' silver_keys=' || CAST(silver_keys AS varchar) END FROM (SELECT "
        f"(SELECT COUNT(*) FROM {silver}) AS silver_rows, "
        f"(SELECT COUNT(*) FROM (SELECT DISTINCT {', '.join(keys)} FROM {silver}))"
        " AS silver_keys)"
    )


def _silver(contract: DataContract, dataset: str | None = None) -> str:
    return _qualified(
        "silver", silver_table_name(contract.source_id, dataset or contract.dataset)
    )


def _bronze(contract: DataContract) -> str:
    return _qualified("bronze", bronze_table_name(contract.source_id, contract.dataset))


def _in_objects(contract: DataContract, object_keys: Sequence[str]) -> str:
    """``dt IN (…) AND raw_object_key IN (…)`` for objects of this table."""
    dates = sorted({object_execution(contract, key)[0] for key in object_keys})
    keys = sorted(set(object_keys))
    return (
        f"dt IN ({', '.join(_text(value) for value in dates)}) "
        f"AND raw_object_key IN ({', '.join(_text(key) for key in keys)})"
    )


def _key_text(names: Sequence[str], alias: str | None = None) -> str:
    prefix = "" if alias is None else f"{alias}."
    return ", ".join(f"CAST({prefix}{name} AS varchar) AS {name}" for name in names)


def _present(names: Sequence[str]) -> str:
    return " AND ".join(f"{name} IS NOT NULL" for name in names)


def _join(names: Sequence[str], left: str, right: str) -> str:
    return " AND ".join(f"{left}.{name} = {right}.{name}" for name in names)


def _timestamp(column: str) -> str:
    """Trino: the Bronze text as an instant, NULL without an offset."""
    return (
        f"CASE WHEN regexp_like({column}, '{_OFFSET_TIMESTAMP}') "
        f"THEN try(from_iso8601_timestamp({column})) END"
    )


def _event_day(contract: DataContract, column: str) -> str:
    """Trino: the local business day of a Bronze event column's text."""
    quoted = _ident(column)
    if _field_by_name(contract, column).field_type == "timestamp":
        return f"CAST(at_timezone({_timestamp(quoted)}, '{LOCAL_OFFSET}') AS date)"
    return (
        f"CASE WHEN regexp_like({quoted}, '{DATE_PATTERN}') "
        f"THEN try(CAST({quoted} AS date)) END"
    )


def _append_sql(
    contract: DataContract, policy: DedupPolicy, object_keys: Sequence[str]
) -> str:
    rules = require_drop_policy(contract, policy)
    if rules.event_column is None:
        msg = f"{contract.source_id}.{contract.dataset}: append needs an event column"
        raise ReconciliationError(msg)
    names = [_ident(name) for name in partition_key_names(contract, policy)]
    key_list = ", ".join(names)
    day = _ident(EVENT_DAY_COLUMN)
    label = f"{contract.source_id}.{contract.dataset}"
    silver = _silver(contract)
    return _one_line(
        f"WITH batch AS (SELECT DISTINCT {key_list}, "
        f"{_event_day(contract, rules.event_column)} AS day "
        f"FROM {_bronze(contract)} WHERE {_in_objects(contract, object_keys)} "
        f"AND {_present(names)}), "
        "days AS (SELECT DISTINCT day FROM batch), "
        f"scoped AS (SELECT {_key_text(names, 's')} FROM {silver} s "
        f"JOIN days d ON s.{day} = d.day "
        f"UNION ALL SELECT {_key_text(names, 's')} FROM {silver} s "
        f"WHERE s.{day} IS NULL AND EXISTS (SELECT 1 FROM days WHERE day IS NULL)), "
        f"batch_keys AS (SELECT DISTINCT {key_list} FROM batch) "
        "SELECT CASE WHEN silver_rows = silver_keys AND batch_found = batch_count "
        f"THEN 'ok' ELSE 'mismatch {label} silver_rows=' "
        "|| CAST(silver_rows AS varchar) || ' silver_keys=' "
        "|| CAST(silver_keys AS varchar) || ' batch_keys=' "
        "|| CAST(batch_count AS varchar) || ' batch_found=' "
        "|| CAST(batch_found AS varchar) END FROM (SELECT "
        "(SELECT COUNT(*) FROM scoped) AS silver_rows, "
        "(SELECT COUNT(*) FROM (SELECT DISTINCT * FROM scoped)) AS silver_keys, "
        "(SELECT COUNT(*) FROM batch_keys) AS batch_count, "
        "(SELECT COUNT(*) FROM (SELECT DISTINCT b.* FROM batch_keys b "
        f"JOIN scoped s ON {_join(names, 'b', 's')})) AS batch_found)"
    )


def _change_sql(
    contract: DataContract,
    policy: DedupPolicy,
    object_keys: Sequence[str],
    tombstones: bool,
) -> str:
    names = [_ident(name) for name in partition_key_names(contract, policy)]
    key_list = ", ".join(names)
    updated = _ident(UPDATED_AT)
    label = f"{contract.source_id}.{contract.dataset}"
    silver = _silver(contract)
    ctes = [
        f"batch AS (SELECT {key_list}, max({_timestamp(updated)}) AS updated "
        f"FROM {_bronze(contract)} WHERE {_in_objects(contract, object_keys)} "
        f"AND {_present(names)} GROUP BY {key_list})",
        f"now AS (SELECT {_key_text(names, 's')}, s.{updated} AS updated "
        f"FROM {silver} s WHERE EXISTS (SELECT 1 FROM batch b WHERE "
        + " AND ".join(f"CAST(s.{n} AS varchar) = b.{n}" for n in names)
        + "))",
    ]
    missing_tomb = ""
    undeleted = "0"
    if tombstones:
        key = names[0]
        ctes.append(
            "tomb AS (SELECT record_id AS k, max(deleted_at) AS deleted_at "
            f"FROM {_silver(contract, DELETES_DATASET)} "
            f"WHERE table_name = {_text(contract.dataset)} "
            "AND record_id IS NOT NULL AND deleted_at IS NOT NULL "
            "GROUP BY record_id)"
        )
        missing_tomb = (
            " AND NOT EXISTS (SELECT 1 FROM tomb t WHERE t.k = b."
            f"{key} AND (b.updated IS NULL OR b.updated <= t.deleted_at))"
        )
        undeleted = (
            f"(SELECT COUNT(*) FROM {silver} s JOIN tomb t "
            f"ON CAST(s.{key} AS varchar) = t.k "
            f"WHERE s.{updated} IS NULL OR s.{updated} <= t.deleted_at)"
        )
    return _one_line(
        "WITH "
        + ", ".join(ctes)
        + " SELECT CASE WHEN duplicated = 0 AND missing = 0 AND older = 0 "
        f"AND undeleted = 0 THEN 'ok' ELSE 'mismatch {label} duplicated=' "
        "|| CAST(duplicated AS varchar) || ' missing=' || CAST(missing AS varchar) "
        "|| ' older=' || CAST(older AS varchar) || ' undeleted=' "
        "|| CAST(undeleted AS varchar) END FROM (SELECT "
        f"(SELECT COUNT(*) FROM (SELECT {key_list} FROM now GROUP BY {key_list} "
        "HAVING COUNT(*) > 1)) AS duplicated, "
        "(SELECT COUNT(*) FROM batch b WHERE NOT EXISTS (SELECT 1 FROM now n "
        f"WHERE {_join(names, 'n', 'b')}){missing_tomb}) AS missing, "
        f"(SELECT COUNT(*) FROM batch b JOIN now n ON {_join(names, 'b', 'n')} "
        "WHERE b.updated > n.updated OR (b.updated IS NOT NULL "
        "AND n.updated IS NULL)) AS older, "
        f"{undeleted} AS undeleted)"
    )


def _snapshot_sql(contract: DataContract, policy: DedupPolicy, latest_key: str) -> str:
    names = [_ident(name) for name in partition_key_names(contract, policy)]
    key_list = ", ".join(names)
    label = f"{contract.source_id}.{contract.dataset}"
    silver = _silver(contract)
    return _one_line(
        "SELECT CASE WHEN silver_rows = silver_keys AND silver_keys = batch_keys "
        f"THEN 'ok' ELSE 'mismatch {label} silver_rows=' "
        "|| CAST(silver_rows AS varchar) || ' silver_keys=' "
        "|| CAST(silver_keys AS varchar) || ' execution_keys=' "
        "|| CAST(batch_keys AS varchar) END FROM (SELECT "
        f"(SELECT COUNT(*) FROM {silver}) AS silver_rows, "
        f"(SELECT COUNT(*) FROM (SELECT DISTINCT {key_list} FROM {silver}))"
        " AS silver_keys, "
        f"(SELECT COUNT(*) FROM (SELECT DISTINCT {key_list} FROM {_bronze(contract)} "
        f"WHERE {_in_objects(contract, (latest_key,))} AND {_present(names)}))"
        " AS batch_keys)"
    )

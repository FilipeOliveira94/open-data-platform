"""Silver for tables that land as daily export drops (ODP-149).

A drop source (the BioGuardia exports) delivers one execution per export
date and version, ``<date>-v<N>``; Bronze keeps each as its own ``(dt,
execution_id)`` partition and one raw object per table (ODP-95). Version 2
of a date supersedes the whole version 1 drop. ``silver.drop_plan`` decides
which objects a refresh applies; this module renders the Spark SQL of one
table, always from an explicit list of Bronze objects (``SilverBatch``).

Rules per contract ``update_pattern``:

- ``snapshot``: Silver is the latest execution in force by export date and
  version. The merge inserts new keys, updates a key whose payload or
  quarantine columns changed, and deletes a key the execution does not hold.
  One survivor per key: the first record of the file.
- ``incremental_window`` (change): one row per key, the latest
  ``updated_at``; a tie goes to the later export date, then the higher
  version, then the first record. With ``tombstones``, the source's
  ``deleted_records`` remove a key whose ``updated_at`` is at or before its
  ``deleted_at``, and a row at or before a tombstone is never inserted. A
  superseding batch reverts each key whose Silver row came from the
  superseded execution, or that a dropped version-1 tombstone deleted, to
  its latest row among the executions still in force (or removes it).
- ``append_only``: one row per key; the first export date wins, a higher
  version of the same date replaces it, then the first record. Partitioned
  by ``_event_day``, and the merge joins on the key and ``_event_day``, so it
  reads only the batch's day partitions. A superseding batch removes the
  superseded execution's rows that version 2 does not have.

Every table carries ``_export_version``; append and change tables carry
``_event_day``, the agency's local (``-03:00``) business day of the event.
Timestamps need an explicit offset (``TimestampStyle.OFFSET_REQUIRED``).

Each write is one Iceberg commit to the Silver table (a ``MERGE``, or a
``CREATE OR REPLACE`` for a rebuild). Before it, the script records the
event days the write can change in ``silver_audit.changed_days``: a
superset, so a retry after a committed write never loses a day. After it,
the quality counts of the batch rows, as every Silver script does.

The statements name tables, columns, object paths, dates, execution ids
and the run label. No row value is rendered (AGENTS.md section 8).
"""

from __future__ import annotations

import re
from collections.abc import Sequence
from typing import TYPE_CHECKING

from open_data_platform.lakehouse.bronze import (
    BronzeParseError,
    bronze_table_name,
    raw_key_partition,
)
from open_data_platform.lakehouse.merge import GuardColumn, guard_greater
from open_data_platform.lakehouse.silver.common import (
    AUDIT_SCHEMA,
    DropRules,
    OutputColumn,
    SilverBatch,
    SilverError,
    TimestampStyle,
    _cast_flag,
    _field_by_name,
    _literal,
    _primary_key_filter,
    _quality_counts_sql,
    _quote_ident,
    _require_segment,
    _table_properties_sql,
    contract_timestamp_sql,
    date_sql,
    partition_key_names,
    require_bucket_name,
    require_run_label,
    resolve_output_columns,
    silver_table_name,
)
from open_data_platform.lakehouse.write_mode import WriteMode

if TYPE_CHECKING:
    from open_data_platform.contracts.model import DataContract
    from open_data_platform.lakehouse.silver.common import DedupPolicy

SNAPSHOT = "snapshot"
CHANGE = "incremental_window"
APPEND = "append_only"
DROP_PATTERNS = frozenset({SNAPSHOT, CHANGE, APPEND})

EXPORT_VERSION_COLUMN = "_export_version"
EVENT_DAY_COLUMN = "_event_day"
# The agency's fixed local offset (no daylight saving since 2019).
LOCAL_OFFSET = "-03:00"
UPDATED_AT = "updated_at"
DELETES_DATASET = "deleted_records"
MANIFEST_DATASET = "export_manifest"

# Merge-on-read for every write kind (the acceptance; compaction is ODP-60).
MERGE_ON_READ: tuple[tuple[str, str], ...] = (
    ("write.delete.mode", "merge-on-read"),
    ("write.merge.mode", "merge-on-read"),
    ("write.update.mode", "merge-on-read"),
)

# Event days each refresh may have changed, per Silver table, for
# incremental Gold (ODP-103). ``scope`` is ``table`` (a snapshot or a
# rebuild: the whole table, ``event_day`` NULL) or ``day``; a ``day`` row
# with a NULL ``event_day`` names rows whose event time did not parse.
CHANGED_DAYS_TABLE = "changed_days"
CHANGED_DAYS_COLUMNS: tuple[tuple[str, str], ...] = (
    ("run_label", "STRING"),
    ("source_id", "STRING"),
    ("dataset", "STRING"),
    ("scope", "STRING"),
    ("event_day", "DATE"),
    ("recorded_at", "TIMESTAMP"),
)
SCOPE_TABLE = "table"
SCOPE_DAY = "day"

OP_COLUMN = "_silver_op"
DELETED_AT_COLUMN = "_silver_deleted_at"
OP_UPSERT = "upsert"
OP_REVERT = "revert"
OP_DROP = "drop"
OP_TOMBSTONE = "tombstone"

_KEY_TYPES = frozenset({"string", "integer", "date"})
_EXECUTION_RE = re.compile(r"^(?P<dt>\d{4}-\d{2}-\d{2})-v(?P<version>[1-9][0-9]*)$")

_TYPED = "drop_typed"
_RANKED = "drop_ranked"
_TOMBSTONES = "drop_tombstones"
_UPSERTS = "drop_upserts"
_REVERT_KEYS = "drop_revert_keys"
_FALLBACK_TYPED = "drop_fallback_typed"
_FALLBACK = "drop_fallback"
_SOURCE = "drop_source"


def export_version(execution_id: str) -> int:
    """The version of an execution id ``<date>-v<N>``."""
    match = _EXECUTION_RE.fullmatch(execution_id)
    if match is None:
        msg = f"execution id is not <date>-v<N>: {execution_id!r}"
        raise SilverError(msg)
    return int(match["version"])


def object_execution(contract: DataContract, key: str) -> tuple[str, str]:
    """``(dt, execution_id)`` of a raw object of this dataset, both checked."""
    return key_execution(contract.source_id, contract.dataset, key)


def key_execution(source_id: str, dataset: str, key: str) -> tuple[str, str]:
    """``(dt, execution_id)`` of a raw object key of one dataset, both checked."""
    context = f"{source_id}.{dataset}"
    try:
        dt, execution_id = raw_key_partition(key, source_id, dataset)
    except BronzeParseError as exc:
        raise SilverError(f"{context}: {exc}") from exc
    match = _EXECUTION_RE.fullmatch(execution_id)
    if match is None or match["dt"] != dt:
        msg = f"{context}: {key}: execution id does not match its dt"
        raise SilverError(msg)
    return dt, execution_id


def drop_rules(policy: DedupPolicy) -> DropRules:
    """The policy's ``DropRules``; fails for a policy without them."""
    if policy.drop is None:
        msg = "policy has no drop rules"
        raise SilverError(msg)
    return policy.drop


def drop_output_columns(
    contract: DataContract, policy: DedupPolicy
) -> tuple[OutputColumn, ...]:
    """Silver columns: the contract's, ``_export_version``, ``_event_day``."""
    rules = drop_rules(policy)
    columns = list(resolve_output_columns(contract, policy))
    columns.append(
        OutputColumn(
            name=EXPORT_VERSION_COLUMN,
            iceberg_type="BIGINT",
            select_sql=(
                "CAST(regexp_extract(`execution_id`, '-v([0-9]+)$', 1) AS BIGINT)"
            ),
        )
    )
    if rules.event_column is not None:
        columns.append(
            OutputColumn(
                name=EVENT_DAY_COLUMN,
                iceberg_type="DATE",
                select_sql=event_day_sql(contract, rules.event_column),
            )
        )
    return tuple(columns)


def event_day_sql(contract: DataContract, column: str) -> str:
    """The local business day of an event column, over the Bronze text.

    A timestamp is parsed with its offset and shifted to ``-03:00``; a date
    is the date. A value that does not parse gives NULL.
    """
    field_def = _field_by_name(contract, column)
    quoted = _quote_ident(column)
    if field_def.field_type == "timestamp":
        parsed = contract_timestamp_sql(quoted, TimestampStyle.OFFSET_REQUIRED)
        return f"CAST(from_utc_timestamp({parsed}, '{LOCAL_OFFSET}') AS DATE)"
    if field_def.field_type == "date":
        return date_sql(quoted)
    msg = (
        f"{contract.source_id}.{contract.dataset}: event column {column!r} "
        f"has type {field_def.field_type!r}, not timestamp or date"
    )
    raise SilverError(msg)


def survivor_guard(contract: DataContract) -> tuple[GuardColumn, ...]:
    """The survivor order of a drop table, first column first.

    The ``ROW_NUMBER`` that picks a batch's survivor and the guard of the
    ``MERGE`` use this same order, so a merge keeps the row a rebuild over
    the same Bronze rows keeps.
    """
    tail = (
        GuardColumn("raw_object_key", ascending=True),
        GuardColumn("record_index", cast="BIGINT", ascending=True),
    )
    pattern = contract.update_pattern
    if pattern == CHANGE:
        return (
            GuardColumn(UPDATED_AT, nulls_low=True),
            GuardColumn("dt"),
            GuardColumn(EXPORT_VERSION_COLUMN),
            *tail,
        )
    if pattern == APPEND:
        return (
            GuardColumn("dt", ascending=True),
            GuardColumn(EXPORT_VERSION_COLUMN),
            *tail,
        )
    return tail


def order_by_sql(contract: DataContract) -> str:
    """``ORDER BY`` text of the survivor order; a NULL always sorts last."""
    parts: list[str] = []
    for column in survivor_guard(contract):
        ref = _quote_ident(column.name)
        if column.cast is not None:
            ref = f"CAST({ref} AS {column.cast})"
        direction = "ASC" if column.ascending else "DESC"
        parts.append(f"{ref} {direction} NULLS LAST")
    return ", ".join(parts)


def require_drop_policy(contract: DataContract, policy: DedupPolicy) -> DropRules:
    """Reject a drop policy this module cannot render. Return its rules."""
    context = f"{contract.source_id}.{contract.dataset}"
    rules = drop_rules(policy)
    pattern = contract.update_pattern
    if pattern not in DROP_PATTERNS:
        msg = f"{context}: a drop table cannot have update_pattern {pattern!r}"
        raise SilverError(msg)
    if policy.write_mode is not WriteMode.INCREMENTAL_MERGE:
        msg = f"{context}: a drop table needs write_mode incremental_merge"
        raise SilverError(msg)
    if policy.timestamp_style is not TimestampStyle.OFFSET_REQUIRED:
        msg = f"{context}: a drop table needs timestamp style offset_required"
        raise SilverError(msg)
    if policy.partition_payload_fields:
        msg = f"{context}: a drop table needs a primary key"
        raise SilverError(msg)
    keys = partition_key_names(contract, policy)
    for key in keys:
        kind = _field_by_name(contract, key).field_type
        if kind not in _KEY_TYPES:
            msg = f"{context}: drop table key {key!r} has type {kind!r}"
            raise SilverError(msg)
    if (pattern == SNAPSHOT) != (rules.event_column is None):
        msg = f"{context}: an event column is for append and change tables only"
        raise SilverError(msg)
    if rules.event_column is not None:
        event_day_sql(contract, rules.event_column)
    if pattern == CHANGE:
        field_def = _field_by_name(contract, UPDATED_AT)
        if field_def.field_type != "timestamp":
            msg = f"{context}: a change table needs a timestamp {UPDATED_AT}"
            raise SilverError(msg)
    if rules.tombstones:
        if pattern != CHANGE:
            msg = f"{context}: tombstones apply to change tables only"
            raise SilverError(msg)
        if len(keys) != 1 or _field_by_name(contract, keys[0]).field_type != ("string"):
            msg = f"{context}: tombstones need one string key"
            raise SilverError(msg)
    return rules


def render_drop_sql(
    contract: DataContract,
    warehouse_bucket: str,
    policy: DedupPolicy,
    *,
    run_label: str = "adhoc",
    allow_volume_drop: bool = False,
    batch: SilverBatch | None = None,
) -> str:
    """Spark SQL that writes one drop table's Silver from ``batch``.

    ``batch.replace`` rebuilds the table with one ``CREATE OR REPLACE``;
    otherwise one ``MERGE`` applies the batch. The table must exist for a
    merge.
    """
    context = f"{contract.source_id}.{contract.dataset}"
    if batch is None:
        msg = f"{context}: a drop table is written from an explicit batch"
        raise SilverError(msg)
    rules = require_drop_policy(contract, policy)
    render = _Render(
        contract, policy, rules, require_bucket_name(warehouse_bucket), batch
    )
    render.check()
    return render.sql(require_run_label(run_label), allow_volume_drop=allow_volume_drop)


def render_snapshot_history_sql(
    contract: DataContract,
    policy: DedupPolicy,
    object_keys: Sequence[str],
    *,
    view: str,
) -> tuple[str, str]:
    """Two statements: the typed and ranked rows of several snapshot executions.

    The first creates ``<view>_typed``, Silver's typed select over the Bronze
    rows of ``object_keys``; the second creates ``view``, one survivor per
    execution and key, chosen by Silver's own survivor order, so each
    execution reads as the snapshot Silver would hold for it. For the SCD
    Type 2 writer (ODP-174). Names, paths and execution ids only.
    """
    rules = require_drop_policy(contract, policy)
    if contract.update_pattern != SNAPSHOT:
        msg = f"{contract.source_id}.{contract.dataset}: not a snapshot table"
        raise SilverError(msg)
    if not object_keys:
        msg = f"{contract.source_id}.{contract.dataset}: no Bronze object to read"
        raise SilverError(msg)
    name = _require_segment("view", view)
    for key in object_keys:
        object_execution(contract, key)
    # The typed and ranked pieces name no warehouse path, so no bucket.
    render = _Render(contract, policy, rules, "", SilverBatch(tuple(object_keys)))
    typed = f"{name}_typed"
    first = "\n".join(
        [
            f"CREATE OR REPLACE TEMPORARY VIEW {_quote_ident(typed)} AS",
            *render._typed_select(flags=False),
            *render._from_objects(object_keys),
        ]
    )
    second = "\n".join(render._ranked(name, typed, per=("execution_id",)))
    return first, second.rstrip().removesuffix(";")


class _Render:
    """The statements of one drop table's script."""

    def __init__(
        self,
        contract: DataContract,
        policy: DedupPolicy,
        rules: DropRules,
        bucket: str,
        batch: SilverBatch,
    ) -> None:
        self.contract = contract
        self.policy = policy
        self.rules = rules
        self.bucket = bucket
        self.batch = batch
        self.context = f"{contract.source_id}.{contract.dataset}"
        source_id = _require_segment("source_id", contract.source_id)
        dataset = _require_segment("dataset", contract.dataset)
        self.table = f"silver.{_quote_ident(silver_table_name(source_id, dataset))}"
        self.bronze = f"bronze.{_quote_ident(bronze_table_name(source_id, dataset))}"
        self.deletes = (
            f"silver.{_quote_ident(silver_table_name(source_id, DELETES_DATASET))}"
        )
        self.bronze_deletes = (
            f"bronze.{_quote_ident(bronze_table_name(source_id, DELETES_DATASET))}"
        )
        self.columns = drop_output_columns(contract, policy)
        self.names = tuple(column.name for column in self.columns)
        self.checked = tuple(col for col in self.columns if col.raw_sql is not None)
        self.keys = partition_key_names(contract, policy)
        self.pattern = contract.update_pattern
        self.pk_filter = _primary_key_filter(
            ", ".join(_quote_ident(key) for key in self.keys)
        )

    def check(self) -> None:
        """Validate the batch against the table's change type."""
        batch = self.batch
        objects = [object_execution(self.contract, key) for key in batch.object_keys]
        superseded = [
            object_execution(self.contract, key) for key in batch.superseded_keys
        ]
        for execution in batch.in_force_executions:
            export_version(execution)
        if self.pattern == SNAPSHOT:
            if len(objects) != 1 or superseded:
                msg = f"{self.context}: a snapshot write applies exactly one execution"
                raise SilverError(msg)
        if batch.previous_key is not None:
            if self.pattern != SNAPSHOT:
                msg = f"{self.context}: only a snapshot has a previous execution"
                raise SilverError(msg)
            object_execution(self.contract, batch.previous_key)
        if batch.replace and (superseded or batch.in_force_executions):
            msg = f"{self.context}: a rebuild has no superseded objects"
            raise SilverError(msg)
        if not objects and not superseded:
            msg = f"{self.context}: a drop write names no Bronze object"
            raise SilverError(msg)
        if batch.in_force_executions and not superseded:
            msg = f"{self.context}: in-force executions are for a superseding batch"
            raise SilverError(msg)
        missing = {e for _dt, e in objects} - set(batch.in_force_executions)
        if superseded and missing:
            msg = (
                f"{self.context}: a superseding batch names every execution in "
                f"force; missing {', '.join(sorted(missing))}"
            )
            raise SilverError(msg)

    # -- statement pieces -------------------------------------------------

    def _typed_select(self, *, flags: bool) -> list[str]:
        items = [
            f"  {col.select_sql} AS {_quote_ident(col.name)}" for col in self.columns
        ]
        if flags:
            items.extend(
                f"  ({col.raw_sql} IS NOT NULL AND {col.select_sql} IS NULL)"
                f" AS {_quote_ident(_cast_flag(index))}"
                for index, col in enumerate(self.checked)
            )
        return ["SELECT", ",\n".join(items)]

    def _from_objects(self, keys: Sequence[str]) -> list[str]:
        if not keys:
            return [f"FROM {self.bronze}", "WHERE FALSE"]
        executions = [object_execution(self.contract, key) for key in keys]
        dates = sorted({dt for dt, _execution in executions})
        return [
            f"FROM {self.bronze}",
            f"WHERE `dt` IN ({', '.join(_literal(dt) for dt in dates)})",
            "  AND `raw_object_key` IN (",
            ",\n".join(f"    {_literal(key)}" for key in sorted(set(keys))),
            "  )",
        ]

    def _cast_columns(self, alias: str | None = None) -> str:
        prefix = "" if alias is None else f"{alias}."
        return ",\n".join(
            f"  CAST({prefix}{_quote_ident(col.name)} AS {col.iceberg_type})"
            f" AS {_quote_ident(col.name)}"
            for col in self.columns
        )

    def _null_columns(self, keep: Sequence[str], alias: str) -> str:
        return ",\n".join(
            f"  {alias}.{_quote_ident(col.name)} AS {_quote_ident(col.name)}"
            if col.name in keep
            else f"  CAST(NULL AS {col.iceberg_type}) AS {_quote_ident(col.name)}"
            for col in self.columns
        )

    def _ranked(self, name: str, source: str, *, per: Sequence[str] = ()) -> list[str]:
        partition = ", ".join(_quote_ident(key) for key in (*per, *self.keys))
        inner = ",\n".join(f"    {_quote_ident(n)}" for n in self.names)
        return [
            f"CREATE OR REPLACE TEMPORARY VIEW {_quote_ident(name)} AS",
            "SELECT",
            self._cast_columns(),
            "FROM (",
            "  SELECT",
            inner + ",",
            f"    ROW_NUMBER() OVER (PARTITION BY {partition}"
            f" ORDER BY {order_by_sql(self.contract)}) AS _silver_rn",
            f"  FROM {_quote_ident(source)}",
            f"  WHERE {self.pk_filter}",
            ") ranked",
            "WHERE _silver_rn = 1;",
            "",
        ]

    def _key_join(self, left: str, right: str) -> str:
        return " AND ".join(
            f"{left}.{_quote_ident(key)} = {right}.{_quote_ident(key)}"
            for key in self.keys
        )

    def _executions(self, keys: Sequence[str]) -> list[tuple[str, str]]:
        return sorted({object_execution(self.contract, key) for key in keys})

    # -- the script -------------------------------------------------------

    def sql(self, run_label: str, *, allow_volume_drop: bool) -> str:
        batch = self.batch
        contract = self.contract
        kind = "rebuild (CREATE OR REPLACE)" if batch.replace else "one MERGE"
        lines = [
            f"-- {contract.source_id}.{contract.dataset} (drop source, ODP-149)",
            f"-- update_pattern={self.pattern}: {kind} from "
            f"{len(batch.object_keys)} Bronze objects, "
            f"{len(batch.superseded_keys)} superseded",
            "CREATE NAMESPACE IF NOT EXISTS silver;",
            "",
        ]
        if self.pattern == SNAPSHOT and not batch.replace:
            lines.extend(self._volume_guard(allow_volume_drop=allow_volume_drop))
        lines.extend(
            [
                "-- Typed Bronze rows of the batch, read by the write and the counts.",
                f"CREATE OR REPLACE TEMPORARY VIEW {_quote_ident(_TYPED)} AS",
                *self._typed_select(flags=True),
                *self._from_objects(batch.object_keys),
                ";",
                "",
                *self._ranked(_RANKED, _TYPED),
            ]
        )
        if self.pattern == SNAPSHOT:
            lines.extend(self._snapshot(run_label))
        elif self.pattern == CHANGE:
            lines.extend(self._change(run_label))
        else:
            lines.extend(self._append(run_label))
        lines.extend(
            _quality_counts_sql(
                contract,
                self.bucket,
                run_label,
                _quote_ident(_TYPED),
                self.checked,
                keys=self.keys,
                pk_filter=self.pk_filter,
            )
        )
        return "\n".join(lines) + "\n"

    def _volume_guard(self, *, allow_volume_drop: bool) -> list[str]:
        ratio = self.contract.min_row_ratio
        if ratio is None:
            msg = f"{self.context}: snapshot needs volume_guard.min_row_ratio"
            raise SilverError(msg)
        previous = self.batch.previous_key
        if previous is None:
            return ["-- Volume guard: no execution applied before.", ""]
        if allow_volume_drop:
            return ["-- Volume guard skipped for this run (--allow-volume-drop).", ""]
        latest = self.batch.object_keys[0]
        return [
            f"-- Volume guard: the new execution keeps >= {ratio!r} of the rows of",
            "-- the execution applied before, or Silver keeps its snapshot.",
            "SELECT assert_true(",
            f"  previous_rows = 0 OR latest_rows >= previous_rows * {ratio!r},",
            f"  concat('volume guard: {self.context} new execution has ',",
            "    CAST(latest_rows AS STRING), ' rows, previous has ',",
            f"    CAST(previous_rows AS STRING), '; min_row_ratio {ratio!r}')",
            ") AS volume_guard",
            "FROM (",
            f"  SELECT COUNT_IF(`raw_object_key` = {_literal(latest)}) AS latest_rows,",
            f"    COUNT_IF(`raw_object_key` = {_literal(previous)}) AS previous_rows",
            *(f"  {line}" for line in self._from_objects((latest, previous))),
            ") volumes;",
            "",
        ]

    def _changed_days(
        self, days_sql: Sequence[str] | None, run_label: str
    ) -> list[str]:
        """``MERGE`` the days this write can change, before the write.

        ``days_sql`` selects one ``day`` column; ``None`` records the whole
        table (a snapshot or a rebuild).
        """
        audit = f"{AUDIT_SCHEMA}.{_quote_ident(CHANGED_DAYS_TABLE)}"
        location = f"s3a://{self.bucket}/{AUDIT_SCHEMA}/{CHANGED_DAYS_TABLE}"
        ddl = ",\n".join(
            f"  {_quote_ident(name)} {kind}" for name, kind in CHANGED_DAYS_COLUMNS
        )
        identity = (
            f"'{run_label}' AS run_label, "
            f"'{self.contract.source_id}' AS source_id, "
            f"'{self.contract.dataset}' AS dataset"
        )
        if days_sql is None:
            rows = [
                f"  SELECT {identity}, '{SCOPE_TABLE}' AS scope,",
                "    CAST(NULL AS DATE) AS event_day,",
                "    current_timestamp() AS recorded_at",
            ]
        else:
            rows = [
                f"  SELECT DISTINCT {identity}, '{SCOPE_DAY}' AS scope,",
                "    CAST(day AS DATE) AS event_day,",
                "    current_timestamp() AS recorded_at",
                "  FROM (",
                *(f"    {line}" for line in days_sql),
                "  ) changed",
            ]
        match = " AND ".join(
            [
                f"target.run_label = '{run_label}'",
                f"target.source_id = '{self.contract.source_id}'",
                f"target.dataset = '{self.contract.dataset}'",
                "target.run_label = source.run_label",
                "target.source_id = source.source_id",
                "target.dataset = source.dataset",
                "target.scope = source.scope",
                "target.event_day <=> source.event_day",
            ]
        )
        return [
            "-- Event days this write can change, recorded before it (ODP-149).",
            f"CREATE NAMESPACE IF NOT EXISTS {AUDIT_SCHEMA};",
            f"CREATE TABLE IF NOT EXISTS {audit} (",
            ddl,
            ")",
            "USING iceberg",
            f"LOCATION '{location}'",
            "TBLPROPERTIES ('format-version' = '2');",
            f"MERGE INTO {audit} AS target",
            "USING (",
            *rows,
            ") AS source",
            f"ON {match}",
            "WHEN NOT MATCHED THEN INSERT *;",
            "",
        ]

    def _replace(self, source: str, run_label: str) -> list[str]:
        partition = (
            [f"PARTITIONED BY ({_quote_ident(EVENT_DAY_COLUMN)})"]
            if self.pattern == APPEND
            else []
        )
        location = (
            f"s3a://{self.bucket}/silver/{self.contract.source_id}/"
            f"{self.contract.dataset}"
        )
        return [
            *self._changed_days(None, run_label),
            "-- Rebuild: one atomic replace from every execution in force.",
            f"CREATE OR REPLACE TABLE {self.table}",
            "USING iceberg",
            *partition,
            f"LOCATION '{location}'",
            f"TBLPROPERTIES ({_table_properties_sql(self.policy, self.context)})",
            "AS SELECT",
            ",\n".join(f"  {_quote_ident(n)}" for n in self.names),
            f"FROM {_quote_ident(source)};",
            "",
        ]

    def _set_columns(self) -> str:
        return ",\n".join(
            f"  t.{_quote_ident(n)} = s.{_quote_ident(n)}" for n in self.names
        )

    def _insert_columns(self) -> list[str]:
        names = ", ".join(_quote_ident(n) for n in self.names)
        values = ", ".join(f"s.{_quote_ident(n)}" for n in self.names)
        return [f"  ({names})", f"  VALUES ({values})"]

    # -- snapshot ---------------------------------------------------------

    def _snapshot(self, run_label: str) -> list[str]:
        if self.batch.replace:
            return self._replace(_RANKED, run_label)
        # Every column, lineage included: a new execution restamps each row,
        # as a replace from it would; a re-run of the same one changes nothing.
        changed = " AND ".join(
            f"t.{_quote_ident(col.name)} <=> s.{_quote_ident(col.name)}"
            for col in self.columns
        )
        return [
            *self._changed_days(None, run_label),
            "-- The execution becomes Silver: every row is the execution's row,",
            "-- and keys it lacks leave.",
            f"MERGE INTO {self.table} AS t",
            f"USING {_quote_ident(_RANKED)} AS s",
            f"ON {self._key_join('t', 's')}",
            f"WHEN MATCHED AND NOT ({changed}) THEN UPDATE SET",
            self._set_columns(),
            "WHEN NOT MATCHED THEN INSERT",
            *self._insert_columns(),
            "WHEN NOT MATCHED BY SOURCE THEN DELETE;",
            "",
            "-- Write-time check: Silver holds one row per key of the execution.",
            "SELECT assert_true(",
            "  silver_rows = batch_keys,",
            f"  concat('snapshot check: {self.context} silver has ',",
            "    CAST(silver_rows AS STRING), ' rows, the execution ',",
            "    CAST(batch_keys AS STRING), ' keys')",
            ") AS snapshot_rows",
            f"FROM (SELECT (SELECT COUNT(*) FROM {self.table}) AS silver_rows,",
            f"  (SELECT COUNT(*) FROM {_quote_ident(_RANKED)}) AS batch_keys) counts;",
            "",
        ]

    # -- change -----------------------------------------------------------

    def _tombstones(self) -> list[str]:
        key = _quote_ident(self.keys[0])
        return [
            "-- Tombstones of this table in force (Silver deleted_records).",
            f"CREATE OR REPLACE TEMPORARY VIEW {_quote_ident(_TOMBSTONES)} AS",
            f"SELECT CAST(`record_id` AS STRING) AS {key},",
            f"  MAX(`deleted_at`) AS {_quote_ident(DELETED_AT_COLUMN)}",
            f"FROM {self.deletes}",
            f"WHERE `table_name` = {_literal(self.contract.dataset)}",
            "  AND `record_id` IS NOT NULL AND `deleted_at` IS NOT NULL",
            "GROUP BY CAST(`record_id` AS STRING);",
            "",
        ]

    def _not_tombstoned(self, alias: str) -> list[str]:
        """``LEFT ANTI JOIN`` lines: drop rows at or before a tombstone."""
        if not self.rules.tombstones:
            return []
        key = _quote_ident(self.keys[0])
        updated = f"{alias}.{_quote_ident(UPDATED_AT)}"
        deleted = f"d.{_quote_ident(DELETED_AT_COLUMN)}"
        return [
            f"LEFT ANTI JOIN {_quote_ident(_TOMBSTONES)} d",
            f"  ON {alias}.{key} = d.{key}",
            f"  AND ({updated} IS NULL OR {updated} <= {deleted})",
        ]

    def _revert(self) -> list[str]:
        """Keys a superseding batch takes back to the executions in force."""
        superseded = self._executions(self.batch.superseded_keys)
        dates = sorted({dt for dt, _ in superseded})
        old = [execution for _, execution in superseded]
        in_force = sorted(set(self.batch.in_force_executions))
        keys = ", ".join(_quote_ident(key) for key in self.keys)
        date_list = ", ".join(_literal(dt) for dt in dates)
        old_list = ", ".join(_literal(e) for e in old)
        revert = [
            f"CREATE OR REPLACE TEMPORARY VIEW {_quote_ident(_REVERT_KEYS)} AS",
            f"SELECT DISTINCT {keys} FROM {self.table}",
            f"WHERE `execution_id` IN ({old_list})",
        ]
        if self.rules.tombstones:
            new_same_day = [e for e in in_force if e[:10] in dates and e not in old]
            newer = ", ".join(_literal(e) for e in new_same_day) or "NULL"
            key = _quote_ident(self.keys[0])
            revert.extend(
                [
                    "UNION",
                    "-- Keys a superseded tombstone deleted that version 2 does not",
                    "-- delete again at the same time.",
                    f"SELECT CAST(`record_id` AS STRING) AS {key} FROM (",
                    f"  SELECT `record_id`, `deleted_at` FROM {self.bronze_deletes}",
                    f"  WHERE `dt` IN ({date_list}) AND `execution_id` IN ({old_list})",
                    f"    AND `table_name` = {_literal(self.contract.dataset)}",
                    "    AND `record_id` IS NOT NULL",
                    "  EXCEPT",
                    f"  SELECT `record_id`, `deleted_at` FROM {self.bronze_deletes}",
                    f"  WHERE `dt` IN ({date_list}) AND `execution_id` IN ({newer})",
                    f"    AND `table_name` = {_literal(self.contract.dataset)}",
                    "    AND `record_id` IS NOT NULL",
                    ") dropped",
                ]
            )
        in_force_dates = sorted({e[:10] for e in in_force})
        typed_from = [
            f"FROM {self.bronze}",
            f"WHERE `dt` IN ({', '.join(_literal(dt) for dt in in_force_dates)})",
            f"  AND `execution_id` IN ({', '.join(_literal(e) for e in in_force)})",
        ]
        return [
            "-- Superseding batch: keys whose Silver row came from a superseded",
            "-- execution go back to their latest row among the executions in",
            "-- force, or leave Silver when none has one (ODP-149, Q1).",
            *revert,
            ";",
            "",
            f"CREATE OR REPLACE TEMPORARY VIEW {_quote_ident(_FALLBACK_TYPED)} AS",
            "SELECT f.* FROM (",
            *(f"  {line}" for line in self._typed_select(flags=False)),
            *(f"  {line}" for line in typed_from),
            ") f",
            f"LEFT SEMI JOIN {_quote_ident(_REVERT_KEYS)} k",
            f"  ON {self._key_join('f', 'k')};",
            "",
            *self._ranked(_FALLBACK + "_ranked", _FALLBACK_TYPED),
            f"CREATE OR REPLACE TEMPORARY VIEW {_quote_ident(_FALLBACK)} AS",
            f"SELECT f.* FROM {_quote_ident(_FALLBACK + '_ranked')} f",
            *self._not_tombstoned("f"),
            ";",
            "",
        ]

    def _change(self, run_label: str) -> list[str]:
        lines = self._tombstones() if self.rules.tombstones else []
        superseding = bool(self.batch.superseded_keys)
        if superseding:
            lines.extend(self._revert())
        lines.extend(
            [
                "-- Batch survivors that no tombstone deletes.",
                f"CREATE OR REPLACE TEMPORARY VIEW {_quote_ident(_UPSERTS)} AS",
                f"SELECT r.* FROM {_quote_ident(_RANKED)} r",
                *self._not_tombstoned("r"),
                *(
                    [
                        f"LEFT ANTI JOIN {_quote_ident(_REVERT_KEYS)} k",
                        f"  ON {self._key_join('r', 'k')}",
                    ]
                    if superseding
                    else []
                ),
                ";",
                "",
            ]
        )
        if self.batch.replace:
            return lines + self._replace(_UPSERTS, run_label)
        parts = [
            "SELECT",
            f"  '{OP_UPSERT}' AS {_quote_ident(OP_COLUMN)},",
            f"  CAST(NULL AS TIMESTAMP) AS {_quote_ident(DELETED_AT_COLUMN)},",
            self._cast_columns("u"),
            f"FROM {_quote_ident(_UPSERTS)} u",
        ]
        if superseding:
            parts.extend(
                [
                    "UNION ALL",
                    "SELECT",
                    f"  '{OP_REVERT}' AS {_quote_ident(OP_COLUMN)},",
                    f"  CAST(NULL AS TIMESTAMP) AS {_quote_ident(DELETED_AT_COLUMN)},",
                    self._cast_columns("f"),
                    f"FROM {_quote_ident(_FALLBACK)} f",
                    "UNION ALL",
                    "SELECT",
                    f"  '{OP_DROP}' AS {_quote_ident(OP_COLUMN)},",
                    f"  CAST(NULL AS TIMESTAMP) AS {_quote_ident(DELETED_AT_COLUMN)},",
                    self._null_columns(self.keys, "k"),
                    f"FROM {_quote_ident(_REVERT_KEYS)} k",
                    f"LEFT ANTI JOIN {_quote_ident(_FALLBACK)} f",
                    f"  ON {self._key_join('k', 'f')}",
                ]
            )
        if self.rules.tombstones:
            parts.extend(
                [
                    "UNION ALL",
                    "SELECT",
                    f"  '{OP_TOMBSTONE}' AS {_quote_ident(OP_COLUMN)},",
                    f"  d.{_quote_ident(DELETED_AT_COLUMN)}"
                    f" AS {_quote_ident(DELETED_AT_COLUMN)},",
                    self._null_columns(self.keys, "d"),
                    f"FROM {_quote_ident(_TOMBSTONES)} d",
                    f"LEFT ANTI JOIN {_quote_ident(_UPSERTS)} u",
                    f"  ON {self._key_join('d', 'u')}",
                    *(
                        [
                            f"LEFT ANTI JOIN {_quote_ident(_REVERT_KEYS)} k",
                            f"  ON {self._key_join('d', 'k')}",
                        ]
                        if superseding
                        else []
                    ),
                ]
            )
        day = _quote_ident(EVENT_DAY_COLUMN)
        op = _quote_ident(OP_COLUMN)
        days = [
            f"SELECT s.{day} AS day FROM {_quote_ident(_SOURCE)} s",
            f"WHERE s.{op} IN ('{OP_UPSERT}', '{OP_REVERT}')",
            "UNION",
            f"SELECT t.{day} AS day FROM {self.table} t",
            f"JOIN {_quote_ident(_SOURCE)} s ON {self._key_join('t', 's')}",
        ]
        updated = f"t.{_quote_ident(UPDATED_AT)}"
        guard = guard_greater(survivor_guard(self.contract))
        merge = [
            f"MERGE INTO {self.table} AS t",
            f"USING {_quote_ident(_SOURCE)} AS s",
            f"ON {self._key_join('t', 's')}",
        ]
        if self.rules.tombstones:
            merge.append(
                f"WHEN MATCHED AND s.{op} = '{OP_TOMBSTONE}' AND ({updated} IS NULL"
                f" OR {updated} <= s.{_quote_ident(DELETED_AT_COLUMN)}) THEN DELETE"
            )
        if superseding:
            merge.extend(
                [
                    f"WHEN MATCHED AND s.{op} = '{OP_DROP}' THEN DELETE",
                    f"WHEN MATCHED AND s.{op} = '{OP_REVERT}' THEN UPDATE SET",
                    self._set_columns(),
                ]
            )
        merge.extend(
            [
                f"WHEN MATCHED AND s.{op} = '{OP_UPSERT}' AND ({guard})"
                " THEN UPDATE SET",
                self._set_columns(),
                f"WHEN NOT MATCHED AND s.{op} IN ('{OP_UPSERT}', '{OP_REVERT}')"
                " THEN INSERT",
                *self._insert_columns(),
                ";",
            ]
        )
        return [
            *lines,
            "-- One source row per key: upsert, revert, drop or tombstone.",
            f"CREATE OR REPLACE TEMPORARY VIEW {_quote_ident(_SOURCE)} AS",
            *parts,
            ";",
            "",
            *self._changed_days(days, run_label),
            "-- One MERGE by key: the guard is the survivor order.",
            *merge,
            "",
        ]

    # -- append -----------------------------------------------------------

    def _append(self, run_label: str) -> list[str]:
        if self.batch.replace:
            return self._replace(_RANKED, run_label)
        day = _quote_ident(EVENT_DAY_COLUMN)
        op = _quote_ident(OP_COLUMN)
        keyed = [*self.keys, EVENT_DAY_COLUMN]
        parts = [
            "SELECT",
            f"  '{OP_UPSERT}' AS {op},",
            self._cast_columns("u"),
            f"FROM {_quote_ident(_RANKED)} u",
        ]
        lines: list[str] = []
        superseding = bool(self.batch.superseded_keys)
        if superseding:
            # Keys with a Silver row from a superseded execution take the row
            # a replace over the executions in force would keep, on whatever
            # day it falls; their other rows leave (ODP-149).
            lines.extend(self._revert())
            lines.extend(
                [
                    "-- Batch survivors whose key no superseded row holds.",
                    f"CREATE OR REPLACE TEMPORARY VIEW {_quote_ident(_UPSERTS)} AS",
                    f"SELECT r.* FROM {_quote_ident(_RANKED)} r",
                    f"LEFT ANTI JOIN {_quote_ident(_REVERT_KEYS)} k",
                    f"  ON {self._key_join('r', 'k')};",
                    "",
                ]
            )
            parts = [
                "SELECT",
                f"  '{OP_UPSERT}' AS {op},",
                self._cast_columns("u"),
                f"FROM {_quote_ident(_UPSERTS)} u",
                "UNION ALL",
                "SELECT",
                f"  '{OP_REVERT}' AS {op},",
                self._cast_columns("f"),
                f"FROM {_quote_ident(_FALLBACK)} f",
                "UNION ALL",
                "SELECT",
                f"  '{OP_DROP}' AS {op},",
                self._null_columns(keyed, "o"),
                "FROM (",
                "  SELECT DISTINCT " + ", ".join(f"t.{_quote_ident(n)}" for n in keyed),
                f"  FROM {self.table} t",
                f"  LEFT SEMI JOIN {_quote_ident(_REVERT_KEYS)} k",
                f"    ON {self._key_join('t', 'k')}",
                ") o",
                f"LEFT ANTI JOIN {_quote_ident(_FALLBACK)} f",
                f"  ON {self._key_join('o', 'f')} AND o.{day} <=> f.{day}",
            ]
        on = " AND ".join(
            [
                *(
                    f"t.{_quote_ident(key)} = s.{_quote_ident(key)}"
                    for key in self.keys
                ),
                f"t.{day} <=> s.{day}",
            ]
        )
        revert = (
            [
                f"WHEN MATCHED AND s.{op} = '{OP_DROP}' THEN DELETE",
                f"WHEN MATCHED AND s.{op} = '{OP_REVERT}' THEN UPDATE SET",
                self._set_columns(),
            ]
            if superseding
            else []
        )
        guard = guard_greater(survivor_guard(self.contract))
        return [
            *lines,
            "-- One source row per key and event day.",
            f"CREATE OR REPLACE TEMPORARY VIEW {_quote_ident(_SOURCE)} AS",
            *parts,
            ";",
            "",
            *self._changed_days(
                [f"SELECT {day} AS day FROM {_quote_ident(_SOURCE)}"], run_label
            ),
            "-- One MERGE by key and event day: only the batch's day partitions.",
            f"MERGE INTO {self.table} AS t",
            f"USING {_quote_ident(_SOURCE)} AS s",
            f"ON {on}",
            *revert,
            f"WHEN MATCHED AND s.{op} = '{OP_UPSERT}' AND ({guard}) THEN UPDATE SET",
            self._set_columns(),
            f"WHEN NOT MATCHED AND s.{op} IN ('{OP_UPSERT}', '{OP_REVERT}')"
            " THEN INSERT",
            *self._insert_columns(),
            ";",
            "",
        ]

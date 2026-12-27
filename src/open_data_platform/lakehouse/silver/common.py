"""Shared Silver typing, deduplication SQL, and table naming.

Source modules supply a ``DedupPolicy`` per dataset. This module does not
talk to MinIO or Spark.
"""

from __future__ import annotations

import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING

from open_data_platform.contracts.model import QUARANTINE_EXCLUDE, QUARANTINE_FLAG
from open_data_platform.contracts.temporal import (
    DATE_PATTERN,
    TIMESTAMP_PATTERNS,
    TimestampStyle,
)
from open_data_platform.lakehouse.bronze import (
    METADATA_COLUMNS,
    QUARANTINE_COLUMN,
    BronzeParseError,
    bronze_table_name,
    raw_key_partition,
)
from open_data_platform.lakehouse.merge import (
    GuardColumn,
    MergeError,
    render_guarded_merge_sql,
)
from open_data_platform.lakehouse.write_mode import (
    SILVER_WRITE_MODE,
    SILVER_WRITE_MODES,
    WriteMode,
    WriteModeError,
    require_mode,
)

if TYPE_CHECKING:
    from open_data_platform.contracts.model import ContractField, DataContract

_SEGMENT_RE = re.compile(r"^[a-z0-9][a-z0-9_-]*$")
_RUN_LABEL_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]*$")

# Silver columns that carry the quarantine sidecar finding of a row (P3-07).
# ``quarantine_exclude`` datasets keep no such row, so ``_quarantined`` is
# always false there; the columns exist on every table for one schema.
QUARANTINED_COLUMN = "_quarantined"
REASONS_COLUMN = QUARANTINE_COLUMN

# Run-level quality counts that the Silver script of each dataset records.
AUDIT_SCHEMA = "silver_audit"
AUDIT_TABLE = "quality_counts"
AUDIT_COLUMNS: tuple[tuple[str, str], ...] = (
    ("run_label", "STRING"),
    ("source_id", "STRING"),
    ("dataset", "STRING"),
    ("column_name", "STRING"),
    ("metric", "STRING"),
    ("row_count", "BIGINT"),
    ("recorded_at", "TIMESTAMP"),
)
CAST_NULL = "cast_null"
NULL_KEY_DROPPED = "null_key_dropped"
QUARANTINE_METRICS: dict[str, str] = {
    QUARANTINE_EXCLUDE: "quarantine_excluded",
    QUARANTINE_FLAG: "quarantine_flagged",
}
_BUCKET_RE = re.compile(r"^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$")

ICEBERG_TYPES: dict[str, str] = {
    "string": "STRING",
    "json": "STRING",
    "integer": "BIGINT",
    "number": "DOUBLE",
    "boolean": "BOOLEAN",
    "timestamp": "TIMESTAMP",
    "date": "DATE",
}

# Spark datetime pattern of ``TimestampStyle.OFFSET_REQUIRED``: up to six
# fraction digits, then a required offset (``XXX`` also takes ``Z``).
OFFSET_TIMESTAMP_PATTERN = "yyyy-MM-dd'T'HH:mm:ss[.SSSSSS]XXX"

DEFAULT_ORDER: tuple[str, ...] = (
    "_ingestion_ts",
    "execution_id",
    "raw_object_key",
    "record_index",
)


class SilverError(ValueError):
    """Silver SQL cannot be built for the contract or policy."""


@dataclass(frozen=True, slots=True)
class OutputColumn:
    """One Silver column: DDL type and SELECT expression over Bronze names.

    ``raw_sql`` is the text the typed expression reads, for a column whose
    expression can turn a present value into NULL. Silver counts each row
    where ``raw_sql`` is not NULL and ``select_sql`` is (``cast_null``).
    """

    name: str
    iceberg_type: str
    select_sql: str
    raw_sql: str | None = None


@dataclass(frozen=True, slots=True)
class JsonExpansion:
    """Replace one Bronze ``json`` STRING column with typed Silver columns.

    The source field is omitted from the Silver table. ``columns`` are added
    in order. Expressions may reference the Bronze column by its quoted name.
    """

    source_field: str
    columns: tuple[OutputColumn, ...]


@dataclass(frozen=True, slots=True)
class DropRules:
    """Silver rules of a table that lands as daily export drops (ODP-149).

    ``event_column`` gives ``_event_day``, the agency's local business day of
    the event (append and change tables; ``None`` for a snapshot). Append
    tables are partitioned by it. ``tombstones`` applies the source's
    ``deleted_records`` to this change table.
    """

    event_column: str | None = None
    tombstones: bool = False


@dataclass(frozen=True, slots=True)
class DedupPolicy:
    """Survivor rules for one Silver dataset.

    ``partition_keys`` defaults to the contract primary key. An empty tuple
    with ``partition_payload_fields=True`` deduplicates identical payload
    rows (geolocation). ``order_by`` lists columns available after the typed
    select; later columns in ``DEFAULT_ORDER`` are appended when missing.
    ``json_expansions`` flatten selected Bronze JSON strings into columns.
    ``write_mode`` defaults to full overwrite (ADR-0024). ``INCREMENTAL_MERGE``
    makes the scheduled refresh merge the Bronze objects Silver has not
    applied yet (ODP-133); a rebuild still replaces the table.
    ``table_properties`` are Iceberg table properties set when the table is
    created or replaced, such as ``write.merge.mode``. ``drop`` marks a
    table of an export-drop source: ``silver.drops`` renders it (ODP-149).
    """

    partition_keys: tuple[str, ...] | None = None
    partition_payload_fields: bool = False
    order_by: tuple[str, ...] = ()
    timestamp_style: TimestampStyle = TimestampStyle.OLIST_CSV
    json_expansions: tuple[JsonExpansion, ...] = ()
    write_mode: WriteMode = SILVER_WRITE_MODE
    table_properties: tuple[tuple[str, str], ...] = ()
    drop: DropRules | None = None


@dataclass(frozen=True, slots=True)
class SilverBatch:
    """The Bronze objects one incremental Silver write merges.

    ``object_keys`` are raw object keys of the dataset, as the promotion
    registry holds them. The merge reads only their rows, in their ``dt``
    partitions.

    Drop tables (ODP-149) always get a batch. ``replace`` rebuilds the table
    from ``object_keys`` (every execution still in force; a snapshot's
    latest). ``superseded_keys`` are applied objects whose execution a
    version in ``object_keys`` supersedes: their rows leave Silver.
    ``in_force_executions`` (change tables, superseding batch only) are
    every execution still in force, where a key that version 2 dropped
    finds its row. ``previous_key`` is the snapshot execution applied
    before, for the volume guard.
    """

    object_keys: tuple[str, ...]
    replace: bool = False
    superseded_keys: tuple[str, ...] = ()
    in_force_executions: tuple[str, ...] = ()
    previous_key: str | None = None


def require_bucket_name(bucket: str) -> str:
    """Reject bucket names that cannot be embedded in an ``s3a://`` path."""
    if _BUCKET_RE.fullmatch(bucket) is None:
        msg = f"bucket name is not a simple S3 identifier: {bucket!r}"
        raise SilverError(msg)
    return bucket


def silver_table_name(source_id: str, dataset: str) -> str:
    """Iceberg table name for one contract. The namespace is ``silver``."""
    _require_segment("source_id", source_id)
    _require_segment("dataset", dataset)
    return f"{source_id}__{dataset}"


def silver_columns(contract: DataContract) -> tuple[str, ...]:
    """Default column names before JSON expansions (metadata + payload)."""
    columns = default_output_columns(contract, TimestampStyle.ISO)
    return tuple(col.name for col in columns)


def default_output_columns(
    contract: DataContract,
    style: TimestampStyle,
) -> tuple[OutputColumn, ...]:
    """Metadata and contract/envelope columns with default casts."""
    columns: list[OutputColumn] = []
    for name in METADATA_COLUMNS:
        columns.append(
            OutputColumn(
                name=name,
                iceberg_type="STRING",
                select_sql=_quote_ident(name),
            )
        )
    reasons = _quote_ident(QUARANTINE_COLUMN)
    columns.append(
        OutputColumn(
            name=QUARANTINED_COLUMN,
            iceberg_type="BOOLEAN",
            select_sql=f"{reasons} IS NOT NULL",
        )
    )
    columns.append(
        OutputColumn(name=REASONS_COLUMN, iceberg_type="STRING", select_sql=reasons)
    )
    for name in _payload_column_names(contract):
        field_def = _field_by_name(contract, name)
        quoted = _quote_ident(name)
        columns.append(
            OutputColumn(
                name=name,
                iceberg_type=column_type(field_def),
                select_sql=_cast_expr(quoted, field_def, style),
                raw_sql=None if field_def.field_type in {"string", "json"} else quoted,
            )
        )
    return tuple(columns)


def resolve_output_columns(
    contract: DataContract,
    policy: DedupPolicy,
) -> tuple[OutputColumn, ...]:
    """Apply JSON expansions on top of the default Silver columns."""
    replaced = {item.source_field: item for item in policy.json_expansions}
    payload_names = set(_payload_column_names(contract))
    for source_field in replaced:
        if source_field not in payload_names:
            msg = (
                f"{contract.source_id}.{contract.dataset}: "
                f"json expansion source {source_field!r} is not a payload column"
            )
            raise SilverError(msg)
    out: list[OutputColumn] = []
    for column in default_output_columns(contract, policy.timestamp_style):
        expansion = replaced.get(column.name)
        if expansion is None:
            out.append(column)
            continue
        out.extend(expansion.columns)
    return tuple(out)


def iceberg_type(field_type: str) -> str:
    """Map a contract logical type to an Iceberg / Spark SQL type name.

    ``decimal`` needs its precision and scale: use ``column_type``.
    """
    mapped = ICEBERG_TYPES.get(field_type)
    if mapped is None:
        msg = f"unsupported field type: {field_type!r}"
        raise SilverError(msg)
    return mapped


def column_type(field: ContractField) -> str:
    """Iceberg / Spark SQL type of one contract field."""
    if field.field_type == "decimal":
        precision, scale = _decimal_bounds(field)
        return f"DECIMAL({precision},{scale})"
    return iceberg_type(field.field_type)


def decimal_pattern(precision: int, scale: int) -> str:
    """Regex for plain decimal text that fits ``DECIMAL(precision, scale)``.

    An optional minus sign, no leading zeros, at most ``precision - scale``
    integer digits, and at most ``scale`` digits after the point. No exponent.
    """
    integer_digits = precision - scale
    integer = (
        "0" if integer_digits == 0 else f"(0|[1-9][0-9]{{0,{integer_digits - 1}}})"
    )
    fraction = f"([.][0-9]{{1,{scale}}})?" if scale > 0 else ""
    return f"^-?{integer}{fraction}$"


def decimal_sql(expr: str, precision: int, scale: int) -> str:
    """Cast text to ``DECIMAL(precision, scale)`` only when it fits as written.

    Spark rounds ``'9.999'`` to ``10.00`` on a plain cast. Here any text that
    does not fit is NULL, like any other failed cast, and never another number.
    """
    pattern = decimal_pattern(precision, scale)
    return (
        f"CASE WHEN {expr} RLIKE '{pattern}' "
        f"THEN TRY_CAST({expr} AS DECIMAL({precision},{scale})) END"
    )


def dataset_sql_name(contract: DataContract) -> str:
    """File name for one dataset Spark script."""
    return f"{silver_table_name(contract.source_id, contract.dataset)}.sql"


def timestamp_sql(expr: str, style: TimestampStyle) -> str:
    """Cast a Spark SQL expression to TIMESTAMP using the given style."""
    if style is TimestampStyle.OFFSET_REQUIRED:
        return f'TRY_TO_TIMESTAMP({expr}, "{OFFSET_TIMESTAMP_PATTERN}")'
    if style is TimestampStyle.OLIST_CSV:
        return (
            "COALESCE("
            f"TRY_TO_TIMESTAMP({expr}, 'yyyy-MM-dd HH:mm:ss'), "
            f"TRY_TO_TIMESTAMP({expr})"
            ")"
        )
    return (
        "COALESCE("
        f"TRY_TO_TIMESTAMP({expr}), "
        f"TRY_TO_TIMESTAMP(regexp_replace({expr}, 'Z$', ''), "
        "\"yyyy-MM-dd'T'HH:mm:ss.SSS\"), "
        f"TRY_TO_TIMESTAMP(regexp_replace({expr}, 'Z$', ''), "
        "\"yyyy-MM-dd'T'HH:mm:ss\")"
        ")"
    )


def contract_timestamp_sql(expr: str, style: TimestampStyle) -> str:
    """Parse the text of a contract ``timestamp`` field; NULL when it does not.

    Only text that contract validation accepts reaches the parse (ODP-158):
    Spark alone reads more shapes, and raises on some malformed text.
    """
    pattern = TIMESTAMP_PATTERNS[style]
    return f"CASE WHEN {expr} RLIKE '{pattern}' THEN {timestamp_sql(expr, style)} END"


def date_sql(expr: str) -> str:
    """Cast the text of a contract ``date`` field to DATE; NULL when it is none.

    The pattern goes first (ODP-158): Spark alone reads ``2026`` as January 1.
    """
    return f"CASE WHEN {expr} RLIKE '{DATE_PATTERN}' THEN TRY_CAST({expr} AS DATE) END"


def json_path_string(bronze_column: str, json_path: str) -> str:
    """``get_json_object`` over a Bronze STRING column (quoted name or expr)."""
    return f"get_json_object({bronze_column}, '{json_path}')"


def json_path_double(bronze_column: str, json_path: str) -> str:
    """Parse a JSON object number field as DOUBLE."""
    return f"TRY_CAST({json_path_string(bronze_column, json_path)} AS DOUBLE)"


def json_path_timestamp(
    bronze_column: str,
    json_path: str,
    style: TimestampStyle = TimestampStyle.ISO,
) -> str:
    """Parse a JSON object timestamp field."""
    return timestamp_sql(json_path_string(bronze_column, json_path), style)


def json_array(bronze_column: str, element_type_sql: str) -> str:
    """Parse a Bronze JSON array STRING into a Spark ARRAY type."""
    return f"from_json({bronze_column}, 'ARRAY<{element_type_sql}>')"


def json_typed(bronze_column: str, spark_type_sql: str) -> str:
    """Parse a Bronze JSON STRING with an arbitrary Spark type DDL string."""
    return f"from_json({bronze_column}, '{spark_type_sql}')"


def render_silver_sql(
    contract: DataContract,
    warehouse_bucket: str,
    policy: DedupPolicy,
    *,
    run_label: str = "adhoc",
    allow_volume_drop: bool = False,
    batch: SilverBatch | None = None,
) -> str:
    """Spark SQL that writes one Silver table from Bronze in one commit.

    Without ``batch`` the table is replaced by ``CREATE OR REPLACE TABLE ...
    AS SELECT``: one Iceberg commit, so readers see the previous snapshot or
    the new one, never a missing or empty table. A failed write leaves the
    previous snapshot. A new contract schema lands in the same commit. This
    is every ``FULL_OVERWRITE`` write, and the rebuild or bootstrap of an
    ``INCREMENTAL_MERGE`` dataset.

    With ``batch`` (``INCREMENTAL_MERGE`` only, ODP-133) the script reads
    only the batch's objects in their ``dt`` partitions, ranks them as the
    replace ranks every row, and merges one survivor per key with a guard on
    that same order. The merged table then equals a replace over the same
    Bronze rows. The table must exist; the ``MERGE`` is one commit.

    P3-07: a row with a quarantine finding is dropped (``quarantine_exclude``)
    or kept with ``_quarantined = true`` (``quarantine_flag``). A ``snapshot``
    or ``full_refresh`` execution below ``min_row_ratio`` of the previous
    complete execution fails before the replace, unless ``allow_volume_drop``.
    After the write, one ``MERGE`` records this run's counts of cast NULLs,
    null-key drops, and quarantined rows in ``silver_audit.quality_counts``,
    over the Bronze rows the write read (the batch, for a merge).
    The statements name tables, columns, paths, and the run label only.
    """
    context = f"{contract.source_id}.{contract.dataset}"
    try:
        require_mode(policy.write_mode, SILVER_WRITE_MODES, context=context)
    except WriteModeError as exc:
        raise SilverError(str(exc)) from exc
    if policy.drop is not None:
        from open_data_platform.lakehouse.silver.drops import render_drop_sql

        return render_drop_sql(
            contract,
            warehouse_bucket,
            policy,
            run_label=run_label,
            allow_volume_drop=allow_volume_drop,
            batch=batch,
        )
    if policy.write_mode is WriteMode.INCREMENTAL_MERGE:
        _require_mergeable(contract, policy, context)
    elif batch is not None:
        msg = f"{context}: a batch needs write_mode incremental_merge"
        raise SilverError(msg)
    if contract.on_invalid not in {*QUARANTINE_METRICS, "fail_batch"}:
        msg = f"{context}: unsupported on_invalid {contract.on_invalid!r}"
        raise SilverError(msg)
    bucket = require_bucket_name(warehouse_bucket)
    label = require_run_label(run_label)
    source_id = _require_segment("source_id", contract.source_id)
    dataset = _require_segment("dataset", contract.dataset)
    table = silver_table_name(source_id, dataset)
    bronze = bronze_table_name(source_id, dataset)
    quoted_silver = _quote_ident(table)
    quoted_bronze = _quote_ident(bronze)
    quoted_view = _quote_ident(f"typed_{table}")
    columns = resolve_output_columns(contract, policy)
    checked = tuple(col for col in columns if col.raw_sql is not None)
    location = f"s3a://{bucket}/silver/{source_id}/{dataset}"
    typed_select = ",\n".join(
        [
            *(f"  {col.select_sql} AS {_quote_ident(col.name)}" for col in columns),
            *(
                f"  ({col.raw_sql} IS NOT NULL AND {col.select_sql} IS NULL)"
                f" AS {_quote_ident(_cast_flag(index))}"
                for index, col in enumerate(checked)
            ),
        ]
    )
    keys = partition_key_names(contract, policy)
    partition = ", ".join(_quote_ident(name) for name in keys)
    pattern = contract.update_pattern
    order_sql = _order_by_sql(policy, ascending=pattern == "append_only")
    pk_filter = _primary_key_filter(partition)
    survivor_filter = pk_filter
    if contract.on_invalid == QUARANTINE_EXCLUDE:
        survivor_filter = f"{pk_filter} AND NOT {_quote_ident(QUARANTINED_COLUMN)}"
    names = tuple(col.name for col in columns)
    outer_select = ",\n".join(
        f"  CAST({_quote_ident(col.name)} AS {col.iceberg_type})"
        f" AS {_quote_ident(col.name)}"
        for col in columns
    )
    inner_select = ",\n".join(f"    {_quote_ident(name)}" for name in names)
    survivors = [
        "AS SELECT",
        outer_select,
        "FROM (",
        "  SELECT",
        inner_select + ",",
        "    ROW_NUMBER() OVER (",
        f"      PARTITION BY {partition}",
        f"      ORDER BY {order_sql}",
        "    ) AS _silver_rn",
        f"  FROM {quoted_view}",
        f"  WHERE {survivor_filter}",
        ") ranked",
        "WHERE _silver_rn = 1;",
    ]
    header = [
        f"-- {source_id}.{dataset}",
        f"-- on_invalid={contract.on_invalid}: {_INVALID_NOTES[contract.on_invalid]}",
    ]
    if batch is None:
        guard, source_lines = _bronze_selection(pattern, quoted_bronze, context)
        volume = _volume_guard(
            contract, quoted_bronze, context, allow_volume_drop=allow_volume_drop
        )
        write = [
            f"-- write_mode={policy.write_mode.value}: full load, one atomic replace",
            f"-- update_pattern={pattern}: {_SELECTION_NOTES[pattern]}",
            *header[1:],
            "CREATE NAMESPACE IF NOT EXISTS silver;",
            "",
            *guard,
            *volume,
            "-- Typed Bronze rows read once by the replace and by the quality counts.",
            f"CREATE OR REPLACE TEMPORARY VIEW {quoted_view} AS",
            "SELECT",
            typed_select,
            *source_lines,
            ";",
            "",
            f"CREATE OR REPLACE TABLE silver.{quoted_silver}",
            "USING iceberg",
            f"LOCATION '{location}'",
            f"TBLPROPERTIES ({_table_properties_sql(policy, context)})",
            *survivors,
        ]
    else:
        write = [
            f"-- write_mode={policy.write_mode.value}: "
            f"{len(batch.object_keys)} Bronze objects, one MERGE by primary key",
            f"-- update_pattern={pattern}: the new windows only, "
            "latest row per key by the rebuild's order",
            *header[1:],
            "",
            "-- Typed Bronze rows of the batch, read once by the merge and by the",
            "-- quality counts.",
            f"CREATE OR REPLACE TEMPORARY VIEW {quoted_view} AS",
            "SELECT",
            typed_select,
            *_batch_selection(contract, quoted_bronze, batch),
            ";",
            "",
            "-- One survivor per key, ranked as the replace ranks every row.",
            f"CREATE OR REPLACE TEMPORARY VIEW {_quote_ident(SURVIVORS_VIEW)}",
            *survivors,
            "",
            "-- The guard is that same order, so the merge keeps the row a replace",
            "-- over the same Bronze rows would keep.",
            _merge_sql(table, keys, policy, context) + ";",
        ]
    lines = [
        header[0],
        *write,
        "",
        *_quality_counts_sql(
            contract,
            bucket,
            label,
            quoted_view,
            checked,
            keys=keys,
            pk_filter=pk_filter,
        ),
        "",
        f"SELECT COUNT(*) AS row_count FROM silver.{quoted_silver};",
    ]
    return "\n".join(lines) + "\n"


def require_run_label(run_label: str) -> str:
    """Reject a run label that is not one safe path segment."""
    if _RUN_LABEL_RE.fullmatch(run_label) is None:
        msg = f"run label must be a path segment: {run_label!r}"
        raise SilverError(msg)
    return run_label


def quality_metrics(
    contract: DataContract, policy: DedupPolicy
) -> tuple[tuple[str, str], ...]:
    """``(column_name, metric)`` pairs the Silver script records for a dataset.

    One ``cast_null`` per column whose typed expression can return NULL for a
    present value, one ``null_key_dropped`` named by the key columns, and
    one quarantine count named by ``_quarantine_reasons``.
    """
    columns = resolve_output_columns(contract, policy)
    pairs = [(col.name, CAST_NULL) for col in columns if col.raw_sql is not None]
    pairs.append((",".join(partition_key_names(contract, policy)), NULL_KEY_DROPPED))
    metric = QUARANTINE_METRICS.get(contract.on_invalid)
    if metric is not None:
        pairs.append((REASONS_COLUMN, metric))
    return tuple(pairs)


def _cast_flag(index: int) -> str:
    return f"_dq_cast_null_{index}"


def _quality_counts_sql(
    contract: DataContract,
    bucket: str,
    run_label: str,
    quoted_view: str,
    checked: Sequence[OutputColumn],
    *,
    keys: Sequence[str],
    pk_filter: str,
) -> list[str]:
    """``MERGE`` this run's counts into ``silver_audit.quality_counts``.

    Counts are over the Bronze rows Silver reads, before deduplication. The
    key is ``(run_label, source_id, dataset, column_name, metric)``, so the
    same run written again replaces its counts. Zero counts are recorded.

    The ``ON`` clause fixes the target to this run and dataset, and there is
    no ``WHEN NOT MATCHED BY SOURCE`` clause, so Iceberg prunes the files of
    every other run instead of scanning and rewriting the whole table on
    each write (P3-08). A retry of the same run with a changed metric set
    would keep the dropped metric's row; the Silver check, which counts the
    metrics of the latest run, then fails.
    """
    sums: list[str] = []
    stacked: list[str] = []
    for index, col in enumerate(checked):
        sums.append(f"COUNT_IF({_quote_ident(_cast_flag(index))}) AS c{index}")
        stacked.append(f"{_literal(col.name)}, '{CAST_NULL}', c{index}")
    sums.append(f"COUNT_IF(NOT ({pk_filter})) AS c_key")
    stacked.append(f"{_literal(','.join(keys))}, '{NULL_KEY_DROPPED}', c_key")
    metric = QUARANTINE_METRICS.get(contract.on_invalid)
    if metric is not None:
        sums.append(f"COUNT_IF({_quote_ident(QUARANTINED_COLUMN)}) AS c_quarantine")
        stacked.append(f"'{REASONS_COLUMN}', '{metric}', c_quarantine")
    audit = f"{AUDIT_SCHEMA}.{_quote_ident(AUDIT_TABLE)}"
    location = f"s3a://{bucket}/{AUDIT_SCHEMA}/{AUDIT_TABLE}"
    ddl = ",\n".join(f"  {_quote_ident(name)} {kind}" for name, kind in AUDIT_COLUMNS)
    identity = (
        f"'{run_label}' AS run_label, "
        f"'{contract.source_id}' AS source_id, "
        f"'{contract.dataset}' AS dataset"
    )
    match = " AND ".join(
        [
            f"target.run_label = '{run_label}'",
            f"target.source_id = '{contract.source_id}'",
            f"target.dataset = '{contract.dataset}'",
            *(
                f"target.{name} = source.{name}"
                for name in (
                    "run_label",
                    "source_id",
                    "dataset",
                    "column_name",
                    "metric",
                )
            ),
        ]
    )
    return [
        f"-- Quality counts of run {run_label}: cast NULLs, null keys, quarantine.",
        f"CREATE NAMESPACE IF NOT EXISTS {AUDIT_SCHEMA};",
        f"CREATE TABLE IF NOT EXISTS {audit} (",
        ddl,
        ")",
        "USING iceberg",
        f"LOCATION '{location}'",
        "TBLPROPERTIES ('format-version' = '2');",
        f"MERGE INTO {audit} AS target",
        "USING (",
        f"  SELECT {identity},",
        "    metric_rows.column_name, metric_rows.metric,",
        "    CAST(metric_rows.row_count AS BIGINT) AS row_count,",
        "    current_timestamp() AS recorded_at",
        "  FROM (",
        "    SELECT",
        ",\n".join(f"      {item}" for item in sums),
        f"    FROM {quoted_view}",
        "  ) totals",
        f"  LATERAL VIEW stack({len(stacked)}, "
        + ", ".join(stacked)
        + ") metric_rows AS column_name, metric, row_count",
        ") AS source",
        f"ON {match}",
        "WHEN MATCHED THEN UPDATE SET",
        "  target.row_count = source.row_count,",
        "  target.recorded_at = source.recorded_at",
        "WHEN NOT MATCHED THEN INSERT *;",
    ]


def _volume_guard(
    contract: DataContract,
    quoted_bronze: str,
    context: str,
    *,
    allow_volume_drop: bool,
) -> tuple[str, ...]:
    """Fail before the replace when the latest execution shrank too much.

    Compares the Bronze row counts of the latest and the previous complete
    execution, ordered as the Silver selection orders them. The first
    execution has no previous one and passes. The message carries counts.
    """
    if contract.update_pattern not in {"snapshot", "full_refresh"}:
        return ()
    ratio = contract.min_row_ratio
    if ratio is None:
        msg = f"{context}: {contract.update_pattern} needs volume_guard.min_row_ratio"
        raise SilverError(msg)
    if allow_volume_drop:
        return (
            "-- Volume guard skipped for this run (--allow-volume-drop).",
            "",
        )
    table = f"bronze.{quoted_bronze}"
    completed = _quote_ident(COMPLETED_COLUMN)
    completed_at = timestamp_sql(completed, TimestampStyle.ISO)
    return (
        f"-- Volume guard: the latest complete execution keeps >= {ratio!r}"
        " of the previous one's rows, or Silver keeps its previous snapshot.",
        "SELECT assert_true(",
        f"  previous_rows IS NULL OR latest_rows >= previous_rows * {ratio!r},",
        f"  concat('volume guard: {context} latest complete execution has ',",
        "    CAST(latest_rows AS STRING), ' rows, previous has ',",
        f"    CAST(previous_rows AS STRING), '; min_row_ratio {ratio!r}')",
        ") AS volume_guard",
        "FROM (",
        "  SELECT",
        "    MAX(CASE WHEN execution_rank = 1 THEN execution_rows END) AS latest_rows,",
        "    MAX(CASE WHEN execution_rank = 2 THEN execution_rows END)"
        " AS previous_rows",
        "  FROM (",
        "    SELECT execution_rows, ROW_NUMBER() OVER (",
        "      ORDER BY completed_at DESC, `dt` DESC, `execution_id` DESC",
        "    ) AS execution_rank",
        "    FROM (",
        f"      SELECT `dt`, `execution_id`, MAX({completed_at}) AS completed_at,",
        "        COUNT(*) AS execution_rows",
        f"      FROM {table}",
        f"      WHERE {completed} IS NOT NULL",
        "      GROUP BY `dt`, `execution_id`",
        "    ) executions",
        "  ) ranked_executions",
        ") volumes;",
        "",
    )


def _literal(value: str) -> str:
    if "'" in value or "\\" in value:
        msg = "a value with a quote or a backslash cannot be a SQL literal"
        raise SilverError(msg)
    return f"'{value}'"


def render_source_scripts(
    entries: Sequence[tuple[DataContract, DedupPolicy]],
    warehouse_bucket: str,
    *,
    run_label: str = "adhoc",
    allow_volume_drop: frozenset[tuple[str, str]] = frozenset(),
    batches: Mapping[tuple[str, str], SilverBatch] | None = None,
) -> tuple[tuple[str, str], ...]:
    """One ``(filename, sql)`` pair per dataset.

    ``allow_volume_drop`` names the datasets whose volume guard this run skips.
    ``batches`` names the datasets this run merges, with their objects; every
    other dataset is replaced.
    """
    merged = batches or {}
    return tuple(
        (
            dataset_sql_name(contract),
            render_silver_sql(
                contract,
                warehouse_bucket,
                policy,
                run_label=run_label,
                allow_volume_drop=(contract.source_id, contract.dataset)
                in allow_volume_drop,
                batch=merged.get((contract.source_id, contract.dataset)),
            ),
        )
        for contract, policy in entries
    )


def _cast_expr(quoted: str, field: ContractField, style: TimestampStyle) -> str:
    kind = field.field_type
    if kind in {"string", "json"}:
        return quoted
    if kind == "integer":
        return f"TRY_CAST({quoted} AS BIGINT)"
    if kind == "number":
        return f"TRY_CAST({quoted} AS DOUBLE)"
    if kind == "decimal":
        precision, scale = _decimal_bounds(field)
        return decimal_sql(quoted, precision, scale)
    if kind == "boolean":
        return (
            "CASE "
            f"WHEN lower({quoted}) IN ('true') THEN true "
            f"WHEN lower({quoted}) IN ('false') THEN false "
            "ELSE CAST(NULL AS BOOLEAN) END"
        )
    if kind == "date":
        return date_sql(quoted)
    if kind == "timestamp":
        return contract_timestamp_sql(quoted, style)
    msg = f"unsupported field type: {kind!r}"
    raise SilverError(msg)


def partition_key_names(
    contract: DataContract,
    policy: DedupPolicy,
) -> tuple[str, ...]:
    """Columns Silver groups by: the full payload, or the primary key.

    Reconciliation counts distinct values of this same list on Bronze.
    """
    if policy.partition_payload_fields:
        names = _payload_column_names(contract)
        if not names:
            msg = f"{contract.source_id}.{contract.dataset}: no payload columns"
            raise SilverError(msg)
        return names
    keys = (
        contract.primary_key if policy.partition_keys is None else policy.partition_keys
    )
    if not keys:
        msg = (
            f"{contract.source_id}.{contract.dataset}: "
            "empty primary key needs partition_payload_fields"
        )
        raise SilverError(msg)
    payload = set(_payload_column_names(contract))
    for key in keys:
        if key not in payload:
            msg = (
                f"{contract.source_id}.{contract.dataset}: "
                f"partition key {key!r} is not a payload column"
            )
            raise SilverError(msg)
    return keys


def _partition_columns(contract: DataContract, policy: DedupPolicy) -> str:
    return ", ".join(
        _quote_ident(name) for name in partition_key_names(contract, policy)
    )


def _primary_key_filter(partition_sql: str) -> str:
    parts = [part.strip() for part in partition_sql.split(",")]
    return " AND ".join(f"{part} IS NOT NULL" for part in parts)


COMPLETED_COLUMN = "_execution_completed_ts"

# Which Bronze rows Silver selects survivors from, per contract update_pattern.
_SELECTION_NOTES: dict[str, str] = {
    "snapshot": "survivors from the latest complete execution only",
    "full_refresh": "survivors from the latest complete execution only",
    "incremental_window": "union of every window, latest row per key",
    "append_only": "every complete execution, first ingested row per key",
}

# What Silver does with a row that has a quarantine finding.
_INVALID_NOTES: dict[str, str] = {
    QUARANTINE_EXCLUDE: "a quarantined row is dropped and counted",
    QUARANTINE_FLAG: "a quarantined row is kept with _quarantined = true",
    "fail_batch": "ingestion writes no object with an invalid row",
}


def _bronze_selection(
    pattern: str,
    quoted_bronze: str,
    context: str,
) -> tuple[tuple[str, ...], tuple[str, ...]]:
    """Guard statements and the ``FROM`` lines of the typed Bronze select.

    ``snapshot`` and ``full_refresh`` read only the latest complete execution
    (by marker time, then ``dt`` and ``execution_id``), so a record absent from
    it leaves Silver. ``append_only`` reads every complete execution.
    Both fail before the replace when no execution is complete, so Silver
    keeps its previous snapshot instead of becoming empty.
    ``incremental_window`` reads every window, as before.
    """
    if pattern not in _SELECTION_NOTES:
        msg = f"{context}: unsupported update_pattern {pattern!r}"
        raise SilverError(msg)
    table = f"bronze.{quoted_bronze}"
    completed = _quote_ident(COMPLETED_COLUMN)
    if pattern == "incremental_window":
        return (), (f"    FROM {table}",)
    guard = (
        "-- No complete execution: fail here and keep the previous snapshot.",
        "SELECT assert_true(",
        "  COUNT(*) > 0,",
        f"  'no complete execution in Bronze for {context}'",
        ") AS has_complete_execution",
        f"FROM {table}",
        f"WHERE {completed} IS NOT NULL;",
        "",
    )
    if pattern == "append_only":
        return guard, (f"    FROM {table}", f"    WHERE {completed} IS NOT NULL")
    completed_at = timestamp_sql(completed, TimestampStyle.ISO)
    return guard, (
        f"    FROM {table} b",
        "    LEFT SEMI JOIN (",
        "      SELECT `dt`, `execution_id`",
        f"      FROM {table}",
        f"      WHERE {completed} IS NOT NULL",
        f"      ORDER BY {completed_at} DESC, `dt` DESC, `execution_id` DESC",
        "      LIMIT 1",
        "    ) latest",
        "    ON b.`dt` = latest.`dt` AND b.`execution_id` = latest.`execution_id`",
    )


def _order_columns(policy: DedupPolicy) -> tuple[str, ...]:
    """The survivor order: the policy's columns, then ``DEFAULT_ORDER``."""
    seen: set[str] = set()
    ordered: list[str] = []
    for name in (*policy.order_by, *DEFAULT_ORDER):
        if name in seen:
            continue
        seen.add(name)
        ordered.append(name)
    return tuple(ordered)


def _order_by_sql(policy: DedupPolicy, *, ascending: bool = False) -> str:
    direction = "ASC" if ascending else "DESC"
    chunks: list[str] = []
    for name in _order_columns(policy):
        if name == "record_index":
            chunks.append(f"CAST(`record_index` AS BIGINT) {direction}")
        else:
            chunks.append(f"{_quote_ident(name)} {direction}")
    return ", ".join(chunks)


# Temporary view of the batch survivors that the Silver ``MERGE`` reads.
SURVIVORS_VIEW = "silver_batch_survivors"
# Key column types the merge and its batch checks support: a Trino check
# compares the Silver key, cast to text, with the Bronze text.
_MERGE_KEY_TYPES = frozenset({"string", "integer"})
_PROPERTY_KEY_RE = re.compile(r"^[a-z0-9][a-z0-9._-]*$")
_PROPERTY_VALUE_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]*$")


def merge_guard(policy: DedupPolicy) -> tuple[GuardColumn, ...]:
    """The merge guard: the replace's survivor order, NULLs lowest.

    The replace keeps, per key, the first row in ``_order_by_sql`` descending
    order; Spark puts NULLs last in a descending sort. ``raw_object_key`` and
    ``record_index`` identify one Bronze row, so two rows tie only when they
    are the same row.
    """
    return tuple(
        GuardColumn(
            name=name,
            cast="BIGINT" if name == "record_index" else None,
            nulls_low=True,
        )
        for name in _order_columns(policy)
    )


def _require_mergeable(
    contract: DataContract, policy: DedupPolicy, context: str
) -> None:
    """``INCREMENTAL_MERGE`` covers ``incremental_window`` keyed tables only."""
    if contract.update_pattern != "incremental_window":
        msg = (
            f"{context}: incremental_merge needs update_pattern incremental_window, "
            f"not {contract.update_pattern!r}"
        )
        raise SilverError(msg)
    if policy.partition_payload_fields:
        msg = f"{context}: incremental_merge needs a primary key, not payload rows"
        raise SilverError(msg)
    for key in partition_key_names(contract, policy):
        kind = _field_by_name(contract, key).field_type
        if kind not in _MERGE_KEY_TYPES:
            msg = f"{context}: incremental_merge key {key!r} has type {kind!r}"
            raise SilverError(msg)


def batch_partitions(
    contract: DataContract, object_keys: Sequence[str]
) -> tuple[tuple[str, ...], tuple[str, ...]]:
    """Sorted ``dt`` values and object keys of a batch, each key checked.

    A key outside the raw layout of the dataset fails, so only object paths
    and dates reach SQL text (AGENTS.md section 8).
    """
    context = f"{contract.source_id}.{contract.dataset}"
    if not object_keys:
        msg = f"{context}: a merge batch names no Bronze object"
        raise SilverError(msg)
    dates: set[str] = set()
    for key in object_keys:
        try:
            dt, _execution = raw_key_partition(
                key, contract.source_id, contract.dataset
            )
        except BronzeParseError as exc:
            raise SilverError(f"{context}: {exc}") from exc
        dates.add(dt)
    return tuple(sorted(dates)), tuple(sorted(set(object_keys)))


def _batch_selection(
    contract: DataContract,
    quoted_bronze: str,
    batch: SilverBatch,
) -> tuple[str, ...]:
    """``FROM`` lines of the typed select: the batch's partitions and objects."""
    dates, keys = batch_partitions(contract, batch.object_keys)
    date_list = ", ".join(_literal(value) for value in dates)
    return (
        f"    FROM bronze.{quoted_bronze}",
        f"    WHERE `dt` IN ({date_list})",
        "      AND `raw_object_key` IN (",
        ",\n".join(f"        {_literal(key)}" for key in keys),
        "      )",
    )


def _merge_sql(
    table: str, keys: Sequence[str], policy: DedupPolicy, context: str
) -> str:
    try:
        return render_guarded_merge_sql(
            target=f"silver.{table}",
            source_view=SURVIVORS_VIEW,
            keys=keys,
            guard=merge_guard(policy),
        )
    except MergeError as exc:
        raise SilverError(f"{context}: {exc}") from exc


def _table_properties_sql(policy: DedupPolicy, context: str) -> str:
    """``TBLPROPERTIES`` items: format version 2, then the policy's."""
    items = ["'format-version' = '2'"]
    for key, value in policy.table_properties:
        if key == "format-version":
            msg = f"{context}: table_properties cannot set format-version"
            raise SilverError(msg)
        if _PROPERTY_KEY_RE.fullmatch(key) is None:
            msg = f"{context}: table property name is not plain: {key!r}"
            raise SilverError(msg)
        if _PROPERTY_VALUE_RE.fullmatch(value) is None:
            msg = f"{context}: table property {key} value is not plain"
            raise SilverError(msg)
        items.append(f"'{key}' = '{value}'")
    return ", ".join(items)


def _payload_column_names(contract: DataContract) -> tuple[str, ...]:
    names = [field.name for field in contract.fields]
    locator = contract.record_locator
    for field_def in contract.envelope_fields:
        if locator is not None and field_def.name == locator:
            continue
        names.append(field_def.name)
    return tuple(names)


def _decimal_bounds(field: ContractField) -> tuple[int, int]:
    if field.precision is None or field.scale is None:
        msg = f"decimal field {field.name!r} has no precision and scale"
        raise SilverError(msg)
    return field.precision, field.scale


def _field_by_name(contract: DataContract, name: str) -> ContractField:
    for field_def in (*contract.fields, *contract.envelope_fields):
        if field_def.name == name:
            return field_def
    msg = f"{contract.source_id}.{contract.dataset}: unknown column {name!r}"
    raise SilverError(msg)


def _require_segment(name: str, value: str) -> str:
    if _SEGMENT_RE.fullmatch(value) is None:
        msg = f"{name} must be a raw path segment: {value!r}"
        raise SilverError(msg)
    return value


def _quote_ident(name: str) -> str:
    if name == "" or "`" in name or "\x00" in name:
        msg = f"identifier cannot be quoted: {name!r}"
        raise SilverError(msg)
    return f"`{name}`"


def quote_ident(name: str) -> str:
    """Public wrapper for Spark identifier quoting."""
    return _quote_ident(name)

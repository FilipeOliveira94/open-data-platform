"""Bronze for sources that land as daily export drops (ODP-95).

A drop source (``DROP_SOURCES``: the BioGuardia exports) lands one execution
per export date and version, each table a gzip CSV or JSONL file that can
hold 19M records (ODP-94). The P3-13 path reads every object into Python
memory, so it cannot carry them. Here Python reads only small things: the
listing of the drop manifests, each new drop's manifest and markers, the
first line of a CSV file, and the quarantine sidecar. Spark reads the gzip
files from ``s3a://`` directly.

- A drop is a candidate once its ``export_manifest`` ``_COMPLETE`` exists
  (written last by the landing) and the ``export_manifest`` table has not
  registered it. ``export_manifest`` is promoted after every table of its
  source, so a drop stays a candidate until all its tables are in Bronze.
  Only the manifest dataset is listed whole; a table's prefix is listed only
  for candidate executions.
- Every table of these sources is partitioned by ``dt`` (the export date)
  and ``execution_id`` (``<date>-v<N>``). Each execution is written with one
  ``INSERT OVERWRITE ... PARTITION`` commit, so version 1 and version 2 of a
  date sit side by side and a re-run replaces the same partition with the
  same rows. ``--full-rebuild`` is one ``CREATE OR REPLACE ... AS SELECT``
  over every complete execution.
- The record index is the record's position in its file: a gzip file is
  one Spark partition, so ``monotonically_increasing_id()`` masked to its
  low 33 bits counts the file's records in order, as the landing did when it
  wrote the sidecar.
- A contract field the table lacks is added (``ALTER TABLE ... ADD
  COLUMNS``, metadata only) before the insert; older rows read NULL. A file
  that lacks a contract field (an older schema version) writes NULL in it.

No row value is rendered into SQL: only object paths, column names, the
partition values, and the object's metadata (ingestion time, ETag and
completion time), each checked against its format first. Sidecar reasons
and manifest rows go to small staging files that Spark reads by path.
"""

from __future__ import annotations

import csv
import gzip
import json
import re
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path
from typing import TYPE_CHECKING

from open_data_platform.contracts.model import DROP_SOURCES
from open_data_platform.ingestion.bioguardia import DROP_DATASET
from open_data_platform.lakehouse.bronze import (
    COMPLETION_MARKER_NAME,
    ETAG_COLUMN,
    PARTITION_COLUMN,
    QUARANTINE_COLUMN,
    BronzeError,
    BronzeParseError,
    DatasetPromotion,
    RawListing,
    bronze_columns,
    bronze_table_name,
    execution_prefix,
    parse_quarantine_reasons,
    quarantine_key_for,
    require_run_label,
    split_marker_listing,
)
from open_data_platform.lakehouse.promotion_registry import PromotedObject
from open_data_platform.lakehouse.write_mode import (
    BRONZE_WRITE_MODE,
    REBUILD_WRITE_MODE,
    WriteMode,
)

if TYPE_CHECKING:
    from botocore.client import BaseClient

    from open_data_platform.contracts.model import DataContract
    from open_data_platform.lakehouse.iceberg_catalog import TableShape

# Identity partitions of a drop source's Bronze tables (amends ADR-0026).
EXECUTION_COLUMN = "execution_id"
DROP_PARTITION_COLUMNS: tuple[str, str] = (PARTITION_COLUMN, EXECUTION_COLUMN)
MANIFEST_OBJECT_NAME = "manifest.json"
# ``monotonically_increasing_id()`` puts the Spark partition index above bit
# 33; the low 33 bits are the record's position in its (one-partition) file.
_RECORD_INDEX_MASK = (1 << 33) - 1
_MAX_RECORDS_PER_FILE = _RECORD_INDEX_MASK

_EXECUTION_RE = re.compile(r"^(?P<dt>\d{4}-\d{2}-\d{2})-v(?P<version>[1-9][0-9]*)$")
_FILE_RE = re.compile(r"^[a-z0-9_]+\.(csv|jsonl)\.gz$")
_COLUMN_RE = re.compile(r"^[a-z][a-z0-9_]*$")
_TIMESTAMP_RE = re.compile(
    r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d{1,9})?(Z|[+-]\d{2}:\d{2})$"
)
_ETAG_RE = re.compile(r"^[0-9a-f]{32}(-[0-9]+)?$")

ShapeReader = Callable[[str], "TableShape | None"]


def is_drop_contract(contract: DataContract) -> bool:
    """Whether Bronze reads this contract's raw objects as export drops."""
    return contract.source_id in DROP_SOURCES


@dataclass(frozen=True, slots=True)
class ManifestTable:
    """One table entry of a drop manifest: what Bronze needs from it."""

    table: str
    file: str
    payload_format: str
    rows: int
    columns: tuple[str, ...]
    entry: Mapping[str, object]


@dataclass(frozen=True, slots=True)
class Drop:
    """One landed drop: its partition values, manifest and drop marker."""

    source_id: str
    dt: str
    execution_id: str
    manifest_key: str
    manifest_etag: str
    envelope: Mapping[str, object]
    tables: Mapping[str, ManifestTable]


@dataclass(slots=True)
class DropIndex:
    """The landed drops of one source, read once per Bronze run.

    ``candidates`` are the execution prefixes of ``export_manifest`` whose
    drop marker exists and that ``export_manifest`` has not registered (all
    of them on a full rebuild). Manifests are read only for candidates.
    """

    client: BaseClient
    raw_bucket: str
    source_id: str
    candidates: tuple[str, ...]
    manifest_etags: Mapping[str, str]
    _drops: dict[str, Drop] = field(default_factory=dict)

    def drops(self) -> tuple[Drop, ...]:
        return tuple(self._drop(prefix) for prefix in self.candidates)

    def _drop(self, prefix: str) -> Drop:
        cached = self._drops.get(prefix)
        if cached is None:
            cached = read_drop(
                self.client,
                self.raw_bucket,
                self.source_id,
                prefix,
                self.manifest_etags[prefix],
            )
            self._drops[prefix] = cached
        return cached


def drop_index(
    client: BaseClient,
    *,
    raw_bucket: str,
    source_id: str,
    registered_manifests: Mapping[str, str],
    full_rebuild: bool,
) -> DropIndex:
    """List the source's drop manifests and pick the drops to promote."""
    prefix = f"raw/{source_id}/{DROP_DATASET}/"
    data, markers = split_marker_listing(_list_prefix(client, raw_bucket, prefix))
    marked = {execution_prefix(item.key) for item in markers}
    etags: dict[str, str] = {}
    for item in data:
        if item.key.rsplit("/", 1)[-1] != MANIFEST_OBJECT_NAME:
            msg = f"{item.key}: unexpected object in the manifest dataset"
            raise BronzeError(msg)
        etags[execution_prefix(item.key)] = item.etag
    landed = sorted(p for p in etags if p in marked)
    candidates = tuple(
        p
        for p in landed
        if full_rebuild or f"{p}{MANIFEST_OBJECT_NAME}" not in registered_manifests
    )
    return DropIndex(
        client=client,
        raw_bucket=raw_bucket,
        source_id=source_id,
        candidates=candidates,
        manifest_etags=etags,
    )


def read_drop(
    client: BaseClient,
    raw_bucket: str,
    source_id: str,
    prefix: str,
    manifest_etag: str,
) -> Drop:
    """Read and check one drop's manifest. Errors name the key, never a value."""
    dt, execution_id = _prefix_partition(prefix, source_id, DROP_DATASET)
    key = f"{prefix}{MANIFEST_OBJECT_NAME}"
    body = client.get_object(Bucket=raw_bucket, Key=key)["Body"].read()
    try:
        manifest = json.loads(body)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        msg = f"{key}: manifest is not JSON"
        raise BronzeParseError(msg) from exc
    if not isinstance(manifest, dict):
        msg = f"{key}: manifest is not an object"
        raise BronzeParseError(msg)
    version = _EXECUTION_RE.fullmatch(execution_id)
    if (
        manifest.get("source_id") != source_id
        or manifest.get("export_date") != dt
        or version is None
        or manifest.get("export_version") != int(version["version"])
    ):
        msg = f"{key}: manifest source, date or version does not match its key"
        raise BronzeParseError(msg)
    entries = manifest.get("tables")
    if not isinstance(entries, list) or not entries:
        msg = f"{key}: manifest has no table list"
        raise BronzeParseError(msg)
    tables: dict[str, ManifestTable] = {}
    for position, entry in enumerate(entries):
        parsed = _manifest_table(entry, f"{key} table {position}")
        if parsed.table in tables:
            msg = f"{key}: table {parsed.table} is listed twice"
            raise BronzeParseError(msg)
        tables[parsed.table] = parsed
    envelope = {name: value for name, value in manifest.items() if name != "tables"}
    return Drop(
        source_id=source_id,
        dt=dt,
        execution_id=execution_id,
        manifest_key=key,
        manifest_etag=manifest_etag,
        envelope=envelope,
        tables=tables,
    )


@dataclass(frozen=True, slots=True)
class _Execution:
    """One table file of one drop, ready to render."""

    dt: str
    execution_id: str
    key: str
    etag: str
    payload_format: str
    columns: tuple[str, ...]
    rows: int
    ingestion_ts: str
    completed_at: str
    reasons_key: str | None


@dataclass(frozen=True, slots=True)
class _ManifestRows:
    """The staged rows of one drop's manifest."""

    dt: str
    execution_id: str
    key: str
    etag: str
    rows: int
    ingestion_ts: str
    completed_at: str
    staging_key: str


def promote_drop_dataset(
    client: BaseClient,
    contract: DataContract,
    index: DropIndex,
    *,
    registered: Mapping[str, str],
    warehouse_bucket: str,
    run_label: str,
    full_rebuild: bool,
    staging_dir: Path,
    upload: Callable[[Path, str], None],
    table_shape: ShapeReader | None,
) -> tuple[DatasetPromotion, tuple[str, str] | None]:
    """Plan and render one drop dataset. Spark runs the returned script."""
    name = f"{contract.source_id}.{contract.dataset}"
    label = require_run_label(run_label)
    mode = REBUILD_WRITE_MODE if full_rebuild else BRONZE_WRITE_MODE
    done = {execution_prefix(key) for key in registered}
    drops = index.drops()
    if contract.dataset == DROP_DATASET:
        items = [
            _stage_manifest(
                client, index.raw_bucket, drop, contract, label, staging_dir, upload
            )
            for drop in drops
            if full_rebuild or execution_prefix(drop.manifest_key) not in done
        ]
        objects = tuple(PromotedObject(i.key, i.etag, i.rows) for i in items)
        staging = tuple(i.staging_key for i in items)
        listed = len(drops)
    else:
        executions = []
        for drop in drops:
            entry = drop.tables.get(contract.dataset)
            if entry is None:
                continue
            prefix = _table_prefix(drop, contract.dataset)
            if not full_rebuild and prefix in done:
                continue
            executions.append(
                _plan_execution(
                    client,
                    index.raw_bucket,
                    contract,
                    drop,
                    entry,
                    label,
                    staging_dir,
                    upload,
                )
            )
        objects = tuple(PromotedObject(e.key, e.etag, e.rows) for e in executions)
        staging = tuple(e.reasons_key for e in executions if e.reasons_key)
        listed = len(executions)
        items = executions
    if full_rebuild and not items:
        msg = f"no complete drop for {name}; a rebuild would empty the table"
        raise BronzeError(msg)
    sidecars = tuple(
        quarantine_key_for(item.key)
        for item in items
        if isinstance(item, _Execution) and item.reasons_key
    )
    script: tuple[str, str] | None = None
    if items:
        script = (
            f"{bronze_table_name(contract.source_id, contract.dataset)}.sql",
            render_drop_sql(
                contract,
                items,
                warehouse_bucket,
                raw_bucket=index.raw_bucket,
                mode=mode,
                shape=_shape(contract, table_shape, full_rebuild),
            ),
        )
    entry = DatasetPromotion(
        source_id=contract.source_id,
        dataset=contract.dataset,
        mode=mode,
        objects_listed=listed,
        objects_incomplete=0,
        objects=objects,
        replaced_keys=(),
        rows_staged=sum(item.row_count for item in objects),
        script=None if script is None else script[0],
        staging_key=None,
        staging_keys=staging,
        sidecars=sidecars,
    )
    return entry, script


def render_drop_sql(
    contract: DataContract,
    items: Sequence[_Execution | _ManifestRows],
    warehouse_bucket: str,
    *,
    raw_bucket: str,
    mode: WriteMode,
    shape: TableShape | None,
) -> str:
    """Spark SQL that writes each execution of one drop dataset.

    Incremental: create the table if absent, add missing contract columns,
    then one ``INSERT OVERWRITE ... PARTITION`` per execution. Full rebuild:
    one ``CREATE OR REPLACE TABLE ... AS SELECT`` over every execution.
    """
    source_id = contract.source_id
    table = bronze_table_name(source_id, contract.dataset)
    quoted = f"bronze.{_ident(table)}"
    wanted = bronze_columns(contract)
    location = f"s3a://{warehouse_bucket}/bronze/{source_id}/{contract.dataset}"
    partitions = ", ".join(_ident(name) for name in DROP_PARTITION_COLUMNS)
    lines = [
        f"-- {source_id}.{contract.dataset}",
        f"-- write_mode={mode.value} (one partition per drop execution)",
        "CREATE NAMESPACE IF NOT EXISTS bronze;",
        "",
    ]
    views: list[str] = []
    selects: list[str] = []
    for position, item in enumerate(items):
        view_lines, select = _execution_select(
            contract, item, position, raw_bucket, warehouse_bucket
        )
        views.extend(view_lines)
        selects.append(select)
    if mode is WriteMode.FULL_OVERWRITE:
        body = "\nUNION ALL\n".join(
            f"SELECT {', '.join(_ident(c) for c in wanted)} FROM ({select}) part_{i}"
            for i, select in enumerate(selects)
        )
        lines.extend(
            [
                *views,
                f"CREATE OR REPLACE TABLE {quoted}",
                "USING iceberg",
                f"PARTITIONED BY ({partitions})",
                f"LOCATION '{location}'",
                "TBLPROPERTIES ('format-version' = '2')",
                f"AS {body};",
                "",
            ]
        )
        lines.extend(
            line
            for item in items
            for line in _count_check(quoted, label_of(contract), item, rebuild=True)
        )
    else:
        if shape is None:
            columns_sql = ",\n".join(f"  {_ident(c)} STRING" for c in wanted)
            lines.extend(
                [
                    f"CREATE TABLE IF NOT EXISTS {quoted} (",
                    columns_sql,
                    ")",
                    "USING iceberg",
                    f"PARTITIONED BY ({partitions})",
                    f"LOCATION '{location}'",
                    "TBLPROPERTIES ('format-version' = '2');",
                    "",
                ]
            )
            order = wanted
        else:
            missing = [c for c in wanted if c not in shape.columns]
            if missing:
                added = ", ".join(f"{_ident(c)} STRING" for c in missing)
                lines.extend([f"ALTER TABLE {quoted} ADD COLUMNS ({added});", ""])
            order = (*shape.columns, *missing)
        targets = [c for c in order if c not in DROP_PARTITION_COLUMNS]
        lines.extend(views)
        for item, select in zip(items, selects, strict=True):
            lines.extend(
                [
                    f"INSERT OVERWRITE {quoted}",
                    f"PARTITION ({_ident(PARTITION_COLUMN)} = '{item.dt}', "
                    f"{_ident(EXECUTION_COLUMN)} = '{item.execution_id}')",
                    f"SELECT {', '.join(_select_column(c, wanted) for c in targets)}"
                    f" FROM ({select}) execution_rows;",
                    "",
                    *_count_check(quoted, label_of(contract), item),
                ]
            )
    lines.append(f"SELECT COUNT(*) AS row_count FROM {quoted};")
    return "\n".join(lines) + "\n"


def label_of(contract: DataContract) -> str:
    return f"{contract.source_id}.{contract.dataset}"


def _count_check(
    quoted: str,
    label: str,
    item: _Execution | _ManifestRows,
    *,
    rebuild: bool = False,
) -> list[str]:
    """Fail the script when a written partition's rows differ from the manifest.

    The registry records the manifest's count, so a short partition would
    otherwise pass the table-total check when another one is long. The check
    runs after the commit: the failure leaves the execution unregistered, and
    the incremental retry overwrites the same partition. After a failed full
    rebuild the registry still holds the old executions, so only another
    ``make live-rebuild`` repairs the table; the message says so. Only the
    count and the partition values are rendered.
    """
    if isinstance(item.rows, bool) or not isinstance(item.rows, int) or item.rows < 0:
        msg = f"{label} {item.execution_id}: row count is not a count"
        raise BronzeError(msg)
    repair = (
        "; rerun make live-rebuild" if rebuild else "; the next refresh rewrites it"
    )
    message = _literal(
        f"{label} {item.execution_id}: Bronze rows differ from the manifest count"
        + repair
    )
    return [
        f"SELECT assert_true(COUNT(*) = {item.rows}, {message}) AS rows_match "
        f"FROM {quoted} WHERE {_ident(PARTITION_COLUMN)} = '{item.dt}' "
        f"AND {_ident(EXECUTION_COLUMN)} = '{item.execution_id}';",
        "",
    ]


def _select_column(name: str, wanted: Sequence[str]) -> str:
    """A table column the contract no longer has is written NULL."""
    if name in wanted:
        return _ident(name)
    return f"CAST(NULL AS STRING) AS {_ident(name)}"


def _execution_select(
    contract: DataContract,
    item: _Execution | _ManifestRows,
    position: int,
    raw_bucket: str,
    warehouse_bucket: str,
) -> tuple[list[str], str]:
    """Temporary views and the SELECT that yields every Bronze column."""
    label = f"{contract.source_id}.{contract.dataset}"
    metadata = {
        "source_id": _literal(contract.source_id),
        "execution_id": _literal(item.execution_id),
        "_ingestion_ts": _literal(_checked(item.ingestion_ts, _TIMESTAMP_RE, label)),
        "raw_object_key": _literal(_checked_key(item.key)),
        "dt": _literal(item.dt),
        "_execution_completed_ts": _literal(
            _checked(item.completed_at, _TIMESTAMP_RE, label)
        ),
        ETAG_COLUMN: _literal(_checked(item.etag, _ETAG_RE, label)),
    }
    payload = [f.name for f in contract.fields]
    raw_view = _ident(f"raw_{position}")
    if isinstance(item, _ManifestRows):
        staged = f"s3a://{warehouse_bucket}/{item.staging_key}"
        schema = ", ".join(f"{_ident(c)} STRING" for c in ("record_index", *payload))
        views = [
            f"CREATE OR REPLACE TEMPORARY VIEW {raw_view} ({schema})",
            "USING json",
            f"OPTIONS (path '{staged}', mode 'FAILFAST', multiLine 'false');",
            "",
        ]
        columns = [
            *(f"{value} AS {_ident(name)}" for name, value in metadata.items()),
            f"src.{_ident('record_index')} AS {_ident('record_index')}",
            f"CAST(NULL AS STRING) AS {_ident(QUARANTINE_COLUMN)}",
            *(f"src.{_ident(name)} AS {_ident(name)}" for name in payload),
        ]
        return views, f"SELECT {', '.join(columns)} FROM {raw_view} src"
    path = f"s3a://{raw_bucket}/{item.key}"
    index = f"CAST(monotonically_increasing_id() & {_RECORD_INDEX_MASK} AS STRING)"
    if item.payload_format == "csv":
        schema = ", ".join(f"{_ident(c)} STRING" for c in item.columns)
        views = [
            f"CREATE OR REPLACE TEMPORARY VIEW {raw_view} ({schema})",
            "USING csv",
            f"OPTIONS (path '{path}', header 'true', multiLine 'true', "
            "quote '\"', escape '\"', encoding 'UTF-8', mode 'FAILFAST');",
            "",
        ]
        # An empty cell is NULL, as in the P3-13 parser.
        values = {c: f"NULLIF({_ident(c)}, '')" for c in item.columns}
        records = (
            "SELECT "
            + ", ".join(
                [f"{index} AS {_ident('record_index')}"]
                + [f"{expr} AS {_ident(c)}" for c, expr in values.items()]
            )
            + f" FROM {raw_view}"
        )
    elif item.payload_format == "jsonl":
        views = [
            f"CREATE OR REPLACE TEMPORARY VIEW {raw_view}",
            "USING text",
            f"OPTIONS (path '{path}');",
            "",
        ]
        allowed = ", ".join(_literal(c) for c in item.columns)
        parsed = (
            "SELECT "
            f"{index} AS {_ident('record_index')}, "
            "from_json(value, 'MAP<STRING, STRING>', map('mode', 'FAILFAST')) AS m "
            f"FROM {raw_view}"
        )
        message = _literal(f"{label}: a JSONL record is not an object of contract keys")
        records = (
            "SELECT "
            + ", ".join(
                [_ident("record_index")]
                + [f"m[{_literal(c)}] AS {_ident(c)}" for c in item.columns]
            )
            + f" FROM ({parsed}) parsed WHERE assert_true("
            f"m IS NOT NULL AND size(map_filter(m, (k, v) -> "
            f"NOT array_contains(array({allowed}), k))) = 0, {message}) IS NULL"
        )
    else:  # pragma: no cover - the manifest check allows csv and jsonl only
        msg = f"{label}: unsupported payload format"
        raise BronzeError(msg)
    if item.reasons_key is not None:
        reasons_view = _ident(f"reasons_{position}")
        staged = f"s3a://{warehouse_bucket}/{item.reasons_key}"
        views += [
            f"CREATE OR REPLACE TEMPORARY VIEW {reasons_view} "
            "(record_index STRING, reasons STRING)",
            "USING json",
            f"OPTIONS (path '{staged}', mode 'FAILFAST', multiLine 'false');",
            "",
        ]
        join = (
            f" LEFT JOIN {reasons_view} r "
            f"ON r.{_ident('record_index')} = src.{_ident('record_index')}"
        )
        reasons = f"r.{_ident('reasons')}"
    else:
        join = ""
        reasons = "CAST(NULL AS STRING)"
    columns = [
        *(f"{value} AS {_ident(name)}" for name, value in metadata.items()),
        f"src.{_ident('record_index')} AS {_ident('record_index')}",
        f"{reasons} AS {_ident(QUARANTINE_COLUMN)}",
        *(
            f"src.{_ident(name)} AS {_ident(name)}"
            if name in item.columns
            else f"CAST(NULL AS STRING) AS {_ident(name)}"
            for name in payload
        ),
    ]
    return views, f"SELECT {', '.join(columns)} FROM ({records}) src{join}"


def _plan_execution(
    client: BaseClient,
    raw_bucket: str,
    contract: DataContract,
    drop: Drop,
    entry: ManifestTable,
    run_label: str,
    staging_dir: Path,
    upload: Callable[[Path, str], None],
) -> _Execution:
    label = f"{contract.source_id}.{contract.dataset} {drop.execution_id}"
    if entry.payload_format != contract.payload_format:
        msg = f"{label}: manifest format does not match the contract"
        raise BronzeParseError(msg)
    unknown = sorted(set(entry.columns) - {f.name for f in contract.fields})
    if unknown:
        msg = f"{label}: manifest columns {unknown} are not contract fields"
        raise BronzeParseError(msg)
    if entry.rows > _MAX_RECORDS_PER_FILE:
        msg = f"{label}: too many records for the record index"
        raise BronzeError(msg)
    prefix = _table_prefix(drop, contract.dataset)
    data, markers = split_marker_listing(_list_prefix(client, raw_bucket, prefix))
    key = f"{prefix}{entry.file}"
    found = {item.key: item for item in data}
    if set(found) != {key} or len(markers) != 1:
        msg = f"{label}: raw prefix does not hold exactly the manifest's file"
        raise BronzeError(msg)
    marker = client.get_object(Bucket=raw_bucket, Key=markers[0].key)["Body"].read()
    completed_at = _completed_at(marker, entry.file)
    if completed_at is None:
        msg = f"{label}: table marker does not list the file"
        raise BronzeError(msg)
    response = client.get_object(Bucket=raw_bucket, Key=key)
    etag = (response.get("ETag") or "").strip('"')
    if etag != found[key].etag:
        msg = f"{key}: object changed after it was listed; rerun the refresh"
        raise BronzeError(msg)
    metadata = {
        str(k).lower(): str(v) for k, v in (response.get("Metadata") or {}).items()
    }
    if (
        metadata.get("source_id") != contract.source_id
        or metadata.get("execution_id") != drop.execution_id
    ):
        msg = f"{key}: object metadata does not match the key"
        raise BronzeParseError(msg)
    body = response["Body"]
    try:
        if entry.payload_format == "csv":
            _check_header(body, entry, key)
    finally:
        close = getattr(body, "close", None)
        if close is not None:
            close()
    reasons_key = _stage_reasons(
        client,
        raw_bucket,
        key,
        entry.rows,
        contract,
        drop,
        run_label,
        staging_dir,
        upload,
    )
    return _Execution(
        dt=drop.dt,
        execution_id=drop.execution_id,
        key=key,
        etag=etag,
        payload_format=entry.payload_format,
        columns=entry.columns,
        rows=entry.rows,
        ingestion_ts=metadata.get("_ingestion_ts", ""),
        completed_at=completed_at,
        reasons_key=reasons_key,
    )


def _check_header(body: object, entry: ManifestTable, key: str) -> None:
    """The CSV header names the manifest's columns, in order."""
    with gzip.GzipFile(fileobj=body, mode="rb") as unzipped:  # type: ignore[arg-type]
        try:
            line = unzipped.readline(1 << 20)
        except (OSError, EOFError) as exc:
            msg = f"{key}: gzip header line unreadable"
            raise BronzeParseError(msg) from exc
    try:
        text = line.decode("utf-8").rstrip("\n").rstrip("\r")
    except UnicodeDecodeError as exc:
        msg = f"{key}: header is not UTF-8"
        raise BronzeParseError(msg) from exc
    try:
        header = tuple(next(csv.reader([text])))
    except (csv.Error, StopIteration) as exc:
        msg = f"{key}: CSV header unreadable"
        raise BronzeParseError(msg) from exc
    if header != entry.columns:
        msg = f"{key}: CSV header does not match the manifest columns"
        raise BronzeParseError(msg)


def _stage_reasons(
    client: BaseClient,
    raw_bucket: str,
    raw_key: str,
    rows: int,
    contract: DataContract,
    drop: Drop,
    run_label: str,
    staging_dir: Path,
    upload: Callable[[Path, str], None],
) -> str | None:
    """Stage ``record_index -> reasons`` of the sidecar; ``None`` without findings."""
    from botocore.exceptions import ClientError

    sidecar = quarantine_key_for(raw_key)
    try:
        response = client.get_object(Bucket=raw_bucket, Key=sidecar)
    except ClientError as exc:
        if exc.response.get("Error", {}).get("Code") in {"NoSuchKey", "404"}:
            return None
        raise
    reasons = parse_quarantine_reasons(response["Body"].read(), key=sidecar)
    if not reasons:
        return None
    if max(reasons) >= rows:
        msg = f"{sidecar}: quarantine sidecar names a record_index past the payload"
        raise BronzeParseError(msg)
    staging_key = _staging_key(contract, run_label, drop.execution_id, "reasons")
    local = staging_dir / staging_key.replace("/", "__")
    with local.open("w", encoding="utf-8") as out:
        for index in sorted(reasons):
            out.write(
                json.dumps({"record_index": str(index), "reasons": reasons[index]})
                + "\n"
            )
    upload(local, staging_key)
    local.unlink(missing_ok=True)
    return staging_key


def _stage_manifest(
    client: BaseClient,
    raw_bucket: str,
    drop: Drop,
    contract: DataContract,
    run_label: str,
    staging_dir: Path,
    upload: Callable[[Path, str], None],
) -> _ManifestRows:
    """Stage one row per table entry of the manifest, every value a string."""
    prefix = execution_prefix(drop.manifest_key)
    marker = client.get_object(
        Bucket=raw_bucket, Key=f"{prefix}{COMPLETION_MARKER_NAME}"
    )["Body"].read()
    completed_at = _completed_at(marker, MANIFEST_OBJECT_NAME)
    if completed_at is None:
        msg = f"{drop.manifest_key}: drop marker does not list the manifest"
        raise BronzeError(msg)
    head = client.head_object(Bucket=raw_bucket, Key=drop.manifest_key)
    metadata = {str(k).lower(): str(v) for k, v in (head.get("Metadata") or {}).items()}
    names = [f.name for f in contract.fields]
    staging_key = _staging_key(contract, run_label, drop.execution_id, "rows")
    local = staging_dir / staging_key.replace("/", "__")
    with local.open("w", encoding="utf-8") as out:
        for index, table in enumerate(drop.tables.values()):
            values = {**drop.envelope, **table.entry}
            row = {"record_index": str(index)}
            row.update({name: _text(values.get(name)) for name in names})
            out.write(json.dumps(row, ensure_ascii=False) + "\n")
    upload(local, staging_key)
    local.unlink(missing_ok=True)
    return _ManifestRows(
        dt=drop.dt,
        execution_id=drop.execution_id,
        key=drop.manifest_key,
        etag=drop.manifest_etag,
        rows=len(drop.tables),
        ingestion_ts=metadata.get("_ingestion_ts", ""),
        completed_at=completed_at,
        staging_key=staging_key,
    )


def _text(value: object) -> str | None:
    """Bronze text of a manifest value: strings as is, the rest as JSON."""
    if value is None:
        return None
    if isinstance(value, str):
        return value
    if isinstance(value, bool):
        return "true" if value else "false"
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"))


def _manifest_table(entry: object, label: str) -> ManifestTable:
    if not isinstance(entry, dict):
        msg = f"{label}: entry is not an object"
        raise BronzeParseError(msg)
    table, file, fmt, rows, columns = (
        entry.get("table"),
        entry.get("file"),
        entry.get("format"),
        entry.get("rows"),
        entry.get("columns"),
    )
    if not isinstance(table, str) or _COLUMN_RE.fullmatch(table) is None:
        msg = f"{label}: table name is not an identifier"
        raise BronzeParseError(msg)
    if not isinstance(file, str) or _FILE_RE.fullmatch(file) is None:
        msg = f"{label}: file name is not a gzip csv or jsonl name"
        raise BronzeParseError(msg)
    if fmt not in {"csv", "jsonl"} or not file.endswith(f".{fmt}.gz"):
        msg = f"{label}: format does not match the file name"
        raise BronzeParseError(msg)
    if isinstance(rows, bool) or not isinstance(rows, int) or rows < 0:
        msg = f"{label}: rows is not a count"
        raise BronzeParseError(msg)
    if not isinstance(columns, list) or not columns:
        msg = f"{label}: columns is not a list"
        raise BronzeParseError(msg)
    names: list[str] = []
    for column in columns:
        name = column.get("name") if isinstance(column, dict) else None
        if not isinstance(name, str) or _COLUMN_RE.fullmatch(name) is None:
            msg = f"{label}: a column name is not an identifier"
            raise BronzeParseError(msg)
        names.append(name)
    if len(names) != len(set(names)):
        msg = f"{label}: a column is listed twice"
        raise BronzeParseError(msg)
    return ManifestTable(
        table=table,
        file=file,
        payload_format=fmt,
        rows=rows,
        columns=tuple(names),
        entry=entry,
    )


def _shape(
    contract: DataContract, reader: ShapeReader | None, full_rebuild: bool
) -> TableShape | None:
    """The current table, checked for the drop partition spec."""
    if full_rebuild:
        return None
    table = bronze_table_name(contract.source_id, contract.dataset)
    if reader is None:
        msg = f"bronze.{table}: an incremental drop write needs the table shape"
        raise BronzeError(msg)
    shape = reader(table)
    if shape is not None and tuple(shape.partition_columns) != DROP_PARTITION_COLUMNS:
        msg = (
            f"bronze.{table} is not partitioned by dt and execution_id; "
            "run make live-rebuild once to recreate it (ADR-0026, ODP-95)"
        )
        raise BronzeError(msg)
    return shape


def _completed_at(marker: bytes, name: str) -> str | None:
    try:
        payload = json.loads(marker)
    except (UnicodeDecodeError, json.JSONDecodeError):
        return None
    if not isinstance(payload, dict):
        return None
    names = payload.get("object_names")
    completed = payload.get("completed_at")
    if names != [name] or not isinstance(completed, str) or not completed:
        return None
    return completed


def _table_prefix(drop: Drop, dataset: str) -> str:
    return (
        f"raw/{drop.source_id}/{dataset}/dt={drop.dt}/execution_id={drop.execution_id}/"
    )


def _prefix_partition(prefix: str, source_id: str, dataset: str) -> tuple[str, str]:
    """``(dt, execution_id)`` of a drop execution prefix, checked."""
    match = re.fullmatch(
        rf"raw/{re.escape(source_id)}/{re.escape(dataset)}/"
        r"dt=(?P<dt>\d{4}-\d{2}-\d{2})/execution_id=(?P<execution>[^/]+)/",
        prefix,
    )
    if match is None:
        msg = f"{prefix}: not a drop execution prefix"
        raise BronzeError(msg)
    dt, execution_id = match["dt"], match["execution"]
    try:
        valid = date.fromisoformat(dt).isoformat() == dt
    except ValueError:
        valid = False
    parsed = _EXECUTION_RE.fullmatch(execution_id)
    if not valid or parsed is None or parsed["dt"] != dt:
        msg = f"{prefix}: dt and execution_id are not an export date and version"
        raise BronzeError(msg)
    return dt, execution_id


def _staging_key(
    contract: DataContract, run_label: str, execution_id: str, kind: str
) -> str:
    return (
        f"bronze/_staging/{run_label}/{contract.source_id}/{contract.dataset}/"
        f"{execution_id}.{kind}.jsonl"
    )


def _list_prefix(
    client: BaseClient, bucket: str, prefix: str
) -> tuple[RawListing, ...]:
    found: list[RawListing] = []
    token: str | None = None
    while True:
        kwargs: dict[str, object] = {"Bucket": bucket, "Prefix": prefix}
        if token is not None:
            kwargs["ContinuationToken"] = token
        response = client.list_objects_v2(**kwargs)
        for item in response.get("Contents", []):
            etag = str(item.get("ETag") or "").strip('"')
            if not etag:
                msg = f"{item['Key']}: listing has no ETag"
                raise BronzeError(msg)
            found.append(RawListing(key=item["Key"], etag=etag))
        if not response.get("IsTruncated"):
            break
        token = response.get("NextContinuationToken")
        if not isinstance(token, str) or token == "":
            break
    return tuple(sorted(found, key=lambda item: item.key))


def _checked(value: str, pattern: re.Pattern[str], label: str) -> str:
    if pattern.fullmatch(value) is None:
        msg = f"{label}: object metadata is not in its expected format"
        raise BronzeError(msg)
    return value


def _checked_key(key: str) -> str:
    if "'" in key or "\\" in key or not key.startswith("raw/"):
        msg = f"{key}: raw key cannot be rendered as a literal"
        raise BronzeError(msg)
    return key


def _literal(value: str) -> str:
    if "'" in value or "\\" in value:
        msg = "value cannot be rendered as a SQL literal"
        raise BronzeError(msg)
    return f"'{value}'"


def _ident(name: str) -> str:
    if "`" in name:
        msg = f"identifier cannot be quoted: {name!r}"
        raise BronzeError(msg)
    return f"`{name}`"


__all__ = [
    "DROP_PARTITION_COLUMNS",
    "Drop",
    "DropIndex",
    "drop_index",
    "is_drop_contract",
    "promote_drop_dataset",
    "read_drop",
    "render_drop_sql",
]

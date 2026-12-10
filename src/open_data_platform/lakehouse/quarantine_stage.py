"""Stage MinIO quarantine JSONL into an Iceberg table for Gold quality facts.

Findings are written as a warehouse JSONL object. Spark SQL names that path
and the columns. It does not inline finding values, so the driver log and the
Trino query history stay free of primary keys. P2-06 unions contract
violations into ``fct_*_quality_findings``. Since P3-07 each row carries
``silver_action``: whether Silver excluded the record or kept it flagged.

Since ODP-148 a run reads only the sidecars it has not staged yet. The
listing (keys and ETags, no downloads) is compared with
``lakehouse_state.quarantine_stagings`` (:mod:`quarantine_state`):

- a key that is not registered is new;
- a key whose ETag differs, or whose contract's ``silver_action`` changed,
  is replaced;
- a registered key that is no longer listed is removed;
- any other key is unchanged and is not read.

New and replaced sidecars are read, and one Spark ``MERGE`` keyed by
``(quarantine_object_key, sidecar_line)`` writes them, deleting the rows of
new, replaced and removed keys that the staged rows no longer hold: one
Iceberg commit per run. A run with nothing new writes no SQL and commits
nothing. ``--full-rebuild``, an empty registry, or a findings table that is
missing or lacks ``sidecar_line`` restages every sidecar with one
``CREATE OR REPLACE TABLE``. Both statements end with a count assertion
against the registry, so a table that drifted from it fails the step.
"""

from __future__ import annotations

import json
import re
from collections.abc import Callable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from botocore.client import BaseClient
from botocore.exceptions import ClientError

from open_data_platform.lakehouse.quarantine_state import (
    QuarantineState,
    StagedSidecar,
)
from open_data_platform.object_storage import ensure_bucket

SCHEMA = "gold_staging"
TABLE = "quarantine_findings"
_RUN_LABEL_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]*$")
# quarantine/{source_id}/{dataset}/dt=…/execution_id=…/{object}.jsonl, with
# the characters ``ingestion.paths`` allows in each segment.
_KEY_RE = re.compile(r"^quarantine/[A-Za-z0-9._=:+/-]+\.jsonl$")


def staging_key(run_label: str = "adhoc") -> str:
    """Warehouse key of the findings JSONL for one run (ADR-0024).

    The run label is part of the key, so a ``make`` run and an Airflow run do
    not overwrite each other's staging.
    """
    if _RUN_LABEL_RE.fullmatch(run_label) is None:
        msg = f"run label must be a path segment: {run_label!r}"
        raise QuarantineStageError(msg)
    return f"gold/_staging/{run_label}/{SCHEMA}/{TABLE}/rows.jsonl"


TABLE_LOCATION = f"gold/{SCHEMA}/{TABLE}"
_BUCKET_RE = re.compile(r"^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$")
# The line of the finding in its sidecar: with the object key, the row key
# the incremental MERGE matches on (ODP-148).
LINE_COLUMN = "sidecar_line"
_COLUMNS: tuple[tuple[str, str], ...] = (
    ("source_id", "STRING"),
    ("dataset", "STRING"),
    ("source_dataset", "STRING"),
    ("reason", "STRING"),
    ("field_name", "STRING"),
    ("business_key", "STRING"),
    ("record_index", "BIGINT"),
    ("quarantine_object_key", "STRING"),
    ("detail", "STRING"),
    ("silver_action", "STRING"),
    (LINE_COLUMN, "BIGINT"),
)
_VIEW = f"stage_{TABLE}"

# What Silver did with the quarantined record, from the contract (P3-07).
SILVER_ACTIONS: dict[str, str] = {
    "quarantine_exclude": "excluded",
    "quarantine_flag": "flagged",
}


@dataclass(frozen=True, slots=True)
class QuarantineFindingRow:
    """One staged contract-violation row for Gold."""

    source_id: str
    dataset: str
    source_dataset: str
    reason: str
    field: str | None
    business_key: str
    record_index: int
    quarantine_object_key: str
    detail: str
    silver_action: str = "flagged"
    sidecar_line: int = 0


class QuarantineStageError(ValueError):
    """Staging inputs or Trino write failed."""


@dataclass(frozen=True, slots=True)
class ListedSidecar:
    """One quarantine object from the listing: its key and ETag."""

    key: str
    etag: str


def list_quarantine_objects(
    client: BaseClient, bucket: str
) -> tuple[ListedSidecar, ...]:
    """Every ``.jsonl`` object under ``quarantine/`` with its ETag, by key."""
    found: list[ListedSidecar] = []
    token: str | None = None
    while True:
        kwargs: dict[str, Any] = {"Bucket": bucket, "Prefix": "quarantine/"}
        if token:
            kwargs["ContinuationToken"] = token
        response = client.list_objects_v2(**kwargs)
        for item in response.get("Contents", []):
            key = item["Key"]
            if not key.endswith(".jsonl"):
                continue
            etag = str(item.get("ETag") or "").strip('"')
            if not etag:
                msg = f"{key}: listing has no ETag"
                raise QuarantineStageError(msg)
            found.append(ListedSidecar(key=key, etag=etag))
        if not response.get("IsTruncated"):
            break
        token = response.get("NextContinuationToken")
    return tuple(sorted(found, key=lambda item: item.key))


def list_quarantine_keys(client: BaseClient, bucket: str) -> tuple[str, ...]:
    """Return every object key under ``quarantine/`` in ``bucket``."""
    return tuple(item.key for item in list_quarantine_objects(client, bucket))


def parse_quarantine_key(key: str) -> tuple[str, str]:
    """Extract ``source_id`` and ``dataset`` from a quarantine object key."""
    # quarantine/{source_id}/{dataset}/dt=…/execution_id=…/{object}.jsonl
    parts = key.split("/")
    if len(parts) < 6 or parts[0] != "quarantine":
        msg = f"unexpected quarantine key: {key}"
        raise QuarantineStageError(msg)
    return parts[1], parts[2]


def parse_finding_line(
    line: str,
    *,
    source_id: str,
    dataset: str,
    object_key: str,
    silver_action: str = "flagged",
    sidecar_line: int = 0,
) -> QuarantineFindingRow:
    """Map one JSONL finding into a staging row."""
    payload = json.loads(line)
    if not isinstance(payload, dict):
        msg = f"{object_key}: finding line must be an object"
        raise QuarantineStageError(msg)
    reason = payload.get("reason")
    if not isinstance(reason, str) or reason == "":
        msg = f"{object_key}: finding reason is required"
        raise QuarantineStageError(msg)
    primary_key = payload.get("primary_key")
    if primary_key is None:
        primary_key = {}
    if not isinstance(primary_key, dict):
        msg = f"{object_key}: primary_key must be an object"
        raise QuarantineStageError(msg)
    field = payload.get("field")
    if field is not None and not isinstance(field, str):
        msg = f"{object_key}: field must be a string or null"
        raise QuarantineStageError(msg)
    record_index = payload.get("record_index")
    if not isinstance(record_index, int) or isinstance(record_index, bool):
        msg = f"{object_key}: record_index must be an integer"
        raise QuarantineStageError(msg)
    business_key = json.dumps(primary_key, ensure_ascii=False, sort_keys=True)
    detail = f"{reason} at record_index={record_index}"
    return QuarantineFindingRow(
        source_id=source_id,
        dataset=dataset,
        source_dataset=f"{source_id}.{dataset}",
        reason=reason,
        field=field,
        business_key=business_key,
        record_index=record_index,
        quarantine_object_key=object_key,
        detail=detail,
        silver_action=silver_action,
        sidecar_line=sidecar_line,
    )


def silver_actions() -> dict[tuple[str, str], str]:
    """``(source_id, dataset) -> excluded | flagged`` from the shipped contracts."""
    from open_data_platform.contracts.load import load_lakehouse_contracts

    return {
        (contract.source_id, contract.dataset): SILVER_ACTIONS[contract.on_invalid]
        for contract in load_lakehouse_contracts()
        if contract.on_invalid in SILVER_ACTIONS
    }


def sidecar_policy(
    key: str, actions: Mapping[tuple[str, str], str]
) -> tuple[str, str, str] | None:
    """``(source_id, dataset, silver_action)`` of a sidecar to stage.

    ``None`` for a Bronze-only source: it is not in Silver yet, so nothing
    was excluded or flagged there; its Silver issue (BioGuardia: ODP-149)
    stages these findings. A dataset without a quarantine policy fails with
    its name, so no finding is dropped silently.
    """
    from open_data_platform.contracts.model import BRONZE_ONLY_SOURCES

    source_id, dataset = parse_quarantine_key(key)
    if source_id in BRONZE_ONLY_SOURCES:
        return None
    action = actions.get((source_id, dataset))
    if action is None:
        msg = f"{key}: no quarantine policy for {source_id}.{dataset}"
        raise QuarantineStageError(msg)
    return source_id, dataset, action


def parse_sidecar(
    body: bytes, *, key: str, source_id: str, dataset: str, silver_action: str
) -> tuple[QuarantineFindingRow, ...]:
    """Every finding of one sidecar body, with its line in the sidecar."""
    rows: list[QuarantineFindingRow] = []
    for line_no, line in enumerate(body.decode("utf-8").splitlines()):
        if line == "":
            continue
        try:
            rows.append(
                parse_finding_line(
                    line,
                    source_id=source_id,
                    dataset=dataset,
                    object_key=key,
                    silver_action=silver_action,
                    sidecar_line=line_no,
                )
            )
        except json.JSONDecodeError as exc:
            msg = f"{key}: line {line_no} is not JSON"
            raise QuarantineStageError(msg) from exc
    return tuple(rows)


def iter_quarantine_rows(
    client: BaseClient,
    bucket: str,
    keys: Sequence[str] | None = None,
    actions: Mapping[tuple[str, str], str] | None = None,
) -> Iterator[QuarantineFindingRow]:
    """Yield staged rows for every quarantine object (or ``keys``).

    ``actions`` maps each dataset to what Silver did with its quarantined
    records; a sidecar of a dataset without a quarantine policy fails.
    """
    known = silver_actions() if actions is None else actions
    for key in keys if keys is not None else list_quarantine_keys(client, bucket):
        policy = sidecar_policy(key, known)
        if policy is None:
            continue
        source_id, dataset, action = policy
        body = client.get_object(Bucket=bucket, Key=key)["Body"].read()
        yield from parse_sidecar(
            body, key=key, source_id=source_id, dataset=dataset, silver_action=action
        )


@dataclass(frozen=True, slots=True)
class SidecarToRead:
    """A new or replaced sidecar, with the policy its findings carry."""

    key: str
    source_id: str
    dataset: str
    silver_action: str


@dataclass(frozen=True, slots=True)
class StagingPlan:
    """What one run reads and replaces, decided from the listing alone."""

    full: bool
    listed: int
    to_read: tuple[SidecarToRead, ...]
    new: tuple[str, ...]
    replaced: tuple[str, ...]
    removed: tuple[str, ...]
    kept_findings: int

    @property
    def changed(self) -> bool:
        """Whether the run has anything to write."""
        return self.full or bool(self.to_read or self.removed)


def plan_staging(
    listed: Sequence[ListedSidecar],
    staged: Mapping[str, StagedSidecar],
    actions: Mapping[tuple[str, str], str],
    *,
    full: bool,
) -> StagingPlan:
    """Classify the listed sidecars against the registry. Reads no object.

    Every listed key is checked for a quarantine policy, unchanged ones too,
    before anything is written. Bronze-only keys are left out and stay
    unregistered. With ``full``, every eligible key is read and nothing is
    kept.
    """
    eligible: dict[str, tuple[ListedSidecar, SidecarToRead]] = {}
    for item in listed:
        policy = sidecar_policy(item.key, actions)
        if policy is None:
            continue
        eligible[item.key] = (item, SidecarToRead(item.key, *policy))
    if full:
        return StagingPlan(
            full=True,
            listed=len(listed),
            to_read=tuple(read for _item, read in eligible.values()),
            new=tuple(eligible),
            replaced=(),
            removed=(),
            kept_findings=0,
        )
    new: list[str] = []
    replaced: list[str] = []
    to_read: list[SidecarToRead] = []
    kept = 0
    for key, (item, read) in eligible.items():
        current = staged.get(key)
        if current is None:
            new.append(key)
        elif current.etag != item.etag or current.silver_action != read.silver_action:
            replaced.append(key)
        else:
            kept += current.finding_count
            continue
        to_read.append(read)
    removed = tuple(sorted(key for key in staged if key not in eligible))
    return StagingPlan(
        full=False,
        listed=len(listed),
        to_read=tuple(to_read),
        new=tuple(new),
        replaced=tuple(replaced),
        removed=removed,
        kept_findings=kept,
    )


def encode_findings_jsonl(rows: Sequence[QuarantineFindingRow]) -> bytes:
    """Encode staged findings as JSONL. Every value is a JSON string or null."""
    lines: list[str] = []
    for row in rows:
        payload = {
            "source_id": _text(row.source_id, "source_id"),
            "dataset": _text(row.dataset, "dataset"),
            "source_dataset": _text(row.source_dataset, "source_dataset"),
            "reason": _text(row.reason, "reason"),
            "field_name": None if row.field is None else _text(row.field, "field"),
            "business_key": _text(row.business_key, "business_key"),
            "record_index": str(row.record_index),
            "quarantine_object_key": _text(
                row.quarantine_object_key, "quarantine_object_key"
            ),
            "detail": _text(row.detail, "detail"),
            "silver_action": _text(row.silver_action, "silver_action"),
            LINE_COLUMN: str(row.sidecar_line),
        }
        lines.append(json.dumps(payload, ensure_ascii=False, separators=(",", ":")))
    if not lines:
        return b""
    return ("\n".join(lines) + "\n").encode("utf-8")


def render_load_sql(
    *,
    warehouse_bucket: str,
    row_count: int,
    run_label: str = "adhoc",
) -> str:
    """Spark SQL that replaces the findings table from the staging object.

    One ``CREATE OR REPLACE TABLE ... AS SELECT``: a single Iceberg commit, so
    readers never see the table missing or empty during a failed run. The
    table must then hold exactly ``row_count`` rows.

    The statement names the warehouse path and the columns. Finding values
    stay in the JSONL object.
    """
    bucket = _require_bucket(warehouse_bucket)
    _require_count("row_count", row_count)
    lines = _source_view(bucket, row_count, run_label)
    lines.extend(
        [
            f"CREATE OR REPLACE TABLE {_table()}",
            "USING iceberg",
            f"LOCATION 's3a://{bucket}/{TABLE_LOCATION}'",
            "TBLPROPERTIES ('format-version' = '2')",
            f"AS SELECT * FROM {_quote(_VIEW)};",
            "",
        ]
    )
    lines.extend(_count_check(row_count))
    return "\n".join(lines) + "\n"


def render_merge_sql(
    *,
    warehouse_bucket: str,
    row_count: int,
    replaced_keys: Sequence[str],
    expected_rows: int,
    run_label: str = "adhoc",
) -> str:
    """Spark SQL that merges the staged findings into the existing table.

    One ``MERGE`` keyed by object key and sidecar line: staged rows update or
    insert, and rows of ``replaced_keys`` (new, replaced and removed sidecars)
    that the staging no longer holds are deleted, in the same commit. The
    table must then hold ``expected_rows`` rows.

    The statement names the staging path, the columns and the replaced object
    keys (layout paths). Finding values stay in the JSONL object.
    """
    bucket = _require_bucket(warehouse_bucket)
    _require_count("row_count", row_count)
    _require_count("expected_rows", expected_rows)
    if not replaced_keys:
        msg = "an incremental MERGE needs the keys it replaces"
        raise QuarantineStageError(msg)
    literals = ", ".join(_key_literal(key) for key in sorted(set(replaced_keys)))
    key_column = _quote("quarantine_object_key")
    line_column = _quote(LINE_COLUMN)
    lines = _source_view(bucket, row_count, run_label)
    lines.extend(
        [
            f"MERGE INTO {_table()} AS t",
            f"USING {_quote(_VIEW)} AS s",
            f"ON t.{key_column} = s.{key_column} AND t.{line_column} = s.{line_column}",
            "WHEN MATCHED THEN UPDATE SET *",
            "WHEN NOT MATCHED THEN INSERT *",
            "WHEN NOT MATCHED BY SOURCE",
            f"  AND t.{key_column} IN ({literals})",
            "THEN DELETE;",
            "",
        ]
    )
    lines.extend(_count_check(expected_rows))
    return "\n".join(lines) + "\n"


@dataclass(frozen=True, slots=True)
class StageIO:
    """Object storage, registry and catalog access for one staging run."""

    client: BaseClient
    state: QuarantineState
    # Current columns of the findings table, or ``None`` when it is absent.
    table_columns: Callable[[], tuple[str, ...] | None]


@dataclass(frozen=True, slots=True)
class StagingRun:
    """What one run read and the Spark SQL that writes it (``None``: nothing)."""

    plan: StagingPlan
    full_reason: str | None
    row_count: int
    expected_rows: int
    sql: str | None
    staged: tuple[StagedSidecar, ...]


def prepare_staging(
    io: StageIO,
    *,
    raw_bucket: str,
    warehouse_bucket: str,
    run_label: str,
    full_rebuild: bool,
    actions: Mapping[tuple[str, str], str] | None = None,
) -> StagingRun:
    """Plan the run, read new and replaced sidecars, write the staging JSONL.

    The registry is not written here: the caller records ``staged`` and the
    plan's ``removed`` keys after Spark has committed ``sql``.
    """
    raw = _require_bucket(raw_bucket)
    wh = _require_bucket(warehouse_bucket)
    registered = io.state.staged()
    full_reason = _full_reason(full_rebuild, registered, io.table_columns)
    plan = plan_staging(
        list_quarantine_objects(io.client, raw),
        registered,
        silver_actions() if actions is None else actions,
        full=full_reason is not None,
    )
    rows: list[QuarantineFindingRow] = []
    staged: list[StagedSidecar] = []
    for item in plan.to_read:
        response = io.client.get_object(Bucket=raw, Key=item.key)
        # The ETag of the bytes read, not the listing's: a sidecar rewritten
        # in between is registered under the version that was staged.
        etag = str(response.get("ETag") or "").strip('"')
        if not etag:
            msg = f"{item.key}: object has no ETag"
            raise QuarantineStageError(msg)
        found = parse_sidecar(
            response["Body"].read(),
            key=item.key,
            source_id=item.source_id,
            dataset=item.dataset,
            silver_action=item.silver_action,
        )
        rows.extend(found)
        staged.append(
            StagedSidecar(
                key=item.key,
                etag=etag,
                source_id=item.source_id,
                dataset=item.dataset,
                silver_action=item.silver_action,
                finding_count=len(found),
            )
        )
    expected = plan.kept_findings + len(rows)
    ensure_bucket(io.client, wh)
    if rows:
        io.client.put_object(
            Bucket=wh,
            Key=staging_key(run_label),
            Body=encode_findings_jsonl(rows),
            ContentType="application/x-ndjson",
        )
    else:
        _delete_staging_object(io.client, wh, run_label)
    if plan.full:
        sql: str | None = render_load_sql(
            warehouse_bucket=wh, row_count=len(rows), run_label=run_label
        )
    elif plan.changed:
        sql = render_merge_sql(
            warehouse_bucket=wh,
            row_count=len(rows),
            replaced_keys=(*(item.key for item in plan.to_read), *plan.removed),
            expected_rows=expected,
            run_label=run_label,
        )
    else:
        sql = None
    return StagingRun(
        plan=plan,
        full_reason=full_reason,
        row_count=len(rows),
        expected_rows=expected,
        sql=sql,
        staged=tuple(staged),
    )


def summary(run: StagingRun) -> str:
    """One line of counts for the step log (no keys, no values)."""
    plan = run.plan
    mode = f"full restage ({run.full_reason})" if plan.full else "incremental"
    return (
        f"stage-quarantine: {mode}; listed {plan.listed}, read {len(plan.to_read)} "
        f"(new {len(plan.new)}, replaced {len(plan.replaced)}), "
        f"removed {len(plan.removed)}, findings staged {run.row_count}, "
        f"table rows expected {run.expected_rows}"
    )


def write_sql(destination: Path, sql: str | None) -> None:
    """Write the single Spark script, replacing a previous file in the directory.

    ``None`` leaves the directory without a script.
    """
    if destination.exists() and not destination.is_dir():
        msg = "the quarantine SQL path must be a directory"
        raise QuarantineStageError(msg)
    destination.mkdir(parents=True, exist_ok=True)
    expected = "quarantine_findings.sql"
    for child in destination.glob("*.sql"):
        if sql is None or child.name != expected:
            child.unlink()
    if sql is not None:
        (destination / expected).write_text(sql, encoding="utf-8")


def _full_reason(
    full_rebuild: bool,
    registered: Mapping[str, StagedSidecar],
    table_columns: Callable[[], tuple[str, ...] | None],
) -> str | None:
    if full_rebuild:
        return "--full-rebuild"
    if not registered:
        return "no staged sidecar registered"
    columns = table_columns()
    if columns is None:
        return f"{SCHEMA}.{TABLE} is missing"
    if LINE_COLUMN not in columns:
        return f"{SCHEMA}.{TABLE} has no {LINE_COLUMN}"
    return None


def _source_view(bucket: str, row_count: int, run_label: str) -> list[str]:
    """Statements that define the typed staging view (empty when no rows)."""
    lines = [
        f"-- {SCHEMA}.{TABLE}",
        "-- values stay in the staging JSONL; this script names the path only",
        f"CREATE NAMESPACE IF NOT EXISTS {SCHEMA};",
        "",
    ]
    view = _quote(_VIEW)
    if row_count == 0:
        nulls = ",\n".join(
            f"  CAST(NULL AS {kind}) AS {_quote(name)}" for name, kind in _COLUMNS
        )
        lines.extend(
            [
                f"CREATE OR REPLACE TEMPORARY VIEW {view} AS",
                "SELECT * FROM (",
                "SELECT",
                nulls,
                ") empty_staging",
                "WHERE 1 = 0;",
                "",
            ]
        )
        return lines
    staging = f"s3a://{bucket}/{staging_key(run_label)}"
    raw_view = _quote(f"{_VIEW}_json")
    select_sql = ",\n".join(
        f"  CAST({_quote(name)} AS {kind}) AS {_quote(name)}" for name, kind in _COLUMNS
    )
    lines.extend(
        [
            f"CREATE OR REPLACE TEMPORARY VIEW {raw_view}",
            "USING json",
            "OPTIONS (",
            f"  path '{staging}',",
            "  mode 'FAILFAST',",
            "  multiline 'false'",
            ");",
            "",
            f"CREATE OR REPLACE TEMPORARY VIEW {view} AS",
            "SELECT",
            select_sql,
            f"FROM {raw_view};",
            "",
        ]
    )
    return lines


def _count_check(expected_rows: int) -> list[str]:
    message = (
        f"{SCHEMA}.{TABLE} row count differs from the staging registry; "
        "run make live-rebuild"
    )
    return [
        f"SELECT assert_true(COUNT(*) = {expected_rows}, '{message}') AS count_matches",
        f"FROM {_table()};",
        f"SELECT COUNT(*) AS row_count FROM {_table()};",
    ]


def _table() -> str:
    return f"{SCHEMA}.{_quote(TABLE)}"


def _text(value: str, name: str) -> str:
    if not isinstance(value, str):
        msg = f"{name} must be a string"
        raise QuarantineStageError(msg)
    return value


def _require_count(name: str, value: int) -> None:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        msg = f"{name} must be a non-negative integer: {value!r}"
        raise QuarantineStageError(msg)


def _require_bucket(bucket: str) -> str:
    if _BUCKET_RE.fullmatch(bucket) is None:
        msg = f"bucket name is not a simple S3 identifier: {bucket!r}"
        raise QuarantineStageError(msg)
    return bucket


def _key_literal(key: str) -> str:
    """A quarantine key as a SQL string literal. Only layout keys are accepted."""
    parse_quarantine_key(key)
    if _KEY_RE.fullmatch(key) is None or "'" in key or "\\" in key:
        msg = f"{key}: quarantine key cannot be rendered as a literal"
        raise QuarantineStageError(msg)
    return f"'{key}'"


def _quote(name: str) -> str:
    if name == "" or "`" in name or "\x00" in name:
        msg = f"identifier cannot be quoted: {name!r}"
        raise QuarantineStageError(msg)
    return f"`{name}`"


def _delete_staging_object(client: BaseClient, bucket: str, run_label: str) -> None:
    try:
        client.delete_object(Bucket=bucket, Key=staging_key(run_label))
    except ClientError:
        return

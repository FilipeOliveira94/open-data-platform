"""Land the BioGuardia daily export drops in raw (ODP-94).

A drop is ``odp-landing/<source>/export_date=D/export_version=N/``: one gzip
file per table, ``_manifest.json``, and ``_SUCCESS`` (written last). The
lander:

1. picks the newest version of D that is complete (``_SUCCESS``) and released
   (manifest ``released_at`` not after now). A drop written in advance with
   ``--allow-future`` is ignored until its release time;
2. verifies every file before writing anything: SHA-256 and bytes of the gzip
   file, then the record count and the contract classification, streamed. The
   ids that other tables refer to come from the drop's own ``species`` and
   ``zones`` files (ODP-189). A missing, short, mismatched, or unreadable
   file, or one of those two without ids, raises ``DropRejected`` and nothing
   lands;
3. lands each table file byte for byte at
   ``raw/<source>/<table>/dt=D/execution_id=D-vN/<file>``, its quarantine
   sidecar, and its ``_COMPLETE``; then the manifest, unchanged, at
   ``raw/<source>/export_manifest/dt=D/execution_id=D-vN/manifest.json`` with
   its ``_COMPLETE`` last. That marker means the whole drop landed;
4. records one coverage row per table and one for the manifest (ADR-0025).

``dt=`` is the export date, so the same date and version always write the
same keys: a re-run overwrites, and a version 2 is a new execution beside
version 1. The highest landed version of a date supersedes the lower ones.

The lander reads only ``<source>/export_date=…/`` keys of the landing bucket
and never the evaluation bucket. Logs and errors carry names, counts, and
paths, never a record value.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import sys
import tempfile
from collections.abc import Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import TYPE_CHECKING

from botocore.exceptions import ClientError

from open_data_platform.contracts.load import load_contracts
from open_data_platform.contracts.records import (
    PayloadStructureError,
    encode_findings,
    key_values,
)
from open_data_platform.contracts.stream import classify_stream, iter_payload_records
from open_data_platform.ingestion import bioguardia
from open_data_platform.ingestion.coverage import (
    DAILY,
    CoverageError,
    CoverageRecord,
    CoverageSink,
)
from open_data_platform.ingestion.paths import build_completion_marker_key
from open_data_platform.ingestion.pipeline_log import (
    configure_cli_logging,
    log_failure,
    log_stage,
)
from open_data_platform.ingestion.quarantine import write_quarantine_object
from open_data_platform.ingestion.writer import (
    clear_completion_marker,
    object_name_of,
    write_completion_marker,
    write_raw_object,
)
from open_data_platform.step_failure import current_run_id, report

if TYPE_CHECKING:
    from botocore.client import BaseClient

    from open_data_platform.contracts.model import DataContract
    from open_data_platform.ingestion.bioguardia.landing_lineage import LandingLineage

MANIFEST_NAME = "_manifest.json"
SUCCESS_NAME = "_SUCCESS"
RAW_MANIFEST_NAME = "manifest.json"
# CLI exit status: the drop is not released yet (``status``, ``land``).
WAIT_EXIT_CODE = 75
# ``status``: the release deadline passed with no released drop.
OVERDUE_EXIT_CODE = 76
# ``land``: the drop failed its manifest checks; a retry cannot fix it.
REJECTED_EXIT_CODE = 77

_CHUNK = 8 * 1024 * 1024
_SHA256_RE = re.compile(r"[0-9a-f]{64}\Z")


class LandingError(ValueError):
    """The landing could not run. Names the step, never a record value."""

    # Its lineage names the manifest of the drop (landing_lineage.py).
    about_the_drop = False


class DropRejected(LandingError):
    """The drop failed a manifest check; nothing of it landed.

    ``dataset`` is the table of the file at fault, when there is one.
    """

    about_the_drop = True

    def __init__(self, message: str, dataset: str = "") -> None:
        super().__init__(message)
        self.dataset = dataset


class DropNotReady(LandingError):
    """No complete, released version of the export date exists yet."""

    about_the_drop = True


class DropOverdue(LandingError):
    """The release deadline passed with no released drop."""

    about_the_drop = True


@dataclass(frozen=True, slots=True)
class ManifestTable:
    """One table entry of a manifest."""

    table: str
    file: str
    rows: int
    bytes: int
    sha256: str
    columns: tuple[str, ...]
    schema_version: int = 1


@dataclass(frozen=True, slots=True)
class Drop:
    """A complete drop: its identity, release time and manifest."""

    source_id: str
    export_date: date
    version: int
    released_at: datetime
    manifest_body: bytes
    tables: tuple[ManifestTable, ...]

    @property
    def prefix(self) -> str:
        return version_prefix(self.source_id, self.export_date, self.version)

    @property
    def execution_id(self) -> str:
        return execution_id_of(self.export_date, self.version)

    @property
    def label(self) -> str:
        return f"{self.source_id} {self.export_date.isoformat()} v{self.version}"


@dataclass(frozen=True, slots=True)
class VerifiedTable:
    """A table file that passed its checks, staged on local disk."""

    entry: ManifestTable
    contract: DataContract
    path: Path
    sidecar: bytes | None
    finding_count: int


@dataclass(frozen=True, slots=True)
class LandResult:
    """What one ``land`` call wrote."""

    landed: tuple[str, ...]
    skipped: tuple[str, ...] = ()
    rejected: tuple[str, ...] = ()
    outside_lookback: str | None = None


def date_prefix(source_id: str, export_date: date) -> str:
    return f"{source_id}/export_date={export_date.isoformat()}/"


def version_prefix(source_id: str, export_date: date, version: int) -> str:
    return f"{date_prefix(source_id, export_date)}export_version={version}/"


def execution_id_of(export_date: date, version: int) -> str:
    """The raw execution id of a drop: ``<export date>-v<version>``."""
    return f"{export_date.isoformat()}-v{version}"


def export_date_of_window(window_start: datetime) -> date:
    """The export date whose window starts at ``window_start``.

    The DAG's data interval starts at local midnight (``-03:00``).
    """
    if window_start.tzinfo is None:
        msg = "window start must be timezone-aware"
        raise LandingError(msg)
    local = window_start.astimezone(bioguardia.AGENCY_TZ)
    if (local.hour, local.minute, local.second, local.microsecond) != (0, 0, 0, 0):
        msg = "window start must be local midnight (-03:00)"
        raise LandingError(msg)
    return local.date()


# --- Reading the landing bucket ------------------------------------------------


def list_versions(
    client: BaseClient, bucket: str, source_id: str, export_date: date
) -> tuple[int, ...]:
    """The versions of an export date that have ``_SUCCESS``, ascending."""
    prefix = date_prefix(source_id, export_date)
    pattern = re.compile(re.escape(prefix) + r"export_version=([1-9][0-9]*)/_SUCCESS\Z")
    versions: set[int] = set()
    for key in _list_sizes(client, bucket, prefix):
        match = pattern.match(key)
        if match:
            versions.add(int(match.group(1)))
    return tuple(sorted(versions))


def _list_sizes(client: BaseClient, bucket: str, prefix: str) -> dict[str, int]:
    """Every key under ``prefix`` with its size in bytes."""
    sizes: dict[str, int] = {}
    token: str | None = None
    while True:
        kwargs: dict[str, object] = {"Bucket": bucket, "Prefix": prefix}
        if token:
            kwargs["ContinuationToken"] = token
        response = client.list_objects_v2(**kwargs)
        for item in response.get("Contents", []) or []:
            sizes[str(item["Key"])] = int(item.get("Size", -1))
        if not response.get("IsTruncated"):
            break
        token = str(response.get("NextContinuationToken") or "")
        if not token:
            break
    return sizes


def read_drop(
    client: BaseClient,
    bucket: str,
    source_id: str,
    export_date: date,
    version: int,
    contracts: Mapping[str, DataContract],
) -> Drop:
    """Read and check ``_SUCCESS`` and the manifest of one drop.

    The manifest's SHA-256 must equal the one ``_SUCCESS`` holds, and its
    source, date, version and tables must match the path and the contracts.
    """
    prefix = version_prefix(source_id, export_date, version)
    label = f"{source_id} {export_date.isoformat()} v{version}"
    success = _json_object(
        _get_bytes(client, bucket, prefix + SUCCESS_NAME, label), label, SUCCESS_NAME
    )
    body = _get_bytes(client, bucket, prefix + MANIFEST_NAME, label)
    if success.get("manifest_sha256") != hashlib.sha256(body).hexdigest():
        msg = f"{label}: {MANIFEST_NAME} does not match the SHA-256 in {SUCCESS_NAME}"
        raise DropRejected(msg)
    manifest = _json_object(body, label, MANIFEST_NAME)
    for name, value, expected in (
        ("source_id", manifest.get("source_id"), source_id),
        ("export_date", manifest.get("export_date"), export_date.isoformat()),
        ("export_version", manifest.get("export_version"), version),
        ("_SUCCESS source_id", success.get("source_id"), source_id),
        ("_SUCCESS export_date", success.get("export_date"), export_date.isoformat()),
        ("_SUCCESS export_version", success.get("export_version"), version),
    ):
        if value != expected:
            msg = f"{label}: manifest field {name} does not match the drop path"
            raise DropRejected(msg)
    released_at = _released_at(manifest.get("released_at"), label)
    tables = _manifest_tables(manifest, label, contracts)
    if manifest.get("table_count") != len(tables) or success.get("table_count") != len(
        tables
    ):
        msg = f"{label}: table_count does not match the manifest's tables"
        raise DropRejected(msg)
    missing = bioguardia.expected_tables(contracts, export_date) - {
        table.table for table in tables
    }
    if missing:
        msg = f"{label}: manifest lacks expected tables {','.join(sorted(missing))}"
        raise DropRejected(msg)
    return Drop(
        source_id=source_id,
        export_date=export_date,
        version=version,
        released_at=released_at,
        manifest_body=body,
        tables=tables,
    )


def ready_drop(
    client: BaseClient,
    bucket: str,
    source_id: str,
    export_date: date,
    contracts: Mapping[str, DataContract],
    *,
    now: datetime,
    version: int | None = None,
    lineage: LandingLineage | None = None,
) -> Drop | None:
    """The newest complete drop of the date released by ``now``, or None.

    A newer version that is not released yet does not hide a released one,
    and is never returned. ``version`` asks for one version only.
    """
    if lineage:
        lineage.looking_for(export_date, version or 1, contracts)
    versions = list_versions(client, bucket, source_id, export_date)
    if version is not None:
        versions = tuple(v for v in versions if v == version)
    for candidate in sorted(versions, reverse=True):
        if lineage:
            lineage.looking_for(export_date, candidate, contracts)
        drop = read_drop(client, bucket, source_id, export_date, candidate, contracts)
        if drop.released_at <= now:
            return drop
        log_stage(
            "drop_not_released",
            source_id=source_id,
            export_date=export_date.isoformat(),
            export_version=candidate,
        )
    return None


def drop_status(
    client: BaseClient,
    bucket: str,
    source_id: str,
    export_date: date,
    contracts: Mapping[str, DataContract],
    *,
    now: datetime,
    lineage: LandingLineage | None = None,
) -> str:
    """``ready``, ``waiting``, or ``overdue`` (the sensor's three outcomes).

    Overdue means no released drop by the expected release time plus
    ``RELEASE_DEADLINE``; in a catchup an old missing date is overdue at once.
    """
    if ready_drop(
        client, bucket, source_id, export_date, contracts, now=now, lineage=lineage
    ):
        return "ready"
    _, window_end = bioguardia.export_window(export_date)
    deadline = (
        window_end + bioguardia.RELEASE_LAG[source_id] + bioguardia.RELEASE_DEADLINE
    )
    return "overdue" if now > deadline else "waiting"


# --- Verifying -----------------------------------------------------------------


def verify_drop(
    client: BaseClient,
    bucket: str,
    drop: Drop,
    contracts: Mapping[str, DataContract],
    work_dir: Path,
) -> tuple[VerifiedTable, ...]:
    """Check every file of ``drop`` against its manifest entry and contract.

    Every file is streamed to ``work_dir`` first, while its SHA-256 and bytes
    are computed, so the ids that other tables refer to come from checked
    files whatever the manifest's order. Then each file's records are counted
    and classified, streamed. Raises ``DropRejected`` on the first failure.
    Nothing is written to raw here. A missing or truncated file is caught from
    the listing first, before any download.
    """
    sizes = _list_sizes(client, bucket, drop.prefix)
    for entry in drop.tables:
        _check_size(drop, entry, sizes.get(drop.prefix + entry.file))
    for entry in drop.tables:
        path = work_dir / entry.file
        size, digest = _download(
            client, bucket, drop.prefix + entry.file, path, drop, entry
        )
        _check_size(drop, entry, size)
        if digest != entry.sha256:
            msg = f"{drop.label}: {entry.file} does not match its manifest SHA-256"
            raise DropRejected(msg, entry.table)
    parents = _referenced_ids(drop, contracts, work_dir)
    verified: list[VerifiedTable] = []
    for entry in drop.tables:
        # The fields of the file's schema version: the CSV header and JSONL
        # keys of an earlier version lack the fields a later one added. Date
        # ranges count from the drop's own date, not from the run's (ODP-196).
        contract = (
            contracts[entry.table]
            .for_schema_version(entry.schema_version)
            .for_export_date(drop.export_date)
        )
        path = work_dir / entry.file
        with _unreadable_rejects(drop, entry):
            result = classify_stream(
                contract,
                lambda c=contract, p=path: _records_of(c, p),
                parents=parents,
                work_dir=work_dir,
            )
        if result.record_count != entry.rows:
            msg = (
                f"{drop.label}: {entry.file} has {result.record_count} records, "
                f"the manifest says {entry.rows}"
            )
            raise DropRejected(msg, entry.table)
        sidecar: bytes | None = None
        if result.findings:
            if contract.on_invalid == "fail_batch":
                msg = (
                    f"{drop.label}: {entry.file} has invalid records and its "
                    "contract fails the batch"
                )
                raise DropRejected(msg, entry.table)
            sidecar = encode_findings(result.findings)
        verified.append(
            VerifiedTable(
                entry=entry,
                contract=contract,
                path=path,
                sidecar=sidecar,
                finding_count=len(result.findings),
            )
        )
        log_stage(
            "file_verified",
            source_id=drop.source_id,
            export_date=drop.export_date.isoformat(),
            export_version=drop.version,
            table=entry.table,
            record_count=result.record_count,
            byte_count=entry.bytes,
            finding_count=len(result.findings),
        )
    return tuple(verified)


def _referenced_ids(
    drop: Drop, contracts: Mapping[str, DataContract], work_dir: Path
) -> dict[str, frozenset[object]]:
    """The ids of each table that the drop's other tables refer to.

    They come from the drop's own files, so a version 2 is checked against
    its own snapshot. ``load_contracts`` allows a reference only to a table of
    every drop, and ``read_drop`` rejects a drop that lacks one. Without ids,
    every row that refers to the table would be flagged, so that rejects the
    drop too.
    """
    ids: dict[str, frozenset[object]] = {}
    entries = {entry.table: entry for entry in drop.tables}
    referenced = {n for table in entries for n in contracts[table].referenced_datasets}
    for name in sorted(referenced):
        entry = entries[name]
        contract = contracts[name].for_schema_version(entry.schema_version)
        with _unreadable_rejects(drop, entry):
            ids[name] = key_values(
                contract, _records_of(contract, work_dir / entry.file)
            )
        if not ids[name]:
            msg = f"{drop.label}: {entry.file} has no ids, and other tables refer to it"
            raise DropRejected(msg, name)
    return ids


@contextmanager
def _unreadable_rejects(drop: Drop, entry: ManifestTable) -> Iterator[None]:
    """Reject the drop when the file's payload cannot be read as records."""
    try:
        yield
    except PayloadStructureError as exc:
        msg = f"{drop.label}: {entry.file} is unreadable ({exc})"
        raise DropRejected(msg, entry.table) from exc


# --- Landing -------------------------------------------------------------------


def write_drop(
    client: BaseClient,
    *,
    raw_bucket: str,
    drop: Drop,
    verified: Sequence[VerifiedTable],
    ingestion_ts: datetime,
    coverage: CoverageSink | None,
    dag_id: str | None = None,
    airflow_run_id: str | None = None,
    frequency: str = DAILY,
) -> None:
    """Write the verified files, the manifest, the markers, then coverage.

    The drop marker (the manifest's ``_COMPLETE``) is cleared first and
    written last, so a write that fails halfway leaves the drop incomplete,
    and a retry rewrites the same keys.
    """
    partition = drop.export_date
    execution_id = drop.execution_id
    common = {
        "bucket": raw_bucket,
        "source_id": drop.source_id,
        "execution_id": execution_id,
        "ingestion_ts": ingestion_ts,
        "partition_date": partition,
    }
    clear_completion_marker(client, dataset=bioguardia.DROP_DATASET, **common)
    for item in verified:
        table = item.entry.table
        clear_completion_marker(client, dataset=table, **common)
        result = write_raw_object(
            client,
            body=item.path,
            dataset=table,
            object_name=item.entry.file,
            content_type="application/gzip",
            **common,
        )
        write_quarantine_object(
            client,
            bucket=raw_bucket,
            source_id=drop.source_id,
            dataset=table,
            execution_id=execution_id,
            object_name=item.entry.file,
            ingestion_ts=result.metadata.ingestion_ts,
            body=item.sidecar,
            partition_date=partition,
        )
        write_completion_marker(
            client,
            dataset=table,
            object_names=(object_name_of(result.key),),
            **common,
        )
    manifest = write_raw_object(
        client,
        body=drop.manifest_body,
        dataset=bioguardia.DROP_DATASET,
        object_name=RAW_MANIFEST_NAME,
        content_type="application/json",
        **common,
    )
    write_completion_marker(
        client,
        dataset=bioguardia.DROP_DATASET,
        object_names=(object_name_of(manifest.key),),
        **common,
    )
    log_stage(
        "drop_landed",
        source_id=drop.source_id,
        export_date=drop.export_date.isoformat(),
        export_version=drop.version,
        execution_id=execution_id,
        table_count=len(verified),
        record_count=sum(item.entry.rows for item in verified),
        finding_count=sum(item.finding_count for item in verified),
    )
    if coverage is None:
        return
    window_start, window_end = bioguardia.export_window(drop.export_date)
    records = [
        CoverageRecord(
            source_id=drop.source_id,
            dataset=dataset,
            execution_id=execution_id,
            frequency=frequency,
            window_start=window_start,
            window_end=window_end,
            row_count=rows,
            dag_id=dag_id,
            airflow_run_id=airflow_run_id,
        )
        for dataset, rows in (
            *((item.entry.table, item.entry.rows) for item in verified),
            (bioguardia.DROP_DATASET, sum(item.entry.rows for item in verified)),
        )
    ]
    try:
        coverage.record(records)
    except CoverageError as exc:
        # The drop marker means "landed and recorded": without it, a retry
        # (or a later run's lookback) lands the drop again and records it.
        clear_completion_marker(client, dataset=bioguardia.DROP_DATASET, **common)
        raise LandingError(str(exc)) from exc
    log_stage(
        "coverage_recorded",
        source_id=drop.source_id,
        export_date=drop.export_date.isoformat(),
        dataset_count=len(records),
    )


def landed_version(
    client: BaseClient,
    raw_bucket: str,
    source_id: str,
    export_date: date,
    versions: Sequence[int],
) -> int | None:
    """The highest of ``versions`` whose drop marker exists in raw."""
    for version in sorted(versions, reverse=True):
        key = build_completion_marker_key(
            source_id=source_id,
            dataset=bioguardia.DROP_DATASET,
            execution_id=execution_id_of(export_date, version),
            ingestion_date=export_date,
        )
        try:
            client.head_object(Bucket=raw_bucket, Key=key)
        except ClientError as exc:
            if _not_found(exc):
                continue
            raise
        return version
    return None


def land(
    client: BaseClient,
    *,
    landing_bucket: str,
    raw_bucket: str,
    source_id: str,
    export_date: date,
    now: datetime,
    ingestion_ts: datetime,
    work_root: Path | None = None,
    coverage: CoverageSink | None = None,
    dag_id: str | None = None,
    airflow_run_id: str | None = None,
    version: int | None = None,
    lookback_days: int = bioguardia.LOOKBACK_DAYS,
    contracts: Sequence[DataContract] | None = None,
    lineage: LandingLineage | None = None,
) -> LandResult:
    """Land the export date's drop, then any newer released version of the
    previous ``lookback_days`` dates (a version 2).

    The export date always (re)lands: a re-run overwrites the same keys. A
    lookback date lands only when its newest released version is above 1 and
    above the version already in raw. Raises ``DropNotReady`` when the date
    has no released drop, and ``DropRejected`` when a drop fails its checks.
    """
    if source_id not in bioguardia.SOURCES:
        msg = f"unknown BioGuardia source: {source_id}"
        raise LandingError(msg)
    if now.tzinfo is None or ingestion_ts.tzinfo is None:
        msg = "now and ingestion_ts must be timezone-aware"
        raise LandingError(msg)
    by_table = _contracts_for(source_id, contracts)
    drop = ready_drop(
        client,
        landing_bucket,
        source_id,
        export_date,
        by_table,
        now=now,
        version=version,
        lineage=lineage,
    )
    if drop is None:
        msg = f"{source_id} {export_date.isoformat()}: no complete, released drop"
        raise DropNotReady(msg)
    landed = [drop.execution_id]
    _verify_and_write(
        client,
        landing_bucket,
        raw_bucket,
        drop,
        by_table,
        work_root,
        ingestion_ts=ingestion_ts,
        coverage=coverage,
        dag_id=dag_id,
        airflow_run_id=airflow_run_id,
        lineage=lineage,
    )
    skipped: list[str] = []
    rejected: list[str] = []
    for back in range(1, lookback_days + 1):
        earlier = export_date - timedelta(days=back)
        versions = list_versions(client, landing_bucket, source_id, earlier)
        if max(versions, default=0) < 2:
            continue
        try:
            candidate = ready_drop(
                client,
                landing_bucket,
                source_id,
                earlier,
                by_table,
                now=now,
                lineage=lineage,
            )
            if candidate is None or candidate.version < 2:
                continue
            in_raw = landed_version(client, raw_bucket, source_id, earlier, versions)
            if in_raw is not None and in_raw >= candidate.version:
                skipped.append(candidate.execution_id)
                continue
            _verify_and_write(
                client,
                landing_bucket,
                raw_bucket,
                candidate,
                by_table,
                work_root,
                ingestion_ts=ingestion_ts,
                coverage=coverage,
                dag_id=dag_id,
                airflow_run_id=airflow_run_id,
                lineage=lineage,
            )
        except DropRejected as exc:
            # The date's own drop has landed; a bad later version of an
            # earlier date leaves that date's landed version in place and
            # must not fail every run of the next week. A manual run with
            # --export-version lands it after a fix, or fails with exit 77.
            log_failure(exc)
            if lineage:
                lineage.drop_rejected(exc)
            rejected.append(execution_id_of(earlier, max(versions)))
            continue
        landed.append(candidate.execution_id)
    if rejected:
        log_stage(
            "lookback_rejected",
            source_id=source_id,
            export_date=export_date.isoformat(),
            rejected=",".join(rejected),
        )
    outside = (
        _outside_lookback(
            client,
            landing_bucket,
            raw_bucket,
            source_id,
            export_date - timedelta(days=lookback_days + 1),
            by_table,
            now=now,
        )
        if lookback_days > 0
        else None
    )
    return LandResult(
        landed=tuple(landed),
        skipped=tuple(skipped),
        rejected=tuple(rejected),
        outside_lookback=outside,
    )


def _outside_lookback(
    client: BaseClient,
    landing_bucket: str,
    raw_bucket: str,
    source_id: str,
    edge: date,
    contracts: Mapping[str, DataContract],
    *,
    now: datetime,
) -> str | None:
    """Log a released version above the one in raw for the date that has just
    left the lookback window; it now needs a manual run."""
    versions = list_versions(client, landing_bucket, source_id, edge)
    if max(versions, default=0) < 2:
        return None
    try:
        newest = ready_drop(client, landing_bucket, source_id, edge, contracts, now=now)
    except DropRejected:
        newest = None
    if newest is None or newest.version < 2:
        return None
    in_raw = landed_version(client, raw_bucket, source_id, edge, versions)
    if in_raw is not None and in_raw >= newest.version:
        return None
    log_stage(
        "version_outside_lookback",
        source_id=source_id,
        export_date=edge.isoformat(),
        execution_id=newest.execution_id,
    )
    return newest.execution_id


def _verify_and_write(
    client: BaseClient,
    landing_bucket: str,
    raw_bucket: str,
    drop: Drop,
    contracts: Mapping[str, DataContract],
    work_root: Path | None,
    *,
    ingestion_ts: datetime,
    coverage: CoverageSink | None,
    dag_id: str | None,
    airflow_run_id: str | None,
    lineage: LandingLineage | None,
) -> None:
    if lineage:
        lineage.drop_started(drop)
    log_stage(
        "drop_started",
        source_id=drop.source_id,
        export_date=drop.export_date.isoformat(),
        export_version=drop.version,
        table_count=len(drop.tables),
    )
    with _work_dir(work_root) as work_dir:
        verified = verify_drop(client, landing_bucket, drop, contracts, work_dir)
        write_drop(
            client,
            raw_bucket=raw_bucket,
            drop=drop,
            verified=verified,
            ingestion_ts=ingestion_ts,
            coverage=coverage,
            dag_id=dag_id,
            airflow_run_id=airflow_run_id,
        )
    if lineage:
        lineage.drop_landed(verified)


# --- Helpers -------------------------------------------------------------------


def _contracts_for(
    source_id: str, contracts: Sequence[DataContract] | None
) -> dict[str, DataContract]:
    loaded = load_contracts() if contracts is None else contracts
    # The manifest's own contract (ODP-95) describes the drop, not a table in it.
    by_table = {
        c.dataset: c
        for c in loaded
        if c.source_id == source_id and c.dataset != bioguardia.DROP_DATASET
    }
    if not by_table:
        msg = f"no contracts for source {source_id}"
        raise LandingError(msg)
    for contract in by_table.values():
        if contract.compression != "gzip" or contract.payload_format not in {
            "csv",
            "jsonl",
        }:
            msg = f"{source_id}/{contract.dataset}: contract must be gzip csv or jsonl"
            raise LandingError(msg)
    return by_table


def _manifest_tables(
    manifest: Mapping[str, object],
    label: str,
    contracts: Mapping[str, DataContract],
) -> tuple[ManifestTable, ...]:
    raw_tables = manifest.get("tables")
    if not isinstance(raw_tables, list) or not raw_tables:
        msg = f"{label}: manifest has no tables"
        raise DropRejected(msg)
    tables: list[ManifestTable] = []
    seen: set[str] = set()
    for index, item in enumerate(raw_tables):
        if not isinstance(item, dict):
            msg = f"{label}: manifest table {index} is not an object"
            raise DropRejected(msg)
        name = item.get("table")
        if not isinstance(name, str) or name not in contracts:
            msg = f"{label}: manifest table {index} has no contract"
            raise DropRejected(msg)
        if name in seen:
            msg = f"{label}: manifest lists {name} twice"
            raise DropRejected(msg)
        seen.add(name)
        contract = contracts[name]
        expected_file = f"{name}.{contract.payload_format}.gz"
        if item.get("file") != expected_file:
            msg = f"{label}: manifest file of {name} is not {expected_file}"
            raise DropRejected(msg)
        if (
            item.get("format") != contract.payload_format
            or item.get("compression") != contract.compression
        ):
            msg = f"{label}: manifest format of {name} does not match its contract"
            raise DropRejected(msg)
        columns = item.get("columns")
        if not isinstance(columns, list) or not all(
            isinstance(c, dict) and isinstance(c.get("name"), str) for c in columns
        ):
            msg = f"{label}: manifest columns of {name} are not a list of names"
            raise DropRejected(msg)
        version = item.get("schema_version")
        if isinstance(version, bool) or not isinstance(version, int):
            msg = f"{label}: {name} schema version is not an integer"
            raise DropRejected(msg)
        if version not in contract.schema_versions:
            msg = (
                f"{label}: {name} schema version {version} is not one contract "
                f"version {contract.contract_version} accepts"
            )
            raise DropRejected(msg)
        # A field added by a later schema version is absent from earlier files.
        expected = {f.name for f in contract.for_schema_version(version).fields}
        names = tuple(str(c["name"]) for c in columns)
        if set(names) != expected or len(names) != len(set(names)):
            msg = (
                f"{label}: {name} schema version {version} "
                f"does not match contract version {contract.contract_version}"
            )
            raise DropRejected(msg)
        rows, size, digest = item.get("rows"), item.get("bytes"), item.get("sha256")
        if not _count(rows) or not _count(size):
            msg = f"{label}: manifest rows or bytes of {name} are not counts"
            raise DropRejected(msg)
        if not isinstance(digest, str) or not _SHA256_RE.match(digest):
            msg = f"{label}: manifest sha256 of {name} is not a SHA-256"
            raise DropRejected(msg)
        tables.append(
            ManifestTable(
                table=name,
                file=expected_file,
                rows=int(rows),  # type: ignore[arg-type]
                bytes=int(size),  # type: ignore[arg-type]
                sha256=digest,
                columns=names,
                schema_version=version,
            )
        )
    return tuple(tables)


def _count(value: object) -> bool:
    return isinstance(value, int) and not isinstance(value, bool) and value >= 0


def _released_at(value: object, label: str) -> datetime:
    if not isinstance(value, str):
        msg = f"{label}: manifest released_at is missing"
        raise DropRejected(msg)
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError as exc:
        msg = f"{label}: manifest released_at is not ISO-8601"
        raise DropRejected(msg) from exc
    if parsed.tzinfo is None:
        msg = f"{label}: manifest released_at has no offset"
        raise DropRejected(msg)
    return parsed


def _json_object(body: bytes, label: str, name: str) -> dict[str, object]:
    try:
        loaded = json.loads(body.decode("utf-8"))
    except (UnicodeDecodeError, ValueError) as exc:
        msg = f"{label}: {name} is not JSON"
        raise DropRejected(msg) from exc
    if not isinstance(loaded, dict):
        msg = f"{label}: {name} is not a JSON object"
        raise DropRejected(msg)
    return loaded


def _get_bytes(client: BaseClient, bucket: str, key: str, label: str) -> bytes:
    try:
        response = client.get_object(Bucket=bucket, Key=key)
    except ClientError as exc:
        if _not_found(exc):
            msg = f"{label}: {key.rsplit('/', 1)[-1]} is missing"
            # A file the drop lacks is not an S3 failure.
            raise DropRejected(msg) from None
        raise
    return response["Body"].read()


def _check_size(drop: Drop, entry: ManifestTable, size: int | None) -> None:
    if size is None:
        msg = f"{drop.label}: {entry.file} is listed in the manifest but missing"
        raise DropRejected(msg, entry.table)
    if size != entry.bytes:
        msg = (
            f"{drop.label}: {entry.file} has {size} bytes, "
            f"the manifest says {entry.bytes}"
        )
        raise DropRejected(msg, entry.table)


def _download(
    client: BaseClient,
    bucket: str,
    key: str,
    path: Path,
    drop: Drop,
    entry: ManifestTable,
) -> tuple[int, str]:
    """Stream one object to ``path``; return its size and SHA-256."""
    try:
        response = client.get_object(Bucket=bucket, Key=key)
    except ClientError as exc:
        if _not_found(exc):
            msg = f"{drop.label}: {entry.file} is listed in the manifest but missing"
            raise DropRejected(msg, entry.table) from None
        raise
    digest = hashlib.sha256()
    size = 0
    body = response["Body"]
    with path.open("wb") as out:
        while chunk := body.read(_CHUNK):
            digest.update(chunk)
            size += len(chunk)
            out.write(chunk)
    return size, digest.hexdigest()


def _records_of(contract: DataContract, path: Path) -> Iterator[dict[str, object]]:
    with path.open("rb") as handle:
        yield from iter_payload_records(contract, handle)


def _not_found(exc: ClientError) -> bool:
    code = str(exc.response.get("Error", {}).get("Code", ""))
    return code in {"NoSuchKey", "404", "NotFound"}


@contextmanager
def _work_dir(root: Path | None) -> Iterator[Path]:
    if root is not None:
        root.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="bioguardia-landing-", dir=root) as name:
        yield Path(name)


# --- CLI -----------------------------------------------------------------------

# The step in the failure line: the Airflow task, with hyphens.
STEPS = {"status": "wait-for-drop", "land": "land-drop"}
_EXIT_CODES = {
    DropNotReady: WAIT_EXIT_CODE,
    DropOverdue: OVERDUE_EXIT_CODE,
    DropRejected: REJECTED_EXIT_CODE,
    KeyboardInterrupt: 130,
}


def _aware(text: str, label: str) -> datetime:
    try:
        value = datetime.fromisoformat(text)
    except ValueError as exc:
        msg = f"{label} is not ISO-8601"
        raise LandingError(msg) from exc
    if value.tzinfo is None:
        msg = f"{label} must carry an offset"
        raise LandingError(msg)
    return value


def main(argv: list[str] | None = None) -> int:
    """CLI: ``status`` (the sensor) and ``land`` (the landing task)."""
    parser = argparse.ArgumentParser(description="Land BioGuardia export drops.")
    commands = parser.add_subparsers(dest="command", required=True)
    for name in ("status", "land"):
        command = commands.add_parser(name)
        command.add_argument("--source", required=True, choices=bioguardia.SOURCES)
        when = command.add_mutually_exclusive_group(required=True)
        when.add_argument("--export-date", type=date.fromisoformat)
        when.add_argument(
            "--window-start", help="data interval start (local midnight, ISO-8601)"
        )
    land_parser = commands.choices["land"]
    land_parser.add_argument("--export-version", type=int, default=None)
    land_parser.add_argument("--ingestion-ts", default=None)
    land_parser.add_argument("--dag-id", default="")
    land_parser.add_argument("--airflow-run-id", default="")
    land_parser.add_argument(
        "--lookback-days", type=int, default=bioguardia.LOOKBACK_DAYS
    )
    land_parser.add_argument(
        "--no-coverage", action="store_true", help="do not write the coverage ledger"
    )
    args = parser.parse_args(argv)
    configure_cli_logging()
    env = os.environ
    from open_data_platform.ingestion.bioguardia.landing_lineage import LandingLineage

    run_id = current_run_id()
    lineage = LandingLineage(
        env, step=STEPS[args.command], source_id=args.source, run_id=run_id
    )
    try:
        export_date = (
            args.export_date
            if args.export_date is not None
            else export_date_of_window(_aware(args.window_start, "--window-start"))
        )
        from open_data_platform.object_storage import client_from_env

        client = client_from_env(env)
        landing_bucket = env["ODP_LANDING_BUCKET"]
        now = datetime.now(UTC)
        if args.command == "status":
            status = drop_status(
                client,
                landing_bucket,
                args.source,
                export_date,
                _contracts_for(args.source, None),
                now=now,
                lineage=lineage,
            )
            log_stage(
                "drop_status",
                source_id=args.source,
                export_date=export_date.isoformat(),
                status=status,
            )
            if status == "overdue":
                msg = (
                    f"{args.source} {export_date.isoformat()}: no released drop "
                    "by the release deadline"
                )
                raise DropOverdue(msg)
            return 0 if status == "ready" else WAIT_EXIT_CODE
        coverage: CoverageSink | None = None
        if not args.no_coverage:
            from open_data_platform.ingestion.coverage import PostgresCoverageLedger

            coverage = PostgresCoverageLedger(env)
        work_root = env.get("ODP_BIOGUARDIA_LANDING_WORK_DIR") or None
        lineage.start()
        result = land(
            client,
            landing_bucket=landing_bucket,
            raw_bucket=env["ODP_RAW_BUCKET"],
            source_id=args.source,
            export_date=export_date,
            now=now,
            ingestion_ts=_aware(args.ingestion_ts, "--ingestion-ts")
            if args.ingestion_ts
            else now,
            work_root=Path(work_root) if work_root else None,
            coverage=coverage,
            dag_id=args.dag_id or None,
            airflow_run_id=args.airflow_run_id or None,
            version=args.export_version,
            lookback_days=args.lookback_days,
            lineage=lineage,
        )
    except (Exception, KeyboardInterrupt) as exc:  # noqa: BLE001
        if isinstance(exc, (LandingError, CoverageError)):
            log_failure(exc)
        (lineage.ended if args.command == "land" else lineage.gave_up)(exc)
        report(
            exc,
            step=STEPS[args.command],
            source_id=args.source,
            dataset=getattr(exc, "dataset", ""),
            run_id=run_id,
        )
        return next(
            (code for kind, code in _EXIT_CODES.items() if isinstance(exc, kind)), 1
        )
    log_stage(
        "land_finished",
        source_id=args.source,
        export_date=export_date.isoformat(),
        landed=",".join(result.landed),
        already_landed=",".join(result.skipped) or "-",
        lookback_rejected=",".join(result.rejected) or "-",
    )
    lineage.ended()
    return 0


if __name__ == "__main__":
    sys.exit(main())

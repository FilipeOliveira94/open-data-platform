"""Which Bronze objects a Silver refresh applies to a drop table (ODP-149).

Inputs are three registry maps (``raw_object_key -> etag``): the objects
promoted into the table's Bronze, those its Silver applied, and the
promoted objects of the source's ``export_manifest``, whose executions are
the drops that are whole in Bronze (Bronze promotes the manifest after
every table of a drop).

- **Drop barrier.** An object enters Silver only once its drop is whole, so
  a change table never merges without the same drop's ``deleted_records``.
  Bronze promotes the manifest after every table of a drop; an object that
  waits is planned again on the next refresh, which plans every drop table
  whether or not it is pending.
- **In force.** An execution is in force when no whole drop of the same
  date has a higher version: version 2 supersedes all of version 1. An
  object out of force contributes no row; it is still recorded as applied.
- **Rebuild** (``--full-rebuild``, nothing applied yet, or an applied object
  that Bronze no longer holds with the same ETag): one replace from every
  object in force (a snapshot: the latest one).
- **Merge:** the new objects in force. A snapshot applies only its latest
  new execution, and only when it is newer, by export date and version, than
  every execution applied; never by landing time. A change or append batch
  also names the applied objects its new versions supersede.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from typing import TYPE_CHECKING

from open_data_platform.lakehouse.promotion_registry import AppliedObject, SilverApply
from open_data_platform.lakehouse.silver.common import SilverBatch
from open_data_platform.lakehouse.silver.drops import (
    CHANGE,
    MANIFEST_DATASET,
    SNAPSHOT,
    export_version,
    key_execution,
    object_execution,
)
from open_data_platform.lakehouse.silver.incremental import (
    REASON_BOOTSTRAP,
    REASON_BRONZE_CHANGED,
    REASON_FULL_REBUILD,
    REASON_NEW_OBJECTS,
    SilverWrite,
)
from open_data_platform.lakehouse.write_mode import WriteMode

if TYPE_CHECKING:
    from open_data_platform.contracts.model import DataContract

REASON_UP_TO_DATE = "up_to_date"


@dataclass(frozen=True, slots=True)
class _Object:
    key: str
    etag: str
    dt: str
    execution_id: str
    version: int

    @property
    def rank(self) -> tuple[str, int]:
        return (self.dt, self.version)


def whole_drops(source_id: str, manifest: Mapping[str, str]) -> frozenset[str]:
    """Execution ids of the drops whose ``export_manifest`` is in Bronze."""
    return frozenset(
        key_execution(source_id, MANIFEST_DATASET, key)[1] for key in manifest
    )


def in_force(executions: frozenset[str]) -> frozenset[str]:
    """The executions no higher version of the same date supersedes."""
    latest: dict[str, int] = {}
    for execution in executions:
        version = export_version(execution)
        day = execution[:10]
        latest[day] = max(latest.get(day, 0), version)
    return frozenset(e for e in executions if export_version(e) == latest[e[:10]])


def plan_drop_write(
    contract: DataContract,
    *,
    promoted: Mapping[str, str],
    applied: Mapping[str, str],
    manifest: Mapping[str, str],
    full_rebuild: bool,
) -> SilverWrite:
    """Choose the write of one drop table from the registry maps."""
    whole = whole_drops(contract.source_id, manifest)
    force = in_force(whole)
    objects = {key: _object(contract, key, etag) for key, etag in promoted.items()}
    ready = {key: item for key, item in objects.items() if item.execution_id in whole}
    live = {key: item for key, item in ready.items() if item.execution_id in force}
    reason = None
    if full_rebuild:
        reason = REASON_FULL_REBUILD
    elif not applied:
        reason = REASON_BOOTSTRAP
    elif any(promoted.get(key) != etag for key, etag in applied.items()):
        reason = REASON_BRONZE_CHANGED
    if reason is not None:
        chosen = sorted(live.values(), key=lambda item: (item.rank, item.key))
        if contract.update_pattern == SNAPSHOT:
            chosen = chosen[-1:]
        if not chosen:
            return _idle(reason)
        return SilverWrite(
            WriteMode.FULL_OVERWRITE,
            reason,
            SilverBatch(tuple(sorted(item.key for item in chosen)), replace=True),
            SilverApply(objects=_applied(ready.values()), replace=True),
        )
    new = [item for key, item in ready.items() if key not in applied]
    if not new:
        return _idle(REASON_UP_TO_DATE)
    apply = SilverApply(objects=_applied(new), replace=False)
    fresh = [item for item in new if item.key in live]
    if contract.update_pattern == SNAPSHOT:
        done = [_object(contract, key, etag) for key, etag in applied.items()]
        newest = max(done, key=lambda item: (item.rank, item.key), default=None)
        latest = max(fresh, key=lambda item: (item.rank, item.key), default=None)
        if latest is None or (newest is not None and latest.rank <= newest.rank):
            batch = SilverBatch(())
        else:
            batch = SilverBatch(
                (latest.key,),
                previous_key=None if newest is None else newest.key,
            )
        return SilverWrite(
            WriteMode.INCREMENTAL_MERGE, REASON_NEW_OBJECTS, batch, apply
        )
    days = {item.dt for item in fresh}
    superseded = sorted(
        key
        for key in applied
        if (item := _object(contract, key, applied[key])).dt in days
        and item.execution_id not in force
    )
    executions: tuple[str, ...] = ()
    if superseded and contract.update_pattern == CHANGE:
        executions = tuple(sorted({item.execution_id for item in live.values()}))
    batch = SilverBatch(
        tuple(sorted(item.key for item in fresh)),
        superseded_keys=tuple(superseded),
        in_force_executions=executions,
    )
    return SilverWrite(WriteMode.INCREMENTAL_MERGE, REASON_NEW_OBJECTS, batch, apply)


def objects_in_force(
    contract: DataContract, keys: Iterable[str], manifest: Mapping[str, str]
) -> tuple[str, ...]:
    """The ``keys`` whose execution is a whole drop in force, sorted."""
    force = in_force(whole_drops(contract.source_id, manifest))
    return tuple(
        sorted(key for key in keys if object_execution(contract, key)[1] in force)
    )


def latest_in_force(
    contract: DataContract, applied: Iterable[str], manifest: Mapping[str, str]
) -> str | None:
    """The applied object a snapshot's Silver holds: the newest in force."""
    keys = objects_in_force(contract, applied, manifest)
    return max(
        keys,
        key=lambda key: (_object(contract, key, "").rank, key),
        default=None,
    )


def _idle(reason: str) -> SilverWrite:
    """Nothing to write or record: no Spark, no applied object."""
    return SilverWrite(WriteMode.INCREMENTAL_MERGE, reason, SilverBatch(()), None)


def _object(contract: DataContract, key: str, etag: str) -> _Object:
    dt, execution_id = object_execution(contract, key)
    return _Object(key, etag, dt, execution_id, export_version(execution_id))


def _applied(items: Iterable[_Object]) -> tuple[AppliedObject, ...]:
    return tuple(
        AppliedObject(item.key, item.etag, item.dt, item.execution_id)
        for item in sorted(items, key=lambda item: item.key)
    )

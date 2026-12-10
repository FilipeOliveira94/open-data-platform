"""Which write a Silver refresh makes for one dataset (ODP-133).

An ``INCREMENTAL_MERGE`` dataset merges the Bronze objects it has not
applied yet. The registry holds what each Silver table applied
(``silver_applied_objects``), so the choice is a comparison of two maps,
``raw_object_key -> etag``: the objects promoted into Bronze, and those the
Silver table applied.

- ``--full-rebuild``, or nothing applied yet (first run): replace.
- An applied object that Bronze no longer holds, or holds with another ETag
  (Bronze rebuilt or replaced it): replace. Silver may hold rows that Bronze
  no longer has, and a merge never removes them.
- Otherwise: merge the promoted objects not applied yet. An empty batch
  writes nothing.

A replace records the promoted set read *before* Spark runs. An object
registered after that read is in the table Spark reads but not in the record,
so the next run merges it again, which changes nothing: its rows tie with
themselves on the merge guard.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass

from open_data_platform.lakehouse.bronze import BronzeParseError, raw_key_partition
from open_data_platform.lakehouse.promotion_registry import (
    AppliedObject,
    SilverApply,
)
from open_data_platform.lakehouse.silver.common import SilverBatch, SilverError
from open_data_platform.lakehouse.write_mode import WriteMode

REASON_POLICY = "policy"
REASON_FULL_REBUILD = "full_rebuild"
REASON_BOOTSTRAP = "bootstrap"
REASON_BRONZE_CHANGED = "bronze_changed"
REASON_NEW_OBJECTS = "new_objects"


@dataclass(frozen=True, slots=True)
class SilverWrite:
    """The write one dataset gets in this refresh.

    ``batch`` is set for a merge and ``None`` for a replace. ``apply`` is
    what the registry records when the write succeeds, or ``None`` for a
    ``FULL_OVERWRITE`` dataset, which records nothing.
    """

    mode: WriteMode
    reason: str
    batch: SilverBatch | None
    apply: SilverApply | None

    @property
    def runs_spark(self) -> bool:
        """``False`` for a merge with no new object (nor superseded one)."""
        return (
            self.batch is None
            or bool(self.batch.object_keys)
            or bool(self.batch.superseded_keys)
        )


def plan_silver_write(
    source_id: str,
    dataset: str,
    write_mode: WriteMode,
    *,
    promoted: Mapping[str, str],
    applied: Mapping[str, str],
    full_rebuild: bool,
) -> SilverWrite:
    """Choose replace or merge for one dataset from the two registry maps."""
    if write_mode is not WriteMode.INCREMENTAL_MERGE:
        return SilverWrite(WriteMode.FULL_OVERWRITE, REASON_POLICY, None, None)
    reason = None
    if full_rebuild:
        reason = REASON_FULL_REBUILD
    elif not applied:
        reason = REASON_BOOTSTRAP
    elif any(promoted.get(key) != etag for key, etag in applied.items()):
        reason = REASON_BRONZE_CHANGED
    if reason is not None:
        objects = _applied_objects(source_id, dataset, promoted)
        return SilverWrite(
            WriteMode.FULL_OVERWRITE,
            reason,
            None,
            SilverApply(objects=objects, replace=True),
        )
    new = {key: etag for key, etag in promoted.items() if key not in applied}
    objects = _applied_objects(source_id, dataset, new)
    return SilverWrite(
        WriteMode.INCREMENTAL_MERGE,
        REASON_NEW_OBJECTS,
        SilverBatch(tuple(item.raw_object_key for item in objects)),
        SilverApply(objects=objects, replace=False),
    )


def _applied_objects(
    source_id: str, dataset: str, objects: Mapping[str, str]
) -> tuple[AppliedObject, ...]:
    out: list[AppliedObject] = []
    for key in sorted(objects):
        try:
            dt, execution_id = raw_key_partition(key, source_id, dataset)
        except BronzeParseError as exc:
            raise SilverError(f"{source_id}.{dataset}: {exc}") from exc
        out.append(AppliedObject(key, objects[key], dt, execution_id))
    return tuple(out)

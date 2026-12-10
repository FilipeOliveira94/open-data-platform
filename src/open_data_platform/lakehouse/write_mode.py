"""Lakehouse write modes for Bronze and Silver (ADR-0024).

Since P3-13 the scheduled refresh is incremental at Bronze:

- Bronze appends the rows of raw objects not promoted before
  (``INCREMENTAL_APPEND``). One ``MERGE INTO`` per dataset inserts the staged
  rows that are not already in the table, so a retry after a commit whose
  registry write was lost inserts nothing.
- Silver rebuilds, as one ``CREATE OR REPLACE TABLE ... AS SELECT``, the
  datasets that received new Bronze rows (``FULL_OVERWRITE`` per dataset).
  Since ODP-133 a dataset whose policy selects ``INCREMENTAL_MERGE`` instead
  merges only the Bronze objects it has not applied yet, with one guarded
  ``MERGE INTO`` by primary key (``lakehouse.merge``).
- ``--full-rebuild`` rebuilds Bronze from every raw object of a complete
  execution and Silver from Bronze (``FULL_OVERWRITE``). It is for a contract
  version change or recovery and is never the scheduled path. A dataset that
  the promotion registry has never seen is bootstrapped the same way, and so
  is an ``INCREMENTAL_MERGE`` dataset with no applied objects.

Every write is one Iceberg commit (P3-11), so a reader never sees the table
missing or empty and a failed write keeps the previous snapshot.
"""

from __future__ import annotations

from enum import Enum


class WriteMode(Enum):
    """How a lakehouse job commits rows into an Iceberg table."""

    FULL_OVERWRITE = "full_overwrite"
    INCREMENTAL_APPEND = "incremental_append"
    INCREMENTAL_MERGE = "incremental_merge"


# Scheduled refresh: Bronze appends new raw objects; Silver replaces the
# datasets that changed, unless the dataset's policy merges.
BRONZE_WRITE_MODE = WriteMode.INCREMENTAL_APPEND
SILVER_WRITE_MODE = WriteMode.FULL_OVERWRITE
# ``--full-rebuild`` and a dataset's first promotion.
REBUILD_WRITE_MODE = WriteMode.FULL_OVERWRITE

BRONZE_WRITE_MODES: frozenset[WriteMode] = frozenset(
    {WriteMode.FULL_OVERWRITE, WriteMode.INCREMENTAL_APPEND}
)
SILVER_WRITE_MODES: frozenset[WriteMode] = frozenset(
    {WriteMode.FULL_OVERWRITE, WriteMode.INCREMENTAL_MERGE}
)


class WriteModeError(ValueError):
    """Raised when a layer is given a write mode it does not implement."""


def require_mode(
    write_mode: WriteMode, allowed: frozenset[WriteMode], *, context: str
) -> None:
    """Reject a mode the layer does not implement before rendering SQL."""
    if write_mode in allowed:
        return
    names = sorted(mode.value for mode in allowed)
    msg = f"{context}: write_mode {write_mode.value!r} is not one of {names}"
    raise WriteModeError(msg)

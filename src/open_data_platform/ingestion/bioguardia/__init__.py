"""BioGuardia daily export landing (ODP-94): schedule constants.

The lander is ``open_data_platform.ingestion.bioguardia.landing``. This module
holds only the constants that the coverage ledger and the DAGs share with it,
so importing them pulls in no storage code.
"""

from __future__ import annotations

from collections.abc import Iterable
from datetime import UTC, date, datetime, timedelta, timezone

OPS_SOURCE = "bioguardia_ops"
FINANCE_SOURCE = "bioguardia_finance"
SOURCES = (OPS_SOURCE, FINANCE_SOURCE)

# The agency's business day is a fixed -03:00 offset (no DST since 2019).
AGENCY_TZ = timezone(timedelta(hours=-3))
# The export starts on 2026-11-26 (docs/BIOGUARDIA.md); the DAGs start there.
FIRST_EXPORT_DATE = date(2026, 11, 26)
# Version 1 of D is released at D+1 02:00 (ops) or 06:00 (finance), local
# time: that is, this long after the end of the export date.
RELEASE_LAG = {OPS_SOURCE: timedelta(hours=2), FINANCE_SOURCE: timedelta(hours=6)}
# The sensor gives up this long after the expected release: the date is then
# a gap in the coverage ledger until a retry or a manual run lands it.
RELEASE_DEADLINE = timedelta(hours=12)
# A run also lands a newer released version of the previous LOOKBACK_DAYS
# export dates (a version 2 comes three days after version 1).
LOOKBACK_DAYS = 7
# The raw dataset that holds each drop's manifest; its ``_COMPLETE`` is
# written last and marks the whole drop as landed.
DROP_DATASET = "export_manifest"
# Tables a drop holds only on the first day of a month; every other table of
# the source's contracts is in every drop (docs/sources/bioguardia-*.md).
FIRST_OF_MONTH_TABLES = frozenset({"canopy_surveys"})


def expected_tables(contract_tables: Iterable[str], export_date: date) -> set[str]:
    """The tables the drop of ``export_date`` must list."""
    tables = set(contract_tables)
    if export_date.day != 1:
        tables -= FIRST_OF_MONTH_TABLES
    return tables


def export_window(export_date: date) -> tuple[datetime, datetime]:
    """The export date as a UTC window ``[D 00:00-03:00, D+1 00:00-03:00)``."""
    start = datetime(
        export_date.year, export_date.month, export_date.day, tzinfo=AGENCY_TZ
    )
    return start.astimezone(UTC), (start + timedelta(days=1)).astimezone(UTC)

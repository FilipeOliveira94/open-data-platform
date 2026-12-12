"""Silver rules for ``bioguardia_finance``, the Finance daily export.

Drop tables (``silver.drops``, ODP-149). A payment's ``_event_day`` is
``paid_on``, the day the payer paid (Filipe, 2026-12-10); ``posted_on``
decides the drop and stays a column.
"""

from __future__ import annotations

from open_data_platform.lakehouse.silver.bioguardia_ops import drop_policy
from open_data_platform.lakehouse.silver.common import DedupPolicy

SOURCE_ID = "bioguardia_finance"

POLICIES: dict[str, DedupPolicy] = {
    "fine_payments": drop_policy("paid_on"),
    "export_manifest": drop_policy("export_date"),
}

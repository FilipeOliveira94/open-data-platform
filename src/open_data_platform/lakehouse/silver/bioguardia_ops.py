"""Silver rules for ``bioguardia_ops``, the Operations Hub daily export.

Every table is a drop table (``silver.drops``, ODP-149): merged by key,
merge-on-read, timestamps with a required offset. ``event`` names the column
whose local business day is ``_event_day``; snapshot tables have none.
``deleted_records`` deletes from ``patrols``, ``incidents`` and
``citizen_reports``.
"""

from __future__ import annotations

from open_data_platform.lakehouse.silver.common import (
    DedupPolicy,
    DropRules,
    TimestampStyle,
)
from open_data_platform.lakehouse.silver.drops import MERGE_ON_READ
from open_data_platform.lakehouse.write_mode import WriteMode

SOURCE_ID = "bioguardia_ops"


def drop_policy(event: str | None = None, *, tombstones: bool = False) -> DedupPolicy:
    """The policy of one drop table."""
    return DedupPolicy(
        timestamp_style=TimestampStyle.OFFSET_REQUIRED,
        write_mode=WriteMode.INCREMENTAL_MERGE,
        table_properties=MERGE_ON_READ,
        drop=DropRules(event_column=event, tombstones=tombstones),
    )


POLICIES: dict[str, DedupPolicy] = {
    # snapshot
    "reserves": drop_policy(),
    "zones": drop_policy(),
    "staff": drop_policy(),
    "devices": drop_policy(),
    "species": drop_policy(),
    "citizen_reporters": drop_policy(),
    # change
    "patrols": drop_policy("planned_start", tombstones=True),
    "incidents": drop_policy("reported_at", tombstones=True),
    "citizen_reports": drop_policy("received_at", tombstones=True),
    "infraction_notices": drop_policy("issued_on"),
    "deforestation_alerts": drop_policy("detected_on"),
    "planting_lots": drop_policy("planted_on"),
    "soil_lab_results": drop_policy("collected_on"),
    # append
    "acoustic_detections": drop_policy("detected_at"),
    "acoustic_recordings": drop_policy("started_at"),
    "camera_trap_images": drop_policy("captured_at"),
    "canopy_surveys": drop_policy("flown_on"),
    "deleted_records": drop_policy("deleted_at"),
    "device_daily_counters": drop_policy("utc_date"),
    "erasure_requests": drop_policy("requested_at"),
    "fire_hotspots": drop_policy("detected_at"),
    "patrol_track_points": drop_policy("recorded_at"),
    "export_manifest": drop_policy("export_date"),
}

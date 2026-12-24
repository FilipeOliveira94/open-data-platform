"""ODP-189 evidence: the planted missing references against Bronze, Silver and Gold.

Run by scripts/odp_189_reference_check.sh (``before`` or ``after``). The checks
are those of scripts/odp_188_planted_compare.py, for the planted ``orphan_fk``
defects and their ``missing_reference`` findings. ``zones.reserve_id`` is left
out: it has no contract reference, and Gold reports it as
``zone_without_reserve``.
"""

from __future__ import annotations

import sys
from datetime import date

import odp_188_planted_compare as compare

from open_data_platform.simulators.bioguardia.catalog import all_tables

compare.SAVED = "iceberg.odp189_check"
compare.DEFECT = "orphan_fk"
compare.REASON = "missing_reference"
compare.LANDED = (
    (date(2026, 10, 1), 1),
    (date(2026, 10, 1), 2),
    (date(2026, 10, 2), 1),
)
compare.IN_FORCE = compare.LANDED[1:]
compare.TABLES = {
    t.name: t
    for t in all_tables()
    if t.name != "zones" and any(d.kind == "orphan_fk" for d in t.defects)
}

if __name__ == "__main__":
    sys.exit(1 if compare.main(sys.argv[1]) else 0)

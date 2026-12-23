"""ODP-196 evidence: the planted dates against Bronze, Silver, staging and Gold.

Run by scripts/odp_196_date_check.sh (``before`` or ``after``). The checks are
those of scripts/odp_188_planted_compare.py, which compare the whole set of
``out_of_range`` findings, so they also show that nothing else is flagged:

before  exactly the generator's planted invalid numbers (ODP-188);
after   those and exactly the dates that scripts/odp_196_plant_dates.py wrote
        outside a bound. A date it wrote on a bound has no finding.

``superseded`` is not a round of this check: the replaced drop, 2026-10-01 v1,
holds no planted date.
"""

from __future__ import annotations

import json
import os
import sys
from collections import Counter

import odp_188_planted_compare as compare
from odp_196_plant_dates import DROPS, LIST_NAME

from open_data_platform.object_storage import client_from_env
from open_data_platform.simulators.bioguardia.catalog import all_tables
from open_data_platform.simulators.bioguardia.drop import drop_prefix

invalid_numbers = compare.planted_rows

compare.SAVED = "iceberg.odp196_check"
compare.TABLES = {t.name: t for t in all_tables()}
compare.REPLACED_IN_BRONZE = True  # its invalid numbers, flagged since ODP-188
# In no findings model (Filipe, 2026-12-22): flagged in Silver and staged only.
compare.NOT_IN_GOLD = compare.NOT_IN_GOLD | {
    "citizen_reporters",
    "deleted_records",
    "device_daily_counters",
    "erasure_requests",
    "fine_payments",
    "staff",
}


def with_dates() -> dict[str, set[compare.Row]]:
    """The planted numbers, and the dates outside a bound."""
    rows = invalid_numbers()
    client = client_from_env(os.environ)
    written: Counter[str] = Counter()
    fields: set[tuple[str, str]] = set()
    for source, day, version, _ in DROPS:
        body = client.get_object(
            Bucket=os.environ["ODP_EVALUATION_BUCKET"],
            Key=f"{drop_prefix(source, day, version)}/{LIST_NAME}",
        )
        for cell in json.loads(body["Body"].read()):
            written[cell["case"]] += 1
            if cell["outside"]:
                fields.add((cell["table"], cell["column"]))
                rows[f"{day}-v{version}"].add(
                    (cell["table"], cell["key"], cell["column"])
                )
    print(f"planted dates: {dict(sorted(written.items()))}")
    print(f"fields with a date outside: {len(fields)}")
    return rows


if __name__ == "__main__":
    if sys.argv[1] not in {"before", "after"}:
        sys.exit("usage: odp_196_planted_compare.py before|after")
    if sys.argv[1] == "after":
        compare.planted_rows = with_dates
    # The numbers are flagged before this change too, so both rounds compare the
    # findings themselves; ``before`` adds none to the saved Gold tables.
    sys.exit(1 if compare.main("after") else 0)

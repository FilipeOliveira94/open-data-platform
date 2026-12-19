"""ODP-96 live evidence: what changed in the SCD Type 2 tables between rounds.

Reads the Type 2 extracts that ``scripts/odp_174_scd2_reference.py`` wrote
for two rounds (``<label>-scd2-<entity>.tsv``) and the executions in force
of each (``<label>-executions.tsv``), and prints counts per table:

- ``versions``, ``keys``, ``closed_keys`` (keys with no open version: a
  snapshot dropped them);
- ``new_versions`` this round, and ``late`` among them: a version starting
  before the end of the previous round's latest export date (a change
  entered after its effective time);
- ``pending``: versions starting after this round's end (future-dated);
- ``flips``: a version present unchanged in both rounds, not current before
  and current now, starting after the previous round's end (a pending
  version that turned current without a new row for its key);
- ``one_day``: closed versions shorter than a day (one-day defect values
  among them);
- for ``devices``, ``asof_differs``: devices with an earlier version whose
  calibration offset or gain differs from the current one (a reading in that
  earlier span gets another calibrated value than the current row gives).

Counts only, never a row value (AGENTS.md section 8).

    uv run python scripts/odp_96_scd2_counts.py --label r5 --prev r4 --out .local/odp-96
"""

from __future__ import annotations

import argparse
import csv
import sys
from datetime import datetime, timedelta
from pathlib import Path

from open_data_platform.lakehouse.silver.drop_plan import in_force
from open_data_platform.lakehouse.silver.scd2 import SPECS, Execution

csv.field_size_limit(sys.maxsize)
NULL = "<null>"
Row = tuple[str, tuple[str, ...], datetime, datetime | None, bool]


def _rows(path: Path, width: int) -> list[Row]:
    with path.open(encoding="utf-8") as handle:
        out: list[Row] = []
        for row in csv.reader(handle, delimiter="\t", quoting=csv.QUOTE_NONE):
            key, *values, start, end, current = row
            if len(values) != width:
                sys.exit(f"{path.name}: unexpected column count")
            out.append(
                (
                    key,
                    tuple(values),
                    datetime.fromisoformat(start),
                    None if end == NULL else datetime.fromisoformat(end),
                    current == "true",
                )
            )
        return out


def _end(out: Path, label: str) -> datetime:
    with (out / f"{label}-executions.tsv").open(encoding="utf-8") as handle:
        executions = frozenset(line.strip() for line in handle if line.strip())
    return Execution.parse(max(in_force(executions), key=Execution.parse)).end


def main() -> int:
    args = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    args.add_argument("--label", required=True)
    args.add_argument("--prev")
    args.add_argument("--out", type=Path, default=Path(".local/odp-96"))
    opts = args.parse_args()
    end = _end(opts.out, opts.label)
    prev_end = _end(opts.out, opts.prev) if opts.prev else None
    for dataset, spec in SPECS.items():
        width = len(spec.tracked)
        rows = _rows(opts.out / f"{opts.label}-scd2-{dataset}.tsv", width)
        before = (
            _rows(opts.out / f"{opts.prev}-scd2-{dataset}.tsv", width)
            if opts.prev
            else []
        )
        old = {(r[0], r[2]): r for r in before}
        new = [r for r in rows if (r[0], r[2]) not in old]
        keys = {r[0] for r in rows}
        open_keys = {r[0] for r in rows if r[3] is None}
        flips = sum(
            1
            for r in rows
            if (r[0], r[2]) in old
            and old[(r[0], r[2])][1] == r[1]
            and not old[(r[0], r[2])][4]
            and r[4]
            and prev_end is not None
            and r[2] >= prev_end
        )
        counts = {
            "versions": len(rows),
            "keys": len(keys),
            "closed_keys": len(keys - open_keys),
            "new_versions": len(new),
            "late": sum(1 for r in new if prev_end is not None and r[2] < prev_end),
            "pending": sum(1 for r in rows if r[2] > end),
            "flips": flips,
            "one_day": sum(
                1 for r in rows if r[3] is not None and r[3] - r[2] < timedelta(days=1)
            ),
        }
        if dataset == "devices":
            offset, gain = (
                spec.tracked.index("calibration_offset"),
                spec.tracked.index("calibration_gain"),
            )
            current = {r[0]: r[1] for r in rows if r[4]}
            counts["asof_differs"] = len(
                {
                    r[0]
                    for r in rows
                    if not r[4]
                    and r[0] in current
                    and (r[1][offset], r[1][gain])
                    != (current[r[0]][offset], current[r[0]][gain])
                }
            )
        print(
            f"{opts.label}\t{dataset}\t"
            + "\t".join(f"{name}={value}" for name, value in counts.items())
        )
    return 0


if __name__ == "__main__":
    sys.exit(main())

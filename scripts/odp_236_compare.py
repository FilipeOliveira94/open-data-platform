"""Compares `docker logs` with the kept log of one start (ODP-236). Counts only.

Usage: odp_236_compare.py <docker logs> <folder of the start>
"""

from __future__ import annotations

import re
import sys
from pathlib import Path

STAMP = 25  # "2026-12-27T12:00:00.000Z "
FOUR = r"(?:TaskSetManager|ShuffleBlockFetcherIterator|Executor|DataWritingSparkTask): "
BATCH = re.compile(r"telemetry_bronze: readings batch (\d+): rows [1-9]")
SEEK = re.compile(r" INFO \w+: \[Consumer .*\] (Seeking to|Resetting offset for part)")


def size(lines: list[str]) -> str:
    return f"{len(lines)} lines, {sum(len(x.encode()) + STAMP + 1 for x in lines)} B"


def count(pattern: str, lines: list[str]) -> int:
    return sum(1 for line in lines if re.search(pattern, line))


def main(docker: str, folder: str) -> bool:
    printed = Path(docker).read_text().split("\n")[:-1]
    files = sorted(Path(folder).glob("*.log"))
    kept = [x[STAMP:] for f in files for x in f.read_text().split("\n")[:-1]]
    own = [line for line in kept if line.startswith("service_log: ")]
    left_out = {
        kind: sum(int(n) for x in own for n in re.findall(rf"(\d+) {kind} left", x))
        for kind in ("Spark task messages", "Kafka seek messages")
    }
    printed = [line for line in printed if not line.startswith("service_log: ")]
    rest = [line for line in kept if line not in own]
    tasks, seeks = count(f" INFO {FOUR}", printed), len([*filter(SEEK.search, printed)])
    print(f"docker logs: {len(printed)} lines, {tasks} task and {seeks} seek messages")
    print(f"kept: {len(rest)} lines, left out: {left_out}")
    results = {
        "no INFO line of the four classes is kept": not count(f" INFO {FOUR}", kept),
        "the counts are right": [*left_out.values()] == [tasks, seeks] and tasks > 0,
        "nothing else is missing": len(rest) + tasks + seeks == len(printed),
    }
    for what in (
        " ERROR Executor: Exception in task",
        " WARN TaskSetManager: Lost task",
        " ERROR TaskSetManager: Task .* aborting job",
        r"^\s+at org\.apache\.spark",
        "^event=step_failed ",
    ):
        there, here = count(what, printed), count(what, kept)
        results[f"{here} of {there} lines kept: {what}"] = here == there > 0
    # One trigger: from the line of a batch to the line of the next.
    for name, lines in (("before", printed), ("after", kept)):
        ends = [i for i, line in enumerate(lines) if BATCH.search(line)]
        for start, end in zip(ends, ends[1:], strict=False):
            part = lines[start:end]
            if name == "before":  # as kept until ODP-236
                part = [line for line in part if not SEEK.search(line)]
            print(f"a trigger, {name}: {size(part)}")
        results[f"two triggers measured, {name}"] = len(ends) >= 3
    for what, passed in results.items():
        print("ok  " if passed else "FAIL", what)
    return all(results.values())


if __name__ == "__main__":
    sys.exit(0 if main(*sys.argv[1:]) else 1)

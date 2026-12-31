"""What odp_57_lineage_check.sh asks MinIO. Prints names and counts only."""

from __future__ import annotations

import json
import re
import shlex
import sys
from pathlib import Path

from odp_235_events import LANDING, LINEAGE, body, folder, listed
from odp_241_events import Names, facet, names, people, read, step

LATEST = "0"  # the attempt: ``folder`` subtracts 1, so the last of the list


def steps(run: str) -> str:
    """Each step of a run and how it ended, as in ``step_runs``."""
    folders = {key.rpartition("/")[0] for key in listed(LINEAGE, f"/{run}/")}
    last = [max(listed(LINEAGE, f"^{re.escape(name)}/")) for name in folders]
    ends = [facet(json.loads(body(LINEAGE, key))) for key in last]
    return "\n".join(sorted(f"{end['step']} {end['status']}" for end in ends))


def wrote(run: str, name: str, expected: str, every: str) -> bool:
    """A START and a COMPLETE for each expected table, and names Trino has."""
    events = read(run, name, LATEST)
    kinds = [event["eventType"] for event in events]
    ends = [e for e in events if e["eventType"] == "COMPLETE" and facet(e)["dataset"]]
    outputs = [item["name"] for event in ends for item in event["outputs"]]
    inputs = {
        item["name"]
        for event in ends
        for item in event["inputs"]
        if item["namespace"].startswith("trino:")
    }
    tables, known = (Path(p).read_text("utf-8").split() for p in (expected, every))
    keys = listed(LINEAGE, f"^{re.escape(folder(run, name, LATEST))}/")
    times = sorted(value.rpartition('"')[2] for value in keys.values())
    print(f"{len(events)} events, {len(set(outputs))} of {len(tables)} tables")
    absent = {name for name in inputs - set(known)}
    print(f"{len(inputs)} tables read, not in Trino: {sorted(absent)}")
    if run == "refresh":  # dbt names a source that its model left out: no telemetry yet
        absent = {name for name in absent if "bioguardia_telemetry__" not in name}
    print(f"the second written at {times[1]}, the last at {times[-1]}")
    return (
        bool(tables)
        and sorted(outputs) == sorted(tables)
        and kinds.count("START") == kinds.count("COMPLETE") == len(tables) + 1
        and not absent
        and facet(events[-1])["status"] == "ran"
        and not events[-1]["inputs"] + events[-1]["outputs"]
    )


def walk(table: str, through: str, report: str) -> bool:
    """From a Gold table back to the landing files, by name and delivery."""
    writers: dict[tuple[str, str], Names] = {}
    for key in listed(LINEAGE, r"/(refresh|landed-ops|landed-finance)/"):
        event = json.loads(body(LINEAGE, key))
        if event["eventType"] == "COMPLETE":
            for output in names(event, "output"):
                writers.setdefault(output, set()).update(names(event, "input"))
    found, waiting = {(table, "")}, [(table, "")]
    while waiting:
        new = writers.get(waiting.pop(), set()) - found
        found |= new
        waiting += new
    ends = {" ".join(item).strip() for item in found - writers.keys()}
    files = ends & set(listed(LANDING))
    zones = sorted({re.split(r"[/.]", n.removeprefix("iceberg."))[0] for n, _ in found})
    Path(report).write_text("\n".join(sorted(map(" ".join, found))), "utf-8")
    print(f"{len(found)} names in {zones}; {len(files)} landing files")
    print(f"written by no step with events: {sorted(ends - files)}")
    # The models write their record of applied files in a hook, and only the
    # landings of BioGuardia have events.
    known = r"iceberg\.gold_audit\.gold_applied_changes|quarantine/(?!bioguardia_).*"
    return (
        bool(files)
        and (through, "") in found
        and all(re.fullmatch(known, name) for name in ends - files)
    )


def broken(run: str, name: str, error: str, count: str, line: str) -> bool:
    """The step has the names of its failed tables, and the ids of the line."""
    events = read(run, name, LATEST)
    *tables, whole = [event for event in events if event["eventType"] == "FAIL"]
    fields = dict(word.split("=", 1) for word in shlex.split(line))
    done = sum(event["eventType"] == "COMPLETE" for event in events)
    print(f"{error}: {done} tables complete, failed:")
    for side in ("input", "output"):
        shown = [name for name, _ in sorted(names(whole, side))]
        print(f"  {side}s {len(shown)}: {shown[:6]}")
    return (
        whole == events[-1]
        and len(tables) == int(count)
        and bool(whole["inputs"])
        and len(whole["outputs"]) == int(count)
        and all(
            names(whole, side) == set().union(*(names(e, side) for e in tables))
            for side in ("input", "output")
            if tables
        )
        and {facet(event)["error_type"] for event in (*tables, whole)} == {error}
        and all(
            facet(whole)[key] == fields[key]
            for key in ("run_id", "step", "layer", "error_type")
        )
    )


def stopped(run: str, name: str) -> bool:
    events = read(run, name, LATEST)
    done = sum(event["eventType"] == "COMPLETE" for event in events)
    print(f"{len(events)} events, {done} tables complete")
    last = events[-1]
    return (last["eventType"], facet(last)["error_type"]) == ("FAIL", "terminated")


if __name__ == "__main__":
    actions = {f.__name__: f for f in (steps, wrote, walk, broken, stopped, step)}
    actions["people"] = people
    result = actions[sys.argv[1]](*sys.argv[2:])
    if isinstance(result, str):
        print(result)
        sys.exit(0)
    sys.exit(0 if result else 1)

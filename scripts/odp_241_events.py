"""What odp_241_lineage_check.sh asks MinIO. Prints names and counts only."""

from __future__ import annotations

import csv
import gzip
import io
import json
import os
import re
import shlex
import sys
from pathlib import Path

from odp_235_events import LINEAGE, RAW, body, folder, listed

from open_data_platform.secret_env import secret_values

PEOPLE = {"full_name", "cpf", "email", "phone"}
Names = set[tuple[str, str]]


def attempts(run: str, step: str) -> int:
    keys = listed(LINEAGE, f"/{re.escape(run)}/{step}/")
    return len({key.rpartition("/")[0] for key in keys})


def read(run: str, step: str, nth: str) -> list[dict]:
    keys = sorted(listed(LINEAGE, f"^{re.escape(folder(run, step, nth))}/"))
    events = [json.loads(body(LINEAGE, key)) for key in keys]
    assert {facet(e)["run_id"] for e in events} == {run}
    assert events[0]["eventType"] == "START"
    return events


def facet(event: dict) -> dict[str, str]:
    return event["run"]["facets"]["odp_run"]


def names(event: dict, side: str) -> Names:
    """Name and delivery of each input or output; the delivery may be empty."""
    found = set()
    for item in event[f"{side}s"]:
        subset = item.get(f"{side}Facets", {}).get("subset", {})
        where = subset.get(f"{side}Condition", {}).get("locations", [""])
        found |= {(item["name"], part) for part in where}
    return found


def finished(run: str, step: str, kind: str = "COMPLETE") -> list[dict]:
    """The dataset runs of every attempt that ended as ``kind``."""
    return [
        event
        for nth in range(1, attempts(run, step) + 1)
        for event in read(run, step, str(nth))
        if event["eventType"] == kind and facet(event)["dataset"]
    ]


def count(run: str, step: str, kind: str) -> str:
    return str(len(finished(run, step, kind)))


def none(run: str, step: str) -> bool:
    return attempts(run, step) == 0


def step(run: str, name: str, nth: str, status: str) -> bool:
    """A step that ended well: no names on its own run, one run per table."""
    *before, last = read(run, name, nth)
    tables = [e for e in before if e["eventType"] == "COMPLETE"]
    print(
        f"{facet(last)['dag_id']} {name}: {facet(last)['status']}, {len(tables)} tables"
    )
    writes = name in {"bronze", "silver"} and status == "ran"
    return (
        (last["eventType"], facet(last)["status"]) == ("COMPLETE", status)
        and not last["inputs"] + last["outputs"]
        and bool(tables) == writes
        and all(len(e["outputs"]) == 1 and e["inputs"] for e in tables)
        and "FAIL" not in {e["eventType"] for e in before}
    )


def failed(run: str, name: str, nth: str, error: str) -> bool:
    """The step and one table failed, with the same inputs and output."""
    events = read(run, name, nth)
    ends = [e for e in events if e["eventType"] == "FAIL"]
    done = sum(e["eventType"] == "COMPLETE" for e in events)
    for event in ends:
        inputs, outputs = names(event, "input"), names(event, "output")
        print(
            f"{facet(event)['dataset'] or 'step'}: {sorted(inputs)} {sorted(outputs)}"
        )
    print(f"{done} tables complete before it")
    [table, whole] = ends
    return (
        events[-1] == whole
        and bool(whole["inputs"])
        and len(whole["outputs"]) == 1
        and (table["inputs"], table["outputs"]) == (whole["inputs"], whole["outputs"])
        and {facet(e)["error_type"] for e in ends} == {error}
    )


def line(run: str, name: str, nth: str, text: str) -> bool:
    """The failure line has the ids and the type of the events, and the table."""
    fields = dict(word.split("=", 1) for word in shlex.split(text))
    ends = [facet(e) for e in read(run, name, nth) if e["eventType"] == "FAIL"]
    same = ("run_id", "step", "layer", "error_type")
    print({key: fields.get(key, "") for key in (*same, "dataset")})
    tables = [end["dataset"] for end in ends if end["dataset"]]
    return all(ends[-1][key] == fields[key] for key in same) and tables == [
        fields[key] for key in ("dataset",) if key in fields
    ]


def inputs(run: str, name: str, nth: str) -> str:
    return "\n".join(sorted(n for n, _ in names(read(run, name, nth)[-1], "input")))


def chain(landing: str, run: str) -> bool:
    """Bronze read each raw dataset and sidecar, by delivery, as landed."""
    landed = {n for e in finished(landing, "land-drop") for n in names(e, "output")}
    used = {n for e in finished(run, "bronze") for n in names(e, "input")}
    sidecars = sum(name.startswith("quarantine/") for name, _ in landed)
    print(f"{len(landed)} landed, {sidecars} of them sidecars; {len(used)} read")
    return bool(sidecars) and landed == used


def table_names(run: str, layer: str, listing: str) -> bool:
    """The tables written are the BioGuardia tables of the schema in Trino.

    ``*_scd2`` is written by ``silver-scd2``, which has no events yet.
    """
    lines = Path(listing).read_text(encoding="utf-8").split()
    here = {f"iceberg.{layer}.{name}" for name in lines}
    wrote = {n for e in finished(run, layer) for n, _ in names(e, "output")}
    rest = sorted(here - wrote)
    print(f"{len(wrote)} written, {len(here)} in Trino, not in an event: {rest}")
    return bool(wrote) and wrote <= here and all(n.endswith("_scd2") for n in rest)


def people() -> bool:
    """No secret, and no name, CPF, e-mail or phone of the drops, in an event."""
    values: set[str] = set()
    for key in listed(RAW, r"^raw/bioguardia_ops/(staff|citizen_reporters)/.*\.gz$"):
        text = gzip.decompress(body(RAW, key)).decode()
        for row in csv.DictReader(io.StringIO(text, newline="")):
            values |= {row[name] for name in PEOPLE & row.keys() if row[name]}
    keys = listed(LINEAGE)
    text = "".join(f"{key}\n{body(LINEAGE, key).decode()}\n" for key in keys)
    secrets = secret_values(os.environ)
    found = sum(value in text for value in values)
    leaked = [name for name, value in secrets.items() if value in text]
    print(f"{len(keys)} events: {found} of {len(values)} values, secrets {leaked}")
    return (
        len(keys) > 100
        and len(values) > 100
        and bool(secrets)
        and not found + len(leaked)
    )


if __name__ == "__main__":
    actions = {f.__name__: f for f in (count, none, step, failed, line, inputs, chain)}
    actions |= {"names": table_names, "people": people}
    result = actions[sys.argv[1]](*sys.argv[2:])
    if isinstance(result, str):
        print(result)
        sys.exit(0)
    sys.exit(0 if result else 1)

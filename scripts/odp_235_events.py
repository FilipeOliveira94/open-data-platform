"""What odp_235_lineage_check.sh asks MinIO. Prints names and counts only."""

from __future__ import annotations

import gzip
import hashlib
import json
import os
import re
import sys

from open_data_platform.object_storage import client_from_env
from open_data_platform.secret_env import secret_values

LANDING, LINEAGE, RAW = (
    os.environ[f"ODP_{name}_BUCKET"] for name in ("LANDING", "LINEAGE", "RAW")
)
PLANTED = ("111.444.777-35", "ana.souza@example.com", "s3rvice-Pa55-word")
client = client_from_env(os.environ)


def listed(bucket: str, pattern: str = "") -> dict[str, str]:
    """Key and content hash; for an event, also when it was written."""
    pages = client.get_paginator("list_objects_v2").paginate(Bucket=bucket)
    return {
        o["Key"]: o["ETag"] + (str(o["LastModified"]) if bucket == LINEAGE else "")
        for page in pages
        for o in page.get("Contents", ())
        if re.search(pattern, o["Key"])
    }


def body(bucket: str, key: str) -> bytes:
    return client.get_object(Bucket=bucket, Key=key)["Body"].read()


def digest(bucket: str, pattern: str) -> str:
    found = sorted(listed(bucket, pattern).items())
    return f"{len(found)} {hashlib.sha256(repr(found).encode()).hexdigest()[:12]}"


def folder(run: str, step: str, nth: str) -> str:
    keys = listed(LINEAGE, f"/{re.sub(r'[^A-Za-z0-9._-]+', '_', run)}/{step}/")
    return sorted({key.rpartition("/")[0] for key in keys})[int(nth) - 1]


def attempt(
    run: str, step: str, nth: str, error: str, source: str, day: str, names: str
) -> bool:
    """The events of one attempt, compared with the objects in MinIO.

    ``error`` is ``-`` for a step that succeeded. ``names``: ``drop`` for every
    file and raw dataset of the drop, ``file`` for one of them, ``manifest``
    for the key of the manifest and no output.
    """
    keys = sorted(listed(LINEAGE, f"^{folder(run, step, nth)}/"))
    events = [json.loads(body(LINEAGE, key)) for key in keys]
    facets = [event["run"]["facets"]["odp_run"] for event in events]
    kinds = [event["eventType"] for event in events]
    ok = error == "-"
    # On success the names are on the runs of the datasets.
    shown = events[2::2] if ok else events[-1:]
    read = {item["name"] for event in shown for item in event["inputs"]}
    wrote = {
        f"{item['name']}/{part}"
        for event in shown
        for item in event["outputs"]
        for part in item["outputFacets"]["subset"]["outputCondition"]["locations"]
    }
    drop = f"{source}/export_date={day}/export_version=1/"
    files = set(listed(LANDING, f"^{drop}(?!_SUCCESS)"))
    part = f"dt={day}/execution_id={day}-v1"
    zone = "(raw|quarantine)" if ok else "raw"
    raw = {k.rpartition("/")[0] for k in listed(RAW, f"^{zone}/{source}/.*/{part}/")}
    tables = [name.rpartition("/")[2].partition(".")[0] for name in read]
    right = {
        "drop": bool(files) and read == files and wrote == raw,
        "file": read < files and wrote == {f"raw/{source}/{t}/{part}" for t in tables},
        "manifest": read == {f"{drop}_manifest.json"} and not wrote,
    }[names]
    print(f"{keys[-1]}: {len(read)} inputs, {len(wrote)} outputs")
    return (
        right
        and [int(key.rpartition("/")[2][:4]) for key in keys]
        == list(range(1, len(keys) + 1))
        and (kinds[0], kinds[-1]) == ("START", "COMPLETE" if ok else "FAIL")
        and ("FAIL" in kinds) != ok
        and {facet["run_id"] for facet in facets} == {run}
        and (facets[-1]["error_type"] or "-") == error
    )


def plant(source: str, day: str) -> bool:
    """A row of made-up values in a file; the manifest keeps its old row count."""
    drop = f"{source}/export_date={day}/export_version=1/"
    manifest = json.loads(body(LANDING, f"{drop}_manifest.json"))
    entry = next(t for t in manifest["tables"] if t["file"].endswith(".csv.gz"))
    text = gzip.decompress(body(LANDING, drop + entry["file"]))
    width = text.partition(b"\n")[0].count(b",") + 1
    row = ",".join([*PLANTED, *[""] * width][:width])
    data = gzip.compress(text + row.encode() + b"\n")
    entry |= {"bytes": len(data), "sha256": hashlib.sha256(data).hexdigest()}
    new = json.dumps(manifest).encode()
    success = json.loads(body(LANDING, f"{drop}_SUCCESS"))
    success["manifest_sha256"] = hashlib.sha256(new).hexdigest()
    done = json.dumps(success).encode()
    files = {entry["file"]: data, "_manifest.json": new, "_SUCCESS": done}
    for name, value in files.items():
        client.put_object(Bucket=LANDING, Key=drop + name, Body=value)
    return all(value in row for value in PLANTED)


def search() -> bool:
    """No secret of the environment and no planted value is in an event."""
    keys = listed(LINEAGE)
    text = "".join(f"{key}\n{body(LINEAGE, key).decode()}\n" for key in keys)
    made_up = {f"made-up {n}": value for n, value in enumerate(PLANTED)}
    wanted = secret_values(os.environ) | made_up
    found = [name for name, value in wanted.items() if value in text]
    print(f"{len(wanted)} values searched in {len(keys)} events, found: {found}")
    return len(keys) > 100 and len(wanted) > len(PLANTED) and not found


if __name__ == "__main__":
    actions = {f.__name__: f for f in (digest, folder, attempt, plant, search)}
    result = actions[sys.argv[1]](*sys.argv[2:])
    print(result)
    sys.exit(0 if result else 1)

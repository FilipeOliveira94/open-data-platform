"""ODP-196 evidence: write dates on and outside their bounds into generated drops.

The generator plants no such date. Run by scripts/odp_188_range_check.sh after
it generates the drops and before any of them lands, so both rounds land the
same files. For each date and timestamp field of a table, five values go into
rows of their own when the table has enough of them: the day before the
minimum, the minimum, the maximum, the day after it, and a day in 2099.
Everything else in the drop stays, and its manifest describes the new file.

The bounds are read from the contract files in the directory given as argument,
with no code of this change: the ``before`` round runs the pipeline of main.
The list of planted cells goes to the evaluation bucket, as the generator's own
list does. Output is table and field names and counts, never a key or a value.
"""

from __future__ import annotations

import csv
import gzip
import hashlib
import io
import json
import os
import sys
from collections import Counter
from datetime import date, timedelta
from pathlib import Path

import yaml

from open_data_platform.object_storage import client_from_env
from open_data_platform.simulators.bioguardia.catalog import CATALOGS
from open_data_platform.simulators.bioguardia.drop import drop_prefix

OPS, FINANCE = "bioguardia_ops", "bioguardia_finance"
# Canopy surveys are in the drop of a month's first day only.
DROPS = (
    (OPS, date(2026, 10, 1), 2, {"canopy_surveys"}),
    (OPS, date(2026, 12, 4), 1, None),
    (FINANCE, date(2026, 12, 4), 1, None),
)
LIST_NAME = "planted_dates.json"
Row = dict[str, object]


def bound(text: str, export_date: date) -> date:
    if not text.startswith("export_date"):
        return date.fromisoformat(text)
    days = text.removeprefix("export_date").removesuffix("d")
    return export_date + timedelta(days=int(days or 0))


def cases(kind: str, low: date, high: date) -> list[tuple[str, str, bool]]:
    """(name, text, outside) of each planted value; the maximum is written in UTC."""
    one = timedelta(days=1)
    if kind == "date":
        return [
            ("after", f"{high + one}", True),
            ("before", f"{low - one}", True),
            ("far", "2099-06-15", True),
            ("maximum", f"{high}", False),
            ("minimum", f"{low}", False),
        ]
    return [
        ("after", f"{high + one}T03:00:00Z", True),
        ("before", f"{low - one}T23:59:59.999999-03:00", True),
        ("far", "2099-06-15T12:00:00-03:00", True),
        ("maximum", f"{high + one}T02:59:59Z", False),
        ("minimum", f"{low}T00:00:00-03:00", False),
    ]


def read_rows(body: bytes, payload_format: str) -> tuple[list[str], list[Row]]:
    text = gzip.decompress(body).decode("utf-8")
    if payload_format == "jsonl":
        return [], [json.loads(line) for line in text.splitlines()]
    reader = csv.DictReader(io.StringIO(text))
    return list(reader.fieldnames or []), list(reader)


def write_rows(names: list[str], rows: list[Row], payload_format: str) -> bytes:
    out = io.StringIO()
    if payload_format == "jsonl":
        for row in rows:
            out.write(json.dumps(row, ensure_ascii=False, separators=(",", ":")) + "\n")
    else:
        writer = csv.DictWriter(out, names, lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)
    return out.getvalue().encode("utf-8")


def plant(
    fields: dict[str, tuple[str, date, date]],
    key: tuple[str, ...],
    rows: list[Row],
    taken: set[str],
) -> list[dict[str, object]]:
    """Set the cells in ``rows`` and return them. ``taken`` keys stay as they are."""

    def key_of(row: Row) -> str:
        return "/".join(str(row[name]) for name in key)

    repeated = {k for k, n in Counter(map(key_of, rows)).items() if n > 1}
    free = [r for r in rows if key_of(r) not in taken | repeated]
    used: Counter[int] = Counter()
    planted: list[tuple[int, str, str, bool]] = []
    for name, (kind, low, high) in fields.items():
        held = [i for i, r in enumerate(free) if r.get(name)]
        for case, text, outside in cases(kind, low, high):
            # The row with the fewest planted cells, so each has its own if it can.
            index = min(
                (i for i in held if (i, name) not in {(p[0], p[1]) for p in planted}),
                key=lambda i: (used[i], i),
                default=None,
            )
            if index is None:
                continue
            free[index][name] = text
            used[index] += 1
            planted.append((index, name, case, outside))
    # After every edit, because a date can be part of the key.
    return [
        {"key": key_of(free[i]), "column": name, "case": case, "outside": outside}
        for i, name, case, outside in planted
    ]


def main(contracts: Path) -> int:
    client = client_from_env(os.environ)
    landing = os.environ["ODP_LANDING_BUCKET"]
    evaluation = os.environ["ODP_EVALUATION_BUCKET"]

    def get(bucket: str, key: str) -> bytes:
        return client.get_object(Bucket=bucket, Key=key)["Body"].read()

    for source, day, version, only in DROPS:
        prefix = drop_prefix(source, day, version)
        listed = client.list_objects_v2(Bucket=evaluation, Prefix=f"{prefix}/")
        if any(o["Key"].endswith(LIST_NAME) for o in listed.get("Contents", [])):
            print(f"{source} {day} v{version}: already planted")
            continue
        manifest = json.loads(get(landing, f"{prefix}/_manifest.json"))
        marker = json.loads(get(landing, f"{prefix}/_SUCCESS"))
        defects = json.loads(get(evaluation, f"{prefix}/planted.json"))
        specs = {spec.name: spec for spec in CATALOGS[source]}
        entries = {entry["table"]: entry for entry in manifest["tables"]}
        # A deleted key is not in Silver, whatever its dates are.
        deleted: set[tuple[str, str]] = set()
        if "deleted_records" in entries:
            body = get(landing, f"{prefix}/{entries['deleted_records']['file']}")
            deleted = {
                (str(r["table_name"]), str(r["record_id"]))
                for r in read_rows(body, "csv")[1]
            }
        cells: list[dict[str, object]] = []
        for table in sorted(only or entries):
            entry = entries[table]
            contract = yaml.safe_load(
                (contracts / source / f"{table}.yaml").read_text("utf-8")
            )
            fields = {
                f["name"]: (
                    f["type"],
                    bound(f["minimum"], day),
                    bound(f["maximum"], day),
                )
                for f in contract["fields"]
                if f["type"] in {"date", "timestamp"}
            }
            names, rows = read_rows(
                get(landing, f"{prefix}/{entry['file']}"), entry["format"]
            )
            taken = {d["key"] for d in defects["record_defects"] if d["table"] == table}
            taken |= {key for name, key in deleted if name == table}
            planted = plant(fields, specs[table].key, rows, taken)
            cells += [{"table": table, **cell} for cell in planted]
            plain = write_rows(names, rows, entry["format"])
            packed = gzip.compress(plain, compresslevel=6, mtime=0)
            entry["bytes"], entry["uncompressed_bytes"] = len(packed), len(plain)
            entry["sha256"] = hashlib.sha256(packed).hexdigest()
            client.put_object(
                Bucket=landing, Key=f"{prefix}/{entry['file']}", Body=packed
            )
            counts = Counter((c["column"], c["outside"]) for c in planted)
            shown = ", ".join(
                f"{name} {counts[(name, True)]}+{counts[(name, False)]}"
                for name in fields
            )
            print(f"{table} (rows {len(rows)}): outside+on a bound: {shown}")
        body = json.dumps(manifest).encode("utf-8")
        marker["manifest_sha256"] = hashlib.sha256(body).hexdigest()
        for bucket, name, content in (
            (landing, "_manifest.json", body),
            (landing, "_SUCCESS", json.dumps(marker).encode("utf-8")),
            (evaluation, LIST_NAME, json.dumps(cells).encode("utf-8")),
        ):
            client.put_object(Bucket=bucket, Key=f"{prefix}/{name}", Body=content)
    return 0


if __name__ == "__main__":
    sys.exit(main(Path(sys.argv[1])))

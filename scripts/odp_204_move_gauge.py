"""ODP-204 evidence: move one river gauge to another zone in a generated drop.

Run by scripts/odp_204_watershed_check.sh after it generates the drop of DAY and
before that drop lands. The gauge is one with an alert and no reading in some
hour of the watershed mart, so the move has to reach such an hour too. Its rows
of ``devices`` get another zone with a device in the same reserve and an
``updated_at`` at noon of DAY; the manifest describes the new file.

Prints how many river gauges have another zone than in the drop of the day
before, the ones the generator moved included. Never an id.

    uv run python scripts/odp_204_move_gauge.py DAY
"""

from __future__ import annotations

import csv
import gzip
import hashlib
import io
import json
import os
import sys
from datetime import date, timedelta
from pathlib import Path

from open_data_platform.lakehouse.medallion_build import trino_scalar
from open_data_platform.object_storage import client_from_env
from open_data_platform.simulators.bioguardia.drop import drop_prefix

sys.path.insert(0, str(Path(__file__).resolve().parent / "lib"))
from kill_trino_merge import host_env

SOURCE = "bioguardia_ops"
ALERT_ONLY = (
    "SELECT min(device_id) FROM iceberg.bioguardia_watershed."
    "mart_bioguardia_river_gauge_hours WHERE provisional AND reading_count = 0"
)
Row = dict[str, str]


def read(body: bytes) -> tuple[list[str], list[Row]]:
    reader = csv.DictReader(io.StringIO(gzip.decompress(body).decode("utf-8")))
    return list(reader.fieldnames or []), list(reader)


def write(names: list[str], rows: list[Row]) -> bytes:
    out = io.StringIO()
    writer = csv.DictWriter(out, names, lineterminator="\n")
    writer.writeheader()
    writer.writerows(rows)
    return out.getvalue().encode("utf-8")


def gauge_zones(rows: list[Row]) -> dict[str, str]:
    return {
        r["device_id"]: r["zone_id"] for r in rows if r["device_type"] == "river_gauge"
    }


def move(rows: list[Row], device: str, day: date) -> None:
    """Every row of the device, because the generator also plants duplicates."""
    mine = [r for r in rows if r["device_id"] == device]
    if not mine:
        raise SystemExit("the gauge is not in the drop")
    zones = {r["zone_id"] for r in rows if r["reserve_id"] == mine[0]["reserve_id"]} - {
        r["zone_id"] for r in mine
    }
    if not zones:
        raise SystemExit("no other zone with a device in this reserve")
    for row in mine:
        # The lowest one: the generator's planted orphan is the highest id.
        row["zone_id"] = min(zones)
        row["updated_at"] = f"{day}T12:00:00-03:00"


def main(day: date) -> int:
    client = client_from_env(os.environ)
    bucket = os.environ["ODP_LANDING_BUCKET"]

    def get(key: str) -> bytes:
        body: bytes = client.get_object(Bucket=bucket, Key=key)["Body"].read()
        return body

    def devices(of: date) -> tuple[str, dict[str, object], list[str], list[Row]]:
        prefix = drop_prefix(SOURCE, of, 1)
        manifest = json.loads(get(f"{prefix}/_manifest.json"))
        entry = next(e for e in manifest["tables"] if e["table"] == "devices")
        return prefix, manifest, *read(get(f"{prefix}/{entry['file']}"))

    device = trino_scalar(ALERT_ONLY, host_env())
    if not device or device == "None":
        raise SystemExit("no hour with an alert and no reading in the mart")
    earlier = gauge_zones(devices(day - timedelta(days=1))[3])
    prefix, manifest, names, rows = devices(day)
    move(rows, device, day)

    entry = next(e for e in manifest["tables"] if e["table"] == "devices")  # type: ignore[attr-defined]
    plain = write(names, rows)
    packed = gzip.compress(plain, compresslevel=6, mtime=0)
    entry["bytes"], entry["uncompressed_bytes"] = len(packed), len(plain)
    entry["sha256"] = hashlib.sha256(packed).hexdigest()
    body = json.dumps(manifest).encode("utf-8")
    marker = json.loads(get(f"{prefix}/_SUCCESS"))
    marker["manifest_sha256"] = hashlib.sha256(body).hexdigest()
    for name, content in (
        (entry["file"], packed),
        ("_manifest.json", body),
        ("_SUCCESS", json.dumps(marker).encode("utf-8")),
    ):
        client.put_object(Bucket=bucket, Key=f"{prefix}/{name}", Body=content)
    now = gauge_zones(rows)
    print(sum(earlier[d] != zone for d, zone in now.items() if d in earlier))
    return 0


if __name__ == "__main__":
    sys.exit(main(date.fromisoformat(sys.argv[1])))

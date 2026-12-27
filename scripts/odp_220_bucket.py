"""What odp_220_service_log_check.sh asks MinIO. Prints names and counts only."""

from __future__ import annotations

import os
import re
import sys
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
from pathlib import Path

from open_data_platform.object_storage import client_from_env, ensure_bucket
from open_data_platform.secret_env import secret_values
from open_data_platform.streaming.service_log import keep_days_rule

KEY = re.compile(
    r"telemetry-bronze/\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ/(\d{4}-\d\d-\d\dT\d\d)Z\.log"
)
LINE = re.compile(r"(\d{4}-\d\d-\d\dT\d\d):\d\d:\d\d\.\d{3}Z ")
BUCKET = os.environ["ODP_SERVICE_LOG_BUCKET"]
client = client_from_env(os.environ)


def keys(bucket: str) -> list[str]:
    pages = client.get_paginator("list_objects_v2").paginate(Bucket=bucket)
    return [item["Key"] for page in pages for item in page.get("Contents", ())]


def body(key: str) -> bytes:
    return client.get_object(Bucket=BUCKET, Key=key)["Body"].read()


def make(*buckets: str) -> bool:
    for bucket in buckets:
        ensure_bucket(client, bucket)
    return True


def fetch(folder: str) -> bool:
    for key in keys(BUCKET):
        path = Path(folder) / key
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(body(key))
    return Path(folder).is_dir()


def forms() -> bool:
    """Every key has its form, and every line a time in the hour of its key."""
    found = [(KEY.fullmatch(key), body(key).decode()) for key in keys(BUCKET)]
    lines = [
        (key and key[1], LINE.match(line))
        for key, text in found
        for line in text.split("\n")[:-1]
    ]
    wrong = sum(1 for hour, line in lines if not line or line[1] != hour)
    print(f"{len(found)} keys, {len(lines)} lines, {wrong} wrong lines")
    return bool(lines) and not wrong and all(key for key, _ in found)


def secrets(folder: str) -> bool:
    text = "".join(path.read_text() for path in Path(folder).rglob("*.log"))
    wanted = secret_values(os.environ)
    names = [name for name, value in wanted.items() if value in text]
    print(f"{len(wanted)} values searched in {len(text)} characters, found: {names}")
    return bool(text) and len(wanted) >= 2 and not names


def rule() -> bool:
    rules = client.get_bucket_lifecycle_configuration(Bucket=BUCKET)["Rules"]
    head = client.head_object(Bucket=BUCKET, Key=keys(BUCKET)[0])
    date = re.search(r'expiry-date="([^"]+)"', head.get("Expiration", ""))
    if len(rules) != 1 or rules[0]["Expiration"] != {"Days": 30} or not date:
        return False
    left = parsedate_to_datetime(date[1]) - head["LastModified"]
    print(f"rule {rules[0]['ID']}, a log expires after {left}")
    return 30 <= left.total_seconds() / 86400 <= 31


def expire(bucket: str) -> bool:
    """The rule of the service with a past date in place of the days."""
    ensure_bucket(client, bucket)
    client.put_object(Bucket=bucket, Key="telemetry-bronze/old.log", Body=b"x")
    there = keys(bucket) == ["telemetry-bronze/old.log"]
    config = keep_days_rule()
    config["Rules"][0]["Expiration"] = {"Date": datetime(2026, 1, 1, tzinfo=UTC)}
    client.put_bucket_lifecycle_configuration(
        Bucket=bucket, LifecycleConfiguration=config
    )
    return there


def empty(bucket: str) -> bool:
    return not keys(bucket)


if __name__ == "__main__":
    actions = (make, fetch, forms, secrets, rule, expire, empty)
    action = {item.__name__: item for item in actions}[sys.argv[1]]
    sys.exit(0 if action(*sys.argv[2:]) else 1)

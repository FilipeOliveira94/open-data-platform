"""A BioGuardia drop lands from MinIO into raw byte for byte (ODP-94).

Writes the drop to ``ODP_TEST_LANDING_BUCKET`` and lands it in
``ODP_TEST_RAW_BUCKET``, never the buckets the platform reads. The export
date is far in the past so it cannot collide with a real drop.
"""

from __future__ import annotations

import hashlib
import json
import os
from datetime import UTC, date, datetime

import pytest

from open_data_platform.ingestion.bioguardia import landing
from open_data_platform.object_storage import client_from_env, ensure_bucket
from open_data_platform.simulators.bioguardia import OPS_SOURCE
from open_data_platform.simulators.bioguardia.drop import (
    BucketTarget,
    drop_prefix,
    generate_drop,
)
from open_data_platform.simulators.bioguardia.world import WorldConfig, build_world

pytestmark = pytest.mark.integration

DAY = date(2025, 3, 4)
EXECUTION_ID = "2025-03-04-v1"


@pytest.fixture
def client():
    if not os.environ.get("MINIO_ENDPOINT_URL"):
        pytest.skip("MINIO_ENDPOINT_URL is not set")
    return client_from_env(os.environ)


def test_a_minio_drop_lands_byte_for_byte(
    client, test_raw_bucket: str, purge_executions
) -> None:
    landing_bucket = os.environ.get("ODP_TEST_LANDING_BUCKET", "odp-test-landing")
    ensure_bucket(client, test_raw_bucket)
    world = build_world(WorldConfig(seed=17, scale=0.002, defects=False))
    generate_drop(
        world,
        OPS_SOURCE,
        DAY,
        1,
        BucketTarget(client, landing_bucket),
        BucketTarget(client, f"{landing_bucket}-evaluation"),
    )
    purge_executions(client, test_raw_bucket, EXECUTION_ID)

    result = landing.land(
        client,
        landing_bucket=landing_bucket,
        raw_bucket=test_raw_bucket,
        source_id=OPS_SOURCE,
        export_date=DAY,
        now=datetime.now(UTC),
        ingestion_ts=datetime.now(UTC),
        lookback_days=0,
    )

    assert result.landed == (EXECUTION_ID,)
    prefix = drop_prefix(OPS_SOURCE, DAY, 1).rstrip("/")
    manifest_body = client.get_object(
        Bucket=landing_bucket, Key=f"{prefix}/_manifest.json"
    )["Body"].read()
    for entry in json.loads(manifest_body)["tables"]:
        key = (
            f"raw/{OPS_SOURCE}/{entry['table']}/dt={DAY}/"
            f"execution_id={EXECUTION_ID}/{entry['file']}"
        )
        body = client.get_object(Bucket=test_raw_bucket, Key=key)["Body"].read()
        assert hashlib.sha256(body).hexdigest() == entry["sha256"]
    drop_dir = f"raw/{OPS_SOURCE}/export_manifest/dt={DAY}/execution_id={EXECUTION_ID}/"
    landed = client.get_object(Bucket=test_raw_bucket, Key=drop_dir + "manifest.json")
    assert landed["Body"].read() == manifest_body
    client.head_object(Bucket=test_raw_bucket, Key=drop_dir + "_COMPLETE")

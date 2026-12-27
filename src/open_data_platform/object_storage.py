"""Minimal S3-compatible object storage helpers (MinIO)."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

import boto3
from botocore.client import BaseClient
from botocore.config import Config
from botocore.exceptions import ClientError

if TYPE_CHECKING:
    from collections.abc import Mapping


def create_s3_client(
    *,
    endpoint_url: str,
    access_key: str,
    secret_key: str,
    region_name: str = "us-east-1",
    config: Config | None = None,
) -> BaseClient:
    """Create a boto3 S3 client pointed at an S3-compatible endpoint."""
    return boto3.client(
        "s3",
        endpoint_url=endpoint_url,
        aws_access_key_id=access_key,
        aws_secret_access_key=secret_key,
        region_name=region_name,
        config=config,
    )


def ensure_bucket(client: BaseClient, bucket: str) -> None:
    """Create ``bucket`` if it does not already exist."""
    try:
        client.head_bucket(Bucket=bucket)
    except ClientError:
        client.create_bucket(Bucket=bucket)


def put_and_get_object(
    client: BaseClient,
    *,
    bucket: str,
    key: str,
    body: bytes,
) -> bytes:
    """Write ``body`` to ``bucket/key`` and return the bytes read back."""
    ensure_bucket(client, bucket)
    client.put_object(Bucket=bucket, Key=key, Body=body)
    response = client.get_object(Bucket=bucket, Key=key)
    return response["Body"].read()


def client_from_env(env: Mapping[str, str], config: Config | None = None) -> BaseClient:
    """Build an S3 client from environment-style settings."""
    endpoint = env["MINIO_ENDPOINT_URL"]
    access_key = env["MINIO_ROOT_USER"]
    secret_key = env["MINIO_ROOT_PASSWORD"]
    region = env.get("MINIO_REGION", "us-east-1")
    return create_s3_client(
        endpoint_url=endpoint,
        access_key=access_key,
        secret_key=secret_key,
        region_name=region,
        config=config,
    )


def side_client(env: Mapping[str, str]) -> BaseClient:
    """A client for logs and lineage: it gives up soon and never retries."""
    config = Config(
        connect_timeout=3, read_timeout=10, retries={"total_max_attempts": 1}
    )
    return client_from_env(env, config)


def keep_days_rule(prefix: str, days: int = 30) -> dict[str, Any]:
    """Lifecycle rules that delete what is under ``prefix`` after ``days``.

    Only there, also when the setting names a bucket with other data.
    """
    rule = {
        "ID": f"delete-after-{days}-days",
        "Status": "Enabled",
        "Filter": {"Prefix": prefix},
        "Expiration": {"Days": days},
    }
    return {"Rules": [rule]}

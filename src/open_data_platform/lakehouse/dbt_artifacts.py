"""Publish dbt ``manifest.json`` and ``semantic_manifest.json`` per Gold build.

ODP-139.

The ``dbt-build`` step calls :func:`publish` after ``dbt build`` exits 0 and
before Gold is marked complete. Readers outside the platform
(``governed-metrics-mcp``, ``pipeline-oncall-agent``) read the files from the
``ODP_DBT_ARTIFACTS_BUCKET`` bucket; ``docs/architecture/dbt-artifacts.md``
is their contract.

Layout (all keys in one bucket)::

    runs/<UTC yyyymmddThhmmssZ>__<run label>/manifest.json
    runs/<UTC yyyymmddThhmmssZ>__<run label>/semantic_manifest.json
    runs/<UTC yyyymmddThhmmssZ>__<run label>/run.json
    latest/manifest.json
    latest/semantic_manifest.json
    latest/run.json            <- written last

Before upload, :func:`sanitize_manifest` empties the parts of the manifest
that carry values rather than definitions: ``metadata.env`` (dbt copies every
``DBT_ENV_CUSTOM_ENV_*`` variable into it), ``metadata.user_id``, the unit
test fixtures (``unit_tests``) and unit tests in ``disabled``. Then
:func:`assert_clean` refuses to publish if the value of a secret-named
environment variable still appears in either file. Errors name the variable,
never its value (AGENTS.md section 8).
"""

from __future__ import annotations

import hashlib
import json
import re
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from collections.abc import Iterable, Mapping
    from pathlib import Path

    from botocore.client import BaseClient

MANIFEST = "manifest.json"
SEMANTIC_MANIFEST = "semantic_manifest.json"
RUN_FILE = "run.json"
ARTIFACTS = (MANIFEST, SEMANTIC_MANIFEST)
RUNS_PREFIX = "runs/"
LATEST_PREFIX = "latest/"
DEFAULT_KEEP_RUNS = 30
# Shorter values ("odp") occur in ordinary model text; scanning for them
# would fail every publish. docs/architecture/dbt-artifacts.md states the limit.
MIN_SECRET_LENGTH = 8

_SECRET_NAME = re.compile(
    r"PASSWORD|SECRET|TOKEN|CREDENTIAL|FERNET|ACCESS_?KEY|(^|_)KEY($|_)|_CONN$",
    re.IGNORECASE,
)
# Names that hold a secret without saying so: the MinIO access key, and the
# variables dbt copies into ``metadata.env`` or treats as secret.
_SECRET_NAMES = frozenset({"MINIO_ROOT_USER"})
_SECRET_PREFIXES = ("DBT_ENV_CUSTOM_ENV_", "DBT_ENV_SECRET_")


class ArtifactPublishError(RuntimeError):
    """The dbt artifacts could not be published. The message holds no value."""


@dataclass(frozen=True)
class PublishResult:
    run_prefix: str
    keys: tuple[str, ...]


@dataclass(frozen=True)
class PruneResult:
    deleted: tuple[str, ...]
    kept: int


def sanitize_manifest(doc: dict[str, Any]) -> dict[str, Any]:
    """Return a copy of a dbt manifest without the parts that carry values.

    Every top-level key stays, so a reader that validates the dbt schema
    still parses the result. Only definitions remain: models, sources, tests,
    macros, metrics, semantic models, and the lineage maps.
    """
    out = dict(doc)
    metadata = dict(out.get("metadata") or {})
    if "env" in metadata:
        metadata["env"] = {}
    if "user_id" in metadata:
        metadata["user_id"] = None
    out["metadata"] = metadata
    if "unit_tests" in out:
        out["unit_tests"] = {}
    disabled = out.get("disabled")
    if isinstance(disabled, dict):
        out["disabled"] = {
            key: kept
            for key, entries in disabled.items()
            if (kept := [e for e in entries if not _is_unit_test(key, e)])
        }
    return out


def sanitize_semantic_manifest(doc: dict[str, Any]) -> dict[str, Any]:
    """Clear ``metadata.env`` if dbt ever writes one; otherwise unchanged."""
    out = dict(doc)
    metadata = out.get("metadata")
    if isinstance(metadata, dict) and "env" in metadata:
        out["metadata"] = dict(metadata, env={})
    return out


def _is_unit_test(key: str, entry: object) -> bool:
    if key.startswith("unit_test."):
        return True
    return isinstance(entry, dict) and entry.get("resource_type") == "unit_test"


def secret_values(env: Mapping[str, str]) -> dict[str, str]:
    """Secret-named variables with a value long enough to scan for."""
    found: dict[str, str] = {}
    for name, value in env.items():
        if not value or len(value) < MIN_SECRET_LENGTH:
            continue
        if (
            name in _SECRET_NAMES
            or name.startswith(_SECRET_PREFIXES)
            or _SECRET_NAME.search(name)
        ):
            found[name] = value
    return found


def assert_clean(name: str, body: bytes, secrets: Mapping[str, str]) -> None:
    """Raise if a secret value appears in ``body``, raw or JSON-escaped."""
    text = body.decode("utf-8")
    hits = sorted(
        var
        for var, value in secrets.items()
        if value in text or json.dumps(value)[1:-1] in text
    )
    if hits:
        msg = f"{name} contains the value of {', '.join(hits)}; nothing published"
        raise ArtifactPublishError(msg)


def _encode(doc: dict[str, Any]) -> bytes:
    return (json.dumps(doc, sort_keys=False, separators=(",", ":")) + "\n").encode()


def _read(target: Path, name: str) -> dict[str, Any]:
    path = target / name
    if not path.is_file():
        msg = f"dbt did not write {name} in {target}; nothing published"
        raise ArtifactPublishError(msg)
    try:
        doc = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        msg = f"{name} is not readable JSON ({type(exc).__name__}); nothing published"
        raise ArtifactPublishError(msg) from exc
    if not isinstance(doc, dict):
        msg = f"{name} is not a JSON object; nothing published"
        raise ArtifactPublishError(msg)
    return doc


def build_bodies(target: Path, env: Mapping[str, str]) -> dict[str, bytes]:
    """Read, sanitize, encode, and check both artifacts from ``target``."""
    bodies = {
        MANIFEST: _encode(sanitize_manifest(_read(target, MANIFEST))),
        SEMANTIC_MANIFEST: _encode(
            sanitize_semantic_manifest(_read(target, SEMANTIC_MANIFEST))
        ),
    }
    secrets = secret_values(env)
    for name, body in bodies.items():
        assert_clean(name, body, secrets)
    return bodies


def run_prefix(run_label: str, now: datetime) -> str:
    """``runs/<UTC stamp>__<run label>/``; key order is publish order."""
    if not run_label or "/" in run_label:
        msg = "run label is empty or contains '/'"
        raise ArtifactPublishError(msg)
    stamp = now.astimezone(UTC).strftime("%Y%m%dT%H%M%SZ")
    return f"{RUNS_PREFIX}{stamp}__{run_label}/"


def publish(
    client: BaseClient,
    bucket: str,
    target: Path,
    run_label: str,
    env: Mapping[str, str],
    now: datetime | None = None,
) -> PublishResult:
    """Publish both artifacts of a successful build; ``latest/run.json`` last.

    Nothing is written until both files are read, sanitized and checked. The
    per-run copy is written before ``latest/``; a failure part-way leaves
    ``latest/run.json`` on the previous build.
    """
    from open_data_platform.object_storage import ensure_bucket

    now = now or datetime.now(UTC)
    prefix = run_prefix(run_label, now)
    bodies = build_bodies(target, env)
    manifest_meta = json.loads(bodies[MANIFEST]).get("metadata") or {}
    run_doc = {
        "run_label": run_label,
        "run_prefix": prefix,
        "published_at": now.astimezone(UTC).isoformat().replace("+00:00", "Z"),
        "dbt_version": manifest_meta.get("dbt_version"),
        "invocation_id": manifest_meta.get("invocation_id"),
        "files": {
            name: {
                "sha256": hashlib.sha256(body).hexdigest(),
                "bytes": len(body),
            }
            for name, body in bodies.items()
        },
    }
    run_body = (json.dumps(run_doc, indent=2) + "\n").encode()

    ensure_bucket(client, bucket)
    keys: list[str] = []

    def put(key: str, body: bytes) -> None:
        client.put_object(
            Bucket=bucket, Key=key, Body=body, ContentType="application/json"
        )
        keys.append(key)

    for name in ARTIFACTS:
        put(prefix + name, bodies[name])
    put(prefix + RUN_FILE, run_body)
    for name in ARTIFACTS:
        put(LATEST_PREFIX + name, bodies[name])
    put(LATEST_PREFIX + RUN_FILE, run_body)
    return PublishResult(run_prefix=prefix, keys=tuple(keys))


def keep_runs(env: Mapping[str, str]) -> int:
    """``ODP_DBT_ARTIFACT_KEEP_RUNS``, a positive integer (default 30)."""
    raw = env.get("ODP_DBT_ARTIFACT_KEEP_RUNS", "").strip()
    if not raw:
        return DEFAULT_KEEP_RUNS
    if raw.isascii() and raw.isdecimal() and int(raw) >= 1:
        return int(raw)
    msg = "ODP_DBT_ARTIFACT_KEEP_RUNS must be a positive integer"
    raise ArtifactPublishError(msg)


def _list_keys(client: BaseClient, bucket: str, prefix: str) -> Iterable[str]:
    token: str | None = None
    while True:
        kwargs: dict[str, object] = {"Bucket": bucket, "Prefix": prefix}
        if token:
            kwargs["ContinuationToken"] = token
        page = client.list_objects_v2(**kwargs)
        for item in page.get("Contents", []):
            yield str(item["Key"])
        if not page.get("IsTruncated"):
            return
        token = page.get("NextContinuationToken")


def latest_run_prefix(client: BaseClient, bucket: str) -> str | None:
    """The run prefix ``latest/run.json`` names, or ``None`` if absent."""
    from botocore.exceptions import ClientError

    try:
        body = client.get_object(Bucket=bucket, Key=LATEST_PREFIX + RUN_FILE)["Body"]
    except ClientError as exc:
        if exc.response.get("Error", {}).get("Code") in {"NoSuchKey", "404"}:
            return None
        raise
    prefix = json.loads(body.read()).get("run_prefix")
    return prefix if isinstance(prefix, str) else None


def prune_runs(client: BaseClient, bucket: str, keep: int) -> PruneResult:
    """Delete all but the ``keep`` newest run prefixes.

    The run that ``latest/run.json`` names is never deleted, even when it is
    not among the newest.
    """
    by_prefix: dict[str, list[str]] = {}
    for key in _list_keys(client, bucket, RUNS_PREFIX):
        rest = key[len(RUNS_PREFIX) :]
        if "/" not in rest:
            continue
        by_prefix.setdefault(RUNS_PREFIX + rest.split("/", 1)[0] + "/", []).append(key)
    protected = latest_run_prefix(client, bucket)
    newest_first = sorted(by_prefix, reverse=True)
    drop = [p for p in newest_first[keep:] if p != protected]
    for prefix in drop:
        # run.json last: a run cut short by a failure does not look complete.
        for key in sorted(by_prefix[prefix], key=lambda k: k.endswith(RUN_FILE)):
            client.delete_object(Bucket=bucket, Key=key)
    return PruneResult(deleted=tuple(drop), kept=len(by_prefix) - len(drop))

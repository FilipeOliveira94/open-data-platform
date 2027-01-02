"""The MinIO user: list and read four buckets (ODP-218).

``mc`` runs in the MinIO container. It gets both logins from standard input and
keeps them in a temporary folder that the script deletes.
"""

from __future__ import annotations

import json
import re
from collections.abc import Mapping
from typing import Any

from open_data_platform.oncall_access.compose import Compose, OncallAccessError

SERVICE = "minio"
USER = "pipeline-oncall-agent"  # Also the name of its policy.

READABLE = {
    "ODP_AIRFLOW_LOG_BUCKET": "odp-airflow-logs",
    "ODP_SERVICE_LOG_BUCKET": "odp-service-logs",
    "ODP_DBT_ARTIFACTS_BUCKET": "odp-dbt-artifacts",
    "ODP_LINEAGE_BUCKET": "odp-lineage",
}
# A setting that points a readable name at one of these is a mistake.
REFUSED = {
    "ODP_RAW_BUCKET": "odp-raw",
    "ODP_WAREHOUSE_BUCKET": "odp-warehouse",
    "ODP_LANDING_BUCKET": "odp-landing",
    "ODP_EVALUATION_BUCKET": "odp-evaluation",
}
_BUCKET = re.compile(r"[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]")

# `mc` would read the input meant for a later line, so that input is on 3.
_LOGIN = r"""
set -euo pipefail
exec 3<&0 < /dev/null
echo "at login"
folder="$(mktemp -d)"
trap 'rm -rf "$folder"' EXIT
mc() { command mc --config-dir "$folder" "$@"; }
printf '%s\n%s\n' "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" |
  mc alias set local http://localhost:9000 > /dev/null
IFS= read -r user <&3
"""
# The old password ends first, then the temporary tokens it could make.
_SETUP = (
    _LOGIN
    + r"""
IFS= read -r secret <&3
IFS= read -r policy <&3
printf '%s' "$policy" > "$folder/policy.json"
echo "at policy"
mc admin policy create local "$user" "$folder/policy.json" > /dev/null
echo "at user"
printf '%s\n%s\n' "$user" "$secret" | mc admin user add local > /dev/null
echo "at tokens"
mc admin accesskey sts-revoke local "$user" --all > /dev/null
echo "at attach"
mc admin policy attach local "$user" --user "$user" > /dev/null
echo "at check"
mc admin user info local "$user" --json
mc admin accesskey list local "$user" --json
"""
)
_REMOVE = (
    _LOGIN
    + r"""
echo "at tokens"
mc admin accesskey sts-revoke local "$user" --all > /dev/null
echo "at user"
users="$(mc admin user list local --json)"
if [[ "$users" == *"\"accessKey\":\"$user\""* ]]; then
  mc admin user remove local "$user" > /dev/null
fi
echo "at policy"
policies="$(mc admin policy list local --json)"
if [[ "$policies" == *"\"$user\""* ]]; then
  mc admin policy remove local "$user" > /dev/null
fi
"""
)


def buckets(env: Mapping[str, str]) -> list[str]:
    """The four buckets the account reads, from the settings of the platform."""

    def value(name: str, default: str) -> str:
        return env.get(name, "").strip() or default

    refused = {value(*item) for item in REFUSED.items()} | set(REFUSED.values())
    found: list[str] = []
    for name, default in READABLE.items():
        bucket = value(name, default)
        if not _BUCKET.fullmatch(bucket):
            msg = f"{name} is not the name of a bucket"
            raise OncallAccessError(msg)
        if bucket in refused:
            msg = f"{name} names a bucket with another use"
            raise OncallAccessError(msg)
        found.append(bucket)
    return found


def policy(names: list[str]) -> dict[str, Any]:
    """Anything a policy does not allow is refused.

    The deny is for what MinIO lets every user do: make itself an access key,
    which outlives its password, and change that password.
    """
    return {
        "Version": "2012-10-17",
        "Statement": [
            {
                "Effect": "Allow",
                "Action": ["s3:ListBucket"],
                "Resource": [f"arn:aws:s3:::{name}" for name in names],
            },
            {
                "Effect": "Allow",
                "Action": ["s3:GetObject"],
                "Resource": [f"arn:aws:s3:::{name}/*" for name in names],
            },
            {"Effect": "Deny", "Action": ["admin:*"]},
        ],
    }


def setup(
    compose: Compose, env: Mapping[str, str], password: str, *, rotate: bool
) -> list[str]:
    """Make or repair the user; return what to tell the operator."""
    del rotate  # Every run revokes the tokens.
    names = buckets(env)
    text = "\n".join([USER, password, json.dumps(policy(names)), ""])
    _check(compose.bash(SERVICE, _SETUP, text=text))
    return [f"minio: {USER} lists and reads {', '.join(names)}"]


def _check(output: str) -> None:
    lines = [line for line in output.splitlines() if line.startswith("{")]
    try:
        user, keys = (json.loads(line) for line in lines)
        exact = (
            user["accessKey"] == keys["user"] == USER
            and user["policyName"] == USER
            and not user.get("memberOf")
            and not keys["svcaccs"]
        )
    except (ValueError, KeyError, TypeError):
        msg = "minio: the answer about the user has an unknown form"
        raise OncallAccessError(msg) from None
    if not exact:
        msg = (
            f"minio: {USER} has another policy, a group or an access key of its own; "
            "run with --remove minio, then again"
        )
        raise OncallAccessError(msg)


def remove(compose: Compose, env: Mapping[str, str]) -> None:
    del env
    compose.bash(SERVICE, _REMOVE, text=f"{USER}\n")

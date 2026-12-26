"""Which environment variables hold a secret, by name."""

from __future__ import annotations

import re
from collections.abc import Mapping

# Shorter values ("odp") occur in ordinary text; scanning for them would hit
# everywhere. docs/architecture/dbt-artifacts.md states the limit.
MIN_SECRET_LENGTH = 8

_SECRET_NAME = re.compile(
    r"PASSWORD|SECRET|TOKEN|CREDENTIAL|FERNET|ACCESS_?KEY|(^|_)KEY($|_)|_CONN$",
    re.IGNORECASE,
)
# Names that hold a secret without saying so: the MinIO access key, and the
# variables dbt copies into ``metadata.env`` or treats as secret.
_SECRET_NAMES = frozenset({"MINIO_ROOT_USER"})
_SECRET_PREFIXES = ("DBT_ENV_CUSTOM_ENV_", "DBT_ENV_SECRET_")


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

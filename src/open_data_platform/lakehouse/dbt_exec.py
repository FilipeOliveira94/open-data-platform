"""Run dbt by hand with the Trino password the profile needs (ODP-141).

``dbt/profiles.yml`` reads the password from ``DBT_ENV_SECRET_TRINO_PASSWORD``.
The medallion steps set it through :func:`medallion_build.dbt_env`; check
scripts that call dbt with their own selection use this module instead:

    python -m open_data_platform.lakehouse.dbt_exec build --select ...

The password is read from ``ODP_TRINO_PASSWORD_FILE`` into dbt's environment
only. It never reaches argv, and an error names the variable, not the value.
"""

from __future__ import annotations

import os
import sys
from collections.abc import Callable, Mapping, Sequence

from open_data_platform.lakehouse.medallion_build import (
    DEFAULT_DBT_BIN,
    MedallionBuildError,
    dbt_env,
)

Exec = Callable[[str, list[str], Mapping[str, str]], object]


def main(
    argv: Sequence[str] | None = None,
    env: Mapping[str, str] | None = None,
    execve: Exec = os.execve,
) -> int:
    args = list(sys.argv[1:] if argv is None else argv)
    source = os.environ if env is None else env
    if not source.get("ODP_TRINO_PASSWORD_FILE", "").strip():
        print("dbt_exec: ODP_TRINO_PASSWORD_FILE is not set", file=sys.stderr)
        return 2
    try:
        child = dbt_env(source)
    except MedallionBuildError as exc:
        print(f"dbt_exec: {exc}", file=sys.stderr)
        return 2
    binary = child.get("ODP_DBT_BIN", DEFAULT_DBT_BIN)
    execve(binary, [binary, *args], child)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

"""Kill the MERGE that writes one table, for the live checks (ODP-204, ODP-102).

Polls Trino's running queries from the host and kills the first MERGE into the
given ``schema.table`` while Trino reports it RUNNING. Exit 0 after a kill, 1
when none was seen before the timeout or the MERGE ended first. Prints a query
id and a state, never query text.

    uv run python scripts/lib/kill_trino_merge.py SCHEMA.TABLE [SECONDS]
"""

from __future__ import annotations

import os
import re
import sys
import time

from open_data_platform import trino_auth
from open_data_platform.lakehouse.medallion_build import (
    MedallionBuildError,
    trino_scalar,
)


def host_env() -> dict[str, str]:
    """Trino from the host, as the admin user."""
    client = trino_auth.secrets_dir(os.environ) / trino_auth.ADMIN_CLIENT
    return {
        "ODP_TRINO_HOST": "localhost",
        "ODP_TRINO_PORT": os.environ.get("ODP_TRINO_HTTPS_HOST_PORT") or "8443",
        "ODP_TRINO_USER": trino_auth.ADMIN_USER,
        "ODP_TRINO_PASSWORD_FILE": str(client / "odp.password"),
        "ODP_TRINO_CA_FILE": str(client / "trino-cert.pem"),
        "ODP_TRINO_QUERY_TIMEOUT": "60",
    }


def running_merge(table: str) -> str:
    """The query that finds the id of the MERGE into ``table``, or ''."""
    if not re.fullmatch(r"[a-z0-9_]+\.[a-z0-9_]+", table):
        msg = "the table must be schema.table"
        raise ValueError(msg)
    schema, name = table.split(".")
    # The target as gold_replace_merge_sql writes it. This query is itself in
    # the list, so it must not match its own text.
    target = f'"{schema}"."{name}" as dbt_internal_dest'
    return (
        "SELECT coalesce(max(query_id), '') FROM system.runtime.queries "
        "WHERE state = 'RUNNING' "
        "AND query NOT LIKE '%system.runtime.queries%' "
        f"AND strpos(query, '{target}') > 0"
    )


def main(argv: list[str]) -> int:
    sql = running_merge(argv[0])
    limit = float(argv[1]) if len(argv) > 1 else 900.0
    env = host_env()
    deadline = time.monotonic() + limit
    while time.monotonic() < deadline:
        query_id = trino_scalar(sql, env)
        if not query_id:
            time.sleep(0.05)
            continue
        if not re.fullmatch(r"\w+", query_id):
            print("unexpected query id")
            return 1
        try:
            trino_scalar(
                f"CALL system.runtime.kill_query('{query_id}', 'live check')", env
            )
        except MedallionBuildError:
            print(f"{query_id} ended before the kill")
            return 1
        state = trino_scalar(
            "SELECT state || ' ' || coalesce(error_code, '-') "
            f"FROM system.runtime.queries WHERE query_id = '{query_id}'",
            env,
        )
        print(f"{query_id} {state}")
        return 0 if state.startswith("FAILED") else 1
    print("no MERGE seen")
    return 1


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))

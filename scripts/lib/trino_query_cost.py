"""Time and peak memory of the queries that wrote tables (ODP-204, ODP-102).

Asks Trino, from the host, for the finished queries that wrote each given table
since SINCE, and prints one line per query, oldest first:

    s.t CREATE __dbt_tmp 2.31s peak-user=96.4MB peak-total=130.2MB rows-read=81234
    s.t MERGE 0.90s peak-user=12.0MB peak-total=15.1MB rows-read=1896

An incremental build is two queries: the model's SQL into <table>__dbt_tmp, then
the MERGE. A first build or full refresh is one CREATE.

    uv run python scripts/lib/trino_query_cost.py SINCE SCHEMA.TABLE...

SINCE is an ISO time with an offset. Exit 1 when a table was not written since.
Trino forgets a query some time after it ends, so ask right after the build.
Prints names, times and counts, never query text.
"""

from __future__ import annotations

import json
import re
import sys
import urllib.request
from datetime import UTC, datetime
from typing import Any

from kill_trino_merge import host_env

from open_data_platform import trino_auth
from open_data_platform.lakehouse.medallion_build import trino_scalar


def wrote(table: str) -> str:
    """Pattern of a statement that writes ``table``, as dbt sends it."""
    if not re.fullmatch(r"[a-z0-9_]+\.[a-z0-9_]+", table):
        msg = "the table must be schema.table"
        raise ValueError(msg)
    schema, name = table.split(".")
    return (
        r"(?i)\b(create( or replace)? table|merge into)\s+"
        rf'"iceberg"\."{schema}"\."{name}(__dbt_tmp)?"\s'
    )


def writes(table: str, since: datetime) -> str:
    """The query that lists the ids of the writes of ``table``, or ''."""
    start = since.astimezone(UTC).strftime("%Y-%m-%d %H:%M:%S")
    return (
        "SELECT coalesce(array_join(array_agg(query_id ORDER BY created), ' '), '') "
        "FROM system.runtime.queries WHERE state = 'FINISHED' "
        f"AND created >= TIMESTAMP '{start} UTC' "
        "AND query NOT LIKE '%system.runtime.queries%' "
        f"AND regexp_like(query, '{wrote(table)}')"
    )


def describe(table: str, info: dict[str, Any]) -> str:
    found = re.search(wrote(table), info["query"])
    if found is None:
        msg = "the query does not write the table"
        raise ValueError(msg)
    kind = "MERGE" if found[1].lower() == "merge into" else "CREATE"
    stats = info["queryStats"]
    return (
        f"{table} {kind}{' ' + found[3] if found[3] else ''} {stats['elapsedTime']}"
        f" peak-user={stats['peakUserMemoryReservation']}"
        f" peak-total={stats['peakTotalMemoryReservation']}"
        f" rows-read={stats['physicalInputPositions']}"
    )


def query_info(query_id: str, env: dict[str, str]) -> dict[str, Any]:
    if not re.fullmatch(r"\w+", query_id):
        msg = "unexpected query id"
        raise ValueError(msg)
    user = env["ODP_TRINO_USER"]
    request = urllib.request.Request(
        f"https://{env['ODP_TRINO_HOST']}:{env['ODP_TRINO_PORT']}/v1/query/{query_id}",
        headers={
            "X-Trino-User": user,
            "Authorization": trino_auth.basic_auth(user, trino_auth.read_password(env)),
        },
    )
    with urllib.request.urlopen(
        request, timeout=60, context=trino_auth.ssl_context(env)
    ) as response:
        found: dict[str, Any] = json.load(response)
    return found


def main(argv: list[str]) -> int:
    since, tables = datetime.fromisoformat(argv[0]), argv[1:]
    if since.tzinfo is None:
        msg = "SINCE needs an offset"
        raise ValueError(msg)
    env = host_env()
    missing = 0
    for table in tables:
        ids = trino_scalar(writes(table, since), env).split()
        for query_id in ids:
            print(describe(table, query_info(query_id, env)))
        if not ids:
            print(f"{table} not written")
            missing += 1
    return int(missing > 0)


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))

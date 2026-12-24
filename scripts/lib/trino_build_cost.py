"""Peak memory and time of the statements that wrote one table (live checks).

Reads the statements Trino still remembers (at least 15 minutes back by
default) that created or merged into ``schema.table`` since a moment, and the
statistics of each from its REST API. An incremental build has two: it runs the
model into ``table__dbt_tmp``, then merges that. Prints the statement kind, the state,
the elapsed time, the peak user and total memory and the input rows; never
query text. Exit 1 when there is none.

    uv run python scripts/lib/trino_build_cost.py SCHEMA.TABLE 2026-12-23T10:00:00Z
"""

from __future__ import annotations

import json
import re
import sys
import urllib.request
from collections.abc import Mapping
from datetime import datetime
from pathlib import Path
from typing import Any

from open_data_platform import trino_auth
from open_data_platform.lakehouse.medallion_build import trino_scalar

sys.path.insert(0, str(Path(__file__).resolve().parent))
from kill_trino_merge import host_env  # noqa: E402

# dbt puts its own comment before the statement.
WRITES = (
    r"(?is)^\s*(/\*.*?\*/)?\s*(create( or replace)? table|merge into|insert into)\s"
)


def writes_sql(table: str, since: str) -> str:
    """The query that finds the ids of the statements, oldest first."""
    if not re.fullmatch(r"[a-z0-9_]+\.[a-z0-9_]+", table):
        msg = "the table must be schema.table"
        raise ValueError(msg)
    moment = datetime.fromisoformat(since)
    if moment.tzinfo is None:
        msg = "the moment needs a time zone"
        raise ValueError(msg)
    schema, name = table.split(".")
    return (
        "SELECT coalesce(array_join(array_agg(query_id ORDER BY created), ' '), '') "
        "FROM system.runtime.queries "
        f"WHERE created >= from_iso8601_timestamp('{moment.isoformat()}') "
        "AND query NOT LIKE '%system.runtime.queries%' "
        f"AND regexp_like(query, '{WRITES}') "
        f'AND (strpos(query, \'"{schema}"."{name}"\') > 0 '
        f'OR strpos(query, \'"{schema}"."{name}__dbt_tmp\') > 0)'
    )


def summary(info: Mapping[str, Any]) -> str:
    """One line of names, sizes and times from a query's REST document."""
    stats = info["queryStats"]
    return " ".join(
        [
            str(info.get("updateType") or "-").replace(" ", "_"),
            str(info["state"]),
            f"elapsed={stats['elapsedTime']}",
            f"peak_user_memory={stats['peakUserMemoryReservation']}",
            f"peak_total_memory={stats['peakTotalMemoryReservation']}",
            f"input_rows={stats['physicalInputPositions']}",
        ]
    )


def fetch(query_id: str, env: Mapping[str, str]) -> dict[str, Any]:
    request = urllib.request.Request(
        f"https://{env['ODP_TRINO_HOST']}:{env['ODP_TRINO_PORT']}/v1/query/{query_id}",
        headers={
            "X-Trino-User": env["ODP_TRINO_USER"],
            "Authorization": trino_auth.basic_auth(
                env["ODP_TRINO_USER"], trino_auth.read_password(env)
            ),
        },
    )
    context = trino_auth.ssl_context(env)
    with urllib.request.urlopen(request, timeout=60, context=context) as response:
        return json.loads(response.read().decode("utf-8"))


def main(argv: list[str]) -> int:
    table, since = argv
    env = host_env()
    ids = trino_scalar(writes_sql(table, since), env).split()
    for query_id in ids:
        if not re.fullmatch(r"\w+", query_id):
            print("unexpected query id")
            return 1
        print(f"{table} {summary(fetch(query_id, env))}")
    if not ids:
        print(f"{table}: no statement wrote it since {since}")
    return 0 if ids else 1


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))

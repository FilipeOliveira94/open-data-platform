"""Cancel what stopped steps still run in Trino (ODP-223).

    ODP_STEP_TOKEN="<token> ..." python -m open_data_platform.lakehouse.trino_stop

dbt dies of SIGTERM without cancelling its statements, and Trino goes on with
them for up to 5 minutes: one can commit after the next run has written the
same table. The Airflow wrapper (``airflow/dags/ingest_common.py``) gives each
step a random token, dbt writes it into a comment of every query
(``query-comment`` in ``dbt/dbt_project.yml``), and the wrapper calls this
once no process of the step is left to send another one.

Only queries of dbt that carry one of the tokens are cancelled. Ends with
status 0 when none of them can write any more, and with 1 when that is not
known.
"""

from __future__ import annotations

import os
import re
import sys
import time
from collections.abc import Callable, Mapping, Sequence

from open_data_platform.lakehouse.medallion_build import (
    MedallionBuildError,
    TrinoQueryError,
    trino_scalar,
)

STEP_TOKEN_ENV = "ODP_STEP_TOKEN"
# The wrapper gives this process 30 seconds (``TRINO_STOP_SECONDS``).
BUDGET_SECONDS = 25.0
POLL_SECONDS = 0.5
# A query that dbt sent just before it died can show up a moment later.
QUIET_POLLS = 3

_TOKEN = re.compile(r"[0-9a-f]{32}")
_QUERY_ID = re.compile(r"[0-9a-z_]+")

Query = Callable[[str], str]


def cancel_statements(
    tokens: Sequence[str],
    query: Query,
    *,
    clock: Callable[[], float] = time.monotonic,
    sleep: Callable[[float], None] = time.sleep,
) -> int:
    """Cancel the steps' queries and wait for their end. Return how many."""
    if not tokens or not all(map(_TOKEN.fullmatch, tokens)):
        msg = f"{STEP_TOKEN_ENV} does not hold step tokens"
        raise MedallionBuildError(msg, failure_type="configuration")
    deadline = clock() + BUDGET_SECONDS
    cancelled: set[str] = set()
    quiet = 0
    while True:
        running = _ids(query(_running_sql(tokens)))
        for query_id in sorted(running - cancelled):
            try:
                query(
                    f"CALL system.runtime.kill_query(query_id => '{query_id}', "
                    "message => 'its step was stopped')"
                )
            except TrinoQueryError:
                # It ended between the two statements, or the next poll and
                # the deadline show that it did not.
                continue
            cancelled.add(query_id)
        # Trino calls a query failed while its tasks may still be ending, also
        # one that an earlier attempt cancelled.
        busy = running or query(_tasks_sql(tokens)) != "0"
        quiet = 0 if busy else quiet + 1
        if quiet == QUIET_POLLS:
            return len(cancelled)
        if clock() >= deadline:
            msg = f"the statements did not end in {BUDGET_SECONDS:.0f} seconds"
            raise MedallionBuildError(msg, failure_type="trino_timeout")
        sleep(POLL_SECONDS)


def _ids(answer: str) -> set[str]:
    ids = set(filter(None, answer.split(",")))
    if not all(map(_QUERY_ID.fullmatch, ids)):
        msg = "Trino returned a malformed query id"
        raise MedallionBuildError(msg, failure_type="trino_internal")
    return ids


def _queries_sql(select: str, tokens: Sequence[str]) -> str:
    # ``source``: this statement holds the tokens too, and is not dbt's.
    marks = " OR ".join(f"strpos(query, 'odp_step={token}') > 0" for token in tokens)
    return (
        f"SELECT {select} FROM system.runtime.queries "
        "WHERE \"user\" = current_user AND source LIKE 'dbt-trino-%' "
        f"AND ({marks})"
    )


def _running_sql(tokens: Sequence[str]) -> str:
    return (
        _queries_sql("coalesce(array_join(array_agg(query_id), ','), '')", tokens)
        + " AND state NOT IN ('FINISHED', 'FAILED')"
    )


def _tasks_sql(tokens: Sequence[str]) -> str:
    return (
        "SELECT count(*) FROM system.runtime.tasks "
        "WHERE state NOT IN ('FINISHED', 'CANCELED', 'ABORTED', 'FAILED') "
        f"AND query_id IN ({_queries_sql('query_id', tokens)})"
    )


def main(env: Mapping[str, str] | None = None) -> int:
    env = os.environ if env is None else env
    limited = {**env, "ODP_TRINO_QUERY_TIMEOUT": f"{BUDGET_SECONDS:g}"}
    tokens = env.get(STEP_TOKEN_ENV, "").split()
    try:
        count = cancel_statements(tokens, lambda sql: trino_scalar(sql, limited))
    except MedallionBuildError as exc:
        print(f"trino_stop: {exc}", file=sys.stderr, flush=True)
        return 1
    print(f"trino_stop: {count} statements cancelled in Trino", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

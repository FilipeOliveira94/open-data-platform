"""The PostgreSQL quarantine staging registry keeps the in-memory contract.

ODP-148. Runs the same calls on ``PostgresQuarantineState`` and
``InMemoryQuarantineState`` and compares what both report: an upsert, a
replacement (new ETag and count), and a removal. ``replace_all`` is not run:
it deletes every row and the stack's own registry would be lost.

It writes only scratch keys (``quarantine/odpt<run>/…``) and deletes them at
the end. Needs ``POSTGRES_USER`` and ``POSTGRES_PASSWORD`` in the environment
(``set -a; . ./.env; set +a``); ``POSTGRES_HOST`` defaults to ``localhost``.

Run with ``uv run pytest -m integration`` and this file's path.
"""

from __future__ import annotations

import os
import uuid
from collections.abc import Iterator

import pytest

from open_data_platform.lakehouse.promotion_registry import SCHEMA, state_transaction
from open_data_platform.lakehouse.quarantine_state import (
    TABLE,
    InMemoryQuarantineState,
    PostgresQuarantineState,
    StagedSidecar,
)

pytestmark = pytest.mark.integration

SOURCE = f"odpt{uuid.uuid4().hex[:8]}"
PREFIX = f"quarantine/{SOURCE}/"


def _key(name: str) -> str:
    return f"{PREFIX}orders/dt=2026-12-01/execution_id={name}/orders.json.jsonl"


def _env() -> dict[str, str]:
    env = dict(os.environ)
    if "POSTGRES_USER" not in env or "POSTGRES_PASSWORD" not in env:
        pytest.skip("POSTGRES_USER and POSTGRES_PASSWORD are not set")
    env.setdefault("POSTGRES_HOST", "localhost")
    return env


@pytest.fixture
def postgres_state() -> Iterator[PostgresQuarantineState]:
    env = _env()
    try:
        state = PostgresQuarantineState(env)
    except Exception as exc:  # noqa: BLE001 - any connection failure skips
        pytest.skip(f"catalog PostgreSQL is not reachable: {type(exc).__name__}")
    yield state
    with state_transaction(env, "quarantine state cleanup") as conn:
        conn.execute(f"DELETE FROM {SCHEMA}.{TABLE} WHERE source_id = %s", (SOURCE,))


def _scratch(state: PostgresQuarantineState | InMemoryQuarantineState) -> dict:
    return {key: item for key, item in state.staged().items() if key.startswith(PREFIX)}


def _sidecar(name: str, etag: str, count: int) -> StagedSidecar:
    return StagedSidecar(_key(name), etag, SOURCE, "orders", "excluded", count)


def test_postgres_state_matches_the_in_memory_state(
    postgres_state: PostgresQuarantineState,
) -> None:
    memory = InMemoryQuarantineState()
    steps = [
        ([_sidecar("a", "e1", 2), _sidecar("b", "e2", 0)], []),
        ([_sidecar("a", "e3", 5)], []),
        ([], [_key("b")]),
    ]
    for staged, removed in steps:
        for state in (postgres_state, memory):
            state.record(staged, removed, run_label="itest", replace_all=False)
        assert _scratch(postgres_state) == _scratch(memory)
    assert _scratch(postgres_state) == {_key("a"): _sidecar("a", "e3", 5)}

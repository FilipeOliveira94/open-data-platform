"""The PostgreSQL registry keeps the in-memory registry's ODP-133 rules.

The unit tests pin the applied-object and check-scope rules on
``InMemoryPromotionRegistry``. This test runs the same sequence of calls on
``PostgresPromotionRegistry`` against the Compose PostgreSQL and compares what
both report after each step: the open Silver check (scope, status, baseline),
the applied objects, and the applied objects not yet checked.

It writes only rows of a scratch source id (``odpt<run>``) in
``lakehouse_state`` and never marks Gold, so a running stack's state is left
as it was; its rows are deleted at the end. Needs ``POSTGRES_USER`` and
``POSTGRES_PASSWORD`` in the environment (``set -a; . ./.env; set +a``);
``POSTGRES_HOST`` defaults to ``localhost``.

Run with ``uv run pytest -m integration`` and this file's path.
"""

from __future__ import annotations

import os
import uuid
from collections.abc import Callable, Iterator
from typing import Any

import pytest

from open_data_platform.lakehouse.promotion_registry import (
    SCHEMA,
    SILVER,
    AppliedObject,
    InMemoryPromotionRegistry,
    PostgresPromotionRegistry,
    SilverApply,
    state_transaction,
)

pytestmark = pytest.mark.integration

RUN = uuid.uuid4().hex[:8]
SOURCE = f"odpt{RUN}r"
DATASET = (SOURCE, "orders")


def _env() -> dict[str, str]:
    env = dict(os.environ)
    if "POSTGRES_USER" not in env or "POSTGRES_PASSWORD" not in env:
        pytest.skip("POSTGRES_USER and POSTGRES_PASSWORD are not set")
    env.setdefault("POSTGRES_HOST", "localhost")
    return env


@pytest.fixture
def postgres_registry() -> Iterator[PostgresPromotionRegistry]:
    env = _env()
    try:
        registry = PostgresPromotionRegistry(env)
    except Exception as exc:  # noqa: BLE001 - any connection failure skips
        pytest.skip(f"catalog PostgreSQL is not reachable: {type(exc).__name__}")
    yield registry
    with state_transaction(env, "registry parity cleanup") as conn:
        for table in ("silver_applied_objects", "layer_checks", "pending_layers"):
            conn.execute(
                f"DELETE FROM {SCHEMA}.{table} WHERE source_id = %s", (SOURCE,)
            )


def _obj(day: int, execution: str, etag: str = "e") -> AppliedObject:
    key = (
        f"raw/{SOURCE}/orders/dt=2026-12-{day:02d}/execution_id={execution}/part-0.json"
    )
    return AppliedObject(key, etag, f"2026-12-{day:02d}", execution)


def _state(registry: Any) -> tuple[object, ...]:
    """What the refresh and the check step read, without timestamps."""
    check = registry.open_checks(SILVER).get(DATASET)
    applied = tuple(sorted(registry.applied(*DATASET).items()))
    if check is None:
        return ("no open check", applied)
    unchecked = registry.unchecked_applied(*DATASET, check.marked_at)
    return (
        check.status,
        check.scope,
        check.baseline_snapshot_id,
        applied,
        tuple(key.rsplit("execution_id=", 1)[1] for key in unchecked),
    )


def _write(*objects: AppliedObject, replace: bool = False) -> Callable[[Any], None]:
    def step(registry: Any) -> None:
        registry.complete(
            SILVER,
            DATASET,
            None,
            run_label="parity",
            mark_next=None,
            silver_apply=SilverApply(objects=objects, replace=replace),
        )

    return step


def _replace_without_record(registry: Any) -> None:
    registry.complete(SILVER, DATASET, None, run_label="parity", mark_next=None)


def _check(*, passed: bool, snapshot_id: int | None = None) -> Callable[[Any], None]:
    def step(registry: Any) -> None:
        marked_at = registry.open_checks(SILVER)[DATASET].marked_at
        registry.record_check(
            SILVER,
            DATASET,
            marked_at,
            passed=passed,
            run_label="parity",
            snapshot_id=snapshot_id,
        )

    return step


def _stale_check(registry: Any) -> None:
    marked_at = registry.open_checks(SILVER)[DATASET].marked_at
    _write(_obj(9, "w9"))(registry)
    # The check read the table before w9 was merged: its result is dropped.
    registry.record_check(
        SILVER, DATASET, marked_at, passed=True, run_label="parity", snapshot_id=99
    )


def _mark(registry: Any) -> None:
    registry.mark_check(SILVER, DATASET, run_label="parity")


STEPS: tuple[tuple[str, Callable[[Any], None]], ...] = (
    ("replace with no applied record opens a full check", _replace_without_record),
    ("bootstrap replace", _write(_obj(1, "w1"), _obj(2, "w2"), replace=True)),
    ("merge before the replace was checked stays full", _write(_obj(3, "w3"))),
    ("full check passes and sets the baseline", _check(passed=True, snapshot_id=7)),
    ("merge opens a batch check", _write(_obj(4, "w4"))),
    ("batch check fails and keeps its objects", _check(passed=False)),
    ("next merge stays batch and adds to it", _write(_obj(5, "w5"))),
    ("a check of an older mark is ignored", _stale_check),
    ("batch check passes and moves the baseline", _check(passed=True, snapshot_id=8)),
    ("changed object replaces and resets", _write(_obj(6, "w6"), replace=True)),
    ("merge after an unchecked replace stays full", _write(_obj(7, "w7"))),
    ("failed full check keeps the old baseline", _check(passed=False)),
    ("merge after a failed full check stays full", _write(_obj(8, "w8"))),
    ("full check passes", _check(passed=True, snapshot_id=10)),
    # ODP-96: a check opened without a write is full and keeps the baseline.
    ("merge opens a batch check again", _write(_obj(10, "w10"))),
    ("an opened check turns the batch check full", _mark),
    ("opened check fails", _check(passed=False)),
    ("opened check opens again", _mark),
    ("opened check passes", _check(passed=True, snapshot_id=11)),
)


def test_postgres_registry_matches_the_in_memory_registry(
    postgres_registry: PostgresPromotionRegistry,
) -> None:
    memory = InMemoryPromotionRegistry()
    for name, step in STEPS:
        step(memory)
        step(postgres_registry)
        assert _state(postgres_registry) == _state(memory), name
    # The last check passed, so nothing is left open on either side.
    assert _state(memory)[0] == "no open check"

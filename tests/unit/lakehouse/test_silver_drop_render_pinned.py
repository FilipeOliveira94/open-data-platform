"""Silver drop scripts render byte for byte as before ODP-174.

ODP-174 moved the typed and ranked statements of ``silver.drops`` into a
reusable builder for the SCD Type 2 writer. The Silver scripts must not
change: each case below renders one drop script of every ``bioguardia_ops``
and ``bioguardia_finance`` table (snapshot, change, append), as a rebuild, a
merge, a snapshot merge with and without its volume guard, and a superseding
batch, and compares its SHA-256 with the render taken before the refactor.

A deliberate change to the drop SQL updates ``PINNED``: print the new hashes
with ``uv run python -m tests.unit.lakehouse.test_silver_drop_render_pinned``
and review the script diff in the same PR.
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Iterator
from pathlib import Path

import pytest

from open_data_platform.contracts.load import load_contracts
from open_data_platform.contracts.model import DROP_SOURCES, DataContract
from open_data_platform.lakehouse.silver.cli import policy_for
from open_data_platform.lakehouse.silver.common import SilverBatch, render_silver_sql
from open_data_platform.lakehouse.silver.drops import SNAPSHOT

PINNED_FILE = Path(__file__).with_name("silver_drop_render_pinned.json")


def _key(contract: DataContract, day: int, version: int = 1) -> str:
    dt = f"2026-10-{day:02d}"
    return (
        f"raw/{contract.source_id}/{contract.dataset}/dt={dt}/"
        f"execution_id={dt}-v{version}/{contract.dataset}.csv.gz"
    )


def _batches(contract: DataContract) -> Iterator[tuple[str, SilverBatch, bool]]:
    first, second, again = _key(contract, 1), _key(contract, 2), _key(contract, 1, 2)
    if contract.update_pattern == SNAPSHOT:
        yield "rebuild", SilverBatch((second,), replace=True), False
        yield "bootstrap-merge", SilverBatch((first,)), False
        yield "merge", SilverBatch((second,), previous_key=first), False
        yield "merge-volume-drop", SilverBatch((second,), previous_key=first), True
        return
    yield "rebuild", SilverBatch((first, second), replace=True), False
    yield "merge", SilverBatch((second,)), False
    yield (
        "superseding",
        SilverBatch(
            (again,),
            superseded_keys=(first,),
            in_force_executions=("2026-10-01-v2", "2026-10-02-v1"),
        ),
        False,
    )


def cases() -> Iterator[tuple[str, str]]:
    """``(case id, rendered script)`` for every drop table and batch kind."""
    contracts = sorted(
        (c for c in load_contracts() if c.source_id in DROP_SOURCES),
        key=lambda c: (c.source_id, c.dataset),
    )
    for contract in contracts:
        policy = policy_for(contract)
        for name, batch, allow in _batches(contract):
            sql = render_silver_sql(
                contract,
                "odp-warehouse",
                policy,
                run_label="pinned",
                allow_volume_drop=allow,
                batch=batch,
            )
            yield f"{contract.source_id}.{contract.dataset}:{name}", sql


def _digest(sql: str) -> str:
    return hashlib.sha256(sql.encode()).hexdigest()


def test_drop_scripts_render_as_pinned() -> None:
    pinned = json.loads(PINNED_FILE.read_text(encoding="utf-8"))
    rendered = {case: _digest(sql) for case, sql in cases()}
    assert set(rendered) == set(pinned), "the case list changed"
    changed = sorted(case for case in rendered if rendered[case] != pinned[case])
    assert not changed, f"drop scripts changed: {changed}"


@pytest.mark.parametrize("dataset", ["devices", "patrols", "acoustic_detections"])
def test_cases_cover_each_pattern(dataset: str) -> None:
    assert any(case.startswith(f"bioguardia_ops.{dataset}:") for case, _ in cases())


if __name__ == "__main__":
    print(
        json.dumps({case: _digest(sql) for case, sql in cases()}, indent=2) + "\n",
        end="",
    )

"""The live metric check's comparison, on planted groups (ODP-193).

Runs the statement of ``comparison_query`` in SQLite, so no stack is needed.
"""

from __future__ import annotations

import importlib.util
import sqlite3
import sys
from pathlib import Path

import pytest

LIVE = (
    Path(__file__).resolve().parents[2]
    / "integration/lakehouse/test_bioguardia_metrics_live.py"
)


def _load_live():
    spec = importlib.util.spec_from_file_location("bioguardia_metrics_live", LIVE)
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module  # dataclass looks the module up
    spec.loader.exec_module(module)
    return module


live = _load_live()


def _compare(
    keys: int, metric_rows: str, reference_rows: str, exact: bool
) -> tuple[int, int, float | None]:
    names = [f"g{i}" for i in range(keys)]
    check = live.Check(
        "planted",
        "planted_metric",
        tuple(names),
        _planted([*names, "v"], reference_rows),
        exact=exact,
    )
    sql = _planted([*names, "planted_metric"], metric_rows)
    db = sqlite3.connect(":memory:")
    # SQLite has no greatest(); Trino's returns NULL on a NULL argument.
    db.create_function(
        "greatest", -1, lambda *a: None if None in a else max(a), deterministic=True
    )
    (row,) = db.execute(live.comparison_query(check, sql)).fetchone()
    db.close()
    differing, rows, total = row.split("|")
    return int(differing), int(rows), None if total == "null" else float(total)


def _planted(names: list[str], rows: str) -> str:
    """A SELECT of ``rows`` (SQL tuples, or empty for none) with these columns."""
    cols = ", ".join(names)
    if rows:
        return f"with p ({cols}) as (values {rows}) select {cols} from p"
    nulls = ", ".join(f"null as {n}" for n in names)
    return f"select {nulls} where false"


@pytest.mark.parametrize("exact", [True, False], ids=["exact", "tolerant"])
@pytest.mark.parametrize(
    ("keys", "metric_rows", "reference_rows", "expected"),
    [
        (2, "(1, null, 0.5)", "(1, null, 0.5)", (0, 1, 0.5)),
        (2, "(1, null, 0.25)", "(1, null, 0.5)", (1, 1, 0.5)),
        (2, "(1, 2, null)", "(1, 2, null)", (0, 0, None)),
        (2, "(1, 2, 0.5)", "(1, 2, null)", (1, 0, None)),
        (2, "(1, 2, null)", "(1, 2, 0.5)", (1, 1, 0.5)),
        (2, "(1, null, null), (1, 2, 0.5)", "(1, 2, 0.5)", (1, 1, 0.5)),
        (2, "(1, 2, 0.5)", "(1, 2, 0.5), (1, null, null)", (1, 1, 0.5)),
        (2, "(1, 2, 0.5), (1, 2, 0.5)", "(1, 2, 0.5)", (1, 1, 0.5)),
        (2, "(1, 2, 0.5)", "(1, 2, 0.5), (1, 2, 0.5)", (1, 2, 1.0)),
        (2, "", "", (0, 0, None)),
        (0, "(0.5)", "(0.5)", (0, 1, 0.5)),
        (0, "(null)", "(null)", (0, 0, None)),
        (0, "(0.25)", "(0.5)", (1, 1, 0.5)),
        (0, "", "(null)", (1, 0, None)),
        (0, "(null)", "", (1, 0, None)),
        (0, "", "", (1, 0, None)),
    ],
    ids=[
        "same-null-key",
        "wrong-value-at-null-key",
        "both-values-null",
        "reference-value-null",
        "metric-value-null",
        "metric-only-null",
        "reference-only-null",
        "duplicate-metric-group",
        "duplicate-reference-group",
        "keyed-both-empty",
        "total-same",
        "total-both-null",
        "total-wrong",
        "total-no-metric-row",
        "total-no-reference-row",
        "total-no-rows",
    ],
)
def test_comparison_on_planted_groups(
    keys: int,
    metric_rows: str,
    reference_rows: str,
    expected: tuple[int, int, float | None],
    exact: bool,
) -> None:
    assert _compare(keys, metric_rows, reference_rows, exact) == expected


@pytest.mark.parametrize(("exact", "differing"), [(True, 1), (False, 0)])
def test_only_a_tolerant_check_accepts_a_rounding_difference(
    exact: bool, differing: int
) -> None:
    result = _compare(1, "(1, 0.5000000001)", "(1, 0.5)", exact)
    assert result == (differing, 1, 0.5)

"""Every BioGuardia Gold double column carries the dbt test ``finite`` (ODP-166).

NaN and infinity pass ``not_null`` and ``accepted_range``, so a double column
without ``finite`` can publish NaN unseen. The column list comes from each
model's ``column_types`` test (``exact: true`` on every BioGuardia model), so
a new double column is found with no change to this file. The live half is
the dbt test itself; ``dbt/tests/controls/finite_catches_nan_and_infinity.sql``
is its positive control.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import yaml

ROOT = Path(__file__).resolve().parents[3]
MODELS = ROOT / "dbt" / "models"
FLOAT_TYPES = frozenset({"double", "real"})


def _test_names(tests: list[Any] | None) -> set[str]:
    names: set[str] = set()
    for test in tests or []:
        names.update([test] if isinstance(test, str) else test)
    return names


def float_columns(model: dict[str, Any]) -> set[str]:
    """Columns that the model's ``column_types`` test types as double or real."""
    columns: set[str] = set()
    for test in model.get("data_tests") or []:
        if isinstance(test, dict) and "column_types" in test:
            expected = test["column_types"]["arguments"]["expected"]
            columns.update(c for c, t in expected.items() if t in FLOAT_TYPES)
    return columns


def missing_finite(model: dict[str, Any]) -> list[str]:
    """Double or real columns of ``model`` without a ``finite`` test."""
    tested = {
        column["name"]
        for column in model.get("columns") or []
        if "finite" in _test_names(column.get("data_tests"))
    }
    return sorted(float_columns(model) - tested)


def bioguardia_models() -> list[dict[str, Any]]:
    models: list[dict[str, Any]] = []
    for schema in sorted(MODELS.glob("bioguardia_*/schema.yml")):
        models.extend(yaml.safe_load(schema.read_text(encoding="utf-8"))["models"])
    return models


def test_every_bioguardia_double_column_has_the_finite_test() -> None:
    models = bioguardia_models()
    doubles = sum(len(float_columns(m)) for m in models)
    # 13 when ODP-166 added the test; zero would mean the column_types
    # lists were not read, and the check below would pass anything.
    assert doubles >= 13
    problems = {m["name"]: missing_finite(m) for m in models if missing_finite(m)}
    assert problems == {}


# --- positive controls ----------------------------------------------------


def _model(column_tests: list[Any] | None) -> dict[str, Any]:
    return {
        "name": "mart_planted",
        "data_tests": [
            {
                "column_types": {
                    "arguments": {
                        "exact": True,
                        "expected": {"k": "varchar", "x": "double", "y": "real"},
                    }
                }
            },
            "gold_boundary",
        ],
        "columns": [
            {"name": "k", "data_tests": ["not_null"]},
            {"name": "x", "data_tests": column_tests},
        ],
    }


def test_a_double_column_without_finite_is_caught() -> None:
    assert missing_finite(
        _model(["not_null", {"accepted_range": {"arguments": {"min_value": 0}}}])
    ) == ["x", "y"]
    assert missing_finite(_model(None)) == ["x", "y"]


def test_a_double_column_with_finite_passes() -> None:
    assert missing_finite(_model(["not_null", "finite"])) == ["y"]

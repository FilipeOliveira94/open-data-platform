"""Wiring of the incremental Gold models (ODP-103, macros/gold_incremental.sql).

The MERGE itself runs only on Trino (scripts/odp_103_gold_check.sh). These
checks keep a new incremental model from silently missing its changes: every
driver it lists must reach gold_pending_changes through a depends_on line, or
ODP-147's per-source selection would build the model on a stale pending set.
"""

from __future__ import annotations

import re
from pathlib import Path

import yaml

from open_data_platform.lakehouse.silver.common import silver_table_name

ROOT = Path(__file__).resolve().parents[3]
MODELS = ROOT / "dbt" / "models"
PENDING = MODELS / "gold_audit" / "gold_pending_changes.sql"
_DEPENDS_ON_SOURCE = re.compile(
    r"--\s*depends_on:\s*\{\{\s*source\('silver',\s*'([^']+)'\)\s*\}\}"
)
_READS_SILVER = re.compile(r"source\('silver',\s*'([^']+)'\)")


def _incremental_models() -> dict[str, Path]:
    return {
        path.stem: path
        for path in MODELS.rglob("*.sql")
        if "gold_incremental_table_config(" in path.read_text(encoding="utf-8")
    }


def _drivers() -> dict[str, list[str]]:
    found: dict[str, list[str]] = {}
    for path in MODELS.rglob("schema.yml"):
        document = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
        for entry in document.get("models") or ():
            meta = (entry.get("config") or {}).get("meta") or {}
            if "gold_drivers" in meta:
                found[entry["name"]] = list(meta["gold_drivers"])
    return found


def test_incremental_models_exist() -> None:
    assert _incremental_models(), "no model uses gold_incremental_table_config"


def test_every_incremental_model_lists_its_drivers() -> None:
    assert set(_drivers()) == set(_incremental_models())
    for model, drivers in _drivers().items():
        assert drivers, model
        for driver in drivers:
            source_id, _, dataset = driver.partition(".")
            assert source_id and dataset, (
                f"{model}: driver {driver} is not source.dataset"
            )


def test_every_driver_reaches_the_pending_model() -> None:
    declared = set(_DEPENDS_ON_SOURCE.findall(PENDING.read_text(encoding="utf-8")))
    needed = {
        silver_table_name(*driver.split(".", 1))
        for drivers in _drivers().values()
        for driver in drivers
    }
    assert needed <= declared, sorted(needed - declared)


def test_every_silver_table_an_incremental_model_reads_reaches_the_pending_model() -> (
    None
):
    """A change to a non-driver table (devices, patrols) selects the model too.

    Without its depends_on line, that build would skip gold_pending_changes and
    re-apply the previous build's periods.
    """
    declared = set(_DEPENDS_ON_SOURCE.findall(PENDING.read_text(encoding="utf-8")))
    for model, path in _incremental_models().items():
        read = set(_READS_SILVER.findall(path.read_text(encoding="utf-8")))
        assert read <= declared, (model, sorted(read - declared))


def test_every_incremental_model_depends_on_the_pending_model_and_filters() -> None:
    for model, path in _incremental_models().items():
        text = path.read_text(encoding="utf-8")
        assert "-- depends_on: {{ ref('gold_pending_changes') }}" in text, model
        assert "gold_day_predicate(" in text or "gold_period_predicate(" in text, model

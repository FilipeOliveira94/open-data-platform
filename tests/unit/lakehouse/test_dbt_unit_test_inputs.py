"""Every dbt unit test gives each ``ref`` and ``source`` its model reads (ODP-249).

No Compose services. dbt parses the project and compiles each unit test against
its own inputs; see ``dbt_unit_inputs.py``.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
from importlib.util import find_spec
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[3]
DBT = ROOT / "dbt"
RUNNER = Path(__file__).with_name("dbt_unit_inputs.py")

# Inputs removed to show that the check fires: a source behind a depends_on line
# (the ODP-249 case), a ref, and a ref to an ephemeral model.
PLANTED = (
    "fct_geography_quality_findings."
    "fct_geography_quality_findings_contract_and_multi_state:"
    "source('silver', 'ibge_localidades__municipios')",
    "fct_geography_quality_findings."
    "fct_geography_quality_findings_contract_and_multi_state:ref('dim_zip_prefix')",
    "mart_late_orders.mart_late_orders_one_row_per_late_order:"
    "ref('int_order_primary_payment')",
)


def _dbt_installed() -> bool:
    try:
        return find_spec("dbt.adapters.trino") is not None
    except ModuleNotFoundError:
        return False


@pytest.fixture(scope="module")
def compiled(tmp_path_factory: pytest.TempPathFactory) -> dict[str, object]:
    # dbt is the uv `dbt` group, not a default group. In CI a missing group is a
    # failure, so the check cannot stop running without notice.
    if not _dbt_installed():
        if os.environ.get("CI"):
            pytest.fail("uv group 'dbt' is not installed")
        pytest.skip("uv group 'dbt' is not installed")
    work = tmp_path_factory.mktemp("dbt")
    result = work / "result.json"
    env = {
        **os.environ,
        "DBT_ENV_SECRET_TRINO_PASSWORD": "unused",
        "DBT_SEND_ANONYMOUS_USAGE_STATS": "false",
        "DBT_PARTIAL_PARSE": "false",
        # Nothing listens here: a query would fail, never reach a running stack.
        "ODP_TRINO_HOST": "127.0.0.1",
        "ODP_TRINO_PORT": "1",
    }
    run = subprocess.run(
        [sys.executable, str(RUNNER), str(DBT), str(work), str(result), *PLANTED],
        env=env,
        capture_output=True,
        text=True,
        timeout=300,
    )
    assert run.returncode == 0, run.stdout[-3000:] + run.stderr[-3000:]
    return json.loads(result.read_text(encoding="utf-8"))


def _declared_tests() -> list[str]:
    names: list[str] = []
    for path in (DBT / "models").rglob("*.yml"):
        document = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
        names.extend(
            f"{test['model']}.{test['name']}" for test in document.get("unit_tests", [])
        )
    return sorted(names)


def test_every_unit_test_gives_the_inputs_of_its_model(compiled: dict) -> None:
    assert compiled["compiled"] == _declared_tests()
    assert compiled["errors"] == {}


@pytest.mark.parametrize("planted", PLANTED)
def test_a_removed_input_is_reported(compiled: dict, planted: str) -> None:
    error = compiled["planted"][planted]
    assert error and "was not found" in error, error

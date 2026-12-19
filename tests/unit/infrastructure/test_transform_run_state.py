"""The run state of ``transform_lakehouse`` when a step fails or skips (ODP-96).

The trigger rules decide whether a failed step fails the DAG run: the leaf
``record_storage`` must end ``upstream_failed`` after a failure, or the run
would be green. These scenarios run the real DAG with ``dag.test()`` and a
fake callable per task, in a subprocess with its own Airflow home and
SQLite database (``transform_run_state.py``).
"""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

import pytest

pytest.importorskip("airflow", reason="uv group 'airflow' is not installed")

ROOT = Path(__file__).resolve().parents[3]
DAG_DIR = ROOT / "airflow" / "dags"
HELPER = Path(__file__).with_name("transform_run_state.py")

SCENARIOS = {
    "all_ran": {},
    "scd2_fails": {"silver_scd2": "fail"},
    "silver_fails": {"silver": "fail"},
    "silver_skips_scd2_runs": {"silver": "skip"},
    "scd2_skips": {"silver": "skip", "silver_scd2": "skip"},
}
AFTER_SCD2 = ("silver_checks", "stage_quarantine", "dbt_build", "record_storage")


@pytest.fixture(scope="module")
def runs(tmp_path_factory: pytest.TempPathFactory) -> dict[str, dict[str, object]]:
    home = tmp_path_factory.mktemp("airflow-run-state")
    done = subprocess.run(
        [sys.executable, str(HELPER), str(DAG_DIR), str(home), json.dumps(SCENARIOS)],
        capture_output=True,
        text=True,
        timeout=300,
        check=False,
    )
    lines = [x for x in done.stdout.splitlines() if x.startswith("RESULTS ")]
    assert done.returncode == 0 and lines, done.stderr[-2000:]
    return json.loads(lines[-1].removeprefix("RESULTS "))


def test_every_step_ran_and_the_run_succeeds(runs) -> None:
    result = runs["all_ran"]
    assert result["run"] == "success"
    assert set(result["tasks"].values()) == {"success"}


def test_a_failed_scd2_step_fails_the_run(runs) -> None:
    result = runs["scd2_fails"]
    assert result["run"] == "failed"
    assert result["tasks"]["silver_scd2"] == "failed"
    for task_id in AFTER_SCD2:
        assert result["tasks"][task_id] == "upstream_failed", task_id


def test_a_failed_silver_step_stops_the_scd2_step(runs) -> None:
    result = runs["silver_fails"]
    assert result["run"] == "failed"
    assert result["tasks"]["silver_scd2"] == "upstream_failed"
    assert result["tasks"]["record_storage"] == "upstream_failed"


def test_scd2_runs_and_its_checks_run_after_a_skipped_silver(runs) -> None:
    result = runs["silver_skips_scd2_runs"]
    assert result["run"] == "success"
    assert result["tasks"]["silver"] == "skipped"
    assert result["tasks"]["silver_scd2"] == "success"
    assert result["tasks"]["silver_checks"] == "success"


def test_a_skipped_scd2_step_skips_the_checks_and_the_run_succeeds(runs) -> None:
    result = runs["scd2_skips"]
    assert result["run"] == "success"
    assert result["tasks"]["silver_checks"] == "skipped"
    for task_id in ("stage_quarantine", "dbt_build", "record_storage"):
        assert result["tasks"][task_id] == "success", task_id

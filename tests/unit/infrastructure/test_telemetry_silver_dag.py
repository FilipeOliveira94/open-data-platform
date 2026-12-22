"""The telemetry Silver DAG (ODP-99): schedule, tasks and run states."""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

import pytest

pytest.importorskip("airflow", reason="uv group 'airflow' is not installed")

from open_data_platform.streaming import telemetry_silver  # noqa: E402

ROOT = Path(__file__).resolve().parents[3]
DAG_DIR = ROOT / "airflow" / "dags"
HELPER = Path(__file__).with_name("transform_run_state.py")
DAG_ID = "telemetry_silver_hourly"

SCENARIOS = {
    "both_ran": {},
    "silver_fails": {"telemetry_silver": "fail"},
    "nothing_new": {"telemetry_silver": "skip"},
    "nothing_to_check": {"telemetry_silver": "skip", "telemetry_silver_checks": "skip"},
    "check_fails": {"telemetry_silver_checks": "fail"},
}


@pytest.fixture(scope="module")
def dagbag(tmp_path_factory: pytest.TempPathFactory):
    home = tmp_path_factory.mktemp("airflow-home")
    patch = pytest.MonkeyPatch()
    patch.setenv("AIRFLOW_HOME", str(home))
    patch.setenv("AIRFLOW__CORE__LOAD_EXAMPLES", "False")
    patch.setenv("AIRFLOW__CORE__DAGS_FOLDER", str(DAG_DIR))
    patch.setenv("AIRFLOW__CORE__UNIT_TEST_MODE", "True")
    patch.syspath_prepend(str(DAG_DIR))
    from airflow.dag_processing.dagbag import DagBag

    bag = DagBag(dag_folder=str(DAG_DIR))
    yield bag
    patch.undo()
    sys.modules.pop("ingest_common", None)


@pytest.fixture(scope="module")
def runs(tmp_path_factory: pytest.TempPathFactory) -> dict[str, dict[str, object]]:
    home = tmp_path_factory.mktemp("airflow-telemetry-silver-state")
    done = subprocess.run(
        [
            sys.executable,
            str(HELPER),
            str(DAG_DIR),
            str(home),
            json.dumps(SCENARIOS),
            DAG_ID,
        ],
        capture_output=True,
        text=True,
        timeout=300,
        check=False,
    )
    lines = [x for x in done.stdout.splitlines() if x.startswith("RESULTS ")]
    assert done.returncode == 0 and lines, done.stderr[-2000:]
    return json.loads(lines[-1].removeprefix("RESULTS "))


def test_constants_match_the_cli() -> None:
    sys.path.insert(0, str(DAG_DIR))
    try:
        import ingest_common
    finally:
        sys.path.remove(str(DAG_DIR))
    assert ingest_common.TELEMETRY_SILVER == telemetry_silver.__name__
    assert ingest_common.SKIP_EXIT_CODE == telemetry_silver.SKIP_EXIT_CODE


def test_scheduled_on_the_bronze_asset_one_run_at_a_time(dagbag) -> None:
    dag = dagbag.dags[DAG_ID]
    assert dag.max_active_runs == 1
    assert dag.catchup is False
    assert dag.is_paused_upon_creation is True
    assert [t.task_id for t in dag.tasks] == [
        "telemetry_silver",
        "telemetry_silver_checks",
    ]
    silver = dag.get_task("telemetry_silver")
    checks = dag.get_task("telemetry_silver_checks")
    assert silver.pool == "lakehouse_gold"
    assert silver.op_args[:3] == ["-m", telemetry_silver.__name__, "run"]
    assert "{{ run_id }}" in silver.op_args
    assert checks.trigger_rule == "none_failed"
    assert checks.retries == 0
    assert [o.uri for o in checks.outlets] == ["odp-silver://bioguardia_telemetry/"]
    assert not silver.outlets


def test_both_ran(runs) -> None:
    assert runs["both_ran"]["run"] == "success"


def test_a_failed_silver_run_fails_the_run_and_skips_no_check(runs) -> None:
    result = runs["silver_fails"]
    assert result["run"] == "failed"
    assert result["tasks"]["telemetry_silver_checks"] == "upstream_failed"


def test_checks_run_after_a_run_with_nothing_new(runs) -> None:
    result = runs["nothing_new"]
    assert result["tasks"] == {
        "telemetry_silver": "skipped",
        "telemetry_silver_checks": "success",
    }
    assert result["run"] == "success"


def test_nothing_to_check_ends_green(runs) -> None:
    assert runs["nothing_to_check"]["run"] == "success"


def test_a_failed_check_fails_the_run(runs) -> None:
    assert runs["check_fails"]["run"] == "failed"

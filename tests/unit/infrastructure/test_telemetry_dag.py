"""The hourly telemetry landing report DAG (ODP-98)."""

from __future__ import annotations

import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

pytest.importorskip("airflow", reason="uv group 'airflow' is not installed")

from open_data_platform.streaming import telemetry_landing  # noqa: E402

ROOT = Path(__file__).resolve().parents[3]
DAG_DIR = ROOT / "airflow" / "dags"
DAG_ID = "telemetry_bronze_hourly"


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


def test_exit_code_matches_the_report_cli() -> None:
    sys.path.insert(0, str(DAG_DIR))
    try:
        import ingest_common
    finally:
        sys.path.remove(str(DAG_DIR))
    assert ingest_common.STREAM_STALE_EXIT_CODE == telemetry_landing.STALE_EXIT_CODE
    assert ingest_common.TELEMETRY_LANDING == telemetry_landing.__name__


def test_hourly_paused_without_catchup(dagbag) -> None:
    from airflow.serialization.encoders import coerce_to_core_timetable
    from airflow.timetables.interval import CronDataIntervalTimetable

    dag = dagbag.dags[DAG_ID]
    timetable = coerce_to_core_timetable(dag.timetable)
    assert isinstance(timetable, CronDataIntervalTimetable)
    assert timetable.summary == "0 * * * *"
    assert str(timetable._timezone) == "UTC"
    # Missed hours come from snapshot history in the next run, not catchup.
    assert dag.catchup is False
    assert dag.max_active_runs == 1
    assert dag.is_paused_upon_creation is True


def test_report_task_emits_the_bronze_asset_and_fails_stale_without_retry(
    dagbag,
) -> None:
    import pendulum

    dag = dagbag.dags[DAG_ID]
    assert [t.task_id for t in dag.tasks] == ["landing_report"]
    task = dag.get_task("landing_report")
    assert [o.uri for o in task.outlets] == ["odp-bronze://bioguardia_telemetry/"]
    assert task.op_kwargs["fail_exit_code"] == telemetry_landing.STALE_EXIT_CODE
    end = pendulum.datetime(2026, 12, 20, 13, tz="UTC")
    context = {
        "dag": dag,
        "dag_run": SimpleNamespace(run_after=end),
        "data_interval_start": end.subtract(hours=1),
        "data_interval_end": end,
        "run_id": "scheduled__x",
    }
    vector = [str(task.render_template(a, context)) for a in task.op_args]
    assert vector == [
        "-m",
        "open_data_platform.streaming.telemetry_landing",
        "report",
        "--interval-end",
        "2026-12-20T13:00:00+00:00",
    ]
    # A manual run has no data interval in Airflow 3: the variables are
    # undefined (strict rendering raised on 2026-12-20) or None. It reports up
    # to its trigger time instead.
    after = end.add(minutes=17)
    undefined = {
        "dag": dag,
        "dag_run": SimpleNamespace(run_after=after),
        "run_id": "manual__x",
    }
    none = {**undefined, "data_interval_start": None, "data_interval_end": None}
    for manual in (undefined, none):
        rendered = task.render_template(task.op_args[-1], manual)
        assert str(rendered) == "2026-12-20T13:17:00+00:00"
    # The task's environment is as strict as the scheduler's: the template
    # this replaced fails on the undefined variable.
    import jinja2

    with pytest.raises(jinja2.UndefinedError):
        task.render_template(
            "{{ data_interval_end.isoformat() if data_interval_end else '' }}",
            undefined,
        )


def test_no_dag_depends_on_the_stream_service(dagbag) -> None:
    """The stream lands outside Airflow; no task starts or stops it."""
    for dag in dagbag.dags.values():
        for task in dag.tasks:
            for arg in getattr(task, "op_args", []) or []:
                assert "telemetry_bronze_spark" not in str(arg)
                assert "telemetry_bronze.py" not in str(arg)

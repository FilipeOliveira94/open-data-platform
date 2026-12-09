"""The BioGuardia landing DAGs (ODP-94): schedule, sensor, task, assets."""

from __future__ import annotations

import sys
from datetime import timedelta
from pathlib import Path
from types import SimpleNamespace

import pytest

pytest.importorskip("airflow", reason="uv group 'airflow' is not installed")

from open_data_platform.ingestion import bioguardia  # noqa: E402
from open_data_platform.ingestion.bioguardia import landing  # noqa: E402
from open_data_platform.ingestion.coverage import SOURCE_CADENCES  # noqa: E402

ROOT = Path(__file__).resolve().parents[3]
DAG_DIR = ROOT / "airflow" / "dags"
DAGS = {
    "ingest_bioguardia_ops": "bioguardia_ops",
    "ingest_bioguardia_finance": "bioguardia_finance",
}
LANDING = "open_data_platform.ingestion.bioguardia.landing"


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


def _render(task, dag, start, end) -> list[str]:
    context = {
        "dag": dag,
        "dag_run": SimpleNamespace(run_after=end),
        "data_interval_start": start,
        "data_interval_end": end,
        "run_id": "scheduled__x",
    }
    return [str(task.render_template(arg, context)) for arg in task.op_args]


def test_exit_codes_match_the_landing_cli() -> None:
    sys.path.insert(0, str(DAG_DIR))
    try:
        import ingest_common
    finally:
        sys.path.remove(str(DAG_DIR))
    assert ingest_common.DROP_WAIT_EXIT_CODE == landing.WAIT_EXIT_CODE
    assert ingest_common.DROP_OVERDUE_EXIT_CODE == landing.OVERDUE_EXIT_CODE
    assert ingest_common.DROP_REJECTED_EXIT_CODE == landing.REJECTED_EXIT_CODE
    assert set(bioguardia.SOURCES) <= set(ingest_common.RAW_SOURCES)
    assert not hasattr(ingest_common, "LANDING_ONLY_RAW_SOURCES")


def test_one_paused_daily_dag_per_source_at_local_midnight(dagbag) -> None:
    from airflow.serialization.encoders import coerce_to_core_timetable
    from airflow.timetables.interval import CronDataIntervalTimetable

    for dag_id, source in DAGS.items():
        dag = dagbag.dags[dag_id]
        timetable = coerce_to_core_timetable(dag.timetable)
        assert isinstance(timetable, CronDataIntervalTimetable)
        assert timetable.summary == "0 0 * * *"
        assert str(timetable._timezone) == "America/Sao_Paulo"
        assert dag.catchup is True
        assert dag.max_active_runs == 1
        assert dag.is_paused_upon_creation is True
        # The coverage ledger counts gaps from the same first window.
        assert dag.start_date == SOURCE_CADENCES[source]["daily"].first_start
        assert sorted(dag.task_ids) == ["land_drop", "wait_for_drop"]
        assert dag.get_task("land_drop").upstream_task_ids == {"wait_for_drop"}


def test_an_interval_is_one_export_date(dagbag) -> None:
    import pendulum
    from airflow.serialization.encoders import coerce_to_core_timetable
    from airflow.timetables.base import TimeRestriction

    dag = dagbag.dags["ingest_bioguardia_ops"]
    timetable = coerce_to_core_timetable(dag.timetable)
    restriction = TimeRestriction(
        earliest=pendulum.instance(dag.start_date), latest=None, catchup=True
    )
    first = timetable.next_dagrun_info(
        last_automated_data_interval=None, restriction=restriction
    )
    assert (
        first.data_interval.start,
        first.data_interval.end,
    ) == bioguardia.export_window(bioguardia.FIRST_EXPORT_DATE)
    nxt = timetable.next_dagrun_info(
        last_automated_data_interval=first.data_interval, restriction=restriction
    )
    assert nxt.data_interval.start == first.data_interval.end
    assert nxt.data_interval.end - nxt.data_interval.start == timedelta(days=1)


def test_sensor_waits_in_reschedule_mode_and_gives_up(dagbag) -> None:
    for dag_id, source in DAGS.items():
        dag = dagbag.dags[dag_id]
        sensor = dag.get_task("wait_for_drop")
        assert type(sensor).__name__ == "PythonSensor"
        assert sensor.mode == "reschedule"
        # PythonSensor cannot defer, and local Compose has no triggerer (D-006).
        assert not getattr(sensor, "deferrable", False)
        assert sensor.timeout == timedelta(hours=36).total_seconds()
        assert sensor.python_callable.__name__ == "poke_python_args"
        assert sensor.op_kwargs == {
            "wait_exit_code": landing.WAIT_EXIT_CODE,
            "fail_exit_codes": (landing.OVERDUE_EXIT_CODE, landing.REJECTED_EXIT_CODE),
        }
        start, end = bioguardia.export_window(bioguardia.FIRST_EXPORT_DATE)
        vector = _render(sensor, dag, start, end)
        assert vector == [
            "-m",
            LANDING,
            "status",
            "--source",
            source,
            "--window-start",
            start.isoformat(),
        ]


def test_land_task_renders_its_window_and_emits_its_raw_asset(dagbag) -> None:
    import pendulum

    for dag_id, source in DAGS.items():
        dag = dagbag.dags[dag_id]
        task = dag.get_task("land_drop")
        assert {outlet.uri for outlet in task.outlets} == {f"odp-raw://{source}/"}
        assert task.op_kwargs["fail_exit_code"] == landing.REJECTED_EXIT_CODE
        start = pendulum.datetime(2026, 11, 27, 3, tz="UTC")
        end = start + timedelta(days=1)
        vector = _render(task, dag, start, end)
        assert vector[:7] == [
            "-m",
            LANDING,
            "land",
            "--source",
            source,
            "--window-start",
            start.isoformat(),
        ]
        assert (
            landing.export_date_of_window(pendulum.parse(vector[6])).isoformat()
            == "2026-11-27"
        )
        assert vector[vector.index("--dag-id") + 1] == dag_id
        assert vector[vector.index("--ingestion-ts") + 1] == end.isoformat()


def test_the_transform_consumes_each_bioguardia_raw_asset(dagbag) -> None:
    """ODP-95: a landed drop triggers the transform, which promotes it to Bronze."""
    condition = dagbag.dags["transform_lakehouse"].timetable.asset_condition
    uris = {asset.uri for asset in condition.objects}
    assert {u for u in uris if "bioguardia" in u} == {
        f"odp-raw://{source}/" for source in bioguardia.SOURCES
    }


def test_poke_maps_exit_codes(monkeypatch: pytest.MonkeyPatch) -> None:
    sys.path.insert(0, str(DAG_DIR))
    try:
        import ingest_common
    finally:
        sys.path.remove(str(DAG_DIR))
    from airflow.sdk.exceptions import AirflowFailException

    codes = iter([0, 75, 76, 3])
    monkeypatch.setattr(ingest_common, "_run_python", lambda args: next(codes))
    kwargs = {"wait_exit_code": 75, "fail_exit_codes": (76, 77)}
    assert ingest_common.poke_python_args("-m", "x", **kwargs) is True
    assert ingest_common.poke_python_args("-m", "x", **kwargs) is False
    with pytest.raises(AirflowFailException):
        ingest_common.poke_python_args("-m", "x", **kwargs)
    with pytest.raises(RuntimeError):
        ingest_common.poke_python_args("-m", "x", **kwargs)

    monkeypatch.setattr(ingest_common, "_run_python", lambda args: 77)
    with pytest.raises(AirflowFailException):
        ingest_common.run_python_args("-m", "x", fail_exit_code=77)

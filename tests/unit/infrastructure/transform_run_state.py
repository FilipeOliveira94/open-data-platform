"""Run a DAG with ``dag.test()`` and fake task outcomes.

Helper of ``test_transform_run_state.py`` and ``test_telemetry_silver_dag.py``,
run in its own process because Airflow fixes its home and database when it
is first imported. Arguments: the DAG folder, a scratch Airflow home, a JSON
object of scenarios (name to ``{task_id: "fail" | "skip"}``; other tasks
succeed) and, optionally, the DAG id (default ``transform_lakehouse``). Prints one
JSON object: per scenario, the run state and each task's state.
"""

from __future__ import annotations

import json
import os
import sys


def main() -> None:
    dag_dir, home, scenarios = sys.argv[1], sys.argv[2], json.loads(sys.argv[3])
    dag_id = sys.argv[4] if len(sys.argv) > 4 else "transform_lakehouse"
    os.environ.update(
        AIRFLOW_HOME=home,
        AIRFLOW__CORE__LOAD_EXAMPLES="False",
        AIRFLOW__CORE__DAGS_FOLDER=dag_dir,
        AIRFLOW__CORE__UNIT_TEST_MODE="True",
    )
    sys.path.insert(0, dag_dir)
    from airflow.dag_processing.dagbag import DagBag
    from airflow.sdk import get_current_context
    from airflow.sdk.exceptions import AirflowSkipException
    from airflow.utils import db

    db.initdb()
    outcome: dict[str, str] = {}

    def fake(*_args: object, **_kwargs: object) -> None:
        task_id = get_current_context()["ti"].task_id
        if outcome.get(task_id) == "fail":
            msg = f"{task_id} failed (scenario)"
            raise RuntimeError(msg)
        if outcome.get(task_id) == "skip":
            msg = f"{task_id} skipped (scenario)"
            raise AirflowSkipException(msg)

    dag = DagBag(dag_folder=dag_dir).dags[dag_id]
    for task in dag.tasks:
        task.python_callable = fake
        task.retries = 0
    results: dict[str, object] = {}
    for name, tasks in scenarios.items():
        outcome.clear()
        outcome.update(tasks)
        run = dag.test()
        results[name] = {
            "run": str(run.state),
            "tasks": {ti.task_id: str(ti.state) for ti in run.get_task_instances()},
        }
    print("RESULTS " + json.dumps(results))


if __name__ == "__main__":
    main()

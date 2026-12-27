"""One task process as Airflow runs it, without a scheduler or a database.

    python airflow_task_process.py '<json>'

The operator comes from ``ingest_common.python_task`` and runs through the
task runner of the pinned Airflow, so its own SIGTERM handler, time limit and
mapping from exception to task state are the real ones. Only the messages to
the supervisor are replaced. The last line is ``outcome <state> <error>``.
"""

from __future__ import annotations

import json
import sys
from datetime import timedelta
from unittest import mock


def main() -> None:
    given = json.loads(sys.argv[1])
    sys.path.insert(0, given["dags"])
    import ingest_common
    from airflow.sdk.execution_time import task_runner

    ingest_common.REPO = given["repo"]
    ingest_common.LAKEHOUSE_LOCK = given["lock"]
    ingest_common.KILL_GRACE_SECONDS = given["grace"]
    ingest_common.TRINO_STOP_SECONDS = given["stop_seconds"]
    task = ingest_common.python_task(
        "step",
        given["args"],
        pool=given.get("pool"),
        execution_timeout=timedelta(seconds=given.get("limit", 60)),
    )
    if given.get("stopped_first"):
        task.on_kill()
    ti = mock.MagicMock(task=task)
    ti._ti_context_from_server.should_retry = True
    ti._ti_context_from_server.xcom_keys_to_clear = []

    def execute(context: object, ti: object, log: object) -> object:
        # Airflow drops op_kwargs when the context is empty.
        return task_runner._run_execute_callable({"ti": ti}, task.execute, task)

    with (
        mock.patch.object(task_runner, "_prepare", return_value=None),
        mock.patch.object(task_runner, "SUPERVISOR_COMMS", create=True),
        mock.patch.object(task_runner, "_execute_task", side_effect=execute),
        mock.patch.object(task_runner, "_push_xcom_if_needed"),
        mock.patch.object(
            task_runner,
            "_handle_current_task_success",
            return_value=(None, task_runner.TaskInstanceState.SUCCESS),
        ),
    ):
        state, _, error = task_runner._run_task_and_map_outcome(
            ti, {}, mock.MagicMock()
        )
    print(f"outcome {state.value} {type(error).__name__}", flush=True)


if __name__ == "__main__":
    main()

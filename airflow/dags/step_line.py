"""The failure line of a step that ended without writing one (ODP-219).

A step writes its own ``event=step_failed`` line and then creates the file that
``ODP_FAILURE_LINE_FILE`` names (``open_data_platform.step_failure``). When the
file is not there after a failure (SIGKILL, a failed import, a stop of a step
that does not handle SIGTERM), the task process writes the line.

Not a DAG. Standard library only: the package may be what cannot be imported. A
unit test compares the format with ``step_failure.Failure``.
"""

from __future__ import annotations

import json
import os
import re
import sys
import tempfile
from collections.abc import Callable, Collection, Iterator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path

LINE_FILE = "ODP_FAILURE_LINE_FILE"
MEDALLION_BUILD = "open_data_platform.lakehouse.medallion_build"
_BARE_VALUE = re.compile(r"[A-Za-z0-9._-]+")


@dataclass
class StepLine:
    """``env`` is for the step. ``status`` is its exit status, once it has one."""

    env: dict[str, str]
    status: int | None = None


@contextmanager
def step_line(
    args: Sequence[object],
    fine: Collection[int | None],
    stopped: Callable[[], bool],
) -> Iterator[StepLine]:
    """Around the run of one step; ``fine`` are the statuses of no failure."""
    with tempfile.TemporaryDirectory(prefix="odp-step-") as folder:
        written = Path(folder) / "written"
        line = StepLine({**os.environ, LINE_FILE: str(written)})
        try:
            yield line
        except BaseException as exc:
            if not written.exists():
                # Raised while waiting: the time limit, or a stop from Airflow.
                if isinstance(exc, Exception) and not stopped():
                    _write(args, "unexpected", f"the step did not run: {_name(exc)}")
                else:
                    _write(args, "terminated", "the step was stopped before its end")
            raise
        if line.status not in fine and not written.exists():
            _write(args, *_ended(line.status))


def _name(exc: BaseException) -> str:
    return type(exc).__name__


def _ended(status: int | None) -> tuple[str, str]:
    if status is not None and status < 0:
        kind = "terminated" if status == -15 else "unexpected"
        return kind, f"the step process was killed by signal {-status}"
    return "unexpected", (
        f"the step process ended with status {status} and gave no reason; "
        "its output is above"
    )


def _write(args: Sequence[object], error_type: str, message: str) -> None:
    # Airflow gives a task its ids in the environment. A Medallion step has its
    # own name (task ``record_storage`` runs step ``storage``).
    task = os.environ.get("AIRFLOW_CTX_TASK_ID", "")
    words = [str(arg) for arg in args]
    after = dict(zip(words, words[1:], strict=False))
    fields = (
        ("run_id", os.environ.get("AIRFLOW_CTX_DAG_RUN_ID", "")),
        ("step", after.get(MEDALLION_BUILD, task.replace("_", "-"))),
        ("source_id", after.get("--source", "")),
        ("error_type", error_type),
        ("message", message),
    )
    sys.stdout.flush()
    print(
        "event=step_failed",
        *(f"{name}={_value(value)}" for name, value in fields if value),
        file=sys.stderr,
        flush=True,
    )


def _value(value: str) -> str:
    return value if _BARE_VALUE.fullmatch(value) else json.dumps(value)

"""Finish the stop of a step whose task process was killed (ODP-221).

    python step_guard.py <process group> <grace seconds>

``ingest_common`` starts one beside each step, in a session of its own, so the
SIGKILL that Airflow sends to a task process does not reach it. Only the task
process has the other end of its stdin: one byte there says that nothing of the
step is left, and its end without one that the task process is gone. The guard
then stops the step. It inherits the lock of the ``lakehouse_gold`` tasks and
keeps it until no process of the step is left. Not a DAG; standard library only.
"""

from __future__ import annotations

import os
import signal
import sys
import time
from collections.abc import Callable

# A killed process that is still there after this hangs in the kernel.
KILLED_SECONDS = 10.0
POLL_SECONDS = 0.1


def stop_group(
    pgid: int, grace: float, reap: Callable[[], object] = lambda: None
) -> bool:
    """SIGTERM the group, SIGKILL what is left after the grace.

    Returns whether the group is gone. ``reap`` collects a child of the caller,
    which would otherwise stay in the group.
    """
    for sig, seconds in ((signal.SIGTERM, grace), (signal.SIGKILL, KILLED_SECONDS)):
        _signal_group(pgid, sig)
        deadline = time.monotonic() + seconds
        while True:
            reap()
            if not _signal_group(pgid, 0):
                return True
            if time.monotonic() >= deadline:
                break
            time.sleep(POLL_SECONDS)
    return False


def _signal_group(pgid: int, sig: int) -> bool:
    """Send ``sig`` to the group. Return False when the group is gone."""
    try:
        os.killpg(pgid, sig)
    except ProcessLookupError:
        return False
    return True


def main() -> None:
    pgid, grace = int(sys.argv[1]), float(sys.argv[2])
    if os.read(0, 1):
        return
    while not stop_group(pgid, grace):
        pass


if __name__ == "__main__":
    main()

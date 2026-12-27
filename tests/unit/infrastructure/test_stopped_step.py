"""A task stopped from Airflow leaves nothing of its step behind (ODP-221).

Each test starts a real task process (``airflow_task_process.py``) and sends it
what Airflow sends. The step is a child with a grandchild, as medallion_build
is with Spark.
"""

from __future__ import annotations

import fcntl
import json
import os
import signal
import subprocess
import sys
import time
from pathlib import Path

import pytest

HERE = Path(__file__).resolve().parent
DAG_DIR = HERE.parents[2] / "airflow" / "dags"

pytest.importorskip("airflow", reason="uv group 'airflow' is not installed")

ALIVE = """
import os
def alive(pid):
    try:
        state = open(f"/proc/{pid}/stat").read().rsplit(")", 1)[1].split()[0]
    except OSError:
        return False
    return state != "Z"
"""
# Args: name, how the grandchild meets SIGTERM, seconds to run, pids to look for.
STEP = f"""{ALIVE}
import json, signal, subprocess, sys, time
name, on_term, seconds, others = sys.argv[1:5]
survivors = [pid for pid in json.loads(others) if alive(pid)]
code = "import signal, time; print('up', flush=True); time.sleep(60)"
if on_term == "ignore":
    code = code.replace("print", "signal.signal(15, signal.SIG_IGN); print", 1)
grandchild = subprocess.Popen([sys.executable, "-c", code], stdout=subprocess.PIPE)
grandchild.stdout.readline()
with open(name + ".tmp", "w") as out:
    json.dump({{"pids": [os.getpid(), grandchild.pid], "survivors": survivors}}, out)
os.rename(name + ".tmp", name)
time.sleep(float(seconds))
"""


class Tasks:
    """Starts task processes in one folder and ends what a test leaves."""

    def __init__(self, folder: Path) -> None:
        self.folder = folder
        self.lock = folder / "gold.lock"
        self.processes: list[subprocess.Popen[str]] = []
        (folder / "step.py").write_text(STEP)
        (folder / "bin").mkdir()
        (folder / "bin" / "python").symlink_to(sys.executable)

    def start(
        self,
        name: str = "step.json",
        *,
        on_term: str = "die",
        seconds: float = 60,
        others: list[int] | None = None,
        **given: object,
    ) -> subprocess.Popen[str]:
        given = {
            "dags": str(DAG_DIR),
            "repo": str(self.folder),
            "lock": str(self.lock),
            "grace": 1.5,
            "pool": "lakehouse_gold",
            "args": ["step.py", name, on_term, str(seconds), json.dumps(others or [])],
            **given,
        }
        env = {k: v for k, v in os.environ.items() if k != "PYTHONPATH"}
        env["PATH"] = f"{self.folder / 'bin'}{os.pathsep}{env['PATH']}"
        process = subprocess.Popen(
            [sys.executable, str(HERE / "airflow_task_process.py"), json.dumps(given)],
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
        )
        self.processes.append(process)
        return process

    def step(self, name: str = "step.json", timeout: float = 40) -> dict:
        """What the step wrote once it and its grandchild were running."""
        path = self.folder / name
        _until(path.exists, timeout, f"{name} was not written")
        return json.loads(path.read_text())

    def close(self) -> None:
        pids = [p.pid for p in self.processes if p.poll() is None]
        for path in self.folder.glob("*.json"):
            pids += json.loads(path.read_text())["pids"]
        for pid in filter(_alive, pids):
            os.kill(pid, signal.SIGKILL)
        for process in self.processes:
            process.wait()


@pytest.fixture
def tasks(tmp_path: Path):
    started = Tasks(tmp_path)
    yield started
    started.close()


def _alive(pid: int) -> bool:
    scope: dict = {}
    exec(ALIVE, scope)  # noqa: S102 - the same test as in the child processes
    return scope["alive"](pid)


def _until(condition, timeout: float, message: str) -> None:
    deadline = time.monotonic() + timeout
    while not condition():
        assert time.monotonic() < deadline, message
        time.sleep(0.05)


def _end(process: subprocess.Popen[str], timeout: float = 15) -> tuple[str, str]:
    """The outcome line and the whole output. A hang is a failure."""
    out, _ = process.communicate(timeout=timeout)
    lines = [line for line in out.splitlines() if line.startswith("outcome ")]
    return (lines[-1] if lines else "no outcome"), out


def _assert_stopped(step: dict) -> None:
    assert [pid for pid in step["pids"] if _alive(pid)] == []


@pytest.mark.parametrize("on_term", ["die", "ignore"])
def test_sigterm_from_airflow_stops_the_whole_step(tasks, on_term) -> None:
    process = tasks.start(on_term=on_term)
    step = tasks.step()
    process.send_signal(signal.SIGTERM)
    outcome, out = _end(process)
    # Not AirflowTaskTerminated: Airflow never retries it, and an outage of the
    # API server also ends in SIGTERM.
    assert outcome == "outcome up_for_retry RuntimeError", out
    _assert_stopped(step)


def test_time_limit_keeps_its_retries_and_stops_the_step(tasks) -> None:
    process = tasks.start(limit=3)
    step = tasks.step()
    outcome, out = _end(process)
    assert outcome == "outcome up_for_retry AirflowTaskTimeout", out
    _assert_stopped(step)


def test_time_limit_during_a_stop_does_not_cut_it_short(tasks) -> None:
    process = tasks.start(on_term="ignore", limit=4, grace=5.0)
    step = tasks.step()
    process.send_signal(signal.SIGTERM)  # the limit passes in the grace
    outcome, out = _end(process)
    assert outcome == "outcome up_for_retry RuntimeError", out
    _assert_stopped(step)


def test_second_sigterm_does_not_cut_the_stop_short(tasks) -> None:
    process = tasks.start(on_term="ignore")
    step = tasks.step()
    process.send_signal(signal.SIGTERM)
    time.sleep(0.7)
    process.send_signal(signal.SIGTERM)
    _end(process)
    _assert_stopped(step)


def test_a_stop_before_the_step_starts_it_never(tasks) -> None:
    outcome, out = _end(tasks.start(stopped_first=True), timeout=40)
    assert outcome == "outcome up_for_retry RuntimeError", out
    assert not (tasks.folder / "step.json").exists()


def test_a_task_outside_the_pool_is_stopped_and_takes_no_lock(tasks) -> None:
    process = tasks.start(pool=None)
    step = tasks.step()
    assert not tasks.lock.exists()
    process.send_signal(signal.SIGTERM)
    _end(process)
    _assert_stopped(step)


def test_the_next_pooled_step_starts_after_the_stopped_one_is_gone(tasks) -> None:
    first = tasks.start(on_term="ignore")
    step = tasks.step()
    second = tasks.start("next.json", seconds=0, others=step["pids"])
    time.sleep(4)  # Airflow's import; without the lock it would be running
    assert not (tasks.folder / "next.json").exists()
    first.send_signal(signal.SIGTERM)
    outcome, out = _end(second, timeout=40)
    assert outcome == "outcome success NoneType", out
    assert "waiting for the previous lakehouse_gold step to end" in out
    assert tasks.step("next.json")["survivors"] == []
    _end(first)
    _assert_stopped(step)


def test_a_waiting_task_can_be_stopped(tasks) -> None:
    with tasks.lock.open("w") as held:
        fcntl.flock(held, fcntl.LOCK_EX)
        process = tasks.start()
        assert process.stdout is not None
        while "waiting for" not in (line := process.stdout.readline()):
            assert line, "the task did not wait"
        process.send_signal(signal.SIGTERM)
        outcome, out = _end(process)
    assert outcome == "outcome up_for_retry RuntimeError", out
    assert not (tasks.folder / "step.json").exists()


@pytest.mark.parametrize("sigterm_first", [True, False])
def test_a_killed_task_process_leaves_the_stop_to_the_guard(
    tasks, sigterm_first
) -> None:
    """Airflow kills it 5 seconds after SIGTERM when its API server is away."""
    process = tasks.start(on_term="ignore", grace=3.0)
    step = tasks.step()
    leader, grandchild = step["pids"]
    if sigterm_first:
        process.send_signal(signal.SIGTERM)
        _until(lambda: not _alive(leader), 5, "the step was not stopped")
    process.kill()
    process.wait()
    _until(lambda: not _alive(leader), 5, "the guard did not stop the step")
    with tasks.lock.open("r+") as lock:
        # Spark and dbt do not inherit the lock from the step.
        with pytest.raises(BlockingIOError):
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        assert _alive(grandchild)
        _until(lambda: _locks(lock), 10, "the lock was not released")
    _assert_stopped(step)


def _locks(file) -> bool:
    try:
        fcntl.flock(file, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        return False
    return True

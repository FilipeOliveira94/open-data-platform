"""A stopped task leaves nothing of its step behind (ODP-221, ODP-223).

Each test starts a real task process (``airflow_task_process.py``) and sends it
what Airflow sends. The step is a child with a grandchild, as medallion_build
is with Spark. ``trino_stop`` is a stand-in that records its calls;
``tests/unit/lakehouse/test_trino_stop.py`` covers the real one.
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
# Args: name, how the grandchild meets SIGTERM, seconds, pids to look for, status.
STEP = f"""{ALIVE}
import json, signal, subprocess, sys, time
name, on_term, seconds, others, status = sys.argv[1:6]
survivors = [pid for pid in json.loads(others) if alive(pid)]
code = "import signal, time; print('up', flush=True); time.sleep(60)"
if on_term == "ignore":
    code = code.replace("print", "signal.signal(15, signal.SIG_IGN); print", 1)
grandchild = subprocess.Popen([sys.executable, "-c", code], stdout=subprocess.PIPE)
grandchild.stdout.readline()
with open(name + ".tmp", "w") as out:
    json.dump({{"pids": [os.getpid(), grandchild.pid], "survivors": survivors,
        "token": os.environ.get("ODP_STEP_TOKEN", "")}}, out)
os.rename(name + ".tmp", name)
time.sleep(float(seconds))
sys.exit(int(status))
"""
# What it was asked, and which steps had started and which processes ran then.
TRINO_STOP = f"""{ALIVE}
import glob, json, sys, time
mode = open("trino.txt").read()
steps = {{name: json.load(open(name))["pids"] for name in glob.glob("*.json")}}
call = {{
    "tokens": os.environ["ODP_STEP_TOKEN"].split(), "args": sys.argv[1:],
    "steps": sorted(steps), "pid": os.getpid(),
    "survivors": [pid for pids in steps.values() for pid in pids if alive(pid)],
}}
if mode == "slow":
    time.sleep(2)
with open("calls.txt", "a") as out:
    print(json.dumps(call), file=out)
if mode == "hang":
    time.sleep(60)
sys.exit(mode == "fail")
"""
OLDER = "a" * 32
UNCONFIRMED = "statements of a stopped step may still run in Trino"


class Tasks:
    """Starts task processes in one folder and ends what a test leaves."""

    def __init__(self, folder: Path) -> None:
        self.folder = folder
        self.lock = folder / "gold.lock"
        self.processes: list[subprocess.Popen[str]] = []
        (folder / "step.py").write_text(STEP)
        package = folder / "open_data_platform" / "lakehouse"
        package.mkdir(parents=True)
        for init in (package.parent, package):
            (init / "__init__.py").touch()
        (package / "trino_stop.py").write_text(TRINO_STOP)
        self.trino("confirms")
        (folder / "bin").mkdir()
        (folder / "bin" / "python").symlink_to(sys.executable)

    def start(
        self,
        name: str = "step.json",
        *,
        on_term: str = "die",
        seconds: float = 60,
        others: list[int] | None = None,
        status: int = 0,
        **given: object,
    ) -> subprocess.Popen[str]:
        step = [name, on_term, str(seconds), json.dumps(others or []), str(status)]
        given = {
            "dags": str(DAG_DIR),
            "repo": str(self.folder),
            "lock": str(self.lock),
            "grace": 1.5,
            "stop_seconds": 10,
            "pool": "lakehouse_gold",
            "args": ["step.py", *step],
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

    def trino(self, mode: str) -> None:
        """What ``trino_stop`` does from now: confirms, fail, hang or slow."""
        (self.folder / "trino.txt").write_text(mode)

    def calls(self) -> list[dict]:
        """The calls of ``trino_stop``, which never has an argument."""
        path = self.folder / "calls.txt"
        if not path.exists():
            return []
        calls = [json.loads(line) for line in path.read_text().splitlines()]
        assert all(call.pop("args") == [] for call in calls)
        return calls

    def tokens(self) -> list[str]:
        """The steps that the lock file calls not cleaned up."""
        return self.lock.read_text().split()

    def close(self) -> None:
        pids = [p.pid for p in self.processes if p.poll() is None]
        pids += [call["pid"] for call in self.calls()]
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


def _assert_cancelled(tasks: Tasks, step: dict) -> None:
    """Once, for this step, when nothing of it could send a statement."""
    assert len(step["token"]) == 32
    assert [(c["tokens"], c["survivors"]) for c in tasks.calls()] == [
        ([step["token"]], [])
    ]
    assert tasks.tokens() == []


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
    _assert_cancelled(tasks, step)


def test_time_limit_keeps_its_retries_and_stops_the_step(tasks) -> None:
    process = tasks.start(limit=3)
    step = tasks.step()
    outcome, out = _end(process)
    assert outcome == "outcome up_for_retry AirflowTaskTimeout", out
    _assert_stopped(step)
    _assert_cancelled(tasks, step)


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
    assert step["token"] == ""
    process.send_signal(signal.SIGTERM)
    _end(process)
    _assert_stopped(step)
    assert tasks.calls() == []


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
    _assert_cancelled(tasks, step)
    assert tasks.calls()[0]["steps"] == ["step.json"]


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
    # The guard does not cancel: the next step does, before it starts.
    assert tasks.calls() == []
    assert tasks.tokens() == [step["token"]]
    outcome, out = _end(tasks.start("next.json", seconds=0), timeout=40)
    assert outcome == "outcome success NoneType", out
    _assert_cancelled(tasks, step)
    assert tasks.calls()[0]["steps"] == ["step.json"]


@pytest.mark.parametrize("status", [0, 99])
def test_a_step_that_ends_well_cancels_nothing(tasks, status) -> None:
    _end(tasks.start(seconds=0, status=status), timeout=40)
    assert tasks.step()["token"]
    assert tasks.calls() == []
    assert tasks.tokens() == []


def test_a_step_that_fails_by_itself_is_cancelled(tasks) -> None:
    outcome, out = _end(tasks.start(seconds=0, status=1), timeout=40)
    assert outcome == "outcome up_for_retry RuntimeError", out
    assert out.count("event=step_failed") == 1  # the wrapper's (ODP-219)
    _assert_cancelled(tasks, tasks.step())


@pytest.mark.parametrize("mode", ["fail", "hang"])
def test_a_cancel_that_trino_does_not_confirm_is_logged_and_kept(tasks, mode) -> None:
    tasks.trino(mode)
    process = tasks.start(stop_seconds=1.5)
    step = tasks.step()
    process.send_signal(signal.SIGTERM)
    outcome, out = _end(process)
    assert outcome == "outcome up_for_retry RuntimeError", out
    assert UNCONFIRMED in out
    assert tasks.tokens() == [step["token"]]
    # The next step tries, runs all the same, and leaves it to the one after.
    outcome, out = _end(tasks.start("next.json", seconds=0, stop_seconds=1.5), 40)
    assert outcome == "outcome success NoneType", out
    assert UNCONFIRMED in out
    assert tasks.tokens() == [step["token"]]
    tasks.trino("confirms")
    outcome, out = _end(tasks.start("last.json", seconds=0), 40)
    assert UNCONFIRMED not in out
    assert [call["tokens"] for call in tasks.calls()] == [[step["token"]]] * 3
    assert tasks.tokens() == []


def test_a_stopped_step_is_cancelled_with_the_unconfirmed_one_before(tasks) -> None:
    tasks.lock.write_text(f"{OLDER}\n")
    tasks.trino("fail")
    process = tasks.start()
    token = tasks.step()["token"]
    assert tasks.tokens() == [OLDER, token]
    tasks.trino("confirms")
    process.send_signal(signal.SIGTERM)
    _end(process)
    assert [call["tokens"] for call in tasks.calls()] == [[OLDER], [OLDER, token]]
    assert tasks.tokens() == []


def test_neither_a_second_sigterm_nor_the_limit_cuts_the_cancel_short(tasks) -> None:
    tasks.trino("slow")
    process = tasks.start(limit=5)
    step = tasks.step()
    process.send_signal(signal.SIGTERM)
    _until(lambda: not _alive(step["pids"][0]), 5, "the step was not stopped")
    time.sleep(0.7)
    process.send_signal(signal.SIGTERM)
    time.sleep(0.1)
    assert tasks.calls() == []  # it was still at work
    _end(process)
    _assert_cancelled(tasks, step)


@pytest.mark.parametrize("by", ["stop", "limit"])
def test_a_task_ended_while_it_cancels_for_the_one_before(tasks, by) -> None:
    tasks.lock.write_text(f"{OLDER}\n")
    tasks.trino("hang")
    stop = by == "stop"
    process = tasks.start(**({"stop_seconds": 2} if stop else {"limit": 3}))
    _until(tasks.calls, 40, "the cancel did not start")
    if stop:
        process.send_signal(signal.SIGTERM)
    outcome, out = _end(process, timeout=8)
    error = "RuntimeError" if stop else "AirflowTaskTimeout"
    assert outcome == f"outcome up_for_retry {error}", out
    assert out.count("error_type=terminated") == 1, out
    [call] = tasks.calls()
    assert not _alive(call["pid"])
    assert tasks.tokens() == [OLDER]
    assert not (tasks.folder / "step.json").exists()


def _locks(file) -> bool:
    try:
        fcntl.flock(file, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        return False
    return True

"""The wrapper writes the failure line of a step that wrote none (ODP-219).

Real child processes through ``ingest_common``. How the task processes of
Airflow pass a stop on is in ``test_stopped_step.py``.
"""

from __future__ import annotations

import shlex
import signal
import sys
from pathlib import Path

import pytest

from open_data_platform.ingestion.bioguardia import landing
from open_data_platform.lakehouse import medallion_build
from open_data_platform.step_failure import ERROR_TYPES, LINE_FILE, Failure
from open_data_platform.streaming import telemetry_landing, telemetry_silver

ROOT = Path(__file__).resolve().parents[3]
DAG_DIR = ROOT / "airflow" / "dags"
RUN_ID = "scheduled__2026-12-26T03:00:00+00:00"

pytest.importorskip("airflow", reason="uv group 'airflow' is not installed")

KILLED = "import os; os.kill(os.getpid(), 9)"
NO_IMPORT = "import a_module_that_is_not_there"
OWN_LINE = (
    "from open_data_platform.step_failure import Failure, write_line;"
    "write_line(Failure('check_failed', 'own', step='x')); raise SystemExit(1)"
)


@pytest.fixture
def common(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    monkeypatch.syspath_prepend(str(DAG_DIR))
    import ingest_common

    monkeypatch.setattr(ingest_common, "REPO", str(tmp_path))
    monkeypatch.setattr(ingest_common, "KILL_GRACE_SECONDS", 1.0)
    (tmp_path / "bin").mkdir()
    (tmp_path / "bin" / "python").symlink_to(sys.executable)
    monkeypatch.setenv("PATH", f"{tmp_path / 'bin'}:/usr/bin:/bin")
    monkeypatch.setenv("PYTHONPATH", str(ROOT / "src"))
    monkeypatch.setenv("AIRFLOW_CTX_DAG_RUN_ID", RUN_ID)
    monkeypatch.setenv("AIRFLOW_CTX_TASK_ID", "bronze_checks")
    yield ingest_common
    sys.modules.pop("ingest_common", None)


def _lines(capfd) -> list[dict[str, str]]:
    err = capfd.readouterr().err.splitlines()
    lines = [x for x in err if x.startswith("event=step_failed")]
    if lines:
        assert err[-1] == lines[-1]
    return [dict(field.split("=", 1) for field in shlex.split(x)) for x in lines]


@pytest.mark.parametrize(
    ("code", "message"),
    [(KILLED, "killed by signal 9"), (NO_IMPORT, "ended with status 1")],
)
def test_a_step_that_dies_without_a_line_gets_one(common, capfd, code, message) -> None:
    with pytest.raises(RuntimeError):
        common.run_python_args("-c", code, "--source", "bioguardia_ops")
    (line,) = _lines(capfd)
    assert (line["run_id"], line["step"]) == (RUN_ID, "bronze-checks")
    assert (line["source_id"], line["error_type"]) == ("bioguardia_ops", "unexpected")
    assert message in line["message"]


def test_a_failed_import_of_the_package_gets_a_line(common, capfd) -> None:
    broken = Path(common.REPO) / "open_data_platform"
    broken.mkdir()
    (broken / "__init__.py").write_text("raise ImportError\n")
    with pytest.raises(RuntimeError):
        common.run_python_args("-m", "open_data_platform.lakehouse.medallion_build")
    assert len(_lines(capfd)) == 1


def test_a_step_that_wrote_its_line_gets_no_second(common, capfd) -> None:
    with pytest.raises(RuntimeError):
        common.run_python_args("-c", OWN_LINE)
    (line,) = _lines(capfd)
    assert line["message"] == "own"


def test_no_failure_no_line(common, capfd) -> None:
    common.run_python_args("-c", "pass")
    with pytest.raises(common.AirflowSkipException):
        common.run_python_args("-c", "raise SystemExit(99)", skip_exit_code=99)
    waiting = common.poke_python_args("-c", "raise SystemExit(75)", wait_exit_code=75)
    assert waiting is False
    assert _lines(capfd) == []


def test_a_sensor_that_dies_gets_a_line(common, capfd) -> None:
    with pytest.raises(RuntimeError):
        common.poke_python_args("-c", KILLED, wait_exit_code=75)
    assert len(_lines(capfd)) == 1


def test_a_time_limit_gets_a_line(common, capfd) -> None:
    class TimeLimit(BaseException):
        """Stands in for AirflowTaskTimeout, also a BaseException."""

    def stop(_signum: int, _frame: object) -> None:
        raise TimeLimit

    previous = signal.signal(signal.SIGALRM, stop)
    signal.setitimer(signal.ITIMER_REAL, 1.0)
    try:
        with pytest.raises(TimeLimit):
            common.run_python_args("-c", "import time; time.sleep(60)")
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)
        signal.signal(signal.SIGALRM, previous)
    (line,) = _lines(capfd)
    assert line["error_type"] == "terminated"


def test_the_wrapper_and_the_package_agree(common, monkeypatch, capfd) -> None:
    import step_line

    assert step_line.LINE_FILE == LINE_FILE
    message = 'a "quoted" message'
    step_line._write(["--source", "s"], "unexpected", message)
    expected = Failure(
        "unexpected", message, run_id=RUN_ID, step="bronze-checks", source_id="s"
    )
    assert capfd.readouterr().err == f"{expected.line()}\n"
    source = (DAG_DIR / "step_line.py").read_text(encoding="utf-8")
    for kind in ("terminated", "unexpected"):
        assert f'"{kind}"' in source and kind in ERROR_TYPES


def test_a_medallion_step_keeps_its_name(common, monkeypatch, capfd) -> None:
    import step_line

    monkeypatch.setenv("AIRFLOW_CTX_TASK_ID", "record_storage")
    assert step_line.MEDALLION_BUILD == medallion_build.__name__
    step_line._write(
        ["-m", step_line.MEDALLION_BUILD, "storage", "--run-label", "x"],
        "unexpected",
        "m",
    )
    (line,) = _lines(capfd)
    assert line["step"] == "storage"


def test_a_task_id_with_hyphens_is_the_step() -> None:
    """The wrapper names the other steps by the task id: the same as their own."""
    own = {*landing.STEPS.values(), telemetry_landing.STEP}
    own |= {telemetry_silver.STEPS[mode] for mode in ("run", "check")}
    dags = "".join(p.read_text(encoding="utf-8") for p in DAG_DIR.glob("*.py"))
    for step in own:
        assert f'"{step.replace("-", "_")}"' in dags

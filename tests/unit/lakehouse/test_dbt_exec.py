"""dbt_exec runs dbt with the Trino password in dbt's environment only (ODP-141)."""

from __future__ import annotations

import re
from collections.abc import Mapping
from pathlib import Path

import pytest

from open_data_platform.lakehouse import dbt_exec

PLANTED = "planted-dbt-exec-password-5521"
REPO = Path(__file__).resolve().parents[3]


class FakeExec:
    def __init__(self) -> None:
        self.calls: list[tuple[str, list[str], dict[str, str]]] = []

    def __call__(self, binary: str, argv: list[str], env: Mapping[str, str]) -> None:
        self.calls.append((binary, argv, dict(env)))


def _env(tmp_path: Path, value: str = PLANTED) -> dict[str, str]:
    path = tmp_path / "odp.password"
    path.write_text(f"{value}\n", encoding="ascii")
    path.chmod(0o600)
    return {"ODP_TRINO_PASSWORD_FILE": str(path), "PATH": "/usr/bin"}


def test_dbt_gets_the_password_in_its_environment_not_argv(tmp_path: Path) -> None:
    fake = FakeExec()
    status = dbt_exec.main(["build", "--select", "x"], _env(tmp_path), fake)
    assert status == 0
    [(binary, argv, env)] = fake.calls
    assert binary == "/opt/dbt-venv/bin/dbt"
    assert argv == [binary, "build", "--select", "x"]
    assert env["DBT_ENV_SECRET_TRINO_PASSWORD"] == PLANTED
    assert PLANTED not in " ".join(argv)


def test_dbt_bin_override(tmp_path: Path) -> None:
    fake = FakeExec()
    env = _env(tmp_path) | {"ODP_DBT_BIN": "/x/dbt"}
    dbt_exec.main(["ls"], env, fake)
    assert fake.calls[0][0] == "/x/dbt"


@pytest.mark.parametrize("case", ["unset", "empty", "missing"])
def test_refuses_without_a_password(
    tmp_path: Path, case: str, capsys: pytest.CaptureFixture[str]
) -> None:
    env = {
        "unset": {},
        "empty": _env(tmp_path, ""),
        "missing": {"ODP_TRINO_PASSWORD_FILE": str(tmp_path / "nope")},
    }[case]
    fake = FakeExec()
    assert dbt_exec.main(["build"], env, fake) == 2
    assert fake.calls == []
    assert "ODP_TRINO_PASSWORD_FILE" in capsys.readouterr().err


class FakeRun:
    def __init__(self, status: int = 0) -> None:
        self.status = status
        self.calls: list[tuple[list[str], dict[str, str]]] = []

    def __call__(self, argv: list[str], env: Mapping[str, str]) -> int:
        self.calls.append((argv, dict(env)))
        return self.status


def _mf_env(tmp_path: Path) -> dict[str, str]:
    repo = tmp_path / "repo"
    (repo / "dbt" / "models").mkdir(parents=True)
    (repo / "dbt" / "dbt_project.yml").write_text("name: x\n")
    (repo / "dbt" / "profiles.yml").write_text("x: {}\n")
    return _env(tmp_path) | {
        "ODP_REPO": str(repo),
        "ODP_WORK_ROOT": str(tmp_path / "work"),
    }


def test_mf_parses_in_the_linked_project_then_runs_with_the_password(
    tmp_path: Path,
) -> None:
    fake, run = FakeExec(), FakeRun()
    status = dbt_exec.main(
        ["--mf", "query", "--metrics", "m"], _mf_env(tmp_path), fake, run
    )
    assert status == 0
    project = tmp_path / "work" / "mf-project"
    [(parse_argv, parse_env)] = run.calls
    assert parse_argv[:2] == ["/opt/dbt-venv/bin/dbt", "parse"]
    assert parse_argv[-4:] == [
        "--project-dir",
        str(project),
        "--profiles-dir",
        str(project),
    ]
    [(binary, argv, env)] = fake.calls
    assert binary == "/opt/dbt-venv/bin/mf"
    assert argv == [binary, "query", "--metrics", "m"]
    for child in (env, parse_env):
        assert child["DBT_ENV_SECRET_TRINO_PASSWORD"] == PLANTED
        assert child["DBT_PROJECT_DIR"] == child["DBT_PROFILES_DIR"] == str(project)
    assert PLANTED not in " ".join(argv + parse_argv)
    assert (project / "dbt_project.yml").is_symlink()
    assert (project / "models").resolve() == (tmp_path / "repo" / "dbt" / "models")


def test_mf_does_not_start_when_parse_fails(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    fake = FakeExec()
    assert dbt_exec.main(["--mf", "query"], _mf_env(tmp_path), fake, FakeRun(1)) == 1
    assert fake.calls == []
    assert "mf not started" in capsys.readouterr().err


def test_mf_without_password_file_runs_nothing(tmp_path: Path) -> None:
    fake, run = FakeExec(), FakeRun()
    assert dbt_exec.main(["--mf", "query"], {}, fake, run) == 2
    assert fake.calls == [] and run.calls == []


def test_the_linked_project_follows_the_repository(tmp_path: Path) -> None:
    source = tmp_path / "dbt"
    (source / "macros").mkdir(parents=True)
    (source / "dbt_project.yml").write_text("name: x\n")
    (source / "target").mkdir()  # dbt output in the source is never linked
    project = tmp_path / "work" / "mf-project"
    dbt_exec.prepare_mf_project(source, project)
    (project / "target").mkdir()
    (source / "macros").rmdir()
    (source / "seeds").mkdir()
    dbt_exec.prepare_mf_project(source, project)
    assert sorted(p.name for p in project.iterdir()) == [
        "dbt_project.yml",
        "seeds",
        "target",
    ]
    assert not (project / "target").is_symlink()


def test_a_real_file_in_the_linked_project_stops_the_run(tmp_path: Path) -> None:
    source = tmp_path / "dbt"
    source.mkdir()
    (source / "dbt_project.yml").write_text("name: x\n")
    project = tmp_path / "mf-project"
    project.mkdir()
    (project / "models").mkdir()
    with pytest.raises(dbt_exec.DbtExecError, match="models"):
        dbt_exec.prepare_mf_project(source, project)


DIRECT_CALL = re.compile(
    r"dbt-venv/bin/(dbt|mf)\b|\$\{ODP_(DBT|MF)_BIN|(^|[\s;&|(])mf\s+(query|validate-configs|list)\b"
)


@pytest.mark.parametrize(
    "line",
    [
        "/opt/dbt-venv/bin/dbt build",
        "/opt/dbt-venv/bin/mf query --metrics x",
        '"${ODP_MF_BIN}" query',
        "mf validate-configs",
        "cd dbt && mf query --metrics x",
    ],
)
def test_direct_client_calls_are_recognised(line: str) -> None:
    assert DIRECT_CALL.search(line)


def test_check_scripts_call_dbt_through_dbt_exec() -> None:
    offenders = [
        f"{path.relative_to(REPO)}:{number}"
        for path in sorted(
            [
                *(REPO / "scripts").glob("*.sh"),
                *(REPO / "tests" / "integration").rglob("*.py"),
            ]
        )
        for number, line in enumerate(path.read_text().splitlines(), 1)
        if DIRECT_CALL.search(line) and not line.lstrip().startswith("#")
    ]
    assert offenders == []

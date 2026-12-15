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


def test_check_scripts_call_dbt_through_dbt_exec() -> None:
    direct = re.compile(r"dbt-venv/bin/dbt|\$\{ODP_DBT_BIN")
    offenders = [
        f"{path.name}:{number}"
        for path in sorted((REPO / "scripts").glob("*.sh"))
        for number, line in enumerate(path.read_text().splitlines(), 1)
        if direct.search(line) and not line.lstrip().startswith("#")
    ]
    assert offenders == []

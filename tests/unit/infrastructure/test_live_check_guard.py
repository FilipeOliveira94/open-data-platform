"""No live check starts while the BioGuardia Gold history runs (ODP-187)."""

from __future__ import annotations

import os
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[3]
HISTORY = "odp-bioguardia-history"
REFUSAL = "live check: the BioGuardia history is running"


def _source(
    tmp_path: Path, inspect: str, project: str = "", file_project: str = ""
) -> subprocess.CompletedProcess[str]:
    """Source the shared helpers against a docker that answers ``inspect``."""
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    docker = bin_dir / "docker"
    docker.write_text(
        '#!/usr/bin/env bash\n[[ "$1 $2" == "container inspect" ]] || exit 2\n'
        '[[ "${@: -1}" == odp-postgres && -n "${FAKE_INSPECT}" ]] || exit 1\n'
        'echo "${FAKE_INSPECT}"\n',
        encoding="utf-8",
    )
    docker.chmod(0o755)
    env_file = tmp_path / "env"
    env_file.write_text(
        f"COMPOSE_PROJECT_NAME={file_project}\n" if file_project else "",
        encoding="utf-8",
    )
    return subprocess.run(
        ["bash", "-c", "set -euo pipefail; . scripts/lib/live_check.sh; echo started"],
        cwd=ROOT,
        env={
            **os.environ,
            "PATH": f"{bin_dir}:{os.environ['PATH']}",
            "FAKE_INSPECT": inspect,
            "COMPOSE_PROJECT_NAME": project,
            "ENV_FILE": str(env_file),
            "OUT": str(tmp_path),
        },
        capture_output=True,
        text=True,
        check=False,
    )


@pytest.mark.parametrize(
    ("inspect", "project", "file_project"),
    [
        (f"{HISTORY} true", "", ""),
        (f"{HISTORY} true", "another-checkout", ""),
        ("", HISTORY, ""),
        ("", "", HISTORY),
    ],
    ids=["running", "running-other-project", "caller-project", "env-file-project"],
)
def test_the_history_stops_a_live_check(
    tmp_path: Path, inspect: str, project: str, file_project: str
) -> None:
    result = _source(tmp_path, inspect, project, file_project)
    assert result.returncode == 1
    assert REFUSAL in result.stderr
    assert "started" not in result.stdout


@pytest.mark.parametrize(
    "inspect",
    ["", f"{HISTORY} false", "another-checkout true"],
    ids=["no-container", "history-stopped", "another-stack"],
)
def test_a_live_check_starts_without_the_history(tmp_path: Path, inspect: str) -> None:
    result = _source(tmp_path, inspect, "another-checkout")
    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == "started"

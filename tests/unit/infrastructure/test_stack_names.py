"""scripts/stack_names.sh frees the fixed container names, against a fake docker."""

from __future__ import annotations

import os
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
SCRIPT = ROOT / "scripts" / "stack_names.sh"

_FAKE_DOCKER = """#!/usr/bin/env bash
set -euo pipefail
case "$1" in
  compose) echo "name: mine"; echo "services:" ;;
  container)
    [[ "$2" == inspect ]] || exit 2
    name="${@: -1}"
    line="$(grep "^${name} " "${FAKE_STATE}" || true)"
    [[ -n "${line}" ]] || exit 1
    echo "${line#* }" ;;
  rm) echo "$2" >> "${FAKE_RM_LOG}" ;;
  *) exit 2 ;;
esac
"""


def _run(
    tmp_path: Path, state: str
) -> tuple[subprocess.CompletedProcess[str], list[str]]:
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    docker = bin_dir / "docker"
    docker.write_text(_FAKE_DOCKER, encoding="utf-8")
    docker.chmod(0o755)
    (tmp_path / "state").write_text(state, encoding="utf-8")
    rm_log = tmp_path / "rm.log"
    env = {
        **os.environ,
        "PATH": f"{bin_dir}:{os.environ['PATH']}",
        "FAKE_STATE": str(tmp_path / "state"),
        "FAKE_RM_LOG": str(rm_log),
    }
    result = subprocess.run(
        ["bash", str(SCRIPT)], env=env, capture_output=True, text=True, check=False
    )
    removed = rm_log.read_text(encoding="utf-8").split() if rm_log.exists() else []
    return result, removed


def test_removes_stopped_containers_of_another_project(tmp_path: Path) -> None:
    result, removed = _run(
        tmp_path,
        "odp-postgres other false\nodp-minio mine true\nodp-kafka third false\n",
    )
    assert result.returncode == 0, result.stderr
    assert removed == ["odp-postgres", "odp-kafka"]
    assert "volumes kept" in result.stdout


def test_keeps_a_container_made_outside_compose(tmp_path: Path) -> None:
    result, removed = _run(tmp_path, "odp-postgres  false\n")
    assert result.returncode == 1
    assert "outside Compose" in result.stderr
    assert removed == []


def test_stops_on_a_running_container_and_names_its_project(tmp_path: Path) -> None:
    result, removed = _run(tmp_path, "odp-postgres other false\nodp-minio other true\n")
    assert result.returncode == 1
    assert "odp-minio runs in Compose project 'other'" in result.stderr
    assert removed == ["odp-postgres"]


def test_leaves_this_projects_containers_alone(tmp_path: Path) -> None:
    result, removed = _run(tmp_path, "odp-postgres mine false\nodp-minio mine true\n")
    assert result.returncode == 0, result.stderr
    assert removed == []

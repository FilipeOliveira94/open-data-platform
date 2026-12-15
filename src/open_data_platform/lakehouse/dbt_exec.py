"""Run dbt or MetricFlow by hand with the Trino password the profile needs.

``dbt/profiles.yml`` reads the password from ``DBT_ENV_SECRET_TRINO_PASSWORD``
(ODP-141). The medallion steps set it through :func:`medallion_build.dbt_env`;
check scripts that call dbt with their own selection use this module instead:

    python -m open_data_platform.lakehouse.dbt_exec build --select ...
    python -m open_data_platform.lakehouse.dbt_exec --mf query --metrics ...

``--mf`` runs the MetricFlow CLI (ODP-140), a Trino client like dbt. ``mf``
reads the semantic manifest only from ``<project>/target/``, and the
repository's ``dbt/`` is mounted read-only, so ``--mf`` links the project into
the work volume (:func:`prepare_mf_project`), runs ``dbt parse`` there and
then starts ``mf`` in it.

The password is read from ``ODP_TRINO_PASSWORD_FILE`` into the child's
environment only. It never reaches argv, and an error names the variable, not
the value.
"""

from __future__ import annotations

import os
import subprocess
import sys
from collections.abc import Callable, Mapping, Sequence
from pathlib import Path

from open_data_platform.lakehouse.medallion_build import (
    DEFAULT_DBT_BIN,
    DEFAULT_REPO,
    MedallionBuildError,
    dbt_env,
)

Exec = Callable[[str, list[str], Mapping[str, str]], object]
Run = Callable[[list[str], Mapping[str, str]], int]

MF_FLAG = "--mf"
DEFAULT_MF_BIN = "/opt/dbt-venv/bin/mf"
DEFAULT_WORK_ROOT = "/opt/odp/work"
MF_PROJECT = "mf-project"
# Written by dbt in the project folder; never linked from the repository.
_GENERATED = frozenset({"target", "logs", "dbt_packages", ".user.yml"})


class DbtExecError(RuntimeError):
    """The MetricFlow project could not be prepared."""


def _run(argv: list[str], env: Mapping[str, str]) -> int:
    return subprocess.run(argv, env=dict(env), check=False).returncode


def main(
    argv: Sequence[str] | None = None,
    env: Mapping[str, str] | None = None,
    execve: Exec = os.execve,
    run: Run = _run,
) -> int:
    args = list(sys.argv[1:] if argv is None else argv)
    source = os.environ if env is None else env
    if not source.get("ODP_TRINO_PASSWORD_FILE", "").strip():
        print("dbt_exec: ODP_TRINO_PASSWORD_FILE is not set", file=sys.stderr)
        return 2
    try:
        child = dbt_env(source)
    except MedallionBuildError as exc:
        print(f"dbt_exec: {exc}", file=sys.stderr)
        return 2
    dbt = child.get("ODP_DBT_BIN", DEFAULT_DBT_BIN)
    if args[:1] != [MF_FLAG]:
        execve(dbt, [dbt, *args], child)
        return 0
    repo = child.get("ODP_REPO", DEFAULT_REPO)
    work = child.get("ODP_WORK_ROOT", DEFAULT_WORK_ROOT)
    try:
        project = prepare_mf_project(Path(repo) / "dbt", Path(work) / MF_PROJECT)
    except DbtExecError as exc:
        print(f"dbt_exec: {exc}", file=sys.stderr)
        return 2
    child = mf_env(child, project)
    status = run(
        [
            dbt,
            "parse",
            "--quiet",
            "--project-dir",
            str(project),
            "--profiles-dir",
            str(project),
        ],
        child,
    )
    if status != 0:
        print(f"dbt_exec: dbt parse exited {status}; mf not started", file=sys.stderr)
        return status
    mf = child.get("ODP_MF_BIN", DEFAULT_MF_BIN)
    execve(mf, [mf, *args[1:]], child)
    return 0


def prepare_mf_project(source: Path, project: Path) -> Path:
    """Link every entry of the dbt project ``source`` into ``project``.

    Idempotent: a link that points elsewhere is replaced, a link whose source
    is gone is removed, and dbt's own output folders stay real folders. A
    file that is not a link where a link belongs stops the run, so nothing
    the repository does not hold is ever read.
    """
    if not (source / "dbt_project.yml").is_file():
        msg = f"no dbt_project.yml in {source}"
        raise DbtExecError(msg)
    project.mkdir(parents=True, exist_ok=True)
    wanted = {e.name: e for e in source.iterdir() if e.name not in _GENERATED}
    for link in project.iterdir():
        if link.name in _GENERATED:
            continue
        if not link.is_symlink():
            msg = f"{link.name} in {project} is not a link"
            raise DbtExecError(msg)
        if link.name not in wanted or Path(os.readlink(link)) != wanted[link.name]:
            link.unlink()
    for name, entry in wanted.items():
        link = project / name
        if not link.is_symlink():
            link.symlink_to(entry)
    return project


def mf_env(env: Mapping[str, str], project: Path) -> dict[str, str]:
    """``mf`` takes no ``--project-dir``: it reads these two variables."""
    return {**env, "DBT_PROJECT_DIR": str(project), "DBT_PROFILES_DIR": str(project)}


if __name__ == "__main__":
    raise SystemExit(main())

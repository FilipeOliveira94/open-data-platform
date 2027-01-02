"""Commands inside the running services of this checkout's Compose project."""

from __future__ import annotations

import re
import subprocess
from collections.abc import Callable

Runner = Callable[..., "subprocess.CompletedProcess[str]"]

# What a tool printed can hold a secret or a row, so an error shows only these:
# the step our own script named, and PostgreSQL's five-character error code.
_STEP = re.compile(r"^at ([a-z ]{1,40})$", flags=re.MULTILINE)
_SQLSTATE = re.compile(r"^(?:psql:.*?)?(?:ERROR|FATAL): +([0-9A-Z]{5})$", re.MULTILINE)


class OncallAccessError(Exception):
    """An account could not be made or removed. Never carries a value."""


class AccountStaysError(OncallAccessError):
    """The account works with its new password; what it may read is wrong."""


class Compose:
    def __init__(self, run: Runner = subprocess.run) -> None:
        self._run = run

    def running(self) -> set[str]:
        """Names of the services that run now."""
        done = self._call(["ps", "--services", "--status", "running"], "")
        if done.returncode != 0:
            msg = "docker compose ps failed; is Docker running?"
            raise OncallAccessError(msg)
        return set(done.stdout.split())

    def bash(self, service: str, script: str, *args: str, text: str) -> str:
        """Run ``script`` in the container with ``text`` as its standard input."""
        command = ["exec", "-T", service, "bash", "-c", script, "bash", *args]
        done = self._call(command, text)
        if done.returncode != 0:
            details = [f"status {done.returncode}"]
            details += [f"at: {step}" for step in _STEP.findall(done.stdout)[-1:]]
            details += [f"SQLSTATE {code}" for code in _SQLSTATE.findall(done.stderr)]
            msg = f"{service}: the command failed ({', '.join(details)})"
            raise OncallAccessError(msg)
        return done.stdout

    def run_once(self, service: str) -> None:
        """Run a service that ends by itself, in a container that is then gone."""
        done = self._call(["run", "--rm", "--no-deps", "-T", service], "")
        if done.returncode != 0:
            msg = f"{service}: the command failed (status {done.returncode})"
            raise OncallAccessError(msg)

    def _call(self, args: list[str], text: str) -> subprocess.CompletedProcess[str]:
        return self._run(
            ["docker", "compose", *args],
            input=text,
            capture_output=True,
            text=True,
            check=False,
        )

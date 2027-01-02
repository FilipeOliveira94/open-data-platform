"""The Trino user: ``SELECT`` on eight finding tables (ODP-252).

``docker/trino/rules.json`` names the tables. The password is one more entry of
the folder that ``trino_auth`` keeps for every Trino user, and the service
``trino-auth-init`` copies that folder into the volume Trino reads. So the file
comes first here, and the running Trino second.
"""

from __future__ import annotations

import tempfile
import time
from collections.abc import Mapping
from pathlib import Path

from open_data_platform import trino_auth
from open_data_platform.lakehouse.medallion_build import (
    MedallionBuildError,
    TrinoQueryError,
    trino_scalar,
)
from open_data_platform.oncall_access.compose import (
    AccountStaysError,
    Compose,
    OncallAccessError,
)

SERVICE = "trino"
USER = trino_auth.ONCALL_USER
RULES = Path(__file__).resolve().parents[3] / "docker/trino/rules.json"
RECREATE = "docker compose --profile lakehouse up -d --no-deps --force-recreate trino"
_TRIES = 30  # Seconds. Trino reads a changed password file within five.


def setup(compose: Compose, env: Mapping[str, str], *, rotate: bool) -> list[str]:
    """Make or repair the user; return what to tell the operator."""
    lines = _password(compose, env, rotate=rotate)
    # The file is mounted on its own: after a `git pull` the container still has
    # the old one, and it has no rule for this user or lacks a table.
    mounted = compose.bash(SERVICE, "cat /etc/trino/rules.json", text="")
    if mounted != RULES.read_text(encoding="utf-8"):
        msg = f"trino: it runs with other rules than this checkout; run {RECREATE}"
        raise AccountStaysError(msg)
    return [*lines, f"trino: {USER} reads the tables that {RULES.name} names"]


def remove(compose: Compose, env: Mapping[str, str]) -> None:
    """Leave nobody with a working password. The user itself is in the repository."""
    _password(compose, env, rotate=True)
    trino_auth.password_path(trino_auth.secrets_dir(env), USER).unlink()


def _password(compose: Compose, env: Mapping[str, str], *, rotate: bool) -> list[str]:
    root = trino_auth.secrets_dir(env)
    path = trino_auth.password_path(root, USER)
    # `trino_auth.setup` would make these, and the running Trino has others.
    server = root / trino_auth.SERVER
    needed = [server / n for n in ("shared-secret", "trino.pem", "trino-cert.pem")]
    others = [user for user in trino_auth.USERS if user != USER]
    needed += [trino_auth.password_path(root, user) for user in others]
    for file in needed:
        if not file.is_file() or not file.read_bytes().strip():
            msg = f"trino: {file} is missing or empty; is ODP_TRINO_SECRETS_DIR right?"
            raise OncallAccessError(msg)
    old = path.read_text(encoding="ascii") if rotate and path.exists() else ""
    try:
        changes = trino_auth.setup(root, rotate=[USER] if rotate else [])
    except trino_auth.TrinoAuthError as exc:
        msg = f"trino: {exc}"
        raise OncallAccessError(msg) from None
    try:
        compose.run_once("trino-auth-init")
        _wait(env, path, works=True)
        if old:
            with tempfile.TemporaryDirectory() as folder:  # Mode 700.
                before = Path(folder) / "password"
                trino_auth.write_private(before, old.encode("ascii"))
                _wait(env, before, works=False)
    except OncallAccessError as exc:
        if not rotate:
            raise
        msg = f"{exc}. The running Trino may still accept the old password"
        raise OncallAccessError(msg) from None
    return [f"trino: wrote {change} in {root}" for change in changes]


def _wait(env: Mapping[str, str], password_file: Path, *, works: bool) -> None:
    """Log in as the agent does, until the password works or is refused."""
    cert = trino_auth.secrets_dir(env) / USER / "trino-cert.pem"
    client = {
        "ODP_TRINO_HOST": "localhost",
        "ODP_TRINO_PORT": env.get("ODP_TRINO_HTTPS_HOST_PORT", "").strip() or "8443",
        "ODP_TRINO_USER": USER,
        "ODP_TRINO_PASSWORD_FILE": str(password_file),
        "ODP_TRINO_CA_FILE": str(cert),
        "ODP_TRINO_QUERY_TIMEOUT": "30",
    }
    for _ in range(_TRIES):
        try:
            trino_scalar("SELECT 1", client)
            accepted = True
        except TrinoQueryError:
            accepted = True  # Trino ran the query, so it took the password.
        except MedallionBuildError as exc:
            if exc.failure_type != "trino_login":
                msg = f"trino: the login could not be tried ({exc.failure_type})"
                raise OncallAccessError(msg) from None
            accepted = False
        if accepted is works:
            return
        time.sleep(1)
    state = "still refuses the new" if works else "still accepts the old"
    msg = f"trino: it {state} password after {_TRIES} seconds"
    raise OncallAccessError(msg)

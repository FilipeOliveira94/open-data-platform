"""The Airflow user: the standard Viewer role (ODP-252).

The user store belongs to the FAB provider, whose own commands take a password
as an argument, so a short script uses the store directly. It runs in the API
server's container and reads the password from standard input.

A login token is not tied to the password, and it can be renewed, so a rotation
deletes the user and makes another one.
"""

from __future__ import annotations

import json
from collections.abc import Mapping

from open_data_platform.oncall_access.compose import (
    AccountStaysError,
    Compose,
    OncallAccessError,
)

SERVICE = "airflow-apiserver"
USER = "pipeline-oncall-agent"
ROLE = "Viewer"

# What Viewer has in the installed provider (3.10.2). The edits are of its own
# password and profile.
RIGHTS = {
    "can_read": (
        "DAGs, DAG Dependencies, DAG Code, DAG Runs, DAG Versions, DAG Warnings, "
        "Assets, Asset Aliases, Backfills, Cluster Activity, Pools, ImportError, Jobs, "
        "My Password, My Profile, SLA Misses, Task Instances, Task Logs, XComs, "
        "HITL Detail, Website"
    ),
    "can_edit": "My Password, My Profile",
    "menu_access": (
        "Browse, DAGs, DAG Dependencies, DAG Runs, Assets, Cluster Activity, "
        "Documentation, Docs, Jobs, SLA Misses, Task Instances"
    ),
}

# The API server keeps the user of a token in memory for `cache_ttl` seconds. The
# wait ends once no token of a deleted user can work, one renewed meanwhile too.
SCRIPT = """
import json, sys, time
from airflow.providers.common.compat.sdk import conf
from airflow.providers.fab.auth_manager.cli_commands.utils import (
    get_application_builder,
)

task, name, role_name = sys.argv[1:]
password = sys.stdin.readline().strip()

def find(sm):
    return next((u for u in sm.get_all_users() if u.username.lower() == name), None)

print("at start", flush=True)
with get_application_builder() as builder:
    sm = builder.sm
    print("at role", flush=True)
    role = sm.find_role(role_name)
    if role is None:
        sys.exit(1)
    print("at user", flush=True)
    user = find(sm)
    if user is not None and task != "repair":
        user.roles, user.groups = [], []
        sm.session.delete(user)
        sm.session.commit()
        user = None
    if task != "remove" and user is None:
        sm.add_user(name, "Pipeline", "On-call", f"{name}@localhost", role, password)
    elif user is not None:
        user.roles, user.groups, user.active = [role], [], True
        if not sm.reset_password(user.id, password):
            sys.exit(1)
    print("at check", flush=True)
    sm.session.expire_all()
    user = find(sm)
    if task != "repair":
        time.sleep(conf.getint("fab", "cache_ttl", fallback=30) + 1)
    print(json.dumps(user and {
        "active": user.active,
        "groups": len(user.groups),
        "roles": [r.name for r in user.roles],
        "rights": [[p.action.name, p.resource.name] for p in role.permissions],
    }))
"""


def _run(compose: Compose, task: str, password: str = "") -> object:
    command = 'exec python -c "$@"'
    text = f"{password}\n"
    output = compose.bash(SERVICE, command, SCRIPT, task, USER, ROLE, text=text)
    try:
        return json.loads(output.splitlines()[-1])
    except (ValueError, IndexError):
        msg = "airflow: the answer about the user has an unknown form"
        raise OncallAccessError(msg) from None


def _refuse_the_admin(env: Mapping[str, str]) -> None:
    if env.get("AIRFLOW_ADMIN_USER", "").strip().lower() == USER:
        msg = f"airflow: AIRFLOW_ADMIN_USER is {USER}, the name of the read-only user"
        raise OncallAccessError(msg)


def setup(
    compose: Compose, env: Mapping[str, str], password: str, *, rotate: bool
) -> list[str]:
    """Make or repair the user; return what to tell the operator."""
    _refuse_the_admin(env)
    user = _run(compose, "rotate" if rotate else "repair", password)
    account = {"active": True, "groups": 0, "roles": [ROLE]}
    if not isinstance(user, dict) or not account.items() <= user.items():
        msg = f"airflow: {USER} is not an active user with only the role {ROLE}"
        raise OncallAccessError(msg)
    planned = {
        (action, name) for action in RIGHTS for name in RIGHTS[action].split(", ")
    }
    more = sorted({(action, name) for action, name in user["rights"]} - planned)
    if more:
        found = ", ".join(f"{action} on {name}" for action, name in more)
        msg = f"airflow: the role {ROLE} has more rights than planned: {found}"
        raise AccountStaysError(msg)
    return [f"airflow: {USER} has the role {ROLE}"]


def remove(compose: Compose, env: Mapping[str, str]) -> None:
    _refuse_the_admin(env)
    if _run(compose, "remove") is not None:
        msg = f"airflow: {USER} is still there"
        raise OncallAccessError(msg)

"""``make oncall-access``: make, repair, rotate or remove the accounts."""

from __future__ import annotations

import argparse
import os
import secrets
import subprocess
import sys
from collections.abc import Mapping, Sequence
from pathlib import Path

from open_data_platform import trino_auth
from open_data_platform.oncall_access import airflow, minio, postgres, trino
from open_data_platform.oncall_access.compose import (
    AccountStaysError,
    Compose,
    OncallAccessError,
    Runner,
)

SERVICES = {"minio": minio, "postgres": postgres, "trino": trino, "airflow": airflow}
DEFAULT_SECRETS_DIR = "~/.config/odp/oncall"


def secrets_dir(env: Mapping[str, str]) -> Path:
    value = env.get("ODP_ONCALL_SECRETS_DIR", "").strip() or DEFAULT_SECRETS_DIR
    return Path(value).expanduser()


def password_path(root: Path, service: str) -> Path:
    return root / f"{service}.password"


def _setup(
    compose: Compose, env: Mapping[str, str], root: Path, name: str, *, rotate: bool
) -> list[str]:
    if name == "trino":  # Its password is in the folder of `trino_auth`.
        return trino.setup(compose, env, rotate=rotate)
    path = password_path(root, name)
    stored = path.read_text(encoding="ascii").strip() if path.exists() else ""
    password = stored if stored and not rotate else secrets.token_urlsafe(32)
    stays = None
    try:
        lines = SERVICES[name].setup(compose, env, password, rotate=rotate)
    except AccountStaysError as exc:
        lines, stays = [], exc
    # Written only once the service has it. After a failure, the next run sets
    # the service back to the password in the file.
    if password != stored:
        trino_auth.write_private(path, f"{password}\n".encode("ascii"))
        lines.append(f"{name}: wrote a new password to {path}")
    path.chmod(0o600)
    if stays is not None:
        raise stays
    return lines


def _remove(
    compose: Compose, env: Mapping[str, str], root: Path, name: str
) -> list[str]:
    SERVICES[name].remove(compose, env)
    if name == "trino":
        again = "`make trino-auth` makes it again while the user is in the repository"
        return [f"trino: ended the password and removed its file; {again}"]
    password_path(root, name).unlink(missing_ok=True)
    return [f"{name}: removed the account and its password file"]


def main(
    argv: Sequence[str] | None = None,
    *,
    env: Mapping[str, str] = os.environ,
    run: Runner = subprocess.run,
) -> int:
    parser = argparse.ArgumentParser(
        prog="python -m open_data_platform.oncall_access",
        description="Without an option: make or repair every account.",
    )
    only = parser.add_mutually_exclusive_group()
    for option, text in (
        ("--rotate", "give this account a new password (repeatable)"),
        ("--remove", "remove this account (repeatable)"),
    ):
        only.add_argument(
            option, action="append", default=[], choices=SERVICES, help=text
        )
    args = parser.parse_args(argv)
    root, compose = secrets_dir(env), Compose(run)
    failed = False
    try:
        trino_auth.ensure_private_dir(root)
        running = compose.running()
    except (OncallAccessError, trino_auth.TrinoAuthError) as exc:
        print(f"oncall-access: {exc}", file=sys.stderr)
        return 1
    for name in args.rotate or args.remove or SERVICES:
        try:
            service = SERVICES[name].SERVICE
            if service not in running:
                msg = f"{service} is not running; start the stack, then run this again"
                raise OncallAccessError(msg)
            if args.remove:
                lines = _remove(compose, env, root, name)
            else:
                lines = _setup(compose, env, root, name, rotate=bool(args.rotate))
        except OncallAccessError as exc:
            failed = True
            print(f"oncall-access: {exc}", file=sys.stderr)
            if isinstance(exc, AccountStaysError):
                stays = f"the {name} account stays and its password is saved"
                print(f"oncall-access: {stays}", file=sys.stderr)
            elif args.rotate:  # A plain run would bring back the old password.
                again = f"run --rotate {name} again to end the old password"
                print(f"oncall-access: {again}", file=sys.stderr)
            if args.remove:
                again = f"run --remove {name} again; the account may still work"
                print(f"oncall-access: {again}", file=sys.stderr)
            continue
        for line in lines:
            print(f"oncall-access: {line}")
    if args.rotate or args.remove:
        print("oncall-access: other stacks with this account keep it as it was")
    return int(failed)

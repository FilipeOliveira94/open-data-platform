"""Trino authentication secrets and client helpers (ODP-141).

Every Trino client authenticates over HTTPS with a password (ADR-0030). The
secrets live outside the repository, in ``ODP_TRINO_SECRETS_DIR`` (default
``~/.config/odp/trino``), directories mode 700 and secret files mode 600::

    server/                    copied into the Trino container only
      password.db              PBKDF2 entries of every user
      shared-secret            internal-communication.shared-secret
      trino.pem                TLS private key and certificate
      trino-cert.pem           certificate, for the in-container CLI
      odp.password             odp password, for the in-container CLI
    odp/                       copied into the runtime containers (dbt, checks)
      odp.password
      trino-cert.pem
    governed-metrics-mcp/      never mounted: the host MCP client reads it
      password
      trino-cert.pem
    pipeline-oncall-agent/     never mounted: the host agent reads it (ODP-252)
      password
      trino-cert.pem

``python -m open_data_platform.trino_auth setup`` (``make trino-auth``) creates
the missing files and leaves existing ones alone; ``--rotate NAME`` replaces one
secret. It prints names and paths only, never a value.
"""

from __future__ import annotations

import argparse
import base64
import hashlib
import hmac
import os
import secrets
import ssl
import subprocess
import sys
import tempfile
from collections.abc import Callable, Mapping, Sequence
from pathlib import Path

ADMIN_USER = "odp"
MCP_USER = "governed-metrics-mcp"
ONCALL_USER = "pipeline-oncall-agent"
USERS = (ADMIN_USER, MCP_USER, ONCALL_USER)
ROTATABLE = (*USERS, "shared-secret", "tls")

DEFAULT_SECRETS_DIR = "~/.config/odp/trino"
# Trino's file authenticator checks PBKDF2 entries with PBKDF2WithHmacSHA1
# (its documented example verifies only with SHA-1); the hash length is free.
PBKDF2_DIGEST = "sha1"
PBKDF2_ITERATIONS = 100_000
SALT_BYTES = 16
HASH_BYTES = 64
CERT_DAYS = 825
# Names the certificate is valid for: the Compose service and the host port.
CERT_SAN = "DNS:trino,DNS:localhost,IP:127.0.0.1"

SERVER = "server"
ADMIN_CLIENT = "odp"
MCP_CLIENT = MCP_USER
CLIENTS = (ADMIN_CLIENT, MCP_CLIENT, ONCALL_USER)

Runner = Callable[..., subprocess.CompletedProcess[bytes]]


class TrinoAuthError(Exception):
    """A secret is missing, unreadable, or not private; never carries a value."""


def secrets_dir(env: Mapping[str, str]) -> Path:
    """``ODP_TRINO_SECRETS_DIR`` or the default, with ``~`` expanded."""
    value = env.get("ODP_TRINO_SECRETS_DIR", "").strip() or DEFAULT_SECRETS_DIR
    return Path(value).expanduser()


def password_path(root: Path, user: str) -> Path:
    """The plaintext password file a client of ``user`` reads."""
    if user == ADMIN_USER:
        return root / ADMIN_CLIENT / "odp.password"
    if user in (MCP_USER, ONCALL_USER):
        return root / user / "password"
    msg = f"unknown Trino user {user!r}"
    raise TrinoAuthError(msg)


def pbkdf2_entry(
    user: str,
    password: str,
    *,
    salt: bytes | None = None,
    iterations: int = PBKDF2_ITERATIONS,
) -> str:
    """One Trino password-file line: ``user:iterations:salt-hex:hash-hex``."""
    salt = secrets.token_bytes(SALT_BYTES) if salt is None else salt
    digest = hashlib.pbkdf2_hmac(
        PBKDF2_DIGEST, password.encode("utf-8"), salt, iterations, HASH_BYTES
    )
    return f"{user}:{iterations}:{salt.hex()}:{digest.hex()}"


def verify_entry(entry: str, password: str) -> bool:
    """Whether a password-file line matches ``password``."""
    try:
        _user, iterations, salt, digest = entry.strip().split(":")
        expected = bytes.fromhex(digest)
        actual = hashlib.pbkdf2_hmac(
            PBKDF2_DIGEST,
            password.encode("utf-8"),
            bytes.fromhex(salt),
            int(iterations),
            len(expected),
        )
    except ValueError:
        return False
    return hmac.compare_digest(actual, expected)


def ensure_private_dir(path: Path) -> None:
    path.mkdir(mode=0o700, parents=True, exist_ok=True)
    info = path.stat()
    if info.st_uid != os.getuid():
        msg = f"{path} belongs to another user"
        raise TrinoAuthError(msg)
    if info.st_mode & 0o077:
        msg = f"{path} is open to group or others; run chmod 700 on it"
        raise TrinoAuthError(msg)


def write_private(path: Path, data: bytes, mode: int = 0o600) -> None:
    """Write ``data`` atomically; the file never exists with a wider mode."""
    fd, tmp = tempfile.mkstemp(dir=path.parent, prefix=f".{path.name}.")
    try:
        os.fchmod(fd, mode)
        with os.fdopen(fd, "wb") as handle:
            handle.write(data)
        os.replace(tmp, path)
    except BaseException:
        Path(tmp).unlink(missing_ok=True)
        raise


def _read(path: Path) -> bytes | None:
    try:
        return path.read_bytes()
    except FileNotFoundError:
        return None


def _sync(path: Path, data: bytes, mode: int) -> bool:
    """Make ``path`` hold ``data`` with ``mode``; return whether it changed."""
    if _read(path) == data and (path.stat().st_mode & 0o777) == mode:
        return False
    write_private(path, data, mode)
    return True


def openssl_command(key: Path, cert: Path) -> list[str]:
    """Self-signed EC certificate; the key is unencrypted, so no secret in argv."""
    return [
        "openssl",
        "req",
        "-x509",
        "-newkey",
        "ec",
        "-pkeyopt",
        "ec_paramgen_curve:prime256v1",
        "-noenc",
        "-keyout",
        str(key),
        "-out",
        str(cert),
        "-days",
        str(CERT_DAYS),
        "-subj",
        "/CN=trino",
        "-addext",
        f"subjectAltName={CERT_SAN}",
        "-addext",
        "basicConstraints=critical,CA:TRUE",
        "-addext",
        "keyUsage=critical,digitalSignature,keyCertSign",
        "-addext",
        "extendedKeyUsage=serverAuth",
    ]


def _new_tls(server: Path, run: Runner) -> tuple[bytes, bytes]:
    """Generate a key pair in a private temp dir; return (key, cert) PEM."""
    with tempfile.TemporaryDirectory(dir=server, prefix=".tls.") as tmp:
        key, cert = Path(tmp) / "key.pem", Path(tmp) / "cert.pem"
        old_umask = os.umask(0o077)
        try:
            done = run(openssl_command(key, cert), capture_output=True, check=False)
        finally:
            os.umask(old_umask)
        if done.returncode != 0:
            # No passphrase is involved, so openssl's own message holds no secret.
            detail = (done.stderr or b"").decode(errors="replace").strip()
            last = detail.splitlines()[-1][:200] if detail else ""
            msg = f"openssl exited with status {done.returncode}"
            if last:
                msg += f": {last}"
            raise TrinoAuthError(msg)
        return key.read_bytes(), cert.read_bytes()


def _password_db(root: Path, passwords: Mapping[str, str]) -> tuple[bytes, bool]:
    """The current password.db if every entry still matches, else a new one."""
    current = _read(root / SERVER / "password.db")
    if current is not None:
        entries = dict(
            (line.split(":", 1)[0], line)
            for line in current.decode("utf-8").splitlines()
            if line.strip()
        )
        if set(entries) == set(passwords) and all(
            verify_entry(entries[user], value) for user, value in passwords.items()
        ):
            return current, False
    lines = [pbkdf2_entry(user, passwords[user]) for user in USERS]
    return ("\n".join(lines) + "\n").encode("utf-8"), True


def setup(
    root: Path, *, rotate: Sequence[str] = (), run: Runner = subprocess.run
) -> list[str]:
    """Create missing secrets under ``root``; return what changed, by name."""
    unknown = sorted(set(rotate) - set(ROTATABLE))
    if unknown:
        msg = f"cannot rotate {', '.join(unknown)}; choose from {', '.join(ROTATABLE)}"
        raise TrinoAuthError(msg)
    changes: list[str] = []
    for directory in (root, root / SERVER, *(root / client for client in CLIENTS)):
        ensure_private_dir(directory)
    server = root / SERVER

    passwords: dict[str, str] = {}
    for user in USERS:
        path = password_path(root, user)
        stored = _read(path)
        if stored is None or not stored.strip() or user in rotate:
            write_private(path, (secrets.token_urlsafe(32) + "\n").encode("ascii"))
            changes.append(f"password of {user}")
        path.chmod(0o600)
        passwords[user] = path.read_text(encoding="ascii").strip()

    shared = server / "shared-secret"
    stored = _read(shared)
    if stored is None or not stored.strip() or "shared-secret" in rotate:
        write_private(shared, (secrets.token_urlsafe(48) + "\n").encode("ascii"))
        changes.append("shared-secret")
    shared.chmod(0o600)

    keystore = server / "trino.pem"
    cert_path = server / "trino-cert.pem"
    if _read(keystore) is None or _read(cert_path) is None or "tls" in rotate:
        key, cert = _new_tls(server, run)
        write_private(keystore, key + cert)
        write_private(cert_path, cert, 0o644)
        changes.append("TLS key and certificate")
    keystore.chmod(0o600)
    cert = cert_path.read_bytes()
    for client in CLIENTS:
        if _sync(root / client / "trino-cert.pem", cert, 0o644):
            changes.append(f"certificate copy for {client}")

    admin = password_path(root, ADMIN_USER).read_bytes()
    if _sync(server / "odp.password", admin, 0o600):
        changes.append("odp password copy for the Trino CLI")

    database, rebuilt = _password_db(root, passwords)
    if rebuilt:
        write_private(server / "password.db", database)
        changes.append("password.db")
    (server / "password.db").chmod(0o600)
    return changes


def read_password(env: Mapping[str, str]) -> str:
    """The password in ``ODP_TRINO_PASSWORD_FILE``; errors name the variable only."""
    path = env.get("ODP_TRINO_PASSWORD_FILE", "").strip()
    if not path:
        msg = "ODP_TRINO_PASSWORD_FILE is not set"
        raise TrinoAuthError(msg)
    try:
        value = Path(path).read_text(encoding="utf-8").strip()
    except OSError as exc:
        msg = f"cannot read ODP_TRINO_PASSWORD_FILE: {type(exc).__name__}"
        raise TrinoAuthError(msg) from exc
    if not value:
        msg = "ODP_TRINO_PASSWORD_FILE is empty"
        raise TrinoAuthError(msg)
    return value


def basic_auth(user: str, password: str) -> str:
    """HTTP ``Authorization`` value for Trino password authentication."""
    token = base64.b64encode(f"{user}:{password}".encode()).decode("ascii")
    return f"Basic {token}"


def ssl_context(env: Mapping[str, str]) -> ssl.SSLContext:
    """A context that trusts only the certificate in ``ODP_TRINO_CA_FILE``."""
    path = env.get("ODP_TRINO_CA_FILE", "").strip()
    if not path:
        msg = "ODP_TRINO_CA_FILE is not set"
        raise TrinoAuthError(msg)
    try:
        return ssl.create_default_context(cafile=path)
    except (OSError, ssl.SSLError) as exc:
        msg = f"cannot load ODP_TRINO_CA_FILE: {type(exc).__name__}"
        raise TrinoAuthError(msg) from exc


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m open_data_platform.trino_auth")
    commands = parser.add_subparsers(dest="command", required=True)
    make = commands.add_parser("setup", help="create the missing Trino secrets")
    make.add_argument(
        "--rotate",
        action="append",
        default=[],
        choices=ROTATABLE,
        help="replace this secret (repeatable)",
    )
    args = parser.parse_args(argv)
    root = secrets_dir(os.environ)
    try:
        changes = setup(root, rotate=args.rotate)
    except TrinoAuthError as exc:
        print(f"trino-auth: {exc}", file=sys.stderr)
        return 1
    for change in changes:
        print(f"trino-auth: wrote {change}")
    if not changes:
        print("trino-auth: nothing to do")
    print(f"trino-auth: secrets in {root}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

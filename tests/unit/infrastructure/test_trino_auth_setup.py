"""`make trino-auth` writes private secrets and never shows a value (ODP-141)."""

from __future__ import annotations

import stat
import subprocess
from pathlib import Path

import pytest

from open_data_platform import trino_auth
from open_data_platform.trino_auth import TrinoAuthError

FAKE_KEY = (
    b"-----BEGIN PRIVATE KEY-----\nplanted-key-material\n-----END PRIVATE KEY-----\n"
)
FAKE_CERT = b"-----BEGIN CERTIFICATE-----\nplanted-cert\n-----END CERTIFICATE-----\n"


class FakeOpenssl:
    """Records argv and writes a fake key pair where openssl would."""

    def __init__(self) -> None:
        self.argv: list[list[str]] = []

    def __call__(self, argv, **kwargs) -> subprocess.CompletedProcess[bytes]:
        self.argv.append(list(argv))
        key = Path(argv[argv.index("-keyout") + 1])
        cert = Path(argv[argv.index("-out") + 1])
        key.write_bytes(FAKE_KEY)
        cert.write_bytes(FAKE_CERT)
        return subprocess.CompletedProcess(argv, 0, b"", b"")


def _mode(path: Path) -> int:
    return stat.S_IMODE(path.stat().st_mode)


def _snapshot(root: Path) -> dict[str, bytes]:
    return {
        str(path.relative_to(root)): path.read_bytes()
        for path in sorted(root.rglob("*"))
        if path.is_file()
    }


@pytest.fixture
def root(tmp_path: Path) -> Path:
    return tmp_path / "trino"


def test_setup_writes_private_files_and_a_matching_password_db(root: Path) -> None:
    openssl = FakeOpenssl()
    trino_auth.setup(root, run=openssl)
    for directory in (
        root,
        root / "server",
        root / "odp",
        root / "governed-metrics-mcp",
        root / "pipeline-oncall-agent",
    ):
        assert _mode(directory) == 0o700, directory
    for name in (
        "server/password.db",
        "server/shared-secret",
        "server/trino.pem",
        "server/odp.password",
        "odp/odp.password",
        "governed-metrics-mcp/password",
        "pipeline-oncall-agent/password",
    ):
        assert _mode(root / name) == 0o600, name
    for name in ("server/trino-cert.pem", "odp/trino-cert.pem"):
        assert (root / name).read_bytes() == FAKE_CERT
    assert (root / "server/trino.pem").read_bytes() == FAKE_KEY + FAKE_CERT
    # A host client's password is never in a directory that is mounted anywhere.
    mounted = [*(root / "server").iterdir(), *(root / "odp").iterdir()]
    for user in (trino_auth.MCP_USER, trino_auth.ONCALL_USER):
        password = trino_auth.password_path(root, user).read_bytes().strip()
        assert not [p.name for p in mounted if password in p.read_bytes()], user

    entries = (root / "server/password.db").read_text().splitlines()
    assert [line.split(":", 1)[0] for line in entries] == list(trino_auth.USERS)
    for user, line in zip(trino_auth.USERS, entries, strict=True):
        password = trino_auth.password_path(root, user).read_text().strip()
        assert len(password) >= 40
        assert password not in line
        assert trino_auth.verify_entry(line, password)
        assert not trino_auth.verify_entry(line, password + "x")
    assert (root / "server/odp.password").read_bytes() == (
        root / "odp/odp.password"
    ).read_bytes()


def test_no_generated_value_reaches_argv_or_output(
    root: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    openssl = FakeOpenssl()
    monkeypatch.setenv("ODP_TRINO_SECRETS_DIR", str(root))
    monkeypatch.setattr(trino_auth.subprocess, "run", openssl)
    assert trino_auth.main(["setup"]) == 0
    out = capsys.readouterr()
    values = [
        trino_auth.password_path(root, user).read_text().strip()
        for user in trino_auth.USERS
    ] + [(root / "server/shared-secret").read_text().strip()]
    argv = " ".join(" ".join(call) for call in openssl.argv)
    for value in values:
        assert value not in out.out and value not in out.err
        assert value not in argv
    assert "password of governed-metrics-mcp" in out.out


def test_a_second_run_changes_nothing(root: Path) -> None:
    trino_auth.setup(root, run=FakeOpenssl())
    before = _snapshot(root)
    openssl = FakeOpenssl()
    assert trino_auth.setup(root, run=openssl) == []
    assert openssl.argv == []
    assert _snapshot(root) == before


def test_rotate_replaces_one_password_and_rebuilds_the_db(root: Path) -> None:
    trino_auth.setup(root, run=FakeOpenssl())
    odp_before = (root / "odp/odp.password").read_bytes()
    mcp_before = (root / "governed-metrics-mcp/password").read_bytes()
    changes = trino_auth.setup(root, rotate=["governed-metrics-mcp"], run=FakeOpenssl())
    assert "password of governed-metrics-mcp" in changes and "password.db" in changes
    assert (root / "odp/odp.password").read_bytes() == odp_before
    new = (root / "governed-metrics-mcp/password").read_text().strip()
    assert new.encode() + b"\n" != mcp_before
    line = (root / "server/password.db").read_text().splitlines()[1]
    assert trino_auth.verify_entry(line, new)


def test_a_hand_edited_password_rebuilds_the_db(root: Path) -> None:
    trino_auth.setup(root, run=FakeOpenssl())
    (root / "odp/odp.password").write_text("replaced-by-hand-0123456789\n")
    changes = trino_auth.setup(root, run=FakeOpenssl())
    assert "password.db" in changes
    line = (root / "server/password.db").read_text().splitlines()[0]
    assert trino_auth.verify_entry(line, "replaced-by-hand-0123456789")
    assert (root / "server/odp.password").read_text() == "replaced-by-hand-0123456789\n"


def test_an_open_directory_is_refused(root: Path) -> None:
    trino_auth.setup(root, run=FakeOpenssl())
    (root / "server").chmod(0o750)
    with pytest.raises(TrinoAuthError, match="open to group or others"):
        trino_auth.setup(root, run=FakeOpenssl())


def test_openssl_failure_names_the_status_and_its_last_line(root: Path) -> None:
    def failing(argv, **kwargs):
        return subprocess.CompletedProcess(
            argv, 3, b"", b"first\nreq: unknown option\n"
        )

    with pytest.raises(TrinoAuthError) as raised:
        trino_auth.setup(root, run=failing)
    assert str(raised.value) == "openssl exited with status 3: req: unknown option"
    assert not list((root / "server").glob("*.pem"))


def test_unknown_rotation_is_refused(root: Path) -> None:
    with pytest.raises(TrinoAuthError, match="cannot rotate"):
        trino_auth.setup(root, rotate=["root"], run=FakeOpenssl())


def test_pbkdf2_entry_matches_trinos_documented_example() -> None:
    """Trino's docs verify `password` against this entry with PBKDF2-HMAC-SHA1."""
    entry = (
        "test:1000:5b4240333032306164:f38d165fce8ce42f59d366139ef5d9e1ca1247f0e06e5"
        "03ee1a611dd9ec40876bb5edb8409f5abe5504aab6628e70cfb3d3a18e99d70357d295002c"
        "3d0a308a0"
    )
    assert trino_auth.verify_entry(entry, "password")
    assert not trino_auth.verify_entry(entry, "test")
    ours = trino_auth.pbkdf2_entry(
        "test", "password", salt=bytes.fromhex("5b4240333032306164"), iterations=1000
    )
    assert ours == entry


def test_openssl_argv_names_the_service_and_the_host() -> None:
    argv = trino_auth.openssl_command(Path("/k"), Path("/c"))
    assert "-noenc" in argv
    assert "subjectAltName=DNS:trino,DNS:localhost,IP:127.0.0.1" in argv
    assert not any("pass" in part for part in argv)


def test_client_helpers_name_the_variable_not_the_value(tmp_path: Path) -> None:
    with pytest.raises(TrinoAuthError, match="ODP_TRINO_PASSWORD_FILE is not set"):
        trino_auth.read_password({})
    with pytest.raises(TrinoAuthError, match="ODP_TRINO_CA_FILE is not set"):
        trino_auth.ssl_context({})
    with pytest.raises(TrinoAuthError, match="cannot load ODP_TRINO_CA_FILE"):
        trino_auth.ssl_context({"ODP_TRINO_CA_FILE": str(tmp_path / "missing.pem")})
    assert trino_auth.basic_auth("odp", "pw") == "Basic b2RwOnB3"


def test_a_third_user_leaves_the_others_as_they_were(
    root: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A checkout from before ODP-252 knows two users and rebuilds password.db."""
    first: dict[str, bytes] = {}
    for _ in range(2):  # The second time the older checkout took the user out.
        with monkeypatch.context() as older:
            older.setattr(trino_auth, "USERS", trino_auth.USERS[:2])
            older.setattr(trino_auth, "CLIENTS", trino_auth.CLIENTS[:2])
            trino_auth.setup(root, run=FakeOpenssl())
        assert len((root / "server/password.db").read_text().splitlines()) == 2
        first = first or _snapshot(root)

        trino_auth.setup(root, run=FakeOpenssl())
        after = _snapshot(root)
        changed = {name for name in first if first[name] != after[name]}
        assert changed == {"server/password.db"}
        entries = after["server/password.db"].decode().splitlines()
        for user, line in zip(trino_auth.USERS, entries, strict=True):
            password = trino_auth.password_path(root, user).read_text().strip()
            accepted = trino_auth.verify_entry(line, password)
            assert accepted, user
        first = after  # From here on, the agent's own password stays too.

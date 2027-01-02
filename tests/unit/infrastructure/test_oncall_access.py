"""The command that makes the on-call agent's read-only accounts. No stack."""

from __future__ import annotations

import base64
import fnmatch
import functools
import hashlib
import hmac
import io
import itertools
import json
import re
import stat
import subprocess
import sys
from contextlib import nullcontext
from pathlib import Path
from types import SimpleNamespace

import pytest

from open_data_platform import trino_auth
from open_data_platform.lakehouse.medallion_build import MedallionBuildError
from open_data_platform.oncall_access import airflow, cli, minio, postgres, trino

ROOT = Path(__file__).resolve().parents[3]
PLANTED = "planted-oncall-password-7731"
USER_INFO = {"accessKey": minio.USER, "policyName": minio.USER}
NO_KEYS = {"user": minio.USER, "stsKeys": None, "svcaccs": None}
VIEWER = [
    [a, name] for a, names in airflow.RIGHTS.items() for name in names.split(", ")
]
AIRFLOW_USER = {"active": True, "groups": 0, "roles": ["Viewer"], "rights": VIEWER}


class Docker:
    """Stands in for Docker: records each call and answers as the services would."""

    def __init__(self, trino_root: Path) -> None:
        self.calls: list[tuple[list[str], str]] = []
        self.running = "minio\npostgres\ntrino\nairflow-apiserver\n"
        self.trino_root = trino_root
        self.trino_entries: list[str] = []  # The password.db that Trino has.
        self.rules = trino.RULES.read_text(encoding="utf-8")
        self.airflow: dict[str, object] = dict(AIRFLOW_USER)
        self.roles_that_lose: list[list[str]] = []
        self.functions_lost: list[list[str]] = []
        self.excess: list[list[str]] = []
        self.minio = [USER_INFO, NO_KEYS]
        self.role = "absent"
        self.databases = ["airflow", "iceberg", "odp", "postgres", "template1"]
        self.fail_at = ""

    def __call__(self, argv, *, input="", **_) -> subprocess.CompletedProcess[str]:
        self.calls.append((list(argv), input))
        if self.fail_at and self.fail_at in input + " ".join(argv):
            return subprocess.CompletedProcess(
                argv, 3, f"at step\n{PLANTED}", f"ERROR:  42501\n{PLANTED}"
            )
        return subprocess.CompletedProcess(argv, 0, self._answer(argv, input), "")

    def _answer(self, argv: list[str], text: str) -> str:
        if "ps" in argv:
            return self.running
        if "minio" in argv:
            return "\n".join(json.dumps(line) for line in self.minio)
        if "trino-auth-init" in argv:
            database = self.trino_root / "server/password.db"
            self.trino_entries = database.read_text().splitlines()
            return ""
        if "trino" in argv:
            return self.rules
        if "airflow-apiserver" in argv:
            return f"at check\n{json.dumps(None if 'remove' in argv else self.airflow)}"
        rows = {
            postgres.FACTS: [[self.role, *self.databases]],
            postgres.LOSES_ON_SERVER: self.roles_that_lose,
            postgres.LOSES_FUNCTIONS: self.functions_lost,
            postgres.EXCESS_ON_SERVER: self.excess,
            postgres.EXCESS_IN_CATALOG: [],
        }.get(text, [])
        return "\n".join("|".join(row) for row in rows)

    def login(self, _sql: str, client: dict[str, str]) -> str:
        """Stands in for ``trino_scalar``: Trino checks the entries it has."""
        password = trino_auth.read_password(client)
        user = client["ODP_TRINO_USER"]
        for entry in self.trino_entries:
            if entry.startswith(f"{user}:") and trino_auth.verify_entry(
                entry, password
            ):
                return "1"
        raise MedallionBuildError("401", failure_type="trino_login")

    def sql(self) -> list[str]:
        return [text for argv, text in self.calls if "postgres" in argv]

    def changes(self) -> list[str]:
        return [text for text in self.sql() if not text.startswith("SELECT")]


@pytest.fixture
def docker(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Docker:
    fake = Docker(tmp_path / "trino")
    monkeypatch.setattr(trino, "trino_scalar", fake.login)
    monkeypatch.setattr(trino.time, "sleep", lambda _: None)
    entry = functools.partial(trino_auth.pbkdf2_entry, iterations=10)  # Fast.
    monkeypatch.setattr(trino_auth, "pbkdf2_entry", entry)
    return fake


@pytest.fixture
def env(tmp_path: Path) -> dict[str, str]:
    """The settings, and the Trino secrets that `make trino-auth` left."""
    server = tmp_path / "trino/server"
    server.mkdir(mode=0o700, parents=True)
    server.parent.chmod(0o700)
    for name in ("shared-secret", "trino.pem", "trino-cert.pem"):
        (server / name).write_text("planted-server-secret\n")
    for user in (trino_auth.ADMIN_USER, trino_auth.MCP_USER):
        path = trino_auth.password_path(server.parent, user)
        path.parent.mkdir(mode=0o700)
        path.write_text(f"planted-password-of-{user}\n")
    return {
        "ODP_ONCALL_SECRETS_DIR": str(tmp_path / "oncall"),
        "ODP_TRINO_SECRETS_DIR": str(tmp_path / "trino"),
    }


def _run(docker: Docker, env: dict[str, str], *args: str) -> int:
    return cli.main(list(args), env=env, run=docker)


def _password(env: dict[str, str], service: str) -> Path:
    if service == "trino":
        return Path(env["ODP_TRINO_SECRETS_DIR"]) / trino.USER / "password"
    return Path(env["ODP_ONCALL_SECRETS_DIR"]) / f"{service}.password"


# --- No login loses access ------------------------------------------------


def test_a_login_that_would_lose_access_stops_the_command(docker, env, capsys) -> None:
    docker.roles_that_lose = [["grafana", "iceberg"], ["metabase", "odp"]]

    assert _run(docker, env) == 1

    assert docker.changes() == []  # Nothing was changed before the check.
    assert not _password(env, "postgres").exists()
    shown = capsys.readouterr().err
    assert "grafana (iceberg)" in shown
    assert "metabase (odp)" in shown


RENAMED = {"ODP_SOURCE_READER_USER": "shop_reader", "ODP_CDC_USER": "shop_cdc"}


@pytest.mark.parametrize(
    ("names", "reader", "cdc"),
    [({}, "odp_source_reader", "odp_cdc"), (RENAMED, "shop_reader", "shop_cdc")],
)
def test_the_platform_logins_may_lose_the_two_empty_databases(
    docker, env, capsys, names, reader, cdc
) -> None:
    """Filipe's decision of 2 January 2027: both reach them only through PUBLIC."""
    docker.roles_that_lose = [
        [login, database]
        for login in (cdc, reader)
        for database in ("postgres", "template1")
    ]

    assert _run(docker, env | names) == 0

    assert docker.changes()
    shown = capsys.readouterr().out
    for login in (cdc, reader):
        assert f"{login} (postgres), {login} (template1)" in shown
    assert "no existing login loses access" not in shown


@pytest.mark.parametrize(
    "lost",
    [
        ["odp_cdc", "iceberg"],
        ["odp_source_reader", "airflow"],
        ["grafana", "postgres"],
        ["odp_cdc2", "template1"],
    ],
)
def test_any_other_loss_stops_it_next_to_an_accepted_one(
    docker, env, capsys, lost
) -> None:
    docker.roles_that_lose = [["odp_cdc", "postgres"], lost]

    assert _run(docker, env) == 1

    assert docker.changes() == []
    assert not _password(env, "postgres").exists()
    shown = capsys.readouterr().err
    assert f"{lost[0]} ({lost[1]})" in shown
    assert "odp_cdc (postgres)" not in shown  # Only what has to be solved.


def test_a_renamed_stack_does_not_accept_the_default_names(docker, env) -> None:
    docker.roles_that_lose = [["odp_cdc", "postgres"]]

    assert _run(docker, env | RENAMED) == 1
    assert docker.changes() == []


def test_a_platform_login_may_not_lose_another_right(docker, env, capsys) -> None:
    docker.functions_lost = [["odp_cdc", "large objects, locks and WAL messages"]]

    assert _run(docker, env) == 1
    assert docker.changes() == []
    assert "odp_cdc (large objects, locks and WAL messages)" in capsys.readouterr().err


def test_the_check_comes_before_the_first_change(docker, env, capsys) -> None:
    assert _run(docker, env) == 0

    sql = docker.sql()
    first_change = sql.index(docker.changes()[0])
    assert sql.index(postgres.LOSES_ON_SERVER) < first_change
    assert sql.index(postgres.LOSES_FUNCTIONS) < first_change
    assert "no existing login loses access" in capsys.readouterr().out


# --- MinIO ----------------------------------------------------------------


def _allowed(policy: dict, action: str, resource: str) -> bool:
    """As S3 decides: a deny wins, then an allow is needed."""

    def matches(statement: dict) -> bool:
        resources = statement.get("Resource", ["*"])
        return any(fnmatch.fnmatchcase(action, a) for a in statement["Action"]) and any(
            fnmatch.fnmatchcase(f"arn:aws:s3:::{resource}", r) or r == "*"
            for r in resources
        )

    effects = {s["Effect"] for s in policy["Statement"] if matches(s)}
    return effects == {"Allow"}


def _buckets_of_the_project() -> set[str]:
    text = (ROOT / ".env.example").read_text(encoding="utf-8")
    return set(re.findall(r"^\w*BUCKET=(\S+)$", text, flags=re.MULTILINE))


def test_the_policy_reads_four_buckets_and_nothing_else() -> None:
    policy = minio.policy(minio.buckets({}))
    readable = {
        "odp-airflow-logs",
        "odp-service-logs",
        "odp-dbt-artifacts",
        "odp-lineage",
    }
    others = (_buckets_of_the_project() | {"odp-airflow-logs2", "new"}) - readable
    assert {"odp-raw", "odp-landing", "odp-evaluation", "odp-warehouse"} <= others

    for bucket in readable:
        assert _allowed(policy, "s3:ListBucket", bucket)
        assert _allowed(policy, "s3:GetObject", f"{bucket}/a/key")
        for action in ("s3:PutObject", "s3:DeleteObject", "s3:PutBucketPolicy"):
            assert not _allowed(policy, action, f"{bucket}/a/key"), action
            assert not _allowed(policy, action, bucket), action
    for bucket in others:
        assert not _allowed(policy, "s3:ListBucket", bucket), bucket
        assert not _allowed(policy, "s3:GetObject", f"{bucket}/a/key"), bucket
    # Without this the account makes itself a key that outlives its password.
    assert {"Effect": "Deny", "Action": ["admin:*"]} in policy["Statement"]


@pytest.mark.parametrize(
    "value",
    ["odp-raw", "odp-evaluation", "my-landing", "odp-*", "*", "a/b"],
)
def test_a_log_bucket_setting_cannot_open_another_bucket(
    docker, env, value, capsys
) -> None:
    env |= {"ODP_AIRFLOW_LOG_BUCKET": value, "ODP_LANDING_BUCKET": "my-landing"}

    assert _run(docker, env) == 1

    assert not [argv for argv, _ in docker.calls if "minio" in argv]
    assert "ODP_AIRFLOW_LOG_BUCKET" in capsys.readouterr().err


@pytest.mark.parametrize(
    "answer",
    [
        [{**USER_INFO, "policyName": f"{minio.USER},readwrite"}, NO_KEYS],
        [{**USER_INFO, "memberOf": [{"name": "admins"}]}, NO_KEYS],
        [USER_INFO, {**NO_KEYS, "svcaccs": [{"accessKey": "left-over"}]}],
        [USER_INFO],
        [],
    ],
)
def test_a_minio_account_with_more_than_the_policy_fails(docker, env, answer) -> None:
    docker.minio = answer

    assert _run(docker, env) == 1


# --- PostgreSQL -----------------------------------------------------------


def test_the_verifier_is_the_one_of_rfc_7677() -> None:
    """The example of the RFC: user "user", password "pencil"."""
    salt = base64.b64decode("W22ZaJ0SNY7soEsUEjb6gQ==")
    verifier = postgres.scram_verifier("pencil", salt=salt)
    stored = re.fullmatch(r"SCRAM-SHA-256\$4096:(.+)\$(.+):(.+)", verifier)
    assert stored is not None
    message = (
        b"n=user,r=rOprNGfwEbeRWgbNEkqO,"
        b"r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,"
        b"s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096,"
        b"c=biws,r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0"
    )
    proof = base64.b64decode("dHzbZapWIk4jUhN+Ute9ytag9zjfMHgsqmmiz7AndVQ=")
    stored_key = base64.b64decode(stored[2])
    signature = hmac.digest(stored_key, message, "sha256")
    client_key = bytes(a ^ b for a, b in zip(proof, signature, strict=True))
    assert hashlib.sha256(client_key).digest() == stored_key
    server = hmac.digest(base64.b64decode(stored[3]), message, "sha256")
    assert server == base64.b64decode("6rriTRBi23WpRR/wtup+mMhUZUn/dB5nLTJRsjl95G4=")


def test_the_grants_are_select_on_two_schemas(docker, env) -> None:
    assert _run(docker, env) == 0

    text = "\n".join(docker.changes())
    grants = re.findall(r"GRANT (.+?) ON (.+?) TO (\S+?);?$", text, flags=re.MULTILINE)
    assert {(right, target) for right, target, _ in grants} == {
        ("CONNECT", 'DATABASE "iceberg"'),
        ("USAGE", 'SCHEMA "lakehouse_state", "ingestion_state"'),
        ("SELECT", 'ALL TABLES IN SCHEMA "lakehouse_state", "ingestion_state"'),
        ("SELECT", "TABLES"),
    }
    assert {user for *_, user in grants} == {'"pipeline_oncall_agent"'}
    for flag in ("SUPERUSER", "CREATEDB", "CREATEROLE", "REPLICATION", "BYPASSRLS"):
        assert f"NO{flag}" in text
    for name in docker.databases:
        assert f'REVOKE CONNECT ON DATABASE "{name}" FROM PUBLIC;' in text, name
    # Elsewhere a login with CONNECT of its own would lose it without a word.
    temporary = re.findall(r"REVOKE TEMPORARY ON DATABASE (\S+)", text)
    assert temporary == ['"iceberg"']


def test_the_platform_user_is_never_changed(docker, env, capsys) -> None:
    docker.role = "platform"

    assert _run(docker, env) == 1
    assert docker.changes() == []
    assert "POSTGRES_USER" in capsys.readouterr().err


def test_more_rights_than_planned_fail_the_command(docker, env, capsys) -> None:
    docker.excess = [["connects to", "new_database"]]

    assert _run(docker, env) == 1
    assert "connects to new_database" in capsys.readouterr().err


def test_a_missing_catalog_database_is_created_first(docker, env) -> None:
    docker.databases = ["odp", "postgres", "template1"]

    assert _run(docker, env) == 0
    # Closed in the same call: a run that stops after it must not leave it open.
    assert docker.changes()[0].splitlines() == [
        'CREATE DATABASE "iceberg";',
        'REVOKE CONNECT, TEMPORARY ON DATABASE "iceberg" FROM PUBLIC;',
    ]


# --- Passwords ------------------------------------------------------------


def test_passwords_are_private_different_and_kept(docker, env) -> None:
    assert _run(docker, env) == 0
    folder = Path(env["ODP_ONCALL_SECRETS_DIR"])
    first = {path.name: path.read_text() for path in folder.iterdir()}
    assert set(first) == {"minio.password", "postgres.password", "airflow.password"}
    trino_password = _password(env, "trino").read_text()
    assert len({*first.values(), trino_password}) == 4
    assert all(len(value.strip()) >= 40 for value in first.values())
    assert stat.S_IMODE(folder.stat().st_mode) == 0o700
    for path in folder.iterdir():
        assert stat.S_IMODE(path.stat().st_mode) == 0o600

    assert _run(docker, env) == 0
    assert {path.name: path.read_text() for path in folder.iterdir()} == first

    assert _run(docker, env, "--rotate", "minio") == 0
    assert _password(env, "minio").read_text() != first["minio.password"]
    assert _password(env, "postgres").read_text() == first["postgres.password"]
    assert _password(env, "trino").read_text() == trino_password


def test_a_password_is_only_in_standard_input(docker, env, capsys) -> None:
    for service in cli.SERVICES:
        path = _password(env, service)
        path.parent.mkdir(mode=0o700, exist_ok=True)
        path.write_text(f"{PLANTED}-{service}\n")

    assert _run(docker, env) == 0

    output = capsys.readouterr()
    assert PLANTED not in output.out + output.err
    for argv, text in docker.calls:
        assert PLANTED not in " ".join(argv)
        # PostgreSQL gets a verifier, and Trino an entry of password.db.
        if "minio" not in argv and "airflow-apiserver" not in argv:
            assert PLANTED not in text
    for service in ("minio", "airflow"):
        name = cli.SERVICES[service].SERVICE
        given = [
            t for a, t in docker.calls if name in a and f"{PLANTED}-{service}" in t
        ]
        assert given, service
    assert "SCRAM-SHA-256$4096:" in "\n".join(docker.changes())
    assert docker.trino_entries
    assert PLANTED not in "\n".join(docker.trino_entries)


@pytest.mark.parametrize(
    ("step", "service"),
    [
        ("CREATE ROLE", "postgres"),
        ("minio", "minio"),
        ("airflow-apiserver", "airflow"),
        ("trino-auth-init", "trino"),
    ],
)
def test_a_failure_shows_no_output_of_the_tool(
    docker, env, capsys, step, service
) -> None:
    docker.fail_at = step

    assert _run(docker, env) == 1

    output = capsys.readouterr()
    assert PLANTED not in output.out + output.err
    if service != "trino":  # Written only once it works.
        assert not _password(env, service).exists()
    for other in cli.SERVICES.keys() - {service}:
        assert _password(env, other).exists(), other
    if service == "postgres":
        assert "42501" in output.err


# --- What it may do to Docker ---------------------------------------------


@pytest.mark.parametrize(
    "args",
    [(), *((way, name) for way in ("--rotate", "--remove") for name in cli.SERVICES)],
)
def test_it_only_asks_running_services_of_its_own_project(docker, env, args) -> None:
    assert _run(docker, env, *args) == 0

    services = {"minio", "postgres", "trino", "airflow-apiserver"}
    copies = 0
    for argv, _ in docker.calls:
        assert argv[:2] == ["docker", "compose"]
        if argv[2] == "run":
            assert argv[3:] == ["--rm", "--no-deps", "-T", "trino-auth-init"]
            copies += 1
            continue
        assert argv[2:] == ["ps", "--services", "--status", "running"] or (
            argv[2:4] == ["exec", "-T"] and argv[4] in services
        )
    assert copies == (args == () or "trino" in args)


def test_a_stopped_service_is_named_and_the_other_is_done(docker, env, capsys) -> None:
    docker.running = "postgres\ntrino-auth-init\n"

    assert _run(docker, env) == 1

    shown = capsys.readouterr().err
    for name in ("minio", "trino", "airflow-apiserver"):
        assert f"{name} is not running" in shown
    assert _password(env, "postgres").exists()
    for service in ("minio", "trino", "airflow"):
        assert not _password(env, service).exists(), service


def test_the_make_target_has_no_prerequisite() -> None:
    """``stack-names`` removes stopped containers of other projects."""
    makefile = (ROOT / "Makefile").read_text(encoding="utf-8")
    target = re.search(
        r"^oncall-access:(.*?)##.*\n((?:\t.*\n)+)", makefile, flags=re.MULTILINE
    )
    assert target is not None
    assert target[1].strip() == ""
    assert "$(MAKE)" not in target[2]
    assert "stack_names" not in target[2]
    assert "open_data_platform.oncall_access $(ONCALL_ARGS)" in target[2]


# --- Removal --------------------------------------------------------------


def test_removal_ends_the_account_before_the_file(docker, env, capsys) -> None:
    assert _run(docker, env) == 0
    docker.calls.clear()
    docker.role = "present"

    assert _run(docker, env, "--remove", "postgres") == 0

    text = "\n".join(docker.changes())
    assert text.index("NOLOGIN") < text.index("pg_terminate_backend")
    assert text.index("DROP OWNED BY") < text.index("DROP ROLE")
    assert not _password(env, "postgres").exists()
    assert _password(env, "minio").exists()
    assert "other stacks" in capsys.readouterr().out


def test_a_failed_removal_keeps_the_file(docker, env) -> None:
    assert _run(docker, env) == 0
    docker.role, docker.fail_at = "present", "DROP OWNED"

    assert _run(docker, env, "--remove", "postgres") == 1
    assert _password(env, "postgres").exists()


def test_rotation_ends_the_open_sessions(docker, env) -> None:
    assert _run(docker, env) == 0
    assert "pg_terminate_backend" not in "\n".join(docker.changes())

    assert _run(docker, env, "--rotate", "postgres") == 0
    text = docker.changes()[-2]
    assert text.index("COMMIT;") < text.index("pg_terminate_backend")


@pytest.mark.parametrize("step", ["pg_terminate_backend", "minio"])
def test_a_failed_rotation_asks_for_another(docker, env, capsys, step) -> None:
    """A plain run would bring back the old password, which may have leaked."""
    docker.fail_at = step

    service = "minio" if step == "minio" else "postgres"
    assert _run(docker, env, "--rotate", service) == 1
    assert f"run --rotate {service} again" in capsys.readouterr().err


def test_a_service_it_does_not_know_is_refused(docker, env) -> None:
    for args in (
        ("--rotate", "grafana"),
        ("--rotate", "minio", "--remove", "minio"),
    ):
        with pytest.raises(SystemExit):
            _run(docker, env, *args)
    assert docker.calls == []


def test_an_open_secrets_folder_is_refused(docker, env, capsys) -> None:
    Path(env["ODP_ONCALL_SECRETS_DIR"]).mkdir(mode=0o755)

    assert _run(docker, env) == 1
    assert "chmod 700" in capsys.readouterr().err
    assert docker.calls == []


# --- Trino ----------------------------------------------------------------


def test_rotation_in_trino_changes_one_password(docker, env) -> None:
    root = Path(env["ODP_TRINO_SECRETS_DIR"])

    def passwords() -> list[str]:
        paths = [trino_auth.password_path(root, user) for user in trino_auth.USERS]
        return [path.read_text().strip() for path in paths]

    assert _run(docker, env) == 0
    before = passwords()
    assert _run(docker, env, "--rotate", "trino") == 0
    after = passwords()

    changed = [a != b for a, b in zip(before, after, strict=True)]
    assert changed == [user == trino.USER for user in trino_auth.USERS]
    entries = zip(docker.trino_entries, after, strict=True)
    assert [trino_auth.verify_entry(*pair) for pair in entries] == [True] * 3


@pytest.mark.parametrize("way", ["--rotate", "--remove"])
@pytest.mark.parametrize("cause", ["the copy fails", "the old password still works"])
def test_an_unfinished_change_in_trino_is_said_and_can_be_repeated(
    docker, env, capsys, way, cause, monkeypatch
) -> None:
    """The file is new and the running Trino still has the old password."""
    assert _run(docker, env) == 0
    with monkeypatch.context() as broken:
        if cause == "the copy fails":
            broken.setattr(docker, "fail_at", "trino-auth-init")
        else:
            broken.setattr(trino, "trino_scalar", lambda *_: "1")
        assert _run(docker, env, way, "trino") == 1

    shown = capsys.readouterr().err
    assert "may still accept the old password" in shown
    assert f"run {way} trino again" in shown
    assert _password(env, "trino").exists()
    assert _run(docker, env, way, "trino") == 0
    assert _password(env, "trino").exists() is (way == "--rotate")


def test_old_rules_in_trino_fail_it_with_the_command_to_run(
    docker, env, capsys
) -> None:
    docker.rules = docker.rules.replace(trino.USER, "another-user")

    assert _run(docker, env) == 1
    assert "--force-recreate trino" in capsys.readouterr().err

    assert _run(docker, env, "--rotate", "trino") == 1
    shown = capsys.readouterr().err
    assert "its password is saved" in shown
    assert "--rotate trino again" not in shown  # The old password has ended.


@pytest.mark.parametrize("left", [None, "\n"])
@pytest.mark.parametrize(
    "name",
    [
        "server/shared-secret",
        "server/trino.pem",
        "server/trino-cert.pem",
        "odp/odp.password",
        "governed-metrics-mcp/password",
    ],
)
def test_it_never_makes_a_secret_of_another(docker, env, capsys, name, left) -> None:
    """The running Trino has the real one: a new one would lock its user out."""
    assert _run(docker, env) == 0
    root, entries = Path(env["ODP_TRINO_SECRETS_DIR"]), list(docker.trino_entries)
    (root / name).unlink()
    if left is not None:
        (root / name).write_text(left)

    def files() -> dict[Path, bytes]:
        return {path: path.read_bytes() for path in root.rglob("*") if path.is_file()}

    before = files()
    for args in ((), ("--rotate", "trino"), ("--remove", "trino")):
        docker.calls.clear()
        assert _run(docker, env, *args) == 1
        assert f"{name} is missing or empty" in capsys.readouterr().err
        assert files() == before
        assert docker.trino_entries == entries
        assert not [argv for argv, _ in docker.calls if "run" in argv]


# --- Airflow --------------------------------------------------------------


@pytest.mark.parametrize(
    ("answer", "shown"),
    [
        ({"active": False}, "not an active user"),
        ({"groups": 1}, "not an active user"),
        ({"roles": ["Viewer", "Op"]}, "not an active user"),
        ({"rights": [*VIEWER, ["can_edit", "DAGs"]]}, "can_edit on DAGs"),
        ({"rights": [*VIEWER, ["can_read", "Connections"]]}, "can_read on Connections"),
    ],
)
def test_an_airflow_user_with_more_than_viewer_fails(
    docker, env, capsys, answer, shown
) -> None:
    docker.airflow |= answer

    assert _run(docker, env) == 1
    assert shown in capsys.readouterr().err


def test_a_wider_viewer_role_fails_it_and_keeps_the_password(
    docker, env, capsys
) -> None:
    """The user is made before its rights are read, so its password must be known."""
    docker.airflow["rights"] = [*VIEWER, ["can_edit", "DAGs"]]
    path, given = _password(env, "airflow"), []
    for args in ((), ("--rotate", "airflow"), ()):
        docker.calls.clear()
        assert _run(docker, env, *args) == 1

        given += [text for argv, text in docker.calls if "airflow-apiserver" in argv]
        assert path.read_text() == given[-1]
        assert stat.S_IMODE(path.stat().st_mode) == 0o600
        shown = capsys.readouterr().err
        assert "its password is saved" in shown
        assert "--rotate airflow again" not in shown  # It would change nothing.
    assert given[0] != given[1] == given[2]


def test_the_airflow_admin_is_never_changed(docker, env, capsys) -> None:
    env["AIRFLOW_ADMIN_USER"] = airflow.USER

    assert _run(docker, env) == 1
    assert _run(docker, env, "--remove", "airflow") == 1
    assert "AIRFLOW_ADMIN_USER" in capsys.readouterr().err
    assert not [argv for argv, _ in docker.calls if "airflow-apiserver" in argv]


class Store:
    """Stands in for the user store of the FAB provider."""

    def __init__(self) -> None:
        self.viewer = SimpleNamespace(name="Viewer", permissions=[])
        self.users: list[SimpleNamespace] = []
        self.ids = itertools.count(1)  # An id is never used twice.
        self.add_user("airflow", "", "", "", "Admin", "admin")
        self.session = SimpleNamespace(
            delete=self.users.remove, commit=lambda: None, expire_all=lambda: None
        )

    def find_role(self, _name: str) -> SimpleNamespace:
        return self.viewer

    def get_all_users(self) -> list[SimpleNamespace]:
        return self.users

    def add_user(self, username, _first, _last, _email, role, password) -> None:
        made = {"username": username, "password": password, "roles": [role]}
        user = SimpleNamespace(id=next(self.ids), groups=[], active=True, **made)
        self.users.append(user)

    def reset_password(self, number: int, password: str) -> bool:
        next(u for u in self.users if u.id == number).password = password
        return True


def test_the_airflow_script_makes_repairs_rotates_and_removes(
    monkeypatch, capsys
) -> None:
    store, waits = Store(), []
    builder = nullcontext(SimpleNamespace(sm=store))
    conf = SimpleNamespace(getint=lambda *_, fallback: fallback)
    for name, module in {
        "common.compat.sdk": {"conf": conf},
        "fab.auth_manager.cli_commands.utils": {
            "get_application_builder": lambda: builder
        },
    }.items():
        fake = SimpleNamespace(**module)
        monkeypatch.setitem(sys.modules, f"airflow.providers.{name}", fake)
    monkeypatch.setattr("time.sleep", waits.append)

    def run(task: str, password: str = "") -> object:
        monkeypatch.setattr(sys, "argv", ["-c", task, airflow.USER, airflow.ROLE])
        monkeypatch.setattr(sys, "stdin", io.StringIO(f"{password}\n"))
        exec(compile(airflow.SCRIPT, "script", "exec"), {})
        return json.loads(capsys.readouterr().out.splitlines()[-1])

    admin = dict(vars(store.users[0]))
    planned = {"active": True, "groups": 0, "roles": ["Viewer"], "rights": []}
    assert run("repair", "first") == planned
    user = store.users[1]
    assert (user.username, user.password) == (airflow.USER, "first")
    user.password, user.active = "its own", False
    user.roles, user.groups = [store.viewer, SimpleNamespace(name="Op")], ["admins"]
    assert run("repair", "first") == planned
    assert store.users[1] is user  # Repaired in place, so its tokens go on.
    assert user.password == "first"
    assert waits == []

    assert run("rotate", "second") == planned
    assert store.users[1].id != user.id  # An old token names the deleted user.
    assert store.users[1].password == "second"
    assert waits == [31]

    assert run("remove") is None
    assert [vars(u) for u in store.users] == [admin]
    assert waits == [31, 31]

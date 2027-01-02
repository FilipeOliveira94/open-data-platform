"""The command that makes the on-call agent's read-only accounts (ODP-218). No stack."""

from __future__ import annotations

import base64
import fnmatch
import hashlib
import hmac
import json
import re
import stat
import subprocess
from pathlib import Path

import pytest

from open_data_platform.oncall_access import cli, minio, postgres

ROOT = Path(__file__).resolve().parents[3]
PLANTED = "planted-oncall-password-7731"
USER_INFO = {"accessKey": minio.USER, "policyName": minio.USER}
NO_KEYS = {"user": minio.USER, "stsKeys": None, "svcaccs": None}


class Docker:
    """Stands in for Docker: records each call and answers as the services would."""

    def __init__(self) -> None:
        self.calls: list[tuple[list[str], str]] = []
        self.running = "minio\npostgres\n"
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
        rows = {
            postgres.FACTS: [[self.role, *self.databases]],
            postgres.LOSES_ON_SERVER: self.roles_that_lose,
            postgres.LOSES_FUNCTIONS: self.functions_lost,
            postgres.EXCESS_ON_SERVER: self.excess,
            postgres.EXCESS_IN_CATALOG: [],
        }.get(text, [])
        return "\n".join("|".join(row) for row in rows)

    def sql(self) -> list[str]:
        return [text for argv, text in self.calls if "postgres" in argv]

    def changes(self) -> list[str]:
        return [text for text in self.sql() if not text.startswith("SELECT")]


@pytest.fixture
def docker() -> Docker:
    return Docker()


@pytest.fixture
def env(tmp_path: Path) -> dict[str, str]:
    return {"ODP_ONCALL_SECRETS_DIR": str(tmp_path / "oncall")}


def _run(docker: Docker, env: dict[str, str], *args: str) -> int:
    return cli.main(list(args), env=env, run=docker)


def _password(env: dict[str, str], service: str) -> Path:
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
    assert set(first) == {"minio.password", "postgres.password"}
    assert len(set(first.values())) == 2
    assert all(len(value.strip()) >= 40 for value in first.values())
    assert stat.S_IMODE(folder.stat().st_mode) == 0o700
    for path in folder.iterdir():
        assert stat.S_IMODE(path.stat().st_mode) == 0o600

    assert _run(docker, env) == 0
    assert {path.name: path.read_text() for path in folder.iterdir()} == first

    assert _run(docker, env, "--rotate", "minio") == 0
    assert _password(env, "minio").read_text() != first["minio.password"]
    assert _password(env, "postgres").read_text() == first["postgres.password"]


def test_a_password_is_only_in_standard_input(docker, env, capsys) -> None:
    folder = Path(env["ODP_ONCALL_SECRETS_DIR"])
    folder.mkdir(mode=0o700)
    for service in ("minio", "postgres"):
        _password(env, service).write_text(f"{PLANTED}-{service}\n")

    assert _run(docker, env) == 0

    output = capsys.readouterr()
    assert PLANTED not in output.out + output.err
    for argv, text in docker.calls:
        assert PLANTED not in " ".join(argv)
        if "minio" not in argv:  # PostgreSQL gets a verifier.
            assert PLANTED not in text
    assert [t for a, t in docker.calls if "minio" in a and f"{PLANTED}-minio" in t]
    assert "SCRAM-SHA-256$4096:" in "\n".join(docker.changes())


@pytest.mark.parametrize("step", ["CREATE ROLE", "minio"])
def test_a_failure_shows_no_output_of_the_tool(docker, env, capsys, step) -> None:
    docker.fail_at = step

    assert _run(docker, env) == 1

    output = capsys.readouterr()
    assert PLANTED not in output.out + output.err
    service = "minio" if step == "minio" else "postgres"
    assert not _password(env, service).exists()  # Written only once it works.
    other = "postgres" if step == "minio" else "minio"
    assert _password(env, other).exists()
    if service == "postgres":
        assert "42501" in output.err


# --- What it may do to Docker ---------------------------------------------


@pytest.mark.parametrize("args", [(), ("--rotate", "postgres"), ("--remove", "minio")])
def test_it_only_asks_running_services_of_its_own_project(docker, env, args) -> None:
    assert _run(docker, env, *args) == 0

    for argv, _ in docker.calls:
        assert argv[:2] == ["docker", "compose"]
        assert argv[2:] == ["ps", "--services", "--status", "running"] or (
            argv[2:4] == ["exec", "-T"] and argv[4] in {"minio", "postgres"}
        )


def test_a_stopped_service_is_named_and_the_other_is_done(docker, env, capsys) -> None:
    docker.running = "postgres\n"

    assert _run(docker, env) == 1

    assert "minio is not running" in capsys.readouterr().err
    assert _password(env, "postgres").exists()
    assert not _password(env, "minio").exists()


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
        ("--rotate", "trino"),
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

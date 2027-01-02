"""The on-call agent's accounts on real services (ODP-218).

``scripts/odp_218_access_check.sh`` starts PostgreSQL and MinIO in a project of
their own and runs this. Both accounts log in from the host through the published
ports: inside the container PostgreSQL asks for no password. Every refusal has a
control that shows the same call work where it may. No check prints a password.
"""

from __future__ import annotations

import os
import subprocess
from collections.abc import Callable, Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path

import boto3
import psycopg
import pytest
from botocore.exceptions import ClientError

from open_data_platform.ingestion.coverage import CoverageRecord, PostgresCoverageLedger
from open_data_platform.lakehouse.run_log import PostgresRunLog, StepRun
from open_data_platform.object_storage import client_from_env, create_s3_client
from open_data_platform.oncall_access import minio, postgres
from open_data_platform.oncall_access.compose import Compose

pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(
        os.environ.get("COMPOSE_PROJECT_NAME") != "odp-218",
        reason="it changes logins; run scripts/odp_218_access_check.sh",
    ),
]

ROOT = Path(__file__).resolve().parents[3]
SECRETS = ROOT / ".local/odp-218/oncall"
READABLE = list(minio.READABLE.values())
CLOSED = [*minio.REFUSED.values(), "odp-smoke"]
NOW, DAY = datetime(2027, 1, 2, tzinfo=UTC), timedelta(days=1)
seen: set[str] = set()


def command(*args: str) -> subprocess.CompletedProcess[str]:
    """``make oncall-access``. The recipe loads .env.example, whose empty folder
    setting would mean ~/.config/odp, so the check's folder goes in after that."""
    done = subprocess.run(
        [
            "make",
            "oncall-access",
            f"UV=env ODP_ONCALL_SECRETS_DIR={SECRETS} uv",
            f"ONCALL_ARGS={' '.join(args)}",
        ],
        cwd=ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    seen.update(path.read_text().strip() for path in SECRETS.glob("*.password"))
    assert not any(value in done.stdout + done.stderr for value in seen)
    return done


def failures(done: subprocess.CompletedProcess[str]) -> list[str]:
    """What failed, without the two services that this check does not start."""
    lines = [x for x in done.stderr.splitlines() if x.startswith("oncall-access: ")]
    off = [f"oncall-access: {x} is not running" for x in ("trino", "airflow-apiserver")]
    assert [x.split(";")[0] for x in lines[-2:]] == off
    return lines[:-2]


def password(service: str) -> str:
    return (SECRETS / f"{service}.password").read_text().strip()


def connect(database: str = "iceberg", **login: str) -> psycopg.Connection:
    login = login or {"user": postgres.USER, "password": password("postgres")}
    return psycopg.connect(
        host="127.0.0.1",
        port=int(os.environ["POSTGRES_PORT"]),
        dbname=database,
        autocommit=True,
        **login,
    )


def admin(statement: str, database: str = "postgres") -> list[tuple]:
    env = os.environ
    login = {"user": env["POSTGRES_USER"], "password": env["POSTGRES_PASSWORD"]}
    with connect(database, **login) as conn:
        cursor = conn.execute(statement)
        return cursor.fetchall() if cursor.description else []


def s3(secret: str | None = None):
    return create_s3_client(
        endpoint_url=os.environ["MINIO_ENDPOINT_URL"],
        access_key=minio.USER,
        secret_key=secret or password("minio"),
    )


def s3_error(call: Callable[..., object], **kwargs: object) -> str:
    try:
        call(**kwargs)
    except ClientError as exc:
        return exc.response["Error"]["Code"]
    return "allowed"


def rights() -> set[tuple]:
    """What each other login can do with each database."""
    return set(
        admin(
            "SELECT r.rolname, d.datname, p FROM pg_roles r CROSS JOIN pg_database d "
            "CROSS JOIN unnest(ARRAY['CONNECT', 'TEMPORARY']) p WHERE r.rolcanlogin "
            f"AND r.rolname <> '{postgres.USER}' AND d.datallowconn "
            "AND has_database_privilege(r.oid, d.oid, p)"
        )
    )


@pytest.fixture(scope="module", autouse=True)
def accounts(pytestconfig) -> Iterator[None]:
    """A stack as the platform leaves it, then the two accounts."""
    pytestconfig.option.tbstyle = "short"  # A long one prints arguments: passwords.
    assert command("--remove minio --remove postgres").returncode == 0
    root = client_from_env(os.environ)
    for bucket in (*READABLE, *CLOSED):
        if s3_error(root.head_bucket, Bucket=bucket) != "allowed":
            root.create_bucket(Bucket=bucket)
        root.put_object(Bucket=bucket, Key="a/key", Body=b"1")
    admin("GRANT CONNECT ON DATABASE postgres, template1 TO PUBLIC")
    for schema in postgres.SCHEMAS:
        admin(f"DROP SCHEMA IF EXISTS {schema} CASCADE", "iceberg")
    PostgresRunLog(os.environ).record_step(
        StepRun("odp-218", "bronze", NOW, NOW, "ran")
    )
    admin("CREATE TABLE IF NOT EXISTS public.iceberg_tables (a int)", "iceberg")

    # A login nobody named stops the command, and nothing has changed.
    admin("CREATE ROLE odp_218_other LOGIN")
    try:
        before = rights()
        stopped = command()
        assert stopped.returncode != 0
        assert "odp_218_other (postgres)" in stopped.stderr
        assert "odp_cdc" not in stopped.stderr
        assert rights() == before
        assert not (SECRETS / "postgres.password").exists()
    finally:
        admin("DROP ROLE odp_218_other")

    before = rights()
    done = command()
    assert failures(done) == []
    assert before - rights() == {
        (login, database, "CONNECT")
        for login in ("odp_cdc", "odp_source_reader")
        for database in ("postgres", "template1")
    }
    for login in ("odp_cdc", "odp_source_reader"):  # The accepted loss.
        assert f"{login} (postgres), {login} (template1)" in done.stdout
    first = password("minio"), password("postgres")
    again = command()
    assert failures(again) == []
    assert "no existing login loses access" in again.stdout
    kept = (password("minio"), password("postgres")) == first
    assert kept  # Compared above, so that a failure does not print them.
    yield


# --- PostgreSQL -----------------------------------------------------------


def test_it_reads_the_state_tables_and_one_made_later() -> None:
    ledger = PostgresCoverageLedger(os.environ)
    ledger.record([CoverageRecord("odp", "x", "odp-218", "manual", NOW, NOW + DAY, 1)])
    with connect() as conn:
        for table in ("lakehouse_state.step_runs", "ingestion_state.extract_coverage"):
            assert conn.execute(f"SELECT count(*) FROM {table}").fetchone() == (1,)
        assert conn.execute("SHOW transaction_read_only").fetchone() == ("on",)


@pytest.mark.parametrize(
    "statement",
    [
        "INSERT INTO lakehouse_state.step_runs TABLE lakehouse_state.step_runs LIMIT 0",
        "UPDATE lakehouse_state.step_runs SET status = 'failed'",
        "DELETE FROM lakehouse_state.step_runs",
        "TRUNCATE lakehouse_state.step_runs",
        "CREATE TABLE lakehouse_state.made (a int)",
        "CREATE TABLE public.made (a int)",
        "CREATE TEMPORARY TABLE made (a int)",
        "SELECT * FROM public.iceberg_tables",
        "SELECT lo_from_bytea(0, 'a')",
        "SELECT pg_try_advisory_lock(990099)",
        "SELECT pg_logical_emit_message(false, 'x', 'y')",
    ],
)
def test_a_write_and_a_forbidden_read_are_refused(statement) -> None:
    with connect() as conn:
        # Its own default is read-only; the rights have to hold without it.
        conn.execute("SET default_transaction_read_only = off")
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            conn.execute(statement)
    login = {"user": os.environ["POSTGRES_USER"]}
    login["password"] = os.environ["POSTGRES_PASSWORD"]
    with connect(**login) as conn, conn.transaction(force_rollback=True):
        conn.execute(statement)  # The control: the statement itself is right.


@pytest.mark.parametrize("database", ["postgres", "template1", "odp", "airflow"])
def test_no_other_database_opens(database) -> None:
    with pytest.raises(psycopg.OperationalError, match="permission denied"):
        connect(database)
    assert admin("SELECT 1", database) == [(1,)]


def test_the_source_logins_still_read_the_source() -> None:
    for user, name in (
        ("odp_source_reader", "ODP_SOURCE_READER"),
        ("odp_cdc", "ODP_CDC"),
    ):
        login = {"user": user, "password": os.environ[f"{name}_PASSWORD"]}
        with connect("odp", **login) as conn:
            conn.execute("SELECT count(*) FROM olist_synth.orders")


@pytest.mark.parametrize(
    "right",
    [
        "INSERT ON lakehouse_state.step_runs",
        "SELECT (a) ON public.iceberg_tables",
        "CONNECT ON DATABASE airflow",
        "pg_read_all_data",
    ],
)
def test_a_right_beyond_the_plan_fails_the_command(right) -> None:
    admin(f"GRANT {right} TO {postgres.USER}", "iceberg")
    try:
        done = command()
        [failure] = failures(done)
        assert "does not have exactly the planned rights" in failure
    finally:
        admin(f"REVOKE {right} FROM {postgres.USER}", "iceberg")


# --- MinIO ----------------------------------------------------------------


@pytest.mark.parametrize("bucket", READABLE)
def test_it_lists_and_reads_a_log_bucket_and_cannot_write(bucket) -> None:
    client = s3()
    assert client.list_objects_v2(Bucket=bucket)["Contents"][0]["Key"] == "a/key"
    assert client.get_object(Bucket=bucket, Key="a/key")["Body"].read() == b"1"
    for call in (client.put_object, client.delete_object):
        assert s3_error(call, Bucket=bucket, Key="a/key") == "AccessDenied"


@pytest.mark.parametrize("bucket", CLOSED)
def test_any_other_bucket_is_refused(bucket) -> None:
    client = s3()
    assert s3_error(client.list_objects_v2, Bucket=bucket) == "AccessDenied"
    assert s3_error(client.get_object, Bucket=bucket, Key="a/key") == "AccessDenied"
    root = client_from_env(os.environ)
    assert s3_error(root.get_object, Bucket=bucket, Key="a/key") == "allowed"


def test_it_cannot_make_a_key_or_change_its_password() -> None:
    script = """
d="$(mktemp -d)"; trap 'rm -rf "$d"' EXIT
mc --config-dir "$d" alias set own http://localhost:9000 > /dev/null || exit 9
mc --config-dir "$d" ls own/odp-lineage > /dev/null || exit 9
for call in "accesskey create own" "user add own pipeline-oncall-agent new-secret-1"; do
  [[ "$(mc --config-dir "$d" admin $call --json)" == *"Access Denied"* ]] || exit 8
done
"""
    login = f"{minio.USER}\n{password('minio')}\n"
    Compose().bash("minio", script, text=login)  # An exit status fails the test.


# --- Rotation, removal and logs: last, they change the accounts -----------


def test_rotation_ends_the_old_password_and_session() -> None:
    old = {name: password(name) for name in ("minio", "postgres")}
    session = connect()
    sts = boto3.client(
        "sts",
        endpoint_url=os.environ["MINIO_ENDPOINT_URL"],
        aws_access_key_id=minio.USER,
        aws_secret_access_key=old["minio"],
        region_name="us-east-1",
    )
    role = {"RoleArn": "arn:aws:iam::123456789012:role/x", "RoleSessionName": "odp218"}
    made = sts.assume_role(**role)["Credentials"]
    token = boto3.client(
        "s3",
        endpoint_url=os.environ["MINIO_ENDPOINT_URL"],
        aws_access_key_id=made["AccessKeyId"],
        aws_secret_access_key=made["SecretAccessKey"],
        aws_session_token=made["SessionToken"],
        region_name="us-east-1",
    )
    bucket = READABLE[0]
    assert s3_error(token.list_objects_v2, Bucket=bucket) == "allowed"
    done = command("--rotate minio --rotate postgres")
    assert done.returncode == 0, done.stderr

    with pytest.raises(psycopg.OperationalError):
        session.execute("SELECT 1")
    with pytest.raises(psycopg.OperationalError, match="authentication failed"):
        connect(user=postgres.USER, password=old["postgres"])
    connect().close()
    assert s3_error(token.list_objects_v2, Bucket=bucket) != "allowed"
    refused = s3_error(s3(old["minio"]).list_objects_v2, Bucket=bucket)
    assert refused == "SignatureDoesNotMatch"
    assert s3_error(s3().list_objects_v2, Bucket=bucket) == "allowed"


def test_removal_leaves_no_account_and_no_password_in_a_log() -> None:
    last = password("minio")
    done = command("--remove minio --remove postgres")
    assert done.returncode == 0, done.stderr

    assert list(SECRETS.iterdir()) == []
    roles = admin(f"SELECT count(*) FROM pg_roles WHERE rolname = '{postgres.USER}'")
    assert roles == [(0,)]
    gone = s3_error(s3(last).list_objects_v2, Bucket=READABLE[0])
    assert gone == "InvalidAccessKeyId"
    logs = ""
    for name in ("odp-218-postgres", "odp-218-minio"):
        shown = subprocess.run(
            ["docker", "logs", name], capture_output=True, text=True, check=True
        )
        logs += shown.stdout + shown.stderr
    assert f'ALTER ROLE "{postgres.USER}"' in logs  # Statements are logged.
    made = len(seen)
    assert made == 4
    assert not any(value in logs for value in seen)

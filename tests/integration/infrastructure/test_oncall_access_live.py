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

import psycopg
import pytest
from botocore.exceptions import ClientError

from open_data_platform.ingestion.coverage import CoverageRecord, PostgresCoverageLedger
from open_data_platform.lakehouse.run_log import PostgresRunLog, StepRun
from open_data_platform.object_storage import client_from_env, create_s3_client
from open_data_platform.oncall_access import minio, postgres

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


def rights() -> list[tuple]:
    return admin(
        "SELECT datname, datacl::text FROM pg_database UNION ALL "
        "SELECT rolname, rolconfig::text FROM pg_roles ORDER BY 1, 2"
    )


@pytest.fixture(scope="module", autouse=True)
def accounts() -> Iterator[None]:
    """A stack as the platform leaves it, then the two accounts."""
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

    done = command()
    assert done.returncode == 0, done.stderr
    for login in ("odp_cdc", "odp_source_reader"):  # The accepted loss.
        assert f"{login} (postgres), {login} (template1)" in done.stdout
    first = password("minio"), password("postgres")
    again = command()
    assert again.returncode == 0, again.stderr
    assert "no existing login loses access" in again.stdout
    assert (password("minio"), password("postgres")) == first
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


# --- Rotation, removal and logs: last, they change the accounts -----------


def test_rotation_ends_the_old_password_and_session() -> None:
    old = {name: password(name) for name in ("minio", "postgres")}
    session = connect()
    done = command("--rotate minio --rotate postgres")
    assert done.returncode == 0, done.stderr

    with pytest.raises(psycopg.OperationalError):
        session.execute("SELECT 1")
    with pytest.raises(psycopg.OperationalError, match="authentication failed"):
        connect(user=postgres.USER, password=old["postgres"])
    connect().close()
    bucket = READABLE[0]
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
    assert len(seen) == 4
    assert not any(value in logs for value in seen)

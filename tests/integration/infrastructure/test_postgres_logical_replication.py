"""Logical replication prerequisites on the Compose PostgreSQL (ODP-43).

Each test runs on temporary databases, never ``POSTGRES_DB``: one plays the
olist-synth source and two play platform state (``AIRFLOW_DB`` and
``ICEBERG_CATALOG_DB``). The roles are cluster-wide and keep the passwords from
the environment, the same values ``make source-roles`` sets.
"""

from __future__ import annotations

import json
import os
import uuid
from collections.abc import Callable, Iterator
from datetime import UTC, datetime
from typing import Any

import psycopg
import pytest
from botocore.exceptions import BotoCoreError, ClientError, EndpointConnectionError
from psycopg import errors, sql

from open_data_platform.ingestion.coverage import DAILY, PostgresCoverageLedger
from open_data_platform.ingestion.olist_synth_cdc import (
    DATASETS,
    apply_olist_synth_schema,
    connect_from_env,
    connect_reader_from_env,
    default_fixture_path,
    extract_olist_synth_cdc,
    seed_synthetic,
)
from open_data_platform.ingestion.olist_synth_cdc.roles import (
    PUBLICATION,
    libpq_encrypt,
    role_settings,
    setup_source_roles,
)
from open_data_platform.lakehouse.medallion_build import ensure_catalog_database
from open_data_platform.object_storage import client_from_env

pytestmark = pytest.mark.integration

_DAY_START = datetime(2026, 10, 17, tzinfo=UTC)
_DAY_END = datetime(2026, 10, 18, tzinfo=UTC)
_INGESTION_TS = datetime(2026, 10, 25, 15, tzinfo=UTC)
_REQUIRED = (
    "POSTGRES_USER",
    "POSTGRES_PASSWORD",
    "ODP_SOURCE_READER_PASSWORD",
    "ODP_CDC_PASSWORD",
)


def _connect(env: dict[str, str], dbname: str, **overrides: Any) -> psycopg.Connection:
    settings: dict[str, Any] = {
        "host": env.get("POSTGRES_HOST", "").strip() or "localhost",
        "port": int(env.get("POSTGRES_PORT", "").strip() or "5432"),
        "user": env["POSTGRES_USER"],
        "password": env["POSTGRES_PASSWORD"],
        "dbname": dbname,
        "autocommit": True,
        "connect_timeout": 5,
    }
    settings.update(overrides)
    return psycopg.connect(**settings)


def _reader_user(env: dict[str, str]) -> str:
    return env.get("ODP_SOURCE_READER_USER", "").strip() or "odp_source_reader"


def _as_cdc(env: dict[str, str], dbname: str) -> psycopg.Connection:
    return _connect(
        env,
        dbname,
        user=env.get("ODP_CDC_USER", "").strip() or "odp_cdc",
        password=env["ODP_CDC_PASSWORD"],
    )


def _setup(env: dict[str, str]) -> None:
    connection = connect_from_env(env)
    try:
        apply_olist_synth_schema(connection)
        setup_source_roles(
            connection, role_settings(env), encrypt=libpq_encrypt(connection)
        )
    finally:
        connection.close()


@pytest.fixture
def source_env() -> Iterator[dict[str, str]]:
    """A seeded source database with roles and publication, plus platform DBs."""
    missing = [name for name in _REQUIRED if not os.environ.get(name)]
    if missing:
        pytest.skip(f"Missing settings: {', '.join(missing)}")
    env = dict(os.environ)
    suffix = uuid.uuid4().hex[:10]
    source, airflow, catalog = (
        f"odp_it_src_{suffix}",
        f"odp_it_af_{suffix}",
        f"odp_it_cat_{suffix}",
    )
    try:
        admin = _connect(env, "postgres")
    except psycopg.OperationalError as exc:
        pytest.skip(f"PostgreSQL not reachable: {type(exc).__name__}")
    with admin:
        scratch = {
            **env,
            "POSTGRES_DB": source,
            "AIRFLOW_DB": airflow,
            "ICEBERG_CATALOG_DB": catalog,
        }
        try:
            for name in (source, airflow, catalog):
                admin.execute(
                    sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name))
                )
            with _connect(env, airflow) as platform:
                platform.execute("CREATE TABLE platform_state (id int PRIMARY KEY)")
            _setup(scratch)
            seeder = connect_from_env(scratch)
            try:
                seed_synthetic(seeder)
            finally:
                seeder.close()
            yield scratch
        finally:
            admin.execute(
                "SELECT pg_drop_replication_slot(slot_name) "
                "FROM pg_replication_slots WHERE database = %s",
                (source,),
            )
            for name in (source, airflow, catalog):
                admin.execute(
                    sql.SQL("DROP DATABASE IF EXISTS {} WITH (FORCE)").format(
                        sql.Identifier(name)
                    )
                )


def test_the_server_runs_logical_wal_with_a_slot_cap() -> None:
    env = dict(os.environ)
    if not env.get("POSTGRES_USER") or not env.get("POSTGRES_PASSWORD"):
        pytest.skip("Missing PostgreSQL settings")
    try:
        connection = _connect(env, "postgres")
    except psycopg.OperationalError as exc:
        pytest.skip(f"PostgreSQL not reachable: {type(exc).__name__}")
    with connection:
        assert connection.execute("SHOW wal_level").fetchone() == ("logical",)
        assert connection.execute("SHOW max_slot_wal_keep_size").fetchone() == ("1GB",)


def test_reader_reads_the_source_and_nothing_else(source_env: dict[str, str]) -> None:
    with connect_reader_from_env(source_env) as reader:
        reader.autocommit = True
        count = reader.execute("SELECT count(*) FROM olist_synth.orders").fetchone()
        assert count is not None and count[0] > 0
        with pytest.raises(errors.ReadOnlySqlTransaction):
            reader.execute("DELETE FROM olist_synth.orders")
        reader.execute("SET default_transaction_read_only = off")
        with pytest.raises(errors.InsufficientPrivilege):
            reader.execute("DELETE FROM olist_synth.orders")
        with pytest.raises(errors.InsufficientPrivilege):
            reader.execute("CREATE TABLE olist_synth.planted (id int)")
    for platform in (source_env["AIRFLOW_DB"], source_env["ICEBERG_CATALOG_DB"]):
        with pytest.raises(psycopg.OperationalError, match="permission denied"):
            _connect(
                source_env,
                platform,
                user=_reader_user(source_env),
                password=source_env["ODP_SOURCE_READER_PASSWORD"],
            )


def test_cdc_role_decodes_source_changes_through_the_publication(
    source_env: dict[str, str],
) -> None:
    source = source_env["POSTGRES_DB"]
    with _connect(source_env, source) as admin:
        published = admin.execute(
            "SELECT schemaname, tablename FROM pg_publication_tables "
            "WHERE pubname = %s ORDER BY tablename",
            (PUBLICATION,),
        ).fetchall()
        assert published == sorted(
            [("olist_synth", name) for name in DATASETS], key=lambda row: row[1]
        )
    slot = f"odp_it_{uuid.uuid4().hex[:10]}"
    with _as_cdc(source_env, source) as cdc:
        cdc.execute(
            "SELECT pg_create_logical_replication_slot(%s, 'pgoutput', true)", (slot,)
        )
        with _connect(source_env, source) as admin:
            admin.execute(
                "UPDATE olist_synth.orders SET order_status = order_status "
                "WHERE order_id = (SELECT min(order_id) FROM olist_synth.orders)"
            )
            admin.execute("CREATE TABLE public.not_published (id int PRIMARY KEY)")
            admin.execute("INSERT INTO public.not_published VALUES (1)")
        changes = cdc.execute(
            "SELECT data FROM pg_logical_slot_peek_binary_changes("
            "%s, NULL, NULL, 'proto_version', '1', 'publication_names', %s)",
            (slot, PUBLICATION),
        ).fetchall()
        kinds = [bytes(row[0])[:1] for row in changes]
        assert kinds.count(b"U") == 1
        assert b"I" not in kinds
        with pytest.raises(errors.InsufficientPrivilege):
            cdc.execute("DELETE FROM olist_synth.orders")
    for platform in (source_env["AIRFLOW_DB"], source_env["ICEBERG_CATALOG_DB"]):
        with pytest.raises(psycopg.OperationalError, match="permission denied"):
            _as_cdc(source_env, platform)


def test_source_tables_replicate_deletes_by_primary_key(
    source_env: dict[str, str],
) -> None:
    with _connect(source_env, source_env["POSTGRES_DB"]) as admin:
        rows = admin.execute(
            "SELECT c.relname, c.relreplident, "
            "EXISTS (SELECT 1 FROM pg_index i WHERE i.indrelid = c.oid "
            "AND i.indisprimary) "
            "FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
            "WHERE n.nspname = 'olist_synth' AND c.relkind = 'r' ORDER BY 1"
        ).fetchall()
    assert rows == [(name, "d", True) for name in sorted(DATASETS)]


def _grants(env: dict[str, str]) -> list[tuple[Any, ...]]:
    with _connect(env, env["POSTGRES_DB"]) as admin:
        return admin.execute(
            "SELECT r.rolname, r.rolsuper, r.rolreplication, r.rolcreaterole, "
            "r.rolcreatedb, r.rolconfig, "
            "has_table_privilege(r.rolname, 'olist_synth.orders', 'SELECT'), "
            "has_table_privilege(r.rolname, 'olist_synth.orders', 'INSERT'), "
            "has_database_privilege(r.rolname, %s, 'CONNECT'), "
            "has_database_privilege(r.rolname, %s, 'CONNECT'), "
            "(SELECT count(*) FROM pg_publication_tables WHERE pubname = %s) "
            "FROM pg_roles r WHERE r.rolname IN ('odp_source_reader', 'odp_cdc') "
            "ORDER BY 1",
            (env["AIRFLOW_DB"], env["ICEBERG_CATALOG_DB"], PUBLICATION),
        ).fetchall()


def test_setup_is_idempotent(source_env: dict[str, str]) -> None:
    before = _grants(source_env)

    _setup(source_env)

    assert _grants(source_env) == before
    assert before == [
        (
            "odp_cdc",
            False,
            True,
            False,
            False,
            None,
            True,
            False,
            False,
            False,
            len(DATASETS),
        ),
        (
            "odp_source_reader",
            False,
            False,
            False,
            False,
            ["default_transaction_read_only=on"],
            True,
            False,
            False,
            False,
            len(DATASETS),
        ),
    ]


def _minio_or_skip() -> Any:
    required = ("MINIO_ENDPOINT_URL", "MINIO_ROOT_USER", "MINIO_ROOT_PASSWORD")
    missing = [name for name in required if not os.environ.get(name)]
    if missing:
        pytest.skip(f"Missing MinIO settings: {', '.join(missing)}")
    client = client_from_env(dict(os.environ))
    try:
        client.list_buckets()
    except (EndpointConnectionError, ClientError, BotoCoreError, OSError) as exc:
        pytest.skip(f"MinIO not reachable: {type(exc).__name__}")
    return client


def test_batch_extract_runs_on_the_reader_role(
    source_env: dict[str, str],
    test_raw_bucket: str,
    purge_executions: Callable[[Any, str, str], None],
) -> None:
    client = _minio_or_skip()
    execution_id = f"odp43-{uuid.uuid4().hex}"
    purge_executions(client, test_raw_bucket, execution_id)
    ledger = PostgresCoverageLedger(source_env)
    connection = connect_reader_from_env(source_env)
    try:
        assert connection.info.user == _reader_user(source_env)
        results = extract_olist_synth_cdc(
            client,
            connection,
            bucket=test_raw_bucket,
            execution_id=execution_id,
            window_start=_DAY_START,
            window_end=_DAY_END,
            ingestion_ts=_INGESTION_TS,
            coverage=ledger,
            frequency=DAILY,
        )
    finally:
        connection.close()
    fixture = json.loads(default_fixture_path().read_text(encoding="utf-8"))
    assert len(results) == len(DATASETS)
    for dataset in DATASETS:
        expected = sum(
            1
            for row in fixture[dataset]
            if _DAY_START
            <= datetime.fromisoformat(row["updated_at"].replace("Z", "+00:00"))
            < _DAY_END
        )
        match = next(item for item in results if f"/{dataset}/" in item.key)
        body = client.get_object(Bucket=match.bucket, Key=match.key)["Body"].read()
        assert len(json.loads(body)) == expected
    with _connect(source_env, source_env["ICEBERG_CATALOG_DB"]) as catalog:
        recorded = catalog.execute(
            "SELECT count(*) FROM ingestion_state.extract_coverage "
            "WHERE execution_id = %s",
            (execution_id,),
        ).fetchone()
    assert recorded is not None and recorded[0] == len(DATASETS)


def test_a_new_catalog_database_is_closed_to_public() -> None:
    env = dict(os.environ)
    if not env.get("POSTGRES_USER") or not env.get("POSTGRES_PASSWORD"):
        pytest.skip("Missing PostgreSQL settings")
    env.setdefault("POSTGRES_HOST", "localhost")
    name = f"odp_it_cat_{uuid.uuid4().hex[:10]}"
    try:
        admin = _connect(env, "postgres")
    except psycopg.OperationalError as exc:
        pytest.skip(f"PostgreSQL not reachable: {type(exc).__name__}")
    with admin:
        try:
            ensure_catalog_database({**env, "ICEBERG_CATALOG_DB": name})
            row = admin.execute(
                "SELECT has_database_privilege('public', %s, 'CONNECT'), "
                "has_database_privilege(%s, %s, 'CONNECT')",
                (name, _reader_user(env), name),
            ).fetchone()
        finally:
            admin.execute(
                sql.SQL("DROP DATABASE IF EXISTS {} WITH (FORCE)").format(
                    sql.Identifier(name)
                )
            )
    assert row == (False, False)

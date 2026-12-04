"""Unit tests for the source roles and the CDC publication (ODP-43). No database."""

from __future__ import annotations

import logging

import pytest
from psycopg import sql

from open_data_platform.ingestion.olist_synth_cdc import (
    OlistSynthCdcError,
    main,
    reader_settings,
)
from open_data_platform.ingestion.olist_synth_cdc.roles import (
    CDC_USER_DEFAULT,
    PUBLICATION,
    READER_USER_DEFAULT,
    SourceRolesError,
    role_settings,
    role_statements,
    setup_source_roles,
)

READER_SECRET = "planted-reader-secret"
CDC_SECRET = "planted-cdc-secret"


def _env(**overrides: str) -> dict[str, str]:
    env = {
        "POSTGRES_USER": "odp",
        "POSTGRES_PASSWORD": "admin-secret",
        "POSTGRES_DB": "odp",
        "AIRFLOW_DB": "airflow",
        "ICEBERG_CATALOG_DB": "iceberg",
        "ODP_SOURCE_READER_PASSWORD": READER_SECRET,
        "ODP_CDC_PASSWORD": CDC_SECRET,
    }
    env.update(overrides)
    return env


def _scram(password: str, user: str) -> str:
    # Stands in for libpq's client-side SCRAM computation.
    return f"SCRAM-SHA-256$4096:salt-{user}$stored:server-{len(password)}"


def _render(statements: list[sql.Composable]) -> list[str]:
    return [statement.as_string(None) for statement in statements]


def _statements(
    *,
    existing_roles: frozenset[str] = frozenset(),
    existing_databases: frozenset[str] = frozenset({"odp", "airflow", "iceberg"}),
    publication_exists: bool = False,
) -> list[str]:
    return _render(
        role_statements(
            role_settings(_env()),
            existing_roles=existing_roles,
            existing_databases=existing_databases,
            publication_exists=publication_exists,
            encrypt=_scram,
        )
    )


def test_defaults_name_the_two_roles() -> None:
    settings = role_settings(_env())

    assert settings.reader_user == READER_USER_DEFAULT == "odp_source_reader"
    assert settings.cdc_user == CDC_USER_DEFAULT == "odp_cdc"
    assert settings.source_db == "odp"
    assert settings.platform_dbs == ("airflow", "iceberg")


def test_no_planted_password_reaches_the_sql_text() -> None:
    for statements in (
        _statements(),
        _statements(
            existing_roles=frozenset({"odp_source_reader", "odp_cdc"}),
            publication_exists=True,
        ),
    ):
        text = "\n".join(statements)
        assert READER_SECRET not in text
        assert CDC_SECRET not in text
        assert "admin-secret" not in text
        assert text.count("PASSWORD 'SCRAM-SHA-256$") == 2


def test_new_roles_are_created_with_least_privilege() -> None:
    text = "\n".join(_statements())

    assert 'CREATE ROLE "odp_source_reader" WITH LOGIN NOSUPERUSER' in text
    assert 'CREATE ROLE "odp_cdc" WITH LOGIN NOSUPERUSER' in text
    reader = next(s for s in _statements() if 'ROLE "odp_source_reader" WITH' in s)
    cdc = next(s for s in _statements() if 'ROLE "odp_cdc" WITH' in s)
    assert " NOREPLICATION " in reader
    assert " REPLICATION " in cdc
    for statement in (reader, cdc):
        for flag in ("NOCREATEDB", "NOCREATEROLE", "NOBYPASSRLS"):
            assert flag in statement
    assert (
        'ALTER ROLE "odp_source_reader" SET default_transaction_read_only = on' in text
    )


def test_existing_roles_are_altered_not_created() -> None:
    text = "\n".join(
        _statements(existing_roles=frozenset({"odp_source_reader", "odp_cdc"}))
    )

    assert "CREATE ROLE" not in text
    assert 'ALTER ROLE "odp_source_reader" WITH LOGIN' in text
    assert 'ALTER ROLE "odp_cdc" WITH LOGIN' in text


def test_grants_are_read_only_on_the_source_schema() -> None:
    text = "\n".join(_statements())

    assert 'GRANT CONNECT ON DATABASE "odp" TO "odp_source_reader", "odp_cdc"' in text
    assert 'GRANT USAGE ON SCHEMA "olist_synth"' in text
    assert 'GRANT SELECT ON ALL TABLES IN SCHEMA "olist_synth"' in text
    assert (
        'ALTER DEFAULT PRIVILEGES FOR ROLE "odp" IN SCHEMA "olist_synth" '
        'GRANT SELECT ON TABLES TO "odp_source_reader", "odp_cdc"'
    ) in text
    for verb in ("INSERT", "UPDATE", "DELETE", "TRUNCATE", "ALL PRIVILEGES"):
        assert f"GRANT {verb}" not in text


def test_platform_databases_are_closed_to_public() -> None:
    text = "\n".join(_statements())

    assert 'REVOKE CONNECT, TEMPORARY ON DATABASE "airflow" FROM PUBLIC' in text
    assert 'REVOKE CONNECT, TEMPORARY ON DATABASE "iceberg" FROM PUBLIC' in text
    assert 'ON DATABASE "odp" FROM PUBLIC' not in text


def test_a_platform_database_not_created_yet_is_skipped() -> None:
    text = "\n".join(_statements(existing_databases=frozenset({"odp", "airflow"})))

    assert '"airflow" FROM PUBLIC' in text
    assert '"iceberg"' not in text


def test_publication_covers_the_source_schema_only() -> None:
    created = "\n".join(_statements())
    kept = "\n".join(_statements(publication_exists=True))

    assert (
        f'CREATE PUBLICATION "{PUBLICATION}" FOR TABLES IN SCHEMA "olist_synth"'
        in created
    )
    assert f'ALTER PUBLICATION "{PUBLICATION}" SET TABLES IN SCHEMA "olist_synth"' in (
        kept
    )
    assert "CREATE PUBLICATION" not in kept
    assert "FOR ALL TABLES" not in created + kept


@pytest.mark.parametrize("name", ["ODP_SOURCE_READER_PASSWORD", "ODP_CDC_PASSWORD"])
def test_setup_refuses_a_missing_password(name: str) -> None:
    with pytest.raises(SourceRolesError, match=name):
        role_settings(_env(**{name: "  "}))


@pytest.mark.parametrize(
    ("name", "value"),
    [
        ("ODP_SOURCE_READER_USER", "odp"),
        ("ODP_CDC_USER", "odp"),
        ("ODP_CDC_USER", "odp_source_reader"),
    ],
)
def test_setup_refuses_roles_that_collide(name: str, value: str) -> None:
    with pytest.raises(SourceRolesError, match="distinct"):
        role_settings(_env(**{name: value}))


@pytest.mark.parametrize("name", ["AIRFLOW_DB", "ICEBERG_CATALOG_DB"])
def test_setup_refuses_platform_state_on_the_source_database(name: str) -> None:
    with pytest.raises(SourceRolesError, match="separate"):
        role_settings(_env(**{name: "odp"}))


@pytest.mark.parametrize(
    "name", ["ODP_SOURCE_READER_USER", "ODP_CDC_USER", "POSTGRES_DB", "AIRFLOW_DB"]
)
def test_setup_refuses_an_identifier_that_is_not_simple(name: str) -> None:
    with pytest.raises(SourceRolesError, match=name):
        role_settings(_env(**{name: 'x"; DROP ROLE odp; --'}))


def test_a_plain_text_verifier_is_refused() -> None:
    with pytest.raises(SourceRolesError, match="SCRAM"):
        role_statements(
            role_settings(_env()),
            existing_roles=frozenset(),
            existing_databases=frozenset({"odp"}),
            publication_exists=False,
            encrypt=lambda password, _user: password,
        )


class _Cursor:
    def __init__(self, connection: _Connection) -> None:
        self._connection = connection
        self._result: list[tuple[object, ...]] = []

    def __enter__(self) -> _Cursor:
        return self

    def __exit__(self, *_args: object) -> None:
        return None

    def execute(self, query: object, params: object = None) -> None:
        text = query.as_string(None) if isinstance(query, sql.Composable) else query
        self._connection.executed.append(str(text))
        if "FROM pg_roles" in str(text):
            self._result = [("odp_cdc",)]
        elif "FROM pg_database" in str(text):
            self._result = [("odp",), ("airflow",)]
        elif "FROM pg_publication" in str(text):
            self._result = []
        else:
            self._result = []

    def fetchall(self) -> list[tuple[object, ...]]:
        return self._result


class _Connection:
    def __init__(self) -> None:
        self.executed: list[str] = []
        self.committed = False
        self.rolled_back = False

    def cursor(self) -> _Cursor:
        return _Cursor(self)

    def commit(self) -> None:
        self.committed = True

    def rollback(self) -> None:
        self.rolled_back = True


def test_setup_runs_in_one_transaction_and_logs_no_secret(
    caplog: pytest.LogCaptureFixture,
) -> None:
    connection = _Connection()
    caplog.set_level(logging.DEBUG)

    setup_source_roles(connection, role_settings(_env()), encrypt=_scram)

    assert connection.committed is True
    text = "\n".join(connection.executed)
    assert 'CREATE ROLE "odp_source_reader"' in text
    assert 'ALTER ROLE "odp_cdc" WITH LOGIN' in text
    assert '"iceberg"' not in text
    for secret in (READER_SECRET, CDC_SECRET, "admin-secret"):
        assert secret not in text
        assert secret not in caplog.text


def test_reader_settings_use_the_reader_role() -> None:
    settings = reader_settings(_env(POSTGRES_HOST="postgres"))

    assert settings["user"] == "odp_source_reader"
    assert settings["password"] == READER_SECRET
    assert settings["dbname"] == "odp"
    assert settings["host"] == "postgres"


def test_reader_settings_never_fall_back_to_the_admin_role() -> None:
    with pytest.raises(OlistSynthCdcError, match="ODP_SOURCE_READER_PASSWORD"):
        reader_settings(_env(ODP_SOURCE_READER_PASSWORD=""))
    with pytest.raises(OlistSynthCdcError, match="distinct"):
        reader_settings(_env(ODP_SOURCE_READER_USER="odp"))


def test_extract_cli_refuses_a_missing_reader_password_before_connecting(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    for name, value in _env(ODP_RAW_BUCKET="odp-raw").items():
        monkeypatch.setenv(name, value)
    monkeypatch.delenv("ODP_SOURCE_READER_PASSWORD")

    def explode(_env: object) -> None:
        msg = "connected"
        raise AssertionError(msg)

    monkeypatch.setattr(
        "open_data_platform.ingestion.olist_synth_cdc.connect_reader_from_env",
        explode,
    )

    code = main(
        [
            "extract",
            "--window-start",
            "2026-10-17T00:00:00Z",
            "--window-end",
            "2026-10-18T00:00:00Z",
            "--execution-id",
            "run-001",
        ]
    )

    assert code == 1


def test_setup_roles_cli_refuses_a_missing_password_before_connecting(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    for name, value in _env().items():
        monkeypatch.setenv(name, value)
    monkeypatch.delenv("ODP_CDC_PASSWORD")

    def explode(_env: object) -> None:
        msg = "connected"
        raise AssertionError(msg)

    monkeypatch.setattr(
        "open_data_platform.ingestion.olist_synth_cdc.connect_from_env", explode
    )

    assert main(["setup-roles"]) == 1
    captured = capsys.readouterr()
    assert READER_SECRET not in captured.out + captured.err

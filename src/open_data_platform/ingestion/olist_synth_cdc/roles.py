"""Least-privilege roles and the CDC publication on the olist-synth source (ODP-43).

The replicated database is ``POSTGRES_DB``. Platform state (Airflow metadata in
``AIRFLOW_DB``; the Iceberg catalog, promotion registry and coverage ledger in
``ICEBERG_CATALOG_DB``) stays in other databases on the same server, and a
publication only covers tables of its own database.

- ``odp_source_reader``: the batch extract. ``SELECT`` on ``olist_synth`` and
  read-only transactions by default.
- ``odp_cdc``: Debezium (ODP-44). ``REPLICATION`` and ``SELECT`` on
  ``olist_synth`` for the initial snapshot. No write privilege.
- Publication ``odp_cdc_olist_synth`` on every table of ``olist_synth``.

Passwords never reach SQL text: libpq computes the SCRAM-SHA-256 verifier on the
client and only the verifier is sent, as ``psql``'s ``\\password`` does. The
setup is idempotent and runs in one transaction, as the platform admin.
"""

from __future__ import annotations

import re
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Protocol

import psycopg
from psycopg import sql

from open_data_platform.ingestion.pipeline_log import log_stage

SOURCE_SCHEMA = "olist_synth"
PUBLICATION = "odp_cdc_olist_synth"
READER_USER_DEFAULT = "odp_source_reader"
CDC_USER_DEFAULT = "odp_cdc"
_PUBLISH = "insert, update, delete, truncate"
_SCRAM_PREFIX = "SCRAM-SHA-256$"
_IDENT_RE = re.compile(r"^[a-z][a-z0-9_]*$")
_COMMON_FLAGS = "NOSUPERUSER NOCREATEDB NOCREATEROLE NOBYPASSRLS"

Encrypt = Callable[[str, str], str]


class SourceRolesError(Exception):
    """A role setting is missing or unsafe, or the setup failed."""


class _Cursor(Protocol):
    def __enter__(self) -> _Cursor: ...
    def __exit__(self, *args: object) -> object: ...
    def execute(self, query: sql.Composable | str, params: object = ...) -> object: ...
    def fetchall(self) -> list[tuple[object, ...]]: ...


class _Connection(Protocol):
    def cursor(self) -> _Cursor: ...
    def commit(self) -> None: ...
    def rollback(self) -> None: ...


@dataclass(frozen=True)
class RoleSettings:
    """Names and passwords the setup needs. ``repr`` hides the passwords."""

    admin_user: str
    source_db: str
    platform_dbs: tuple[str, ...]
    reader_user: str
    cdc_user: str
    reader_password: str
    cdc_password: str

    def __repr__(self) -> str:
        return (
            f"RoleSettings(source_db={self.source_db!r}, "
            f"reader_user={self.reader_user!r}, cdc_user={self.cdc_user!r})"
        )


def _identifier(env: Mapping[str, str], name: str, default: str | None) -> str:
    value = env.get(name, "").strip() or (default or "")
    if not _IDENT_RE.fullmatch(value):
        msg = f"{name} must be a simple identifier"
        raise SourceRolesError(msg)
    return value


def _password(env: Mapping[str, str], name: str) -> str:
    value = env.get(name, "")
    if not value.strip():
        msg = f"{name} is required"
        raise SourceRolesError(msg)
    return value


def reader_user(env: Mapping[str, str]) -> str:
    """Return the batch extract role, which must not be the platform admin."""
    user = _identifier(env, "ODP_SOURCE_READER_USER", READER_USER_DEFAULT)
    if user == env.get("POSTGRES_USER", "").strip():
        msg = "ODP_SOURCE_READER_USER must be distinct from POSTGRES_USER"
        raise SourceRolesError(msg)
    return user


def role_settings(env: Mapping[str, str]) -> RoleSettings:
    """Read and check the setup settings before any connection."""
    admin = _identifier(env, "POSTGRES_USER", None)
    source_db = _identifier(env, "POSTGRES_DB", None)
    platform = tuple(
        dict.fromkeys(
            (
                _identifier(env, "AIRFLOW_DB", "airflow"),
                _identifier(env, "ICEBERG_CATALOG_DB", "iceberg"),
            )
        )
    )
    if source_db in platform:
        msg = "platform state must live in a database separate from POSTGRES_DB"
        raise SourceRolesError(msg)
    reader = reader_user(env)
    cdc = _identifier(env, "ODP_CDC_USER", CDC_USER_DEFAULT)
    if len({admin, reader, cdc}) != 3:  # noqa: PLR2004
        msg = "POSTGRES_USER, ODP_SOURCE_READER_USER and ODP_CDC_USER must be distinct"
        raise SourceRolesError(msg)
    return RoleSettings(
        admin_user=admin,
        source_db=source_db,
        platform_dbs=platform,
        reader_user=reader,
        cdc_user=cdc,
        reader_password=_password(env, "ODP_SOURCE_READER_PASSWORD"),
        cdc_password=_password(env, "ODP_CDC_PASSWORD"),
    )


def _verifier(encrypt: Encrypt, password: str, user: str) -> str:
    verifier = encrypt(password, user)
    if not verifier.startswith(_SCRAM_PREFIX) or password in verifier:
        msg = "password encryption did not return a SCRAM-SHA-256 verifier"
        raise SourceRolesError(msg)
    return verifier


def _role_statement(
    user: str, *, exists: bool, replication: bool, verifier: str
) -> sql.Composed:
    verb = "ALTER" if exists else "CREATE"
    flags = f"LOGIN {_COMMON_FLAGS} {'REPLICATION' if replication else 'NOREPLICATION'}"
    return sql.SQL("{verb} ROLE {user} WITH {flags} PASSWORD {verifier}").format(
        verb=sql.SQL(verb),
        user=sql.Identifier(user),
        flags=sql.SQL(flags),
        verifier=sql.Literal(verifier),
    )


def role_statements(
    settings: RoleSettings,
    *,
    existing_roles: frozenset[str],
    existing_databases: frozenset[str],
    publication_exists: bool,
    encrypt: Encrypt,
) -> list[sql.Composable]:
    """Build the setup statements. Only SCRAM verifiers reach the SQL text."""
    reader = sql.Identifier(settings.reader_user)
    cdc = sql.Identifier(settings.cdc_user)
    both = sql.SQL(", ").join([reader, cdc])
    schema = sql.Identifier(SOURCE_SCHEMA)
    publication = sql.Identifier(PUBLICATION)
    statements: list[sql.Composable] = [
        _role_statement(
            settings.reader_user,
            exists=settings.reader_user in existing_roles,
            replication=False,
            verifier=_verifier(encrypt, settings.reader_password, settings.reader_user),
        ),
        _role_statement(
            settings.cdc_user,
            exists=settings.cdc_user in existing_roles,
            replication=True,
            verifier=_verifier(encrypt, settings.cdc_password, settings.cdc_user),
        ),
        sql.SQL("ALTER ROLE {} SET default_transaction_read_only = on").format(reader),
        sql.SQL("GRANT CONNECT ON DATABASE {} TO {}").format(
            sql.Identifier(settings.source_db), both
        ),
    ]
    statements.extend(
        sql.SQL("REVOKE CONNECT, TEMPORARY ON DATABASE {} FROM PUBLIC").format(
            sql.Identifier(name)
        )
        for name in settings.platform_dbs
        if name in existing_databases
    )
    statements.extend(
        [
            sql.SQL("GRANT USAGE ON SCHEMA {} TO {}").format(schema, both),
            sql.SQL("GRANT SELECT ON ALL TABLES IN SCHEMA {} TO {}").format(
                schema, both
            ),
            sql.SQL(
                "ALTER DEFAULT PRIVILEGES FOR ROLE {} IN SCHEMA {} "
                "GRANT SELECT ON TABLES TO {}"
            ).format(sql.Identifier(settings.admin_user), schema, both),
        ]
    )
    if publication_exists:
        statements.extend(
            [
                sql.SQL("ALTER PUBLICATION {} SET TABLES IN SCHEMA {}").format(
                    publication, schema
                ),
                sql.SQL("ALTER PUBLICATION {} SET (publish = {})").format(
                    publication, sql.Literal(_PUBLISH)
                ),
            ]
        )
    else:
        statements.append(
            sql.SQL(
                "CREATE PUBLICATION {} FOR TABLES IN SCHEMA {} WITH (publish = {})"
            ).format(publication, schema, sql.Literal(_PUBLISH))
        )
    return statements


def libpq_encrypt(connection: psycopg.Connection) -> Encrypt:
    """SCRAM-SHA-256 verifier computed by libpq on the client."""

    def encrypt(password: str, user: str) -> str:
        return connection.pgconn.encrypt_password(
            password.encode(), user.encode(), b"scram-sha-256"
        ).decode()

    return encrypt


def _names(cursor: _Cursor, query: str, params: tuple[object, ...]) -> frozenset[str]:
    cursor.execute(query, params)
    return frozenset(str(row[0]) for row in cursor.fetchall())


def setup_source_roles(
    connection: _Connection,
    settings: RoleSettings,
    *,
    encrypt: Encrypt,
) -> None:
    """Create or update the roles, grants and publication in one transaction.

    ``connection`` is the platform admin on ``POSTGRES_DB`` with the
    ``olist_synth`` schema applied.
    """
    try:
        with connection.cursor() as cursor:
            roles = _names(
                cursor,
                "SELECT rolname FROM pg_roles WHERE rolname = ANY(%s)",
                ([settings.reader_user, settings.cdc_user],),
            )
            databases = _names(
                cursor,
                "SELECT datname FROM pg_database WHERE datname = ANY(%s)",
                (list(settings.platform_dbs),),
            )
            publications = _names(
                cursor,
                "SELECT pubname FROM pg_publication WHERE pubname = %s",
                (PUBLICATION,),
            )
            statements = role_statements(
                settings,
                existing_roles=roles,
                existing_databases=databases,
                publication_exists=PUBLICATION in publications,
                encrypt=encrypt,
            )
            for statement in statements:
                cursor.execute(statement)
        connection.commit()
    except psycopg.Error as exc:
        connection.rollback()
        msg = "PostgreSQL source role setup failed"
        raise SourceRolesError(msg) from exc
    log_stage(
        "source_roles_ready",
        publication=PUBLICATION,
        roles_created=2 - len(roles),
        platform_databases_closed=len(databases),
    )

"""The PostgreSQL role: ``SELECT`` on the two state schemas (ODP-218).

Both are in the catalog database. ``psql`` runs in the PostgreSQL container as
the platform user. The password never leaves this process: PostgreSQL gets its
SCRAM verifier, as with ``psql``'s ``\\password``.

Every login gets some rights through ``PUBLIC``: it may connect to any database,
make large objects and take advisory locks. They are closed here, after a check
that no existing login needs them.
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import os
from collections.abc import Mapping

from open_data_platform.ingestion.olist_synth_cdc.roles import (
    CDC_USER_DEFAULT,
    READER_USER_DEFAULT,
)
from open_data_platform.oncall_access.compose import Compose, OncallAccessError

SERVICE = "postgres"
USER = "pipeline_oncall_agent"
SCHEMAS = ("lakehouse_state", "ingestion_state")
SOURCE_LOGINS = {
    "ODP_SOURCE_READER_USER": READER_USER_DEFAULT,
    "ODP_CDC_USER": CDC_USER_DEFAULT,
}
_ITERATIONS = 4096  # PostgreSQL's own default.

# VERBOSITY=sqlstate: an error is its code, without the statement or a value.
_PSQL = (
    'exec psql -X -q -A -t -F "|" -v ON_ERROR_STOP=1 -v VERBOSITY=sqlstate '
    '-v catalog="$2" -U "$POSTGRES_USER" -d "$1" -f -'
)

FACTS = f"""SELECT concat_ws('|',
  CASE WHEN current_user = '{USER}' THEN 'platform'
       WHEN EXISTS (SELECT FROM pg_roles WHERE rolname = '{USER}') THEN 'present'
       ELSE 'absent' END,
  (SELECT string_agg(datname, '|' ORDER BY datname)
     FROM pg_database WHERE datallowconn));"""

# Logins that have through PUBLIC, and through nothing else, a right that is closed:
# to connect to a database, or to make temporary tables in the catalog database.
LOSES_ON_SERVER = f"""SELECT r.rolname,
  CASE p WHEN 'TEMPORARY' THEN 'temporary tables in ' ELSE '' END || d.datname
FROM pg_roles r CROSS JOIN pg_database d
  CROSS JOIN unnest(ARRAY['CONNECT', 'TEMPORARY']) p
WHERE r.rolcanlogin AND NOT r.rolsuper AND r.rolname <> '{USER}' AND d.datallowconn
  AND (p = 'CONNECT' OR d.datname = :'catalog'
       AND has_database_privilege(r.oid, d.oid, 'CONNECT'))
  AND EXISTS (
    SELECT FROM aclexplode(coalesce(d.datacl, acldefault('d', d.datdba))) a
    WHERE a.privilege_type = p AND a.grantee = 0)
  AND NOT EXISTS (
    SELECT FROM aclexplode(coalesce(d.datacl, acldefault('d', d.datdba))) a
    WHERE a.privilege_type = p AND a.grantee <> 0
      AND pg_has_role(r.oid, a.grantee, 'USAGE'))
ORDER BY 1, 2;"""

# A large object is a write, a lock can hold back a job of the platform, and a
# message fills the WAL that the CDC slot may keep.
_FUNCTIONS = r"""p.pronamespace = 'pg_catalog'::regnamespace
  AND (p.proname ~ '^pg_(try_)?advisory_'
       OR p.proname IN ('lo_create', 'lo_creat', 'lo_from_bytea',
                       'pg_logical_emit_message'))"""
LOSES_FUNCTIONS = f"""SELECT DISTINCT r.rolname,
  'large objects, locks and WAL messages'
FROM pg_roles r CROSS JOIN pg_proc p
WHERE r.rolcanlogin AND NOT r.rolsuper AND r.rolname <> '{USER}' AND {_FUNCTIONS}
  AND has_database_privilege(r.oid, current_database(), 'CONNECT')
  AND EXISTS (
    SELECT FROM aclexplode(coalesce(p.proacl, acldefault('f', p.proowner))) a
    WHERE a.grantee = 0)
  AND NOT EXISTS (
    SELECT FROM aclexplode(coalesce(p.proacl, acldefault('f', p.proowner))) a
    WHERE a.grantee <> 0 AND pg_has_role(r.oid, a.grantee, 'USAGE'))
ORDER BY 1;"""

# What the role has beyond the plan, or lacks. No row means exactly the plan.
EXCESS_ON_SERVER = f"""SELECT 'is', flag FROM pg_roles r
  CROSS JOIN LATERAL (VALUES
    ('a superuser', r.rolsuper), ('allowed to make roles', r.rolcreaterole),
    ('allowed to make databases', r.rolcreatedb), ('a replica', r.rolreplication),
    ('above row security', r.rolbypassrls)) v(flag, held)
  WHERE r.rolname = '{USER}' AND held
UNION ALL
SELECT 'is a member of', pg_get_userbyid(m.roleid) FROM pg_auth_members m
  WHERE m.member = '{USER}'::regrole
UNION ALL
SELECT 'has ' || p || ' on database', d.datname FROM pg_database d
  CROSS JOIN unnest(ARRAY['CONNECT', 'TEMPORARY', 'CREATE']) p
  WHERE d.datallowconn AND has_database_privilege('{USER}', d.oid, p)
    AND CASE p WHEN 'CONNECT' THEN d.datname <> :'catalog'
               WHEN 'TEMPORARY' THEN d.datname = :'catalog' ELSE true END
UNION ALL
SELECT 'cannot connect to', :'catalog'
  WHERE NOT has_database_privilege('{USER}', :'catalog', 'CONNECT')
UNION ALL
SELECT 'owns something in', coalesce(d.datname, 'the server') FROM pg_shdepend s
  LEFT JOIN pg_database d ON d.oid = s.dbid
  WHERE s.refobjid = '{USER}'::regrole AND s.deptype = 'o';"""

_OURS = f"n.nspname IN ({', '.join(f"'{name}'" for name in SCHEMAS)})"
_NOT_SYSTEM = "n.nspname !~ '^pg_' AND n.nspname <> 'information_schema'"
EXCESS_IN_CATALOG = f"""SELECT 'has ' || p || ' on', c.oid::regclass::text
  FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
  CROSS JOIN unnest(ARRAY['SELECT', 'INSERT', 'UPDATE', 'REFERENCES']) p
  WHERE c.relkind IN ('r', 'p', 'v', 'm', 'f') AND {_NOT_SYSTEM}
    AND has_any_column_privilege('{USER}', c.oid, p)
    AND NOT (p = 'SELECT' AND {_OURS})
UNION ALL
SELECT 'has ' || p || ' on', c.oid::regclass::text
  FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
  CROSS JOIN unnest(ARRAY['DELETE', 'TRUNCATE', 'TRIGGER']) p
  WHERE c.relkind IN ('r', 'p', 'v', 'm', 'f') AND {_NOT_SYSTEM}
    AND has_table_privilege('{USER}', c.oid, p)
UNION ALL
SELECT 'uses sequence', c.oid::regclass::text
  FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
  WHERE {_NOT_SYSTEM} AND CASE WHEN c.relkind = 'S' THEN
    has_sequence_privilege('{USER}', c.oid, 'USAGE, SELECT, UPDATE') END
UNION ALL
SELECT 'cannot read', c.oid::regclass::text
  FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
  WHERE c.relkind IN ('r', 'p', 'v', 'm', 'f') AND {_OURS}
    AND NOT has_table_privilege('{USER}', c.oid, 'SELECT')
UNION ALL
SELECT 'has ' || p || ' on schema', n.nspname::text
  FROM pg_namespace n CROSS JOIN unnest(ARRAY['USAGE', 'CREATE']) p
  WHERE {_NOT_SYSTEM} AND has_schema_privilege('{USER}', n.oid, p)
    AND NOT (p = 'USAGE' AND ({_OURS} OR n.nspname = 'public'))
UNION ALL
SELECT 'runs', p.proname::text FROM pg_proc p
  WHERE {_FUNCTIONS} AND has_function_privilege('{USER}', p.oid, 'EXECUTE');"""

_END_SESSIONS = (
    f"DO $$BEGIN PERFORM pg_terminate_backend(pid) FROM pg_stat_activity "
    f"WHERE usename = '{USER}'; END$$;"
)


def scram_verifier(password: str, *, salt: bytes | None = None) -> str:
    """The form in which PostgreSQL stores a password (RFC 5803)."""
    salt = os.urandom(16) if salt is None else salt
    salted = hashlib.pbkdf2_hmac("sha256", password.encode("ascii"), salt, _ITERATIONS)
    client_key = hmac.digest(salted, b"Client Key", "sha256")
    stored, server, salt64 = (
        base64.b64encode(value).decode("ascii")
        for value in (
            hashlib.sha256(client_key).digest(),
            hmac.digest(salted, b"Server Key", "sha256"),
            salt,
        )
    )
    return f"SCRAM-SHA-256${_ITERATIONS}:{salt64}${stored}:{server}"


def _name(value: str) -> str:
    return '"' + value.replace('"', '""') + '"'


def role_sql(
    password: str, databases: list[str], catalog: str, *, exists: bool, rotate: bool
) -> str:
    """The role, without any right but to connect to the catalog database."""
    user = _name(USER)
    flags = (
        "LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS "
        "NOINHERIT CONNECTION LIMIT 5"
    )
    lines = [
        "BEGIN;",
        f"{'ALTER' if exists else 'CREATE'} ROLE {user} WITH {flags} "
        f"PASSWORD '{scram_verifier(password)}';",
        # The role can change its own settings, for one database too.
        f"ALTER ROLE {user} RESET ALL;",
        f"SELECT format('ALTER ROLE {user} IN DATABASE %I RESET ALL', d.datname) "
        "FROM pg_db_role_setting s JOIN pg_database d ON d.oid = s.setdatabase "
        f"WHERE s.setrole = '{USER}'::regrole \\gexec",
        f"ALTER ROLE {user} SET default_transaction_read_only = on;",
        f"ALTER ROLE {user} SET idle_in_transaction_session_timeout = '60s';",
    ]
    lines += [
        f"REVOKE CONNECT ON DATABASE {_name(database)} FROM PUBLIC;"
        for database in databases
    ]
    lines.append(f"REVOKE TEMPORARY ON DATABASE {_name(catalog)} FROM PUBLIC;")
    lines.append(f"GRANT CONNECT ON DATABASE {_name(catalog)} TO {user};")
    lines.append("COMMIT;")
    if rotate:  # After the commit, or the old password could open another one.
        lines.append(_END_SESSIONS)
    return "\n".join(lines)


def grants_sql() -> str:
    """Runs in the catalog database, as the user that makes the state tables."""
    user = _name(USER)
    schemas = ", ".join(map(_name, SCHEMAS))
    return "\n".join(
        [
            "BEGIN;",
            # The steps of the platform make them with the same statement.
            *(f"CREATE SCHEMA IF NOT EXISTS {name};" for name in SCHEMAS),
            f"GRANT USAGE ON SCHEMA {schemas} TO {user};",
            f"GRANT SELECT ON ALL TABLES IN SCHEMA {schemas} TO {user};",
            f"ALTER DEFAULT PRIVILEGES IN SCHEMA {schemas}",
            f"GRANT SELECT ON TABLES TO {user};",
            "SELECT format('REVOKE EXECUTE ON FUNCTION %s FROM PUBLIC', "
            f"p.oid::regprocedure) FROM pg_proc p WHERE {_FUNCTIONS} \\gexec",
            "COMMIT;",
        ]
    )


class _Server:
    def __init__(self, compose: Compose, env: Mapping[str, str]) -> None:
        self._compose = compose
        self.catalog = env.get("ICEBERG_CATALOG_DB", "").strip() or "iceberg"

    def run(self, database: str, text: str) -> list[list[str]]:
        output = self._compose.bash(SERVICE, _PSQL, database, self.catalog, text=text)
        return [line.split("|") for line in output.splitlines() if line]


def setup(
    compose: Compose, env: Mapping[str, str], password: str, *, rotate: bool
) -> list[str]:
    """Make or repair the role; return what to tell the operator."""
    server = _Server(compose, env)
    [[state, *databases]] = server.run("postgres", FACTS)
    if state == "platform":
        msg = f"postgres: POSTGRES_USER is {USER}, the name of the read-only role"
        raise OncallAccessError(msg)
    losses = _check_losses(server, env, databases)
    print(f"oncall-access: {losses}")  # Now, so that a later failure cannot hide it.
    if server.catalog not in databases:
        name = _name(server.catalog)  # Closed at once, as the platform makes it.
        closed = f"REVOKE CONNECT, TEMPORARY ON DATABASE {name} FROM PUBLIC;"
        server.run("postgres", f"CREATE DATABASE {name};\n{closed}")
        databases.append(server.catalog)
    exists = state == "present"
    server.run(
        "postgres",
        role_sql(password, databases, server.catalog, exists=exists, rotate=rotate),
    )
    server.run(server.catalog, grants_sql())
    excess = server.run("postgres", EXCESS_ON_SERVER)
    excess += server.run(server.catalog, EXCESS_IN_CATALOG)
    if excess:
        found = ", ".join(" ".join(row) for row in excess)
        msg = f"postgres: {USER} does not have exactly the planned rights: {found}"
        raise OncallAccessError(msg)
    return [
        f"postgres: {USER} reads {' and '.join(SCHEMAS)} in {server.catalog}",
    ]


def _check_losses(server: _Server, env: Mapping[str, str], databases: list[str]) -> str:
    """Stop before any change when an existing login would lose a right.

    The two logins of the source reach ``postgres`` and ``template1`` only
    through ``PUBLIC`` and use neither. That loss is accepted (Filipe,
    2027-01-02); the line returned names it.
    """
    lost = server.run("postgres", LOSES_ON_SERVER)
    if server.catalog in databases:
        lost += server.run(server.catalog, LOSES_FUNCTIONS)
    logins = {
        env.get(name, "").strip() or default for name, default in SOURCE_LOGINS.items()
    }
    accepted = [
        row for row in lost if row[0] in logins and row[1] in ("postgres", "template1")
    ]
    refused = [row for row in lost if row not in accepted]
    if refused:
        msg = (
            "postgres: nothing was changed. These logins would lose access: "
            f"{_names(refused)}. "
            "What to do for each: docs/architecture/oncall-access.md"
        )
        raise OncallAccessError(msg)
    if accepted:
        return f"postgres: these logins lose access they do not use: {_names(accepted)}"
    return "postgres: no existing login loses access"


def _names(rows: list[list[str]]) -> str:
    return ", ".join(f"{login} ({what})" for login, what in rows)


def remove(compose: Compose, env: Mapping[str, str]) -> None:
    """Drop the role. The rights of ``PUBLIC`` stay closed."""
    server = _Server(compose, env)
    [[state, *databases]] = server.run("postgres", FACTS)
    if state == "platform":
        msg = f"postgres: POSTGRES_USER is {USER}, the name of the read-only role"
        raise OncallAccessError(msg)
    if state == "absent":
        return
    user = _name(USER)
    server.run("postgres", f"ALTER ROLE {user} NOLOGIN;")
    server.run("postgres", _END_SESSIONS)
    if server.catalog in databases:
        server.run(server.catalog, f"DROP OWNED BY {user};")
    server.run("postgres", f"DROP ROLE {user};")

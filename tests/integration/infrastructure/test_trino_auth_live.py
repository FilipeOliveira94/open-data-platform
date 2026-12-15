"""Read-only Trino user limited to BioGuardia Gold, against the live stack (ODP-141).

Needs `make trino-auth`, the lakehouse profile (Trino healthy) and BioGuardia
Gold built. The MCP user connects from the host to the published HTTPS port
(``ODP_TRINO_HTTPS_HOST_PORT``, default 8443) the way governed-metrics-mcp
does; every positive control runs as odp through ``odp-trino`` in the Trino
container. A secret is only ever compared, never printed: a failed check names
the secret, not its value.

    uv run pytest -m integration \
        tests/integration/infrastructure/test_trino_auth_live.py
"""

from __future__ import annotations

import http.client
import json
import os
import ssl
import subprocess
import urllib.error
import urllib.request
from collections.abc import Iterator
from pathlib import Path

import pytest

from open_data_platform import trino_auth
from open_data_platform.lakehouse.medallion_build import (
    MedallionBuildError,
    TrinoQueryError,
    trino_scalar,
)

pytestmark = pytest.mark.integration

MCP = trino_auth.MCP_USER
# The only catalog the MCP user may use; `iceberg` is dbt's writable catalog.
RO = "iceberg_readonly"
ROOT = trino_auth.secrets_dir(os.environ)
MCP_DIR = ROOT / trino_auth.MCP_CLIENT
PORT = os.environ.get("ODP_TRINO_HTTPS_HOST_PORT", "").strip() or "8443"
BASE = f"https://localhost:{PORT}"
COMPOSE = ["docker", "compose", "--profile", "lakehouse"]
PLANTED_WRONG_PASSWORD = "odp141-planted-wrong-password-5309"
OLIST_GOLD = (
    "brazil_geography",
    "marketplace_operations",
    "customer_crm",
    "seller_acquisition",
    "catalog_commerce",
    "storefront_behavior",
    "olist_synth_operations",
)
NOT_GRANTED = (
    "bronze",
    "silver",
    "silver_audit",
    "gold_audit",
    "gold_staging",
    "gold_shared",
)


def _mcp_env() -> dict[str, str]:
    return {
        "ODP_TRINO_HOST": "localhost",
        "ODP_TRINO_PORT": PORT,
        "ODP_TRINO_USER": MCP,
        "ODP_TRINO_PASSWORD_FILE": str(MCP_DIR / "password"),
        "ODP_TRINO_CA_FILE": str(MCP_DIR / "trino-cert.pem"),
        "ODP_TRINO_QUERY_TIMEOUT": "120",
    }


def _mcp(sql: str) -> str:
    return trino_scalar(sql, _mcp_env())


def _mcp_error(sql: str) -> str:
    """The Trino error name of ``sql`` as the MCP user; fails if it succeeds."""
    try:
        _mcp(sql)
    except TrinoQueryError as exc:
        return exc.error_name
    pytest.fail(f"governed-metrics-mcp ran: {sql[:80]}")


def _admin(sql: str) -> str:
    """odp through the authenticated CLI in the Trino container (positive control)."""
    done = subprocess.run(
        [*COMPOSE, "exec", "-T", "trino", "odp-trino", "--output-format", "TSV"]
        + ["--execute", sql],
        capture_output=True,
        text=True,
        check=False,
    )
    if done.returncode != 0:
        pytest.fail(f"odp query failed ({done.returncode}): {sql[:80]}")
    return done.stdout.strip()


def _secrets() -> dict[str, str]:
    return {
        "odp password": trino_auth.password_path(ROOT, trino_auth.ADMIN_USER)
        .read_text()
        .strip(),
        "mcp password": (MCP_DIR / "password").read_text().strip(),
        "shared secret": (ROOT / "server/shared-secret").read_text().strip(),
    }


def _leaks(text: str, values: dict[str, str]) -> list[str]:
    """Names of the values found in ``text``; the values stay out of the report."""
    return [name for name, value in values.items() if value in text]


def _context() -> ssl.SSLContext:
    return ssl.create_default_context(cafile=str(MCP_DIR / "trino-cert.pem"))


def _attempt(headers: dict[str, str], sql: str = "SELECT 1") -> tuple[str, object]:
    """Run ``sql`` with raw headers.

    Returns ("http", status), ("error", error name) or ("ok", None).
    """
    request = urllib.request.Request(
        f"{BASE}/v1/statement", data=sql.encode(), headers=headers, method="POST"
    )
    context = _context()
    while True:
        try:
            with urllib.request.urlopen(
                request, context=context, timeout=60
            ) as response:
                payload = json.loads(response.read())
        except urllib.error.HTTPError as exc:
            return "http", exc.code
        if payload.get("error"):
            return "error", payload["error"].get("errorName")
        next_uri = payload.get("nextUri")
        if not next_uri:
            return "ok", None
        request = urllib.request.Request(next_uri, headers=headers)


@pytest.fixture(scope="module", autouse=True)
def stack() -> None:
    if not (MCP_DIR / "password").is_file():
        pytest.skip("no Trino secrets: run make trino-auth")
    try:
        with urllib.request.urlopen(f"{BASE}/v1/info", context=_context(), timeout=5):
            pass
    except OSError:
        pytest.skip(f"Trino is not reachable on {BASE}")


@pytest.fixture(scope="module")
def gold_tables() -> dict[str, str]:
    """One base table per BioGuardia Gold schema, found as odp."""
    rows = _admin(
        "SELECT table_schema, min(table_name) FROM iceberg.information_schema.tables "
        "WHERE table_schema LIKE 'bioguardia\\_%' ESCAPE '\\' "
        "AND table_type = 'BASE TABLE' GROUP BY table_schema"
    )
    tables = dict(line.split("\t") for line in rows.splitlines())
    assert {
        "bioguardia_shared",
        "bioguardia_biodiversity",
        "bioguardia_operations",
    } <= set(tables), "BioGuardia Gold is not built"
    return tables


@pytest.fixture(scope="module")
def olist_table() -> Iterator[str]:
    """An Olist Gold table, or a probe in an Olist Gold schema if none is built."""
    schemas = ", ".join(f"'{s}'" for s in OLIST_GOLD)
    found = _admin(
        "SELECT table_schema || '.' || min(table_name) "
        "FROM iceberg.information_schema.tables "
        f"WHERE table_schema IN ({schemas}) GROUP BY table_schema LIMIT 1"
    )
    if found:
        yield found.splitlines()[0]
        return
    created_schema = not _admin(
        "SELECT schema_name FROM iceberg.information_schema.schemata "
        "WHERE schema_name = 'marketplace_operations'"
    )
    _admin("CREATE SCHEMA IF NOT EXISTS iceberg.marketplace_operations")
    _admin("CREATE TABLE iceberg.marketplace_operations.odp141_probe AS SELECT 1 AS n")
    try:
        yield "marketplace_operations.odp141_probe"
    finally:
        _admin("DROP TABLE IF EXISTS iceberg.marketplace_operations.odp141_probe")
        if created_schema:
            _admin("DROP SCHEMA IF EXISTS iceberg.marketplace_operations")


def _snapshot(qualified: str) -> str:
    schema, table = qualified.split(".")
    return _admin(
        f'SELECT snapshot_id FROM iceberg.{schema}."{table}$snapshots" '
        "ORDER BY committed_at DESC LIMIT 1"
    )


def test_mcp_reads_every_bioguardia_gold_schema(gold_tables: dict[str, str]) -> None:
    counts = {}
    for schema, table in sorted(gold_tables.items()):
        got = _mcp(f"SELECT count(*) FROM {RO}.{schema}.{table}")
        assert got == _admin(f"SELECT count(*) FROM iceberg.{schema}.{table}"), schema
        counts[schema] = int(got)
    assert any(count > 0 for count in counts.values()), counts


def test_mcp_sees_only_bioguardia_gold(gold_tables: dict[str, str]) -> None:
    schemas = _mcp(
        "SELECT array_join(array_sort(array_agg(schema_name)), ',') "
        f"FROM {RO}.information_schema.schemata"
    ).split(",")
    assert set(schemas) - {"information_schema"} == set(gold_tables)
    outside = _mcp(
        f"SELECT count(*) FROM {RO}.information_schema.tables "
        "WHERE table_schema NOT LIKE 'bioguardia\\_%' ESCAPE '\\' "
        "AND table_schema <> 'information_schema'"
    )
    assert outside == "0"
    assert _mcp("SHOW CATALOGS") == RO


def test_mcp_cannot_use_the_writable_catalog(gold_tables: dict[str, str]) -> None:
    schema, table = sorted(gold_tables.items())[0]
    assert _mcp_error(f"SELECT count(*) FROM iceberg.{schema}.{table}") == (
        "PERMISSION_DENIED"
    )


@pytest.mark.parametrize("schema", NOT_GRANTED)
def test_mcp_cannot_read_other_layers(schema: str) -> None:
    table = _admin(
        "SELECT min(table_name) FROM iceberg.information_schema.tables "
        f"WHERE table_schema = '{schema}' AND table_type = 'BASE TABLE'"
    )
    if not table:
        pytest.skip(f"no table in {schema} on this stack")
    _admin(f"SELECT count(*) FROM iceberg.{schema}.{table}")  # positive control
    for catalog in (RO, "iceberg"):
        assert _mcp_error(f"SELECT count(*) FROM {catalog}.{schema}.{table}") == (
            "PERMISSION_DENIED"
        ), catalog


def test_mcp_cannot_read_olist_gold(olist_table: str) -> None:
    _admin(f"SELECT count(*) FROM iceberg.{olist_table}")  # positive control
    for catalog in (RO, "iceberg"):
        assert _mcp_error(f"SELECT count(*) FROM {catalog}.{olist_table}") == (
            "PERMISSION_DENIED"
        ), catalog


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT count(*) FROM system.runtime.nodes",
        "SELECT count(*) FROM system.runtime.queries",
        "SELECT count(*) FROM system.metadata.catalogs",
    ],
)
def test_mcp_cannot_read_the_system_catalog(sql: str) -> None:
    _admin(sql)  # positive control
    assert _mcp_error(sql) == "PERMISSION_DENIED"


def test_mcp_cannot_read_silver_through_table_changes() -> None:
    table = _admin(
        "SELECT min(table_name) FROM iceberg.information_schema.tables "
        "WHERE table_schema = 'silver' AND table_type = 'BASE TABLE'"
    )
    if not table:
        pytest.skip("no Silver table on this stack")
    for catalog in (RO, "iceberg"):
        sql = (
            f"SELECT count(*) FROM TABLE({catalog}.system.table_changes("
            f"schema_name => 'silver', table_name => '{table}'))"
        )
        assert _mcp_error(sql) == "PERMISSION_DENIED", catalog


PROBE_SCHEMA = "bioguardia_odp141_probe"
EMPTY_SCHEMA = "bioguardia_odp141_empty"


@pytest.fixture
def probe_table() -> Iterator[str]:
    """A throwaway table under the granted prefix, plus an empty schema.

    The write checks run against these, never a real Gold table, so a rule
    that regresses damages nothing. The empty schema lets DROP SCHEMA reach
    the access check instead of stopping on SCHEMA_NOT_EMPTY.
    """
    _admin(f"CREATE SCHEMA IF NOT EXISTS iceberg.{PROBE_SCHEMA}")
    _admin(f"CREATE SCHEMA IF NOT EXISTS iceberg.{EMPTY_SCHEMA}")
    _admin(f"CREATE TABLE IF NOT EXISTS iceberg.{PROBE_SCHEMA}.t AS SELECT 1 AS n")
    try:
        yield f"{PROBE_SCHEMA}.t"
    finally:
        _admin(f"DROP TABLE IF EXISTS iceberg.{PROBE_SCHEMA}.t")
        _admin(f"DROP TABLE IF EXISTS iceberg.{PROBE_SCHEMA}.t_renamed")
        _admin(f"DROP SCHEMA IF EXISTS iceberg.{PROBE_SCHEMA}")
        _admin(f"DROP SCHEMA IF EXISTS iceberg.{EMPTY_SCHEMA}")


@pytest.mark.parametrize("catalog", [RO, "iceberg"])
def test_mcp_cannot_change_anything(catalog: str, probe_table: str) -> None:
    """Every write, DDL and table procedure is refused, and the table is unchanged.

    The first live run found ALTER TABLE ... EXECUTE (optimize, expire_snapshots,
    remove_orphan_files, drop_extended_stats) allowed by the file rules alone;
    the read-only catalog refuses them in the connector.
    """
    qualified = probe_table
    schema, table = qualified.split(".")
    assert _mcp(f"SELECT count(*) FROM {RO}.{qualified}") == "1"  # positive control
    target = f"{catalog}.{qualified}"
    column = _admin(
        "SELECT min(column_name) FROM iceberg.information_schema.columns "
        f"WHERE table_schema = '{schema}' AND table_name = '{table}'"
    )
    before = (
        _snapshot(qualified),
        _admin(f"SELECT count(*) FROM iceberg.{qualified}"),
        _admin(f"SHOW TABLES FROM iceberg.{schema}"),
        _admin("SHOW SCHEMAS FROM iceberg"),
    )
    statements = [
        f"CREATE SCHEMA {catalog}.bioguardia_odp141_new",
        f"CREATE TABLE {catalog}.{schema}.odp141_probe (n integer)",
        f"CREATE TABLE {catalog}.{schema}.odp141_probe AS SELECT 1 AS n",
        f"CREATE VIEW {catalog}.{schema}.odp141_view AS SELECT 1 AS n",
        f"INSERT INTO {target} SELECT * FROM {target} LIMIT 0",
        f"DELETE FROM {target} WHERE false",
        f'UPDATE {target} SET "{column}" = "{column}" WHERE false',
        f"MERGE INTO {target} t USING (SELECT 1 AS x) s ON false "
        "WHEN MATCHED THEN DELETE",
        f"COMMENT ON TABLE {target} IS 'odp141'",
        f"ANALYZE {target}",
        f"ALTER TABLE {target} ADD COLUMN odp141_col integer",
        f"ALTER TABLE {target} EXECUTE optimize",
        f"ALTER TABLE {target} EXECUTE expire_snapshots(retention_threshold => '7d')",
        f"ALTER TABLE {target} EXECUTE "
        "remove_orphan_files(retention_threshold => '7d')",
        f"ALTER TABLE {target} EXECUTE drop_extended_stats",
        f"CALL {catalog}.system.rollback_to_snapshot('{schema}', '{table}', 1)",
        f"GRANT SELECT ON {target} TO USER odp",
        "SET SESSION query_max_run_time = '1h'",
        f"SET SESSION {catalog}.compression_codec = 'ZSTD'",
        f"ALTER TABLE {target} RENAME TO {schema}.t_renamed",
        f"DROP TABLE {target}",
        f"DROP SCHEMA {catalog}.{EMPTY_SCHEMA}",
    ]
    allowed = []
    for sql in statements:
        try:
            _mcp(sql)
        except TrinoQueryError as exc:
            if exc.error_name != "PERMISSION_DENIED":
                allowed.append(f"{sql[:60]} -> {exc.error_name}")
        else:
            allowed.append(f"{sql[:60]} -> ran")
    after = (
        _snapshot(qualified),
        _admin(f"SELECT count(*) FROM iceberg.{qualified}"),
        _admin(f"SHOW TABLES FROM iceberg.{schema}"),
        _admin("SHOW SCHEMAS FROM iceberg"),
    )
    assert allowed == []
    assert after == before


def test_the_host_port_refuses_a_claimed_user_without_its_credential() -> None:
    mcp_password = (MCP_DIR / "password").read_text().strip()
    cases = {
        "odp, no credential": {"X-Trino-User": "odp"},
        "mcp, no credential": {"X-Trino-User": MCP},
        "mcp, wrong password": {
            "X-Trino-User": MCP,
            "Authorization": trino_auth.basic_auth(MCP, PLANTED_WRONG_PASSWORD),
        },
        "odp with the mcp password": {
            "X-Trino-User": "odp",
            "Authorization": trino_auth.basic_auth("odp", mcp_password),
        },
        "unknown user": {
            "X-Trino-User": "admin",
            "Authorization": trino_auth.basic_auth("admin", mcp_password),
        },
    }
    results = {name: _attempt(headers) for name, headers in cases.items()}
    assert results == {name: ("http", 401) for name in cases}
    # Positive control: the right credential gets through the same path.
    good = {
        "X-Trino-User": MCP,
        "Authorization": trino_auth.basic_auth(MCP, mcp_password),
    }
    assert _attempt(good) == ("ok", None)


def test_the_mcp_user_cannot_impersonate_odp() -> None:
    mcp_password = (MCP_DIR / "password").read_text().strip()
    headers = {
        "X-Trino-User": "odp",
        "Authorization": trino_auth.basic_auth(MCP, mcp_password),
    }
    kind, detail = _attempt(headers, "SELECT count(*) FROM system.runtime.nodes")
    assert (kind, detail) in {("http", 403), ("error", "PERMISSION_DENIED")}


def test_no_plain_http_and_no_published_http_port() -> None:
    # TLS-only port: a plain HTTP client gets a bad status line or a reset.
    with pytest.raises((OSError, http.client.HTTPException)):
        urllib.request.urlopen(f"http://localhost:{PORT}/v1/info", timeout=5)
    published = subprocess.run(
        [*COMPOSE, "port", "trino", "8080"], capture_output=True, text=True, check=False
    )
    assert published.stdout.strip() in {"", ":0"}
    # Inside the network, a user request over HTTP 8080 is refused too.
    plain = subprocess.run(
        [
            *COMPOSE,
            "exec",
            "-T",
            "trino",
            "trino",
            "--user",
            "odp",
            "--execute",
            "SELECT 1",
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert plain.returncode != 0
    assert "Authentication over HTTP is not enabled" in plain.stdout + plain.stderr


def test_dbt_style_client_needs_the_certificate(tmp_path: Path) -> None:
    """A client trusting another certificate fails before it sends the password."""
    other = tmp_path / "other.pem"
    subprocess.run(
        trino_auth.openssl_command(tmp_path / "k.pem", other),
        capture_output=True,
        check=True,
    )
    env = {**_mcp_env(), "ODP_TRINO_CA_FILE": str(other)}
    with pytest.raises(MedallionBuildError, match="trino request failed"):
        trino_scalar("SELECT 1", env)


def test_secrets_reach_no_log_argv_or_container_config() -> None:
    _attempt(
        {
            "X-Trino-User": MCP,
            "Authorization": trino_auth.basic_auth(MCP, PLANTED_WRONG_PASSWORD),
        }
    )
    values = {**_secrets(), "planted wrong password": PLANTED_WRONG_PASSWORD}
    logs = subprocess.run(
        [*COMPOSE, "logs", "--no-color", "trino", "trino-auth-init"],
        capture_output=True,
        text=True,
        check=True,
    ).stdout
    assert "SERVER STARTED" in logs  # positive control: the server log is there
    assert _leaks(logs, values) == []

    containers = subprocess.run(
        [*COMPOSE, "ps", "-a", "-q", "trino", "trino-auth-init"],
        capture_output=True,
        text=True,
        check=True,
    ).stdout.split()
    assert containers
    inspect = subprocess.run(
        ["docker", "inspect", *containers], capture_output=True, text=True, check=True
    ).stdout
    assert _leaks(inspect, values) == []

    argv = subprocess.run(
        [*COMPOSE, "exec", "-T", "trino", "sh", "-c"]
        + ["for f in /proc/[0-9]*/cmdline; do tr '\\0' ' ' < \"$f\"; echo; done"],
        capture_output=True,
        text=True,
        check=True,
    ).stdout
    assert "launcher" in argv or "TrinoServer" in argv  # positive control
    assert _leaks(argv, values) == []

    queries = _admin("SELECT query FROM system.runtime.queries")
    assert queries  # positive control: the test's own queries are listed
    assert _leaks(queries, values) == []

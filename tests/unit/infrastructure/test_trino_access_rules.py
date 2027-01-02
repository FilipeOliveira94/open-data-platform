"""The Trino rules give each reader the tables it needs, and only those.

governed-metrics-mcp reads BioGuardia Gold (ODP-141), and pipeline-oncall-agent
eight finding tables (ODP-252).

Trino's file-based access control takes the first rule whose patterns all
match, and a pattern must match the whole name (Java ``matches``). These tests
evaluate ``docker/trino/rules.json`` the same way.
"""

from __future__ import annotations

import itertools
import json
import re
from pathlib import Path
from typing import Any

import yaml

ROOT = Path(__file__).resolve().parents[3]
RULES = json.loads((ROOT / "docker/trino/rules.json").read_text(encoding="utf-8"))
MCP = "governed-metrics-mcp"
ADMIN = "odp"
ONCALL = "pipeline-oncall-agent"
ALL_TABLE_PRIVILEGES = {"SELECT", "INSERT", "DELETE", "UPDATE", "OWNERSHIP"}


def _first(
    section: str, rules: dict[str, Any] = RULES, **names: str
) -> dict[str, Any] | None:
    for rule in rules[section]:
        if all(
            re.fullmatch(rule.get(key, ".*"), value) for key, value in names.items()
        ):
            return rule
    return None


READONLY = "iceberg_readonly"


def _table_privileges(user: str, schema: str, catalog: str = READONLY) -> set[str]:
    rule = _first(
        "tables", user=user, catalog=catalog, schema=schema, table="any_table"
    )
    return set(rule["privileges"]) if rule else set()


def _catalog_access(user: str, catalog: str) -> str:
    rule = _first("catalogs", user=user, catalog=catalog)
    return rule["allow"] if rule else "none"


def _gold_schemas() -> set[str]:
    project = yaml.safe_load((ROOT / "dbt/dbt_project.yml").read_text(encoding="utf-8"))
    models = project["models"]["open_data_platform"]
    return {
        block["+schema"]
        for block in models.values()
        if isinstance(block, dict) and "+schema" in block
    }


def _tables_named_in_code() -> set[tuple[str, str]]:
    name = "([a-z_][a-z0-9_]*)"
    pattern = re.compile(rf"\b(?:iceberg|local)\.{name}\.{name}")
    found: set[tuple[str, str]] = set()
    for folder in ("src", "docker/spark", "scripts"):
        for path in (ROOT / folder).rglob("*"):
            if path.suffix in {".py", ".sql", ".sh"} and path.is_file():
                found.update(pattern.findall(path.read_text(encoding="utf-8")))
    system = {"information_schema", "jdbc", "spark"}
    return {(schema, table) for schema, table in found if schema not in system}


BIOGUARDIA_GOLD = {s for s in _gold_schemas() if s.startswith("bioguardia_")}
OTHER_SCHEMAS = (
    _gold_schemas()
    | {schema for schema, _ in _tables_named_in_code()}
    | {"bronze", "silver", "silver_audit"}
) - BIOGUARDIA_GOLD


def test_the_schema_sets_are_not_empty() -> None:
    """Positive control: the dbt project still has the schemas the grant is for."""
    assert {
        "bioguardia_shared",
        "bioguardia_biodiversity",
        "bioguardia_operations",
    } <= (BIOGUARDIA_GOLD)
    assert {"bronze", "silver", "silver_audit", "gold_audit", "gold_shared"} <= (
        OTHER_SCHEMAS
    )
    assert "marketplace_operations" in OTHER_SCHEMAS  # an Olist Gold schema


def test_mcp_selects_every_bioguardia_gold_schema_and_nothing_more() -> None:
    for schema in sorted(BIOGUARDIA_GOLD):
        assert _table_privileges(MCP, schema) == {"SELECT"}, schema
    # A mart added later in a new bioguardia_ schema is covered without an edit.
    assert _table_privileges(MCP, "bioguardia_future_mart") == {"SELECT"}


def test_mcp_reads_no_other_schema() -> None:
    for schema in sorted(OTHER_SCHEMAS):
        assert _table_privileges(MCP, schema) == set(), schema
    for schema in ("bioguardia", "xbioguardia_shared", "Bioguardia_shared"):
        assert _table_privileges(MCP, schema) == set(), schema
    # The same schema name in another catalog is not granted either, including
    # the writable `iceberg` catalog that dbt uses.
    for catalog in ("system", "iceberg"):
        assert _table_privileges(MCP, "bioguardia_shared", catalog=catalog) == set()


def test_no_non_gold_schema_takes_the_granted_prefix() -> None:
    """Bronze, Silver or a future restricted namespace must not match the grant."""
    assert not [s for s in OTHER_SCHEMAS if re.fullmatch("bioguardia_.*", s)]


def test_mcp_uses_only_the_read_only_catalog() -> None:
    assert _catalog_access(MCP, READONLY) == "read-only"
    for catalog in ("iceberg", "system", "postgresql", "tpch", "anything"):
        assert _catalog_access(MCP, catalog) == "none", catalog


def test_the_read_only_catalog_is_the_iceberg_catalog_with_writes_refused() -> None:
    """File rules alone let ALTER TABLE ... EXECUTE through (seen live, ODP-141)."""
    catalogs = ROOT / "docker/trino/catalog"

    def settings(name: str) -> list[str]:
        return [
            line
            for line in (catalogs / name).read_text(encoding="utf-8").splitlines()
            if line.strip() and not line.startswith("#")
        ]

    readonly = settings("iceberg_readonly.properties")
    assert "iceberg.security=read_only" in readonly
    assert [line for line in readonly if line != "iceberg.security=read_only"] == (
        settings("iceberg.properties")
    )
    assert not [line for line in settings("iceberg.properties") if "security" in line]


def test_admin_keeps_full_access() -> None:
    """Positive control: the rules that deny the MCP user still let dbt work."""
    assert _catalog_access(ADMIN, "iceberg") == "all"
    assert _catalog_access(ADMIN, "system") == "all"
    for schema in ("silver", "bioguardia_shared", "gold_audit"):
        privileges = _table_privileges(ADMIN, schema, catalog="iceberg")
        assert ALL_TABLE_PRIVILEGES <= privileges, schema
    assert _first("schemas", user=ADMIN, schema="silver")["owner"] is True


def test_any_other_user_gets_nothing() -> None:
    for user in ("trino", "admin", "superset", "odp ", "governed-metrics-mcp2"):
        assert _catalog_access(user, "iceberg") == "none", user
        assert _catalog_access(user, READONLY) == "none", user
        assert _table_privileges(user, "bioguardia_shared") == set(), user


def test_mcp_owns_no_schema_and_runs_no_procedure() -> None:
    assert _first("schemas", user=MCP, schema="bioguardia_shared")["owner"] is False
    assert (
        _first(
            "procedures", user=MCP, catalog="iceberg", schema="system", procedure="x"
        )["privileges"]
        == []
    )
    assert (
        _first(
            "functions",
            user=MCP,
            catalog="iceberg",
            schema="system",
            function="table_changes",
        )["privileges"]
        == []
    )
    builtin = _first(
        "functions", user=MCP, catalog="system", schema="builtin", function="sum"
    )
    assert builtin["privileges"] == ["EXECUTE"]


def test_mcp_cannot_impersonate_or_watch_other_queries() -> None:
    for new_user in (ADMIN, MCP, "x"):
        rule = _first("impersonation", original_user=MCP, new_user=new_user)
        assert rule is not None and rule["allow"] is False, new_user
    assert _first("queries", user=MCP)["allow"] == ["execute"]
    assert _first("system_session_properties", user=MCP)["allow"] is False
    assert _first("catalog_session_properties", user=MCP)["allow"] is False
    assert _first("system_information", user=MCP)["allow"] == []


def test_only_known_users_are_named() -> None:
    named = {
        rule[key]
        for rules in RULES.values()
        for rule in rules
        for key in ("user", "original_user")
        if key in rule and rule[key] != ".*"
    }
    assert named == {ADMIN, MCP, ONCALL}


def test_bioguardia_gold_has_no_view() -> None:
    """A Trino view runs as its owner (odp), so one over Silver would leak it."""
    project = (ROOT / "dbt/dbt_project.yml").read_text(encoding="utf-8")
    assert "materialized: view" not in project
    for folder in sorted((ROOT / "dbt/models").glob("bioguardia_*")):
        for path in folder.rglob("*"):
            if path.suffix in {".sql", ".yml"}:
                text = path.read_text(encoding="utf-8")
                assert not re.search(r"materialized\s*[=:]\s*['\"]?view", text), path


# --- pipeline-oncall-agent (ODP-252) ---------------------------------------

ONCALL_TABLES = {
    ("bioguardia_biodiversity", "fct_bioguardia_biodiversity_quality_findings"),
    ("bioguardia_operations", "fct_bioguardia_operations_quality_findings"),
    ("bioguardia_reconciliation", "fct_bioguardia_reconciliation_findings"),
    ("bioguardia_reconciliation", "fct_bioguardia_stream_findings"),
    ("bioguardia_restoration", "fct_bioguardia_restoration_quality_findings"),
    ("bioguardia_shared", "fct_bioguardia_shared_quality_findings"),
    ("bioguardia_watershed", "fct_bioguardia_watershed_findings"),
    ("bioguardia_wildfire", "fct_bioguardia_wildfire_quality_findings"),
}
# Finding tables the agent does not read (Filipe, 2027-01-02).
NOT_FOR_ONCALL = {
    "fct_acquisition_quality_findings",
    "fct_catalog_quality_findings",
    "fct_crm_quality_findings",
    "fct_geography_quality_findings",
    "fct_olist_synth_quality_findings",
    "fct_operations_quality_findings",
    "fct_storefront_quality_findings",
}


def _tables_of_the_project() -> set[tuple[str, str]]:
    """Each dbt model in its schema, and each table that the code names."""
    project = yaml.safe_load((ROOT / "dbt/dbt_project.yml").read_text(encoding="utf-8"))
    folders = project["models"]["open_data_platform"]
    found = {
        (folders.get(path.parent.name, {}).get("+schema", path.parent.name), path.stem)
        for path in (ROOT / "dbt/models").rglob("*.sql")
    }
    return found | _tables_named_in_code()


PROJECT_TABLES = _tables_of_the_project()


def _answers(user: str, rules: dict[str, Any] = RULES) -> list[object]:
    """What ``rules`` say about ``user`` for everything the project names."""
    found: list[object] = []
    for catalog in (READONLY, "iceberg", "system"):
        found.append(_first("catalogs", rules, user=user, catalog=catalog))
        for schema, table in sorted(PROJECT_TABLES):
            names = {"user": user, "catalog": catalog, "schema": schema}
            found.append(_first("tables", rules, **names, table=table))
    return found


def test_oncall_selects_eight_tables_and_nothing_else() -> None:
    assert ONCALL_TABLES <= PROJECT_TABLES
    assert {s for s, _ in PROJECT_TABLES} >= {"bronze", "silver", "gold_audit"}
    schemas = {s for s, _ in PROJECT_TABLES} | {"information_schema", "other"}
    tables = {t for _, t in PROJECT_TABLES}
    # A metadata table such as "x$partitions" shows the bounds of columns.
    tables |= {f"{t}{suffix}" for _, t in ONCALL_TABLES for suffix in ("$files", "_2")}
    granted = {}
    for names in itertools.product((READONLY, "iceberg", "system"), schemas, tables):
        keys = dict(zip(("catalog", "schema", "table"), names, strict=True))
        if privileges := _first("tables", user=ONCALL, **keys)["privileges"]:
            granted[names] = privileges
    assert granted == {(READONLY, *names): ["SELECT"] for names in ONCALL_TABLES}


def test_a_new_finding_table_needs_a_decision() -> None:
    """Grant it in rules.json and ONCALL_TABLES, or add it to NOT_FOR_ONCALL."""
    findings = {t for _, t in PROJECT_TABLES if re.fullmatch("fct_.*findings", t)}
    assert findings == {t for _, t in ONCALL_TABLES} | NOT_FOR_ONCALL


def test_oncall_has_no_other_right() -> None:
    for catalog in ("iceberg", "system", "postgresql", "anything"):
        assert _catalog_access(ONCALL, catalog) == "none", catalog
    assert _catalog_access(ONCALL, READONLY) == "read-only"
    for section in RULES.keys() - {"catalogs", "tables"}:
        key = "original_user" if section == "impersonation" else "user"
        named = [rule.get(key) for rule in RULES[section]]
        assert ONCALL not in named, section  # So it gets what the MCP user gets.


def test_the_other_users_keep_their_rights() -> None:
    without = {
        section: [rule for rule in rules if rule.get("user") != ONCALL]
        for section, rules in RULES.items()
    }
    assert without != RULES
    for user in (ADMIN, MCP, "superset"):
        assert _answers(user) == _answers(user, without), user
    assert _answers(ONCALL) != _answers(ONCALL, without)  # The comparison sees it.

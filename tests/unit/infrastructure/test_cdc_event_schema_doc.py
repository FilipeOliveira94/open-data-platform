"""The CDC event schema doc matches the contracts and schema.sql (ODP-45)."""

from __future__ import annotations

import re
from pathlib import Path

import pytest

from open_data_platform.ingestion.olist_synth_cdc.cdc_events import (
    TABLES,
    load_table_contracts,
)

pytestmark = pytest.mark.docs

ROOT = Path(__file__).resolve().parents[3]
DOC = ROOT / "docs" / "architecture" / "cdc-event-schema.md"
SCHEMA_SQL = (
    ROOT / "src" / "open_data_platform" / "ingestion" / "olist_synth_cdc" / "schema.sql"
)


def _doc_columns() -> dict[str, list[tuple[str, str, str]]]:
    """(column, PostgreSQL cell, contract type) per ``### `table` `` section."""
    sections = re.split(r"^### `(\w+)`$", DOC.read_text(encoding="utf-8"), flags=re.M)
    found: dict[str, list[tuple[str, str, str]]] = {}
    for name, body in zip(sections[1::2], sections[2::2], strict=True):
        rows = re.findall(r"^\| `(\w+)` \| ([^|]+) \| `(\w+)` \|$", body, flags=re.M)
        found[name] = [(col, pg.strip(), kind) for col, pg, kind in rows]
    return found


def _sql_columns() -> dict[str, list[tuple[str, str]]]:
    text = SCHEMA_SQL.read_text(encoding="utf-8")
    found: dict[str, list[tuple[str, str]]] = {}
    for table, body in re.findall(
        r"CREATE TABLE IF NOT EXISTS olist_synth\.(\w+) \((.*?)\n\);", text, flags=re.S
    ):
        columns = []
        for line in body.strip().splitlines():
            match = re.match(r"(\w+) (\w+(?:\(\d+, ?\d+\))?)", line.strip())
            if match is None or match[1] == "PRIMARY":
                continue
            columns.append((match[1], match[2].replace(" ", "")))
        found[table] = columns
    return found


def test_doc_lists_every_table_once() -> None:
    assert list(_doc_columns()) == list(TABLES)


def test_doc_columns_match_the_contracts() -> None:
    contracts = load_table_contracts()
    for table, rows in _doc_columns().items():
        contract = contracts[table]
        assert [(c, k) for c, _, k in rows] == [
            (f.name, f.field_type) for f in contract.fields
        ], table
        keys = [c for c, pg, _ in rows if ", key" in pg]
        assert keys == list(contract.primary_key), table
        nullable = [c for c, pg, _ in rows if "nullable" in pg]
        assert nullable == [f.name for f in contract.fields if f.nullable], table


def test_doc_columns_match_schema_sql() -> None:
    sql = _sql_columns()
    for table, rows in _doc_columns().items():
        doc_types = [(c, re.match(r"`([^`]+)`", pg)[1]) for c, pg, _ in rows]
        assert doc_types == sql[table], table

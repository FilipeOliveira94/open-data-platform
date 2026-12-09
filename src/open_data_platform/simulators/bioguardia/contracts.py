"""Render the platform's data contracts for the BioGuardia tables (ODP-94).

The generator's table specs are the source system's schema. The contracts under
``config/contracts/bioguardia_*`` are rendered from them once and committed; a
unit test fails when a committed contract drifts from the spec. A column that a
later schema version adds (``since_version``) is not in contract version 1:
ODP-95 adds it through a new contract version (P3-11).
"""

from __future__ import annotations

import json
from pathlib import Path

from open_data_platform.simulators.bioguardia.catalog import CATALOGS
from open_data_platform.simulators.bioguardia.spec import Column, TableSpec

UPDATE_PATTERNS = {
    "snapshot": "snapshot",
    "change": "incremental_window",
    "append": "append_only",
}
# A master-table snapshot below this share of the previous one does not
# replace Silver (the loader requires a guard on snapshot contracts).
SNAPSHOT_MIN_ROW_RATIO = 0.95
SOURCE_FAMILY = "conservation_analysis"

_CHANGE_NOTES = {
    "snapshot": "Each drop holds the full table; a row absent from a drop left it.",
    "change": (
        "Each drop holds the rows whose updated_at falls in the export date "
        "(incremental_window on updated_at); hard deletes arrive in "
        "deleted_records."
    ),
    "append": "Each drop holds only the new records of the export date.",
}


def contract_document(spec: TableSpec) -> str:
    """The YAML text of contract version 1 for ``spec``."""
    lines = [
        "# Rendered from the generator spec by",
        "# `python -m open_data_platform.simulators.bioguardia contracts` (ODP-94).",
        "contract_version: 1",
        f"source_id: {spec.source}",
        f"dataset: {spec.name}",
        f"description: {_quote(_description(spec))}",
        f"payload_format: {spec.payload_format}",
        "compression: gzip",
        f"grain: {_quote(spec.grain)}",
        "primary_key:",
        *(f"  - {name}" for name in spec.key),
        f"update_pattern: {UPDATE_PATTERNS[spec.change_type]}",
    ]
    if spec.change_type == "snapshot":
        lines += ["volume_guard:", f"  min_row_ratio: {SNAPSHOT_MIN_ROW_RATIO}"]
    lines += [
        "on_invalid: quarantine_flag",
        "on_structural_error: fail_batch",
        "governance:",
        f"  source_family: {SOURCE_FAMILY}",
        "  owner: platform",
        "provenance:",
        "  system: generator",
        "fields:",
    ]
    for column in contract_columns(spec):
        lines += _field_lines(column)
    lines += [
        "changelog:",
        "  - version: 1",
        "    note: "
        + _quote(
            "Initial contract from the P11-02 generator spec. on_invalid is "
            "quarantine_flag: Silver keeps a quarantined record marked."
        ),
    ]
    return "\n".join(lines) + "\n"


def contract_columns(spec: TableSpec) -> tuple[Column, ...]:
    """The columns of contract version 1 (schema version 1 of the table)."""
    return tuple(c for c in spec.columns if c.name not in spec.since_version)


def render_contracts(root: Path) -> dict[Path, str]:
    """Map each contract path under ``root`` to its rendered text."""
    rendered: dict[Path, str] = {}
    for source, catalog in CATALOGS.items():
        for spec in catalog:
            rendered[root / source / f"{spec.name}.yaml"] = contract_document(spec)
    return rendered


def write_contracts(root: Path, *, check: bool) -> list[Path]:
    """Write the contracts, or with ``check`` return the paths that differ."""
    differing: list[Path] = []
    for path, text in render_contracts(root).items():
        current = path.read_text(encoding="utf-8") if path.exists() else None
        if current == text:
            continue
        differing.append(path)
        if not check:
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(text, encoding="utf-8")
    return differing


def _description(spec: TableSpec) -> str:
    return f"{spec.description} {_CHANGE_NOTES[spec.change_type]}"


def _field_lines(column: Column) -> list[str]:
    field_type = column.type
    extra: list[str] = []
    if field_type.startswith("decimal("):
        precision, scale = field_type[len("decimal(") : -1].split(",")
        field_type = "decimal"
        extra = [f"    precision: {int(precision)}", f"    scale: {int(scale)}"]
    return [
        f"  - name: {column.name}",
        f"    type: {field_type}",
        *extra,
        f"    nullable: {'true' if column.nullable else 'false'}",
        f"    classification: {column.classification}",
        f"    description: {_quote(column.description)}",
    ]


def _quote(text: str) -> str:
    # JSON string syntax is valid YAML double-quoted scalar syntax.
    return json.dumps(text, ensure_ascii=False)

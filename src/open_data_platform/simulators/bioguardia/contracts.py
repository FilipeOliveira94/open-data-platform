"""Render the platform's data contracts for the BioGuardia tables (ODP-94).

The generator's table specs are the source system's schema. The contracts under
``config/contracts/bioguardia_*`` are rendered from them once and committed; a
unit test fails when a committed contract drifts from the spec. A column that a
later schema version adds (``since_version``) carries ``since_schema_version``
and is nullable, and its table's contract is version 2, which accepts files of
both schema versions (ODP-146).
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
    """The YAML text of the contract for ``spec``.

    Version 1, or version 2 when a later schema version adds columns.
    """
    lines = [
        "# Rendered from the generator spec by",
        "# `python -m open_data_platform.simulators.bioguardia contracts` (ODP-94).",
        f"contract_version: {2 if spec.since_version else 1}",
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
    for column in spec.columns:
        lines += _field_lines(column, spec.since_version.get(column.name))
    lines += [
        "changelog:",
        "  - version: 1",
        "    note: "
        + _quote(
            "Initial contract from the P11-02 generator spec. on_invalid is "
            "quarantine_flag: Silver keeps a quarantined record marked."
        ),
    ]
    if spec.since_version:
        added = ", ".join(sorted(spec.since_version))
        lines += [
            "  - version: 2",
            "    note: "
            + _quote(
                f"Schema version 2 adds {added} (from ODP_BIOGUARDIA_SCHEMA_V2_FROM). "
                "One contract version accepts files of schema versions 1 and 2: "
                "a field with since_schema_version is absent from earlier files "
                "and nullable (ODP-146)."
            ),
        ]
    return "\n".join(lines) + "\n"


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


def _field_lines(column: Column, since: str | None) -> list[str]:
    field_type = column.type
    extra: list[str] = []
    if field_type.startswith("decimal("):
        precision, scale = field_type[len("decimal(") : -1].split(",")
        field_type = "decimal"
        extra = [f"    precision: {int(precision)}", f"    scale: {int(scale)}"]
    if since is not None:
        extra.append(f"    since_schema_version: {int(since)}")
    # Records of an earlier schema version have no value for a later column.
    nullable = column.nullable or since is not None
    return [
        f"  - name: {column.name}",
        f"    type: {field_type}",
        *extra,
        f"    nullable: {'true' if nullable else 'false'}",
        f"    classification: {column.classification}",
        f"    description: {_quote(column.description)}",
    ]


def _quote(text: str) -> str:
    # JSON string syntax is valid YAML double-quoted scalar syntax.
    return json.dumps(text, ensure_ascii=False)

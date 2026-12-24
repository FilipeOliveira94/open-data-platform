"""Load YAML dataset contracts and check their structure.

Payload bytes are not validated here. Quarantine and batch failure are
declared on the contract and enforced by later ingestion issues.
"""

from __future__ import annotations

import re
from datetime import date
from decimal import Decimal
from pathlib import Path
from typing import Any

import yaml

from open_data_platform.contracts import temporal
from open_data_platform.contracts.model import (
    CLASSIFICATIONS,
    COMPRESSIONS,
    DAY_FIELD_TYPES,
    DROP_SOURCES,
    FIELD_TYPES,
    GUARDED_UPDATE_PATTERNS,
    MAX_DECIMAL_PRECISION,
    NUMERIC_FIELD_TYPES,
    ON_INVALID_POLICIES,
    PAYLOAD_FORMATS,
    PROVENANCE_SYSTEMS,
    SOURCE_FAMILIES,
    UPDATE_PATTERNS,
    Bound,
    ChangelogEntry,
    ContractError,
    ContractField,
    DataContract,
    ExportDay,
    Reference,
)
from open_data_platform.ingestion.bioguardia import FIRST_OF_MONTH_TABLES
from open_data_platform.ingestion.paths import build_raw_object_key

_TOP_LEVEL_KEYS: frozenset[str] = frozenset(
    {
        "contract_version",
        "source_id",
        "dataset",
        "description",
        "payload_format",
        "grain",
        "primary_key",
        "fields",
        "on_invalid",
        "on_structural_error",
        "update_pattern",
        "governance",
        "provenance",
        "changelog",
        "record_locator",
        "envelope_fields",
        "volume_guard",
        "compression",
    }
)
_FIELD_KEYS: frozenset[str] = frozenset(
    {"name", "type", "nullable", "classification", "description"}
)
# Required on a ``decimal`` field and rejected on every other type.
_DECIMAL_KEYS: frozenset[str] = frozenset({"precision", "scale"})
# Optional on a record field (not an envelope or key field): the source schema
# version that added it; the field must be nullable (ODP-146).
_SINCE_KEY = "since_schema_version"
# Optional on a numeric (ODP-188), date or timestamp (ODP-196) record field: its
# inclusive bounds.
_RANGE_KEYS: frozenset[str] = frozenset({"minimum", "maximum"})
# A day bound that counts from the export date; up to 99999 days, about 270 years.
_EXPORT_DAY_RE = re.compile(r"export_date(?:(?P<offset>[+-][1-9][0-9]{0,4})d)?")
# Optional on a record field of an export-drop source: the table and key field
# that must hold its value (ODP-189).
_REFERENCES_KEY = "references"
_REFERENCE_KEYS: frozenset[str] = frozenset({"dataset", "field"})
# Optional keys the record check or the schema version reads. It never reads
# the envelope, so there they would be silently ignored.
_RECORD_FIELD_KEYS: frozenset[str] = _RANGE_KEYS | {_SINCE_KEY, _REFERENCES_KEY}
_GOVERNANCE_KEYS: frozenset[str] = frozenset({"source_family", "owner"})
_PROVENANCE_KEYS: frozenset[str] = frozenset({"system"})
_CHANGELOG_KEYS: frozenset[str] = frozenset({"version", "note"})
_VOLUME_GUARD_KEYS: frozenset[str] = frozenset({"min_row_ratio"})
_REQUIRED_TOP_LEVEL: frozenset[str] = _TOP_LEVEL_KEYS - {
    "record_locator",
    "envelope_fields",
    "volume_guard",
    "compression",
}


def default_contracts_dir() -> Path:
    """Find ``config/contracts`` by walking parents of this module.

    Contracts stay repository files. They are not packaged into the wheel.
    """
    for parent in Path(__file__).resolve().parents:
        candidate = parent / "config" / "contracts"
        if candidate.is_dir():
            return candidate
    msg = "config/contracts was not found by walking parents of the contracts package"
    raise ContractError(msg)


def load_contracts(directory: Path | None = None) -> tuple[DataContract, ...]:
    """Load every ``.yaml`` contract under ``directory`` (default: repo config)."""
    root = default_contracts_dir() if directory is None else directory
    if not root.is_dir():
        msg = f"contracts directory does not exist: {root}"
        raise ContractError(msg)

    contracts: list[DataContract] = []
    for path in sorted(root.rglob("*")):
        if not path.is_file():
            continue
        if path.name == "README.md" and path.parent == root:
            continue
        if path.suffix != ".yaml":
            msg = f"unexpected file in contracts tree: {path}"
            raise ContractError(msg)
        contracts.append(load_contract_file(path))

    if not contracts:
        msg = f"no contracts found under {root}"
        raise ContractError(msg)

    identities = [(item.source_id, item.dataset) for item in contracts]
    if len(identities) != len(set(identities)):
        msg = "duplicate source_id/dataset among contracts"
        raise ContractError(msg)
    _check_references(contracts)
    return tuple(contracts)


def _check_references(contracts: list[DataContract]) -> None:
    """Reject a reference whose ids the drop's own files cannot give.

    The target must be a snapshot in every drop of the same source. Otherwise
    an absent id could only mean that its row was not exported that day.
    """
    by_identity = {(c.source_id, c.dataset): c for c in contracts}
    for contract in contracts:
        for field in contract.fields:
            if field.references is None:
                continue
            target = by_identity.get((contract.source_id, field.references.dataset))
            problem = _reference_problem(contract, field, field.references, target)
            if problem is not None:
                msg = (
                    f"{contract.source_id}/{contract.dataset}: "
                    f"{field.name} {_REFERENCES_KEY}: {problem}"
                )
                raise ContractError(msg)


def _reference_problem(
    contract: DataContract,
    field: ContractField,
    reference: Reference,
    target: DataContract | None,
) -> str | None:
    name = reference.dataset
    if contract.source_id not in DROP_SOURCES:
        return "only a source that lands as export drops can have one"
    if target is None:
        return f"{name!r} is not a table of {contract.source_id}"
    if target is contract:
        return "it refers to its own table"
    if target.update_pattern != "snapshot":
        return f"{name!r} is not a snapshot"
    if name in FIRST_OF_MONTH_TABLES:
        return f"{name!r} is not in every drop"
    if target.primary_key != (reference.field,):
        return f"{reference.field!r} is not the one primary key field of {name!r}"
    key = next(f for f in target.fields if f.name == reference.field)
    if key.field_type != field.field_type:
        return f"{name}.{key.name} has type {key.field_type}, not {field.field_type}"
    return None


def load_bronze_contracts(
    directory: Path | None = None,
) -> tuple[DataContract, ...]:
    """The contracts that Bronze and its count checks cover: every contract."""
    return load_contracts(directory)


def load_lakehouse_contracts(
    directory: Path | None = None,
) -> tuple[DataContract, ...]:
    """The contracts that Silver, quarantine staging and reconciliation cover.

    Every contract since ODP-149 brought the BioGuardia exports into Silver.
    """
    return load_contracts(directory)


def load_contract_file(path: Path) -> DataContract:
    """Load one contract and require the path to match ``source_id``/``dataset``."""
    try:
        text = path.read_text(encoding="utf-8")
    except OSError as exc:
        msg = f"cannot read contract {path}: {exc}"
        raise ContractError(msg) from exc
    try:
        loaded = yaml.safe_load(text)
    except yaml.YAMLError as exc:
        msg = f"{path}: invalid YAML: {exc}"
        raise ContractError(msg) from exc
    if not isinstance(loaded, dict):
        msg = f"{path}: contract must be a mapping"
        raise ContractError(msg)

    contract = contract_from_mapping(loaded, origin=str(path))
    if path.parent.name != contract.source_id:
        msg = (
            f"{path}: parent directory {path.parent.name!r} "
            f"must equal source_id {contract.source_id!r}"
        )
        raise ContractError(msg)
    if path.stem != contract.dataset:
        msg = f"{path}: file stem {path.stem!r} must equal dataset {contract.dataset!r}"
        raise ContractError(msg)
    return contract


def contract_from_mapping(data: dict[str, Any], *, origin: str) -> DataContract:
    """Validate a decoded mapping and return a contract."""
    _reject_unknown(data, _TOP_LEVEL_KEYS, origin, "contract")
    missing = _REQUIRED_TOP_LEVEL - data.keys()
    if missing:
        names = ", ".join(sorted(missing))
        msg = f"{origin}: missing keys: {names}"
        raise ContractError(msg)

    record_locator = data.get("record_locator")
    envelope_present = "envelope_fields" in data
    if record_locator is None and envelope_present:
        msg = f"{origin}: envelope_fields requires record_locator"
        raise ContractError(msg)
    if record_locator is not None and not envelope_present:
        msg = f"{origin}: record_locator requires envelope_fields"
        raise ContractError(msg)

    fields = _parse_fields(data["fields"], origin=origin, label="fields")
    envelope_fields: tuple[ContractField, ...] = ()
    parsed_locator: str | None = None
    if record_locator is not None:
        parsed_locator = _non_empty_str(record_locator, origin, "record_locator")
        envelope_fields = _parse_fields(
            data["envelope_fields"],
            origin=origin,
            label="envelope_fields",
        )

    field_names = [field.name for field in fields]
    primary_key = _parse_primary_key(data["primary_key"], field_names, origin)
    for field in fields:
        if field.name in primary_key and field.since_schema_version is not None:
            msg = f"{origin}: primary_key field {field.name!r} has {_SINCE_KEY}"
            raise ContractError(msg)
    changelog = _parse_changelog(data["changelog"], origin)
    version = _positive_int(data["contract_version"], origin, "contract_version")
    if version not in {entry.version for entry in changelog}:
        msg = f"{origin}: changelog must include contract_version {version}"
        raise ContractError(msg)

    on_structural_error = _choice(
        data["on_structural_error"],
        frozenset({"fail_batch"}),
        origin,
        "on_structural_error",
    )
    governance = _mapping(data["governance"], origin, "governance")
    _reject_unknown(governance, _GOVERNANCE_KEYS, origin, "governance")
    _require_keys(governance, _GOVERNANCE_KEYS, origin, "governance")
    provenance = _mapping(data["provenance"], origin, "provenance")
    _reject_unknown(provenance, _PROVENANCE_KEYS, origin, "provenance")
    _require_keys(provenance, _PROVENANCE_KEYS, origin, "provenance")
    update_pattern = _choice(
        data["update_pattern"], UPDATE_PATTERNS, origin, "update_pattern"
    )
    min_row_ratio = _volume_guard(data.get("volume_guard"), update_pattern, origin)

    contract = DataContract(
        contract_version=version,
        source_id=_non_empty_str(data["source_id"], origin, "source_id"),
        dataset=_non_empty_str(data["dataset"], origin, "dataset"),
        description=_non_empty_str(data["description"], origin, "description"),
        payload_format=_choice(
            data["payload_format"], PAYLOAD_FORMATS, origin, "payload_format"
        ),
        grain=_non_empty_str(data["grain"], origin, "grain"),
        primary_key=primary_key,
        fields=fields,
        on_invalid=_choice(
            data["on_invalid"], ON_INVALID_POLICIES, origin, "on_invalid"
        ),
        on_structural_error=on_structural_error,
        update_pattern=update_pattern,
        source_family=_choice(
            governance["source_family"],
            SOURCE_FAMILIES,
            origin,
            "governance.source_family",
        ),
        owner=_non_empty_str(governance["owner"], origin, "governance.owner"),
        provenance_system=_choice(
            provenance["system"],
            PROVENANCE_SYSTEMS,
            origin,
            "provenance.system",
        ),
        changelog=changelog,
        record_locator=parsed_locator,
        envelope_fields=envelope_fields,
        min_row_ratio=min_row_ratio,
        compression=_compression(data.get("compression"), origin),
    )
    _assert_raw_path_segments(contract, origin)
    _check_day_ranges(contract.source_id, contract.fields, origin)
    return contract


def _volume_guard(value: object, update_pattern: str, origin: str) -> float | None:
    """``volume_guard.min_row_ratio``: required exactly on guarded patterns.

    Silver fails a ``snapshot`` or ``full_refresh`` execution whose row count
    is below this share of the previous complete execution.
    """
    if update_pattern not in GUARDED_UPDATE_PATTERNS:
        if value is not None:
            msg = f"{origin}: volume_guard applies only to snapshot and full_refresh"
            raise ContractError(msg)
        return None
    if value is None:
        msg = f"{origin}: update_pattern {update_pattern} requires volume_guard"
        raise ContractError(msg)
    guard = _mapping(value, origin, "volume_guard")
    _reject_unknown(guard, _VOLUME_GUARD_KEYS, origin, "volume_guard")
    _require_keys(guard, _VOLUME_GUARD_KEYS, origin, "volume_guard")
    ratio = guard["min_row_ratio"]
    if isinstance(ratio, bool) or not isinstance(ratio, int | float):
        msg = f"{origin}: volume_guard.min_row_ratio must be a number"
        raise ContractError(msg)
    if not 0 < ratio <= 1:
        msg = f"{origin}: volume_guard.min_row_ratio must be in (0, 1]"
        raise ContractError(msg)
    return float(ratio)


def _compression(value: object, origin: str) -> str | None:
    """``compression``: absent for plain payloads, ``gzip`` for gzip bytes."""
    if value is None:
        return None
    return _choice(value, COMPRESSIONS, origin, "compression")


def _assert_raw_path_segments(contract: DataContract, origin: str) -> None:
    suffix = {"csv": "csv", "jsonl": "jsonl"}.get(contract.payload_format, "json")
    try:
        build_raw_object_key(
            source_id=contract.source_id,
            dataset=contract.dataset,
            execution_id="contract-check",
            object_name=f"part.{suffix}",
            ingestion_date=date(2026, 1, 1),
        )
    except ValueError as exc:
        msg = f"{origin}: source_id/dataset are not valid raw path segments: {exc}"
        raise ContractError(msg) from exc


def _parse_fields(
    value: object,
    *,
    origin: str,
    label: str,
) -> tuple[ContractField, ...]:
    if not isinstance(value, list) or not value:
        msg = f"{origin}: {label} must be a non-empty list"
        raise ContractError(msg)
    fields: list[ContractField] = []
    seen: set[str] = set()
    for index, item in enumerate(value):
        item_origin = f"{origin}: {label}[{index}]"
        mapping = _mapping(item, item_origin, "field")
        allowed = _FIELD_KEYS | _DECIMAL_KEYS
        if label == "fields":
            allowed |= _RECORD_FIELD_KEYS
        _reject_unknown(mapping, allowed, item_origin, "field")
        missing = _FIELD_KEYS - mapping.keys()
        if missing:
            names = ", ".join(sorted(missing))
            msg = f"{item_origin}: missing keys: {names}"
            raise ContractError(msg)
        name = _non_empty_str(mapping["name"], item_origin, "name")
        if name in seen:
            msg = f"{item_origin}: duplicate field name {name!r}"
            raise ContractError(msg)
        seen.add(name)
        field_type = _choice(mapping["type"], FIELD_TYPES, item_origin, "type")
        precision, scale = _decimal_bounds(mapping, field_type, item_origin)
        minimum, maximum = _valid_range(mapping, field_type, item_origin)
        nullable = _bool(mapping["nullable"], item_origin, "nullable")
        since: int | None = None
        if _SINCE_KEY in mapping:
            since = _positive_int(mapping[_SINCE_KEY], item_origin, _SINCE_KEY)
            if not nullable:
                # Records of an earlier schema version have no value for it.
                msg = f"{item_origin}: {_SINCE_KEY} requires nullable: true"
                raise ContractError(msg)
        fields.append(
            ContractField(
                name=name,
                field_type=field_type,
                nullable=nullable,
                classification=_choice(
                    mapping["classification"],
                    CLASSIFICATIONS,
                    item_origin,
                    "classification",
                ),
                description=_non_empty_str(
                    mapping["description"], item_origin, "description"
                ),
                precision=precision,
                scale=scale,
                since_schema_version=since,
                minimum=minimum,
                maximum=maximum,
                references=_reference(mapping, item_origin),
            )
        )
    return tuple(fields)


def _reference(mapping: dict[str, Any], origin: str) -> Reference | None:
    """``references``: exactly ``dataset`` and ``field``.

    ``_check_references`` compares them with the other contracts.
    """
    if _REFERENCES_KEY not in mapping:
        return None
    value = _mapping(mapping[_REFERENCES_KEY], origin, _REFERENCES_KEY)
    if value.keys() != _REFERENCE_KEYS:
        names = ", ".join(sorted(_REFERENCE_KEYS))
        msg = f"{origin}: {_REFERENCES_KEY} needs exactly {names}"
        raise ContractError(msg)
    return Reference(
        dataset=_non_empty_str(value["dataset"], origin, "references.dataset"),
        field=_non_empty_str(value["field"], origin, "references.field"),
    )


def _valid_range(
    mapping: dict[str, Any],
    field_type: str,
    origin: str,
) -> tuple[Bound | None, Bound | None]:
    present = _RANGE_KEYS & mapping.keys()
    if present and field_type not in NUMERIC_FIELD_TYPES | DAY_FIELD_TYPES:
        names = ", ".join(sorted(present))
        msg = f"{origin}: {names} is only valid on a numeric, date or timestamp field"
        raise ContractError(msg)
    parse = _day_bound if field_type in DAY_FIELD_TYPES else _bound
    minimum = parse(mapping, "minimum", origin)
    maximum = parse(mapping, "maximum", origin)
    # A fixed day against a relative one is compared in ``for_export_date``.
    if type(minimum) is type(maximum) and minimum is not None and minimum > maximum:
        msg = f"{origin}: minimum is above maximum"
        raise ContractError(msg)
    return minimum, maximum


def _bound(mapping: dict[str, Any], key: str, origin: str) -> Decimal | None:
    """One bound as the exact decimal the YAML shows, never a binary float."""
    if key not in mapping:
        return None
    value = mapping[key]
    if isinstance(value, int | float) and not isinstance(value, bool):
        bound = Decimal(str(value))
        if bound.is_finite():
            return bound
    msg = f"{origin}: {key} must be a finite number"
    raise ContractError(msg)


def _day_bound(
    mapping: dict[str, Any], key: str, origin: str
) -> date | ExportDay | None:
    """One bound of a date or timestamp: a fixed day or one from the export date."""
    if key not in mapping:
        return None
    value = mapping[key]
    if isinstance(value, str):
        if relative := _EXPORT_DAY_RE.fullmatch(value):
            return ExportDay(int(relative["offset"] or 0))
        if temporal.parses("", "date", value):  # the rule of every source's dates
            return date.fromisoformat(value)
    msg = (
        f"{origin}: {key} must be a quoted day or export_date, alone or with a "
        "number of days (export_date-30d)"
    )
    raise ContractError(msg)


def _check_day_ranges(
    source_id: str, fields: tuple[ContractField, ...], origin: str
) -> None:
    """Reject a day range that the source gives no export date or offset for."""
    for field in fields:
        if field.field_type not in DAY_FIELD_TYPES:
            continue
        problem: str | None = None
        if field.needs_export_date and source_id not in DROP_SOURCES:
            problem = "only a source that lands as export drops has an export date"
        elif (
            field.field_type == "timestamp"
            and (field.minimum is not None or field.maximum is not None)
            and source_id not in temporal.SOURCE_DAY_ZONES
        ):
            problem = f"{source_id} declares no time zone for its days"
        if problem is not None:
            msg = f"{origin}: {field.name}: {problem}"
            raise ContractError(msg)


def _decimal_bounds(
    mapping: dict[str, Any],
    field_type: str,
    origin: str,
) -> tuple[int | None, int | None]:
    present = _DECIMAL_KEYS & mapping.keys()
    if field_type != "decimal":
        if present:
            names = ", ".join(sorted(present))
            msg = f"{origin}: {names} is only valid on a decimal field"
            raise ContractError(msg)
        return None, None
    missing = _DECIMAL_KEYS - mapping.keys()
    if missing:
        names = ", ".join(sorted(missing))
        msg = f"{origin}: a decimal field needs {names}"
        raise ContractError(msg)
    precision = mapping["precision"]
    scale = mapping["scale"]
    if (
        isinstance(precision, bool)
        or not isinstance(precision, int)
        or not 1 <= precision <= MAX_DECIMAL_PRECISION
    ):
        msg = (
            f"{origin}: precision must be an integer from 1 to {MAX_DECIMAL_PRECISION}"
        )
        raise ContractError(msg)
    if (
        isinstance(scale, bool)
        or not isinstance(scale, int)
        or not 0 <= scale <= precision
    ):
        msg = f"{origin}: scale must be an integer from 0 to precision"
        raise ContractError(msg)
    return precision, scale


def _parse_primary_key(
    value: object,
    field_names: list[str],
    origin: str,
) -> tuple[str, ...]:
    if not isinstance(value, list):
        msg = f"{origin}: primary_key must be a list"
        raise ContractError(msg)
    keys: list[str] = []
    allowed = set(field_names)
    for index, item in enumerate(value):
        key = _non_empty_str(item, origin, f"primary_key[{index}]")
        if key not in allowed:
            msg = f"{origin}: primary_key field {key!r} is not in fields"
            raise ContractError(msg)
        if key in keys:
            msg = f"{origin}: duplicate primary_key field {key!r}"
            raise ContractError(msg)
        keys.append(key)
    return tuple(keys)


def _parse_changelog(value: object, origin: str) -> tuple[ChangelogEntry, ...]:
    if not isinstance(value, list) or not value:
        msg = f"{origin}: changelog must be a non-empty list"
        raise ContractError(msg)
    entries: list[ChangelogEntry] = []
    seen: set[int] = set()
    for index, item in enumerate(value):
        item_origin = f"{origin}: changelog[{index}]"
        mapping = _mapping(item, item_origin, "changelog entry")
        _reject_unknown(mapping, _CHANGELOG_KEYS, item_origin, "changelog entry")
        missing = _CHANGELOG_KEYS - mapping.keys()
        if missing:
            names = ", ".join(sorted(missing))
            msg = f"{item_origin}: missing keys: {names}"
            raise ContractError(msg)
        version = _positive_int(mapping["version"], item_origin, "version")
        if version in seen:
            msg = f"{item_origin}: duplicate changelog version {version}"
            raise ContractError(msg)
        seen.add(version)
        entries.append(
            ChangelogEntry(
                version=version,
                note=_non_empty_str(mapping["note"], item_origin, "note"),
            )
        )
    return tuple(entries)


def _require_keys(
    mapping: dict[str, Any],
    required: frozenset[str],
    origin: str,
    label: str,
) -> None:
    missing = required - mapping.keys()
    if missing:
        names = ", ".join(sorted(missing))
        msg = f"{origin}: missing {label} keys: {names}"
        raise ContractError(msg)


def _reject_unknown(
    mapping: dict[str, Any],
    allowed: frozenset[str],
    origin: str,
    label: str,
) -> None:
    unknown = set(mapping) - allowed
    if unknown:
        names = ", ".join(sorted(unknown))
        msg = f"{origin}: unknown {label} keys: {names}"
        raise ContractError(msg)


def _mapping(value: object, origin: str, label: str) -> dict[str, Any]:
    if not isinstance(value, dict):
        msg = f"{origin}: {label} must be a mapping"
        raise ContractError(msg)
    return value


def _non_empty_str(value: object, origin: str, label: str) -> str:
    if not isinstance(value, str) or not value.strip() or value.strip() != value:
        msg = f"{origin}: {label} must be a non-empty string"
        raise ContractError(msg)
    return value


def _bool(value: object, origin: str, label: str) -> bool:
    if not isinstance(value, bool):
        msg = f"{origin}: {label} must be a boolean"
        raise ContractError(msg)
    return value


def _positive_int(value: object, origin: str, label: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 1:
        msg = f"{origin}: {label} must be an integer >= 1"
        raise ContractError(msg)
    return value


def _choice(value: object, allowed: frozenset[str], origin: str, label: str) -> str:
    if not isinstance(value, str) or value not in allowed:
        options = ", ".join(sorted(allowed))
        msg = f"{origin}: {label} must be one of: {options}"
        raise ContractError(msg)
    return value

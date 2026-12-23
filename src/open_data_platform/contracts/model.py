"""Structural model for dataset contracts.

Contracts declare schema, null rules, classification and provenance.
They do not validate source payloads and they do not store a lineage graph.
"""

from __future__ import annotations

from dataclasses import dataclass, replace
from datetime import date, timedelta
from decimal import Decimal

FIELD_TYPES: frozenset[str] = frozenset(
    {"string", "integer", "number", "decimal", "boolean", "timestamp", "date", "json"}
)
NUMERIC_FIELD_TYPES: frozenset[str] = frozenset({"integer", "number", "decimal"})
DAY_FIELD_TYPES: frozenset[str] = frozenset({"date", "timestamp"})
# Iceberg, Spark, and Trino all cap DECIMAL precision at 38 digits.
MAX_DECIMAL_PRECISION = 38
CLASSIFICATIONS: frozenset[str] = frozenset({"public", "internal", "pii"})
CLASSIFICATION_RANK: dict[str, int] = {"public": 0, "internal": 1, "pii": 2}
PAYLOAD_FORMATS: frozenset[str] = frozenset({"csv", "json", "jsonl"})
# Both ``quarantine_*`` policies write the same sidecar at ingestion. Silver
# drops a quarantined record (``exclude``) or keeps it marked (``flag``).
QUARANTINE_EXCLUDE = "quarantine_exclude"
QUARANTINE_FLAG = "quarantine_flag"
ON_INVALID_POLICIES: frozenset[str] = frozenset(
    {QUARANTINE_EXCLUDE, QUARANTINE_FLAG, "fail_batch"}
)
# Update patterns where one execution replaces Silver, so a short execution
# would remove records: they declare ``volume_guard.min_row_ratio``.
GUARDED_UPDATE_PATTERNS: frozenset[str] = frozenset({"snapshot", "full_refresh"})
UPDATE_PATTERNS: frozenset[str] = frozenset(
    {"snapshot", "full_refresh", "incremental_window", "append_only"}
)
# Ingest label. Not a Gold schema. See docs/architecture/gold-model-design.md.
SOURCE_FAMILIES: frozenset[str] = frozenset(
    {"olist_analysis", "product_analysis", "conservation_analysis"}
)
# ``compression`` of the payload bytes as they land in raw. Absent: plain.
COMPRESSIONS: frozenset[str] = frozenset({"gzip"})
# Sources that land as daily export drops (ODP-94): Bronze reads each
# execution with Spark straight from the gzip files and keeps it as its own
# ``(dt, execution_id)`` partition (ODP-95).
DROP_SOURCES: frozenset[str] = frozenset({"bioguardia_ops", "bioguardia_finance"})
PROVENANCE_SYSTEMS: frozenset[str] = frozenset(
    {"kaggle", "dummyjson", "postgres", "ibge", "generator"}
)


class ContractError(ValueError):
    """A contract document failed structural validation."""


@dataclass(frozen=True, slots=True)
class Reference:
    """The table and key field that must hold a field's values.

    The table belongs to the same source and is a full snapshot in every
    export drop, so the ids come from the same drop (ODP-189).
    """

    dataset: str
    field: str


@dataclass(frozen=True, slots=True, order=True)
class ExportDay:
    """A bound counted in days from the export date of the drop (ODP-196)."""

    offset_days: int

    def on(self, export_date: date) -> date:
        return export_date + timedelta(days=self.offset_days)


# A numeric field has decimal bounds; a date or timestamp field has days.
Bound = Decimal | date | ExportDay


@dataclass(frozen=True, slots=True)
class ContractField:
    """One expected field on a record or JSON envelope.

    ``precision`` and ``scale`` are set only on a ``decimal`` field: at most
    ``precision`` digits, ``scale`` of them after the decimal point.
    ``since_schema_version`` is set on a record field that the source added in
    that schema version: files of an earlier version do not have it (ODP-146).
    ``minimum`` and ``maximum`` are the inclusive bounds of a record field's
    valid values, either alone or both: numbers on a numeric field (ODP-188),
    whole days on a ``date`` or ``timestamp`` field (ODP-196). An ``ExportDay``
    becomes a day in ``DataContract.for_export_date``.
    ``references`` names the table that must hold a record field's value
    (ODP-189).
    """

    name: str
    field_type: str
    nullable: bool
    classification: str
    description: str
    precision: int | None = None
    scale: int | None = None
    since_schema_version: int | None = None
    minimum: Bound | None = None
    maximum: Bound | None = None
    references: Reference | None = None

    @property
    def needs_export_date(self) -> bool:
        """Whether a bound counts from an export date that is not applied yet."""
        return isinstance(self.minimum, ExportDay) or isinstance(
            self.maximum, ExportDay
        )


@dataclass(frozen=True, slots=True)
class ChangelogEntry:
    """One documented contract revision."""

    version: int
    note: str


@dataclass(frozen=True, slots=True)
class DataContract:
    """Explicit contract for one ``source_id`` / ``dataset`` pair."""

    contract_version: int
    source_id: str
    dataset: str
    description: str
    payload_format: str
    grain: str
    primary_key: tuple[str, ...]
    fields: tuple[ContractField, ...]
    on_invalid: str
    on_structural_error: str
    update_pattern: str
    source_family: str
    owner: str
    provenance_system: str
    changelog: tuple[ChangelogEntry, ...]
    record_locator: str | None = None
    envelope_fields: tuple[ContractField, ...] = ()
    min_row_ratio: float | None = None
    compression: str | None = None

    @property
    def quarantined(self) -> bool:
        """Whether invalid records go to the quarantine sidecar."""
        return self.on_invalid in {QUARANTINE_EXCLUDE, QUARANTINE_FLAG}

    @property
    def classification(self) -> str:
        """Strictest field classification on the record and its envelope."""
        present = [
            field.classification for field in (*self.envelope_fields, *self.fields)
        ]
        return max(present, key=CLASSIFICATION_RANK.__getitem__)

    @property
    def schema_versions(self) -> tuple[int, ...]:
        """Source schema versions this contract accepts: 1 to the latest field's."""
        latest = max((f.since_schema_version or 1 for f in self.fields), default=1)
        return tuple(range(1, latest + 1))

    @property
    def referenced_datasets(self) -> tuple[str, ...]:
        """The tables whose ids this contract's records are checked against."""
        return tuple(
            sorted({f.references.dataset for f in self.fields if f.references})
        )

    def for_schema_version(self, version: int) -> DataContract:
        """This contract with only the fields a file of ``version`` has."""
        if version not in self.schema_versions:
            msg = (
                f"{self.source_id}/{self.dataset}: schema version {version} is not "
                f"one contract version {self.contract_version} accepts"
            )
            raise ContractError(msg)
        return replace(
            self,
            fields=tuple(
                f
                for f in self.fields
                if f.since_schema_version is None or f.since_schema_version <= version
            ),
        )

    def for_export_date(self, export_date: date) -> DataContract:
        """This contract with every bound that counts from ``export_date`` as a day.

        A fixed bound can cross a relative one on some export dates only, so
        that is checked here and not when the contract loads.
        """
        fields: list[ContractField] = []
        for field in self.fields:
            if field.needs_export_date:
                low, high = (
                    bound.on(export_date) if isinstance(bound, ExportDay) else bound
                    for bound in (field.minimum, field.maximum)
                )
                field = replace(field, minimum=low, maximum=high)
                if low is not None and high is not None and low > high:
                    msg = (
                        f"{self.source_id}/{self.dataset}: {field.name}: minimum is "
                        f"above maximum on export date {export_date.isoformat()}"
                    )
                    raise ContractError(msg)
            fields.append(field)
        return replace(self, fields=tuple(fields))

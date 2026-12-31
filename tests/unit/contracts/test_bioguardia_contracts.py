"""BioGuardia contracts (ODP-94): rendered from the generator spec, kept in sync."""

from __future__ import annotations

from collections import Counter

import pytest

from open_data_platform.contracts.load import (
    contract_from_mapping,
    default_contracts_dir,
    load_bronze_contracts,
    load_contracts,
    load_lakehouse_contracts,
)
from open_data_platform.contracts.model import DROP_SOURCES, ContractError
from open_data_platform.ingestion.bioguardia import DROP_DATASET
from open_data_platform.simulators.bioguardia.catalog import all_tables
from open_data_platform.simulators.bioguardia.contracts import write_contracts

SOURCES = {"bioguardia_ops", "bioguardia_finance"}
# Identity numbers, names, contacts, personal coordinates and free text
# (Filipe, 2026-12-09): surrogate ids such as staff_id stay internal.
PII = {
    ("staff", "full_name"),
    ("staff", "cpf"),
    ("staff", "email"),
    ("staff", "phone"),
    ("staff", "birth_date"),
    ("staff", "home_municipality_code"),
    ("citizen_reporters", "full_name"),
    ("citizen_reporters", "cpf"),
    ("citizen_reporters", "email"),
    ("citizen_reporters", "phone"),
    ("citizen_reporters", "municipality_code"),
    ("patrol_track_points", "lat"),
    ("patrol_track_points", "lon"),
    ("incidents", "notes"),
    ("citizen_reports", "lat"),
    ("citizen_reports", "lon"),
    ("citizen_reports", "description"),
    ("infraction_notices", "offender_name"),
    ("infraction_notices", "offender_document"),
    ("camera_trap_images", "is_human"),
    ("fine_payments", "payer_document"),
}
SURROGATE_IDS = {"staff_id", "citizen_id", "reporter_staff_id", "leader_staff_id"}


def _bioguardia():
    """The 23 table contracts, without each source's export_manifest."""
    return [
        c
        for c in load_contracts()
        if c.source_id in SOURCES and c.dataset != DROP_DATASET
    ]


def test_committed_contracts_equal_the_rendered_spec() -> None:
    assert write_contracts(default_contracts_dir(), check=True) == []


def test_23_contracts_with_their_change_types() -> None:
    contracts = {c.dataset: c for c in _bioguardia()}
    assert len(contracts) == 23
    patterns = {"snapshot": "snapshot", "change": "incremental_window"}
    for spec in all_tables():
        contract = contracts[spec.name]
        assert contract.source_id == spec.source
        assert contract.update_pattern == patterns.get(spec.change_type, "append_only")
        assert contract.primary_key == spec.key
        assert contract.payload_format == spec.payload_format
        assert contract.compression == "gzip"
        assert contract.source_family == "conservation_analysis"
        assert contract.provenance_system == "generator"
        assert [f.name for f in contract.fields] == [c.name for c in spec.columns]
        assert {
            f.name: f.since_schema_version
            for f in contract.fields
            if f.since_schema_version is not None
        } == {name: int(v) for name, v in spec.since_version.items()}
        if spec.change_type == "change":
            assert "updated_at" in {f.name for f in contract.fields}
            assert "incremental_window on updated_at" in contract.description


def test_pii_is_every_identity_number_name_contact_and_free_text() -> None:
    pii = {
        (c.dataset, f.name)
        for c in _bioguardia()
        for f in c.fields
        if f.classification == "pii"
    }
    assert pii == PII
    for contract in _bioguardia():
        for field in contract.fields:
            if field.name in SURROGATE_IDS:
                assert field.classification == "internal", (
                    contract.dataset,
                    field.name,
                )


def test_each_contract_change_is_one_version_with_its_note() -> None:
    contracts = {c.dataset: c for c in _bioguardia()}
    for spec in all_tables():
        contract = contracts[spec.name]
        changes = ["(ODP-146)"] * bool(spec.since_version)
        changes += ["(ODP-188)"] * bool(spec.valid_ranges)
        changes += ["(ODP-189)"] * bool(spec.references)
        changes += ["(ODP-196)"] * bool(spec.day_ranges)
        no_hard_deletes = {
            "planting_lots": "(ODP-162)",
            "soil_lab_results": "(ODP-162)",
            "infraction_notices": "(ODP-162)",
            "deforestation_alerts": "(ODP-243)",
        }
        if spec.name in no_hard_deletes:
            changes.append(no_hard_deletes[spec.name])
            assert contract.description.endswith("This table has no hard deletes.")
        assert contract.contract_version == 1 + len(changes), spec.name
        assert [entry.version for entry in contract.changelog] == list(
            range(1, contract.contract_version + 1)
        )
        for entry, change in zip(contract.changelog[1:], changes, strict=True):
            assert change in entry.note, spec.name
    versions = Counter(c.contract_version for c in contracts.values())
    assert versions == {2: 8, 3: 5, 4: 7, 5: 3}
    assert contracts["devices"].contract_version == 5


def test_only_tables_in_deleted_records_say_hard_deletes_arrive_there() -> None:
    saying = {
        c.dataset
        for c in _bioguardia()
        if "hard deletes arrive in deleted_records" in c.description
    }
    assert saying == {"patrols", "incidents", "citizen_reports"}


def test_devices_contract_accepts_schema_versions_1_and_2() -> None:
    contracts = {c.dataset: c for c in _bioguardia()}
    devices = contracts.pop("devices")
    assert "power_source" in devices.changelog[1].note
    power = next(f for f in devices.fields if f.name == "power_source")
    assert (power.since_schema_version, power.nullable) == (2, True)
    assert devices.schema_versions == (1, 2)
    assert "power_source" not in {f.name for f in devices.for_schema_version(1).fields}
    for contract in contracts.values():
        assert contract.schema_versions == (1,), contract.dataset


def test_drop_sources_reach_bronze_and_silver() -> None:
    # ODP-149: BioGuardia has Silver, so every contract is a lakehouse contract.
    assert DROP_SOURCES == SOURCES
    bronze = {(c.source_id, c.dataset) for c in load_bronze_contracts()}
    lakehouse = {(c.source_id, c.dataset) for c in load_lakehouse_contracts()}
    assert bronze == {(c.source_id, c.dataset) for c in load_contracts()}
    assert lakehouse == bronze
    assert {source for source, _d in lakehouse} >= SOURCES


def test_each_source_has_an_export_manifest_contract() -> None:
    manifests = {c.source_id: c for c in load_contracts() if c.dataset == DROP_DATASET}
    assert set(manifests) == SOURCES
    for contract in manifests.values():
        assert contract.payload_format == "json"
        assert contract.compression is None
        assert contract.update_pattern == "append_only"
        # Silver keeps every drop's manifest: a table repeats across dates.
        assert contract.primary_key == ("export_date", "table")
        assert {"rows", "schema_version", "columns", "control_totals"} <= {
            f.name for f in contract.fields
        }
        # The drop's own source_id is the Bronze row's source_id.
        assert "source_id" not in {f.name for f in contract.fields}


def test_compression_accepts_gzip_only() -> None:
    base = {
        "contract_version": 1,
        "source_id": "bioguardia_ops",
        "dataset": "zones",
        "description": "d",
        "payload_format": "csv",
        "grain": "g",
        "primary_key": ["a"],
        "fields": [
            {
                "name": "a",
                "type": "string",
                "nullable": False,
                "classification": "internal",
                "description": "a",
            }
        ],
        "on_invalid": "quarantine_flag",
        "on_structural_error": "fail_batch",
        "update_pattern": "append_only",
        "governance": {"source_family": "conservation_analysis", "owner": "platform"},
        "provenance": {"system": "generator"},
        "changelog": [{"version": 1, "note": "n"}],
    }
    assert contract_from_mapping(base, origin="t").compression is None
    assert (
        contract_from_mapping({**base, "compression": "gzip"}, origin="t").compression
        == "gzip"
    )
    with pytest.raises(ContractError, match="compression"):
        contract_from_mapping({**base, "compression": "zstd"}, origin="t")

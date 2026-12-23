"""References of contract fields to another table of the same drop (ODP-189).

The expected references are written out here, as Filipe approved them on
2026-12-22 in issue #189, so a wrong one in the generator spec fails.
"""

from __future__ import annotations

import io
from collections import Counter
from collections.abc import Mapping
from datetime import date
from pathlib import Path

import pytest
import yaml

from open_data_platform.contracts.load import (
    contract_from_mapping,
    default_contracts_dir,
    load_contracts,
)
from open_data_platform.contracts.model import ContractError, DataContract
from open_data_platform.contracts.records import (
    classify_records,
    encode_findings,
    key_values,
    parsed_csv_record,
)
from open_data_platform.contracts.stream import classify_stream, iter_payload_records
from open_data_platform.lakehouse.quarantine_stage import parse_finding_line
from open_data_platform.simulators.bioguardia.catalog import CATALOGS
from open_data_platform.simulators.bioguardia.context import DayContext
from open_data_platform.simulators.bioguardia.spec import TableSpec
from open_data_platform.simulators.bioguardia.world import WorldConfig, build_world

ZONE = ("zones", "zone_id")
SPECIES = ("species", "species_id")
REFERENCES = {
    ("acoustic_detections", "species_id"): SPECIES,
    ("canopy_surveys", "zone_id"): ZONE,
    ("deforestation_alerts", "zone_id"): ZONE,
    ("devices", "zone_id"): ZONE,
    ("fire_hotspots", "zone_id"): ZONE,
    ("incidents", "zone_id"): ZONE,
    ("patrols", "zone_id"): ZONE,
    ("planting_lots", "species_id"): SPECIES,
    ("planting_lots", "zone_id"): ZONE,
    ("soil_lab_results", "zone_id"): ZONE,
}
# Resolved for one day; the tests here read only the reference findings (ODP-196).
CONTRACTS = {
    c.dataset: c.for_export_date(date(2026, 12, 4))
    for c in load_contracts()
    if c.source_id == "bioguardia_ops"
}


def _child() -> DataContract:
    """A small table whose nullable ``zone_id`` refers to ``zones``."""
    return contract_from_mapping(
        {
            "contract_version": 1,
            "source_id": "bioguardia_ops",
            "dataset": "fixture_table",
            "description": "d",
            "payload_format": "csv",
            "grain": "g",
            "primary_key": ["id"],
            "fields": [
                _field("id", nullable=False),
                _field("zone_id", references={"dataset": "zones", "field": "zone_id"}),
            ],
            "on_invalid": "quarantine_flag",
            "on_structural_error": "fail_batch",
            "update_pattern": "append_only",
            "governance": {
                "source_family": "conservation_analysis",
                "owner": "platform",
            },
            "provenance": {"system": "generator"},
            "changelog": [{"version": 1, "note": "n"}],
        },
        origin="test",
    )


def _field(name: str, *, nullable: bool = True, **extra: object) -> dict[str, object]:
    return {
        "name": name,
        "type": "string",
        "nullable": nullable,
        "classification": "internal",
        "description": name,
        **extra,
    }


def test_the_shipped_contracts_have_exactly_the_approved_references() -> None:
    shipped = {
        (c.dataset, f.name): (f.references.dataset, f.references.field)
        for c in load_contracts()
        for f in c.fields
        if f.references is not None
    }
    assert shipped == REFERENCES


def test_every_top_level_species_or_zone_id_has_a_reference() -> None:
    """A new table with one of these columns cannot leave the rule out."""
    keys = {("species", "species_id"), ("zones", "zone_id")}
    named = {
        (c.dataset, f.name)
        for c in CONTRACTS.values()
        for f in c.fields
        if f.name in {"species_id", "zone_id"}
    }
    assert named - keys == set(REFERENCES)


@pytest.mark.parametrize(("table", "name"), REFERENCES)
def test_each_reference_flags_an_absent_id_and_accepts_a_present_one(
    table: str, name: str
) -> None:
    parents = {"species": frozenset({"SPC-1"}), "zones": frozenset({"ZON-1"})}
    present = "SPC-1" if name == "species_id" else "ZON-1"
    records = [{name: present}, {name: "ABSENT"}]
    found = classify_records(CONTRACTS[table], records, parents=parents)
    assert [(f.record_index, f.reason) for f in found if f.field == name] == [
        (1, "missing_reference")
    ]


def test_an_earlier_schema_version_keeps_the_reference() -> None:
    fields = {f.name: f for f in CONTRACTS["devices"].for_schema_version(1).fields}
    assert fields["zone_id"].references is not None


def test_only_an_absent_id_is_a_missing_reference() -> None:
    contract = _child()
    planted = "ZON-PLANTED-189"
    body = (
        "id,zone_id\n"
        "a,ZON-1\n"
        f"b,{planted}\n"
        "c,\n"  # null and nullable: nothing to check
        f"d,{planted}\n"
        f"d,{planted}\n"  # a repeated key keeps both findings
        ",ZON-1\n"
    ).encode()
    parents = {"zones": frozenset({"ZON-1", "ZON-2"})}
    records = list(iter_payload_records(contract, io.BytesIO(body)))

    findings = classify_records(contract, records, parents=parents)

    assert [(f.record_index, f.field, f.reason) for f in findings] == [
        (1, "zone_id", "missing_reference"),
        (3, "zone_id", "missing_reference"),
        (4, "zone_id", "missing_reference"),
        (5, "id", "null_violation"),
        (3, None, "duplicate_primary_key"),
        (4, None, "duplicate_primary_key"),
    ]
    streamed = classify_stream(
        contract,
        lambda: iter_payload_records(contract, io.BytesIO(body)),
        parents=parents,
    )
    assert streamed.findings == findings
    for line in encode_findings(findings).decode().splitlines():
        staged = parse_finding_line(
            line,
            source_id=contract.source_id,
            dataset=contract.dataset,
            object_key="quarantine/bioguardia_ops/fixture_table/x.csv.jsonl",
            sidecar_line=0,
        )
        assert planted not in repr(staged)


def test_a_mistyped_or_null_reference_has_only_its_own_finding() -> None:
    contract = CONTRACTS["soil_lab_results"]  # zone_id is not nullable
    parents = {"zones": frozenset({"ZON-1"})}
    records = [{"zone_id": value} for value in (7, ["ZON-1"], None)]
    found = classify_records(contract, records, parents=parents)
    assert [(f.record_index, f.reason) for f in found if f.field == "zone_id"] == [
        (0, "type_mismatch"),
        (1, "type_mismatch"),
        (2, "null_violation"),
    ]


@pytest.mark.parametrize("parents", [None, {}, {"species": frozenset({"ZON-1"})}])
def test_a_contract_with_references_is_never_classified_without_the_ids(
    parents: Mapping[str, frozenset[object]] | None,
) -> None:
    contract = _child()
    for records in ([], [{"id": "a", "zone_id": "ZON-1"}]):
        with pytest.raises(ContractError, match="needs the ids of zones"):
            classify_records(contract, records, parents=parents)
        with pytest.raises(ContractError, match="needs the ids of zones"):
            classify_stream(contract, lambda r=records: r, parents=parents)


def test_key_values_keeps_repeated_and_flagged_rows_but_no_null_or_mistyped_key() -> (
    None
):
    records = [
        {"zone_id": "ZON-1"},
        {"zone_id": "ZON-1", "area_ha": "-5"},
        {"zone_id": None},
        {"zone_id": ["ZON-2"]},
        {},
    ]
    assert key_values(CONTRACTS["zones"], records) == {"ZON-1"}
    with pytest.raises(ContractError, match="one primary key field"):
        key_values(CONTRACTS["patrol_track_points"], records)


def _records(contract: DataContract, table: TableSpec, ctx: DayContext) -> list[dict]:
    if table.payload_format == "jsonl":
        return [dict(row) for row in table.rows(ctx)]
    names = [c.name for c in table.columns_for(ctx)]
    return [
        parsed_csv_record(
            contract,
            {n: "" if v is None else str(v) for n, v in zip(names, row)},  # noqa: B905
        )
        for row in table.rows(ctx)
    ]


@pytest.mark.parametrize(
    ("day", "planted_fields"),
    [
        (date(2026, 11, 2), {("planting_lots", "species_id")}),
        (
            date(2026, 12, 9),
            {("devices", "zone_id"), ("acoustic_detections", "species_id")},
        ),
        # The first of a month, so canopy_surveys is in the drop.
        (date(2026, 11, 1), set()),
    ],
)
def test_a_generated_drop_is_flagged_exactly_where_a_reference_was_planted(
    day: date, planted_fields: set[tuple[str, str]]
) -> None:
    """Every table with a reference, real contracts, planted defects on."""
    ctx = DayContext(build_world(WorldConfig(seed=7, scale=0.01)), day, 1)
    tables = {t.name: t for t in CATALOGS["bioguardia_ops"] if t.present(ctx)}
    parents = {
        name: key_values(CONTRACTS[name], _records(CONTRACTS[name], tables[name], ctx))
        for name in ("species", "zones")
    }
    found: Counter[tuple[str, str | None, str]] = Counter()
    checked = 0
    for name in {table for table, _ in REFERENCES} & tables.keys():
        contract = CONTRACTS[name].for_schema_version(tables[name].schema_version(ctx))
        records = _records(contract, tables[name], ctx)
        checked += len(records)
        for finding in classify_records(contract, records, parents=parents):
            if finding.reason == "missing_reference":
                key = "/".join(str(v) for v in finding.primary_key.values())
                found[(name, finding.field, key)] += 1
    planted = Counter(
        (d["table"], d["column"], d["key"])
        for d in ctx.planted.record_defects
        if d["defect"] == "orphan_fk" and (d["table"], d["column"]) in REFERENCES
    )
    assert checked > 10_000
    assert {(table, column) for table, column, _ in planted} == planted_fields
    assert found == planted


# --- The loader --------------------------------------------------------------------


def _load_edited(
    tmp_path: Path, edits: Mapping[str, Mapping[str, object]], target: object
) -> tuple[DataContract, ...]:
    """Four shipped contracts, edited, with ``devices.zone_id`` pointing at ``target``.

    An edit to ``None`` removes the key.
    """
    for source, name in (
        ("bioguardia_finance", "fine_payments"),
        ("bioguardia_ops", "zones"),
        ("bioguardia_ops", "canopy_surveys"),
        ("bioguardia_ops", "devices"),
    ):
        path = Path(source) / f"{name}.yaml"
        document = yaml.safe_load((default_contracts_dir() / path).read_text("utf-8"))
        for field in document["fields"]:
            field.pop("references", None)
            if name == "devices" and field["name"] == "zone_id":
                field["references"] = target
        edited = document | dict(edits.get(name, {}))
        edited = {k: v for k, v in edited.items() if v is not None}
        (tmp_path / path).parent.mkdir(exist_ok=True)
        (tmp_path / path).write_text(yaml.safe_dump(edited), "utf-8")
    return load_contracts(tmp_path)


def test_a_reference_to_a_single_key_snapshot_loads(tmp_path: Path) -> None:
    contracts = _load_edited(tmp_path, {}, {"dataset": "zones", "field": "zone_id"})
    devices = next(c for c in contracts if c.dataset == "devices")
    assert devices.referenced_datasets == ("zones",)


SNAPSHOT = {"update_pattern": "snapshot", "volume_guard": {"min_row_ratio": 0.9}}


@pytest.mark.parametrize(
    ("edits", "target", "expected"),
    [
        (
            {},
            {"dataset": "fine_payments", "field": "payment_id"},
            "not a table of bioguardia_ops",
        ),
        ({}, {"dataset": "devices", "field": "device_id"}, "refers to its own table"),
        (
            {"zones": {"update_pattern": "append_only", "volume_guard": None}},
            {"dataset": "zones", "field": "zone_id"},
            "not a snapshot",
        ),
        (
            {"canopy_surveys": SNAPSHOT | {"primary_key": ["zone_id"]}},
            {"dataset": "canopy_surveys", "field": "zone_id"},
            "not in every drop",
        ),
        (
            {},
            {"dataset": "zones", "field": "reserve_id"},
            "not the one primary key field",
        ),
        (
            {"zones": {"primary_key": ["zone_id", "reserve_id"]}},
            {"dataset": "zones", "field": "zone_id"},
            "not the one primary key field",
        ),
        (
            {"zones": {"primary_key": ["elevation_m"]}},
            {"dataset": "zones", "field": "elevation_m"},
            "has type integer, not string",
        ),
    ],
)
def test_a_reference_that_cannot_be_checked_is_rejected(
    tmp_path: Path,
    edits: dict[str, dict[str, object]],
    target: dict[str, str],
    expected: str,
) -> None:
    with pytest.raises(ContractError, match=expected):
        _load_edited(tmp_path, edits, target)


@pytest.mark.parametrize(
    ("target", "expected"),
    [
        ("zones", "references must be a mapping"),
        ({"dataset": "zones"}, "needs exactly dataset, field"),
        (
            {"dataset": "zones", "field": "zone_id", "on": "id"},
            "needs exactly dataset, field",
        ),
        ({"dataset": "", "field": "zone_id"}, "dataset"),
    ],
)
def test_a_malformed_reference_is_rejected(
    tmp_path: Path, target: object, expected: str
) -> None:
    with pytest.raises(ContractError, match=expected):
        _load_edited(tmp_path, {}, target)


def test_a_source_without_drops_cannot_have_a_reference(tmp_path: Path) -> None:
    # Its tables do not arrive together, so no file holds the ids to compare.
    path = tmp_path / "ibge_localidades" / "municipios.yaml"
    source = default_contracts_dir() / "ibge_localidades" / "municipios.yaml"
    document = yaml.safe_load(source.read_text("utf-8"))
    document["fields"][0]["references"] = {"dataset": "states", "field": "id"}
    path.parent.mkdir()
    path.write_text(yaml.safe_dump(document), "utf-8")
    with pytest.raises(ContractError, match="lands as export drops"):
        load_contracts(tmp_path)


def test_a_reference_on_an_envelope_field_is_rejected() -> None:
    # The record check never reads the envelope: the rule would do nothing.
    source = default_contracts_dir() / "dummyjson_products" / "products.yaml"
    document = yaml.safe_load(source.read_text("utf-8"))
    document["envelope_fields"][0]["references"] = {"dataset": "a", "field": "b"}
    with pytest.raises(ContractError, match="unknown field keys: references"):
        contract_from_mapping(document, origin="test")

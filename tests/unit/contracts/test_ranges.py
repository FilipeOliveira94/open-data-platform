"""The valid ranges of numeric contract fields (ODP-188).

The expected ranges are written out here, as Filipe confirmed them on
2026-12-22 in issue #188, so a wrong bound in the generator spec fails.
"""

from __future__ import annotations

import io
from collections import Counter
from datetime import date
from decimal import Decimal

import pytest

from open_data_platform.contracts.load import contract_from_mapping, load_contracts
from open_data_platform.contracts.model import (
    NUMERIC_FIELD_TYPES,
    ContractError,
    ContractField,
    DataContract,
)
from open_data_platform.contracts.records import (
    InvalidRecord,
    classify_records,
    encode_findings,
    parsed_csv_record,
)
from open_data_platform.contracts.stream import classify_stream, iter_payload_records
from open_data_platform.lakehouse.quarantine_stage import parse_finding_line
from open_data_platform.simulators.bioguardia.catalog import CATALOGS, all_tables
from open_data_platform.simulators.bioguardia.context import DayContext
from open_data_platform.simulators.bioguardia.world import WorldConfig, build_world

LAT = ("-33.8", "5.3")
LON = ("-74.0", "-34.7")
PERCENT = ("0", "100")
SHARE = ("0", "1")
FROM_0 = ("0", None)
FROM_1 = ("1", None)
ABOVE_0 = ("0.01", None)
RANGES: dict[tuple[str, str], tuple[str, str | None]] = {
    ("acoustic_detections", "confidence"): SHARE,
    ("acoustic_detections", "duration_s"): FROM_1,
    ("acoustic_recordings", "battery_pct"): PERCENT,
    ("acoustic_recordings", "duration_s"): FROM_1,
    ("canopy_surveys", "canopy_cover_pct"): PERCENT,
    ("citizen_reports", "lat"): LAT,
    ("citizen_reports", "lon"): LON,
    ("deforestation_alerts", "area_ha"): ABOVE_0,
    ("deforestation_alerts", "confidence"): SHARE,
    ("deforestation_alerts", "lat"): LAT,
    ("deforestation_alerts", "lon"): LON,
    ("devices", "lat"): LAT,
    ("devices", "lon"): LON,
    ("fire_hotspots", "lat"): LAT,
    ("fire_hotspots", "lon"): LON,
    ("incidents", "lat"): LAT,
    ("incidents", "lon"): LON,
    ("infraction_notices", "fine_amount_brl"): FROM_0,
    ("patrol_track_points", "lat"): LAT,
    ("patrol_track_points", "lon"): LON,
    ("patrols", "distance_km"): FROM_0,
    ("planting_lots", "area_ha"): ABOVE_0,
    ("planting_lots", "seedlings_count"): FROM_1,
    ("planting_lots", "survival_pct_30d"): PERCENT,
    ("planting_lots", "survival_pct_90d"): PERCENT,
    ("planting_lots", "survival_pct_365d"): PERCENT,
    ("reserves", "area_ha"): ABOVE_0,
    ("reserves", "centroid_lat"): LAT,
    ("reserves", "centroid_lon"): LON,
    ("zones", "area_ha"): ABOVE_0,
    ("zones", "centroid_lat"): LAT,
    ("zones", "centroid_lon"): LON,
}
SHIPPED = {c.dataset: c for c in load_contracts() if c.source_id == "bioguardia_ops"}
# With one export date for their date ranges, which most tests here do not read
# (ODP-196).
CONTRACTS = {k: c.for_export_date(date(2026, 12, 4)) for k, c in SHIPPED.items()}
# These tests read only the range findings, so no id has to exist (ODP-189).
NO_IDS: dict[str, frozenset[object]] = {"species": frozenset(), "zones": frozenset()}


def _bound(text: str | None) -> Decimal | None:
    return None if text is None else Decimal(text)


def _only(contract: DataContract, name: str, text: str) -> tuple[InvalidRecord, ...]:
    """The findings of one CSV cell, read by the real contract."""
    cells = {f.name: "" for f in contract.fields} | {name: text}
    record = parsed_csv_record(contract, cells)
    findings = classify_records(contract, [record], parents=NO_IDS)
    return tuple(f for f in findings if f.field == name)


def _field(name: str, kind: str, **extra: object) -> dict[str, object]:
    return {
        "name": name,
        "type": kind,
        "nullable": name != "id",
        "classification": "internal",
        "description": name,
        **extra,
    }


def _contract(*fields: dict[str, object], **extra: object) -> DataContract:
    return contract_from_mapping(
        {
            "contract_version": 1,
            "source_id": "bioguardia_ops",
            "dataset": "fixture_table",
            "description": "d",
            "payload_format": "csv",
            "grain": "g",
            "primary_key": ["id"],
            "fields": [_field("id", "integer", minimum=1), *fields],
            "on_invalid": "quarantine_flag",
            "on_structural_error": "fail_batch",
            "update_pattern": "append_only",
            "governance": {
                "source_family": "conservation_analysis",
                "owner": "platform",
            },
            "provenance": {"system": "generator"},
            "changelog": [{"version": 1, "note": "n"}],
            **extra,
        },
        origin="test",
    )


def test_the_shipped_contracts_have_exactly_the_confirmed_ranges() -> None:
    shipped = {
        (c.dataset, f.name): (f.minimum, f.maximum)
        for c in load_contracts()
        for f in c.fields
        if f.field_type in NUMERIC_FIELD_TYPES
        and (f.minimum is not None or f.maximum is not None)
    }
    expected = {k: (_bound(low), _bound(high)) for k, (low, high) in RANGES.items()}
    assert len(expected) == 32
    assert shipped == expected


@pytest.mark.parametrize(("table", "name"), RANGES)
def test_each_bound_is_valid_and_one_unit_beyond_it_is_not(
    table: str, name: str
) -> None:
    contract = CONTRACTS[table]
    field = next(f for f in contract.fields if f.name == name)
    unit = Decimal(1).scaleb(-(field.scale or 0))
    low, high = (_bound(text) for text in RANGES[(table, name)])
    for bound, step in ((low, -unit), (high, unit)):
        if bound is None:
            continue
        assert _only(contract, name, f"{bound:f}") == ()
        found = _only(contract, name, f"{bound + step:f}")
        assert [f.reason for f in found] == ["out_of_range"]


def test_every_planted_invalid_value_is_outside_its_range() -> None:
    planted = [
        (table.name, defect.column, defect.value)
        for table in all_tables()
        for defect in table.defects
        if defect.kind == "invalid_value"
    ]
    assert len(planted) == 12
    for table, column, value in planted:
        found = _only(CONTRACTS[table], column, value)
        assert [f.reason for f in found] == ["out_of_range"], (table, column)


@pytest.mark.parametrize(
    ("day", "tables_with_defect"),
    [
        (date(2026, 10, 17), {"devices", "citizen_reports", "acoustic_detections"}),
        (date(2026, 10, 20), {"planting_lots"}),
        (
            date(2026, 11, 20),
            {"patrol_track_points", "acoustic_recordings", "acoustic_detections"},
        ),
    ],
)
def test_a_generated_drop_is_flagged_exactly_where_a_value_was_planted(
    day: date, tables_with_defect: set[str]
) -> None:
    """Every ranged table of a small day, real contracts, planted defects on."""
    ctx = DayContext(build_world(WorldConfig(seed=7, scale=0.01)), day, 1)
    found: Counter[tuple[str, str | None, str]] = Counter()
    checked = 0
    for table in (t for t in CATALOGS["bioguardia_ops"] if t.present(ctx)):
        if table.name not in {name for name, _ in RANGES}:
            continue
        contract = SHIPPED[table.name].for_export_date(day)
        contract = contract.for_schema_version(table.schema_version(ctx))
        names = [c.name for c in table.columns_for(ctx)]
        records = [
            parsed_csv_record(
                contract,
                {n: "" if v is None else str(v) for n, v in zip(names, row)},  # noqa: B905
            )
            for row in table.rows(ctx)
        ]
        checked += len(records)
        for finding in classify_records(contract, records, parents=NO_IDS):
            if finding.reason == "out_of_range":
                key = "/".join(str(v) for v in finding.primary_key.values())
                found[(table.name, finding.field, key)] += 1
    planted = Counter(
        (d["table"], d["column"], d["key"])
        for d in ctx.planted.record_defects
        if d["defect"] == "invalid_value"
    )
    assert checked > 10_000
    assert {table for table, _, _ in planted} == tables_with_defect
    assert found == planted


def test_a_value_has_one_finding_and_no_value_in_what_is_staged() -> None:
    contract = _contract(
        _field("share", "number", minimum=0.1, maximum=0.3),
        _field("lat", "decimal", precision=9, scale=6, minimum=-33.8, maximum=5.3),
    )
    body = (
        b"id,share,lat\n"
        b"1,0.1,-33.800000\n"
        b"2,0.3,5.3\n"
        b"3,,\n"  # null and nullable: nothing to check
        b"4,0.30000000000000004,-123.456789\n"  # two fields, one finding each
        b"5,abc,5.3000001\n"  # mistyped: one finding, the old reason
        b",0.2,1\n"  # a null key keeps its null violation
        b"-7,0.2,1\n"
        b"-7,0.2,1\n"  # a key outside its range still repeats
    )
    records = list(iter_payload_records(contract, io.BytesIO(body)))

    findings = classify_records(contract, records)

    assert [(f.record_index, f.field, f.reason) for f in findings] == [
        (3, "share", "out_of_range"),
        (3, "lat", "out_of_range"),
        (4, "share", "type_mismatch"),
        (4, "lat", "type_mismatch"),
        (5, "id", "null_violation"),
        (6, "id", "out_of_range"),
        (7, "id", "out_of_range"),
        (6, None, "duplicate_primary_key"),
        (7, None, "duplicate_primary_key"),
    ]
    streamed = classify_stream(
        contract, lambda: iter_payload_records(contract, io.BytesIO(body))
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
        assert "123.456789" not in repr(staged)


def test_a_json_number_is_compared_without_float_rounding() -> None:
    contract = _contract(_field("share", "number", maximum=0.3))
    values = [0.3, Decimal("0.3"), Decimal("0.30000000000000000001"), 1, 0]
    records = [{"id": i, "share": v} for i, v in enumerate(values, start=1)]
    assert [f.record_index for f in classify_records(contract, records)] == [2, 3]


def test_an_earlier_schema_version_keeps_the_ranges() -> None:
    fields = {f.name: f for f in CONTRACTS["devices"].for_schema_version(1).fields}
    assert "power_source" not in fields
    for name, (low, high) in {"lat": LAT, "lon": LON}.items():
        assert (fields[name].minimum, fields[name].maximum) == (
            Decimal(low),
            Decimal(high),
        )


def _loaded(**extra: object) -> ContractField:
    kind = str(extra.pop("kind", "number"))
    return _contract(_field("value", kind, **extra)).fields[1]


def test_either_bound_alone_or_equal_bounds_load() -> None:
    assert (_loaded(minimum=0).minimum, _loaded(minimum=0).maximum) == (0, None)
    assert _loaded(maximum=-34.7).maximum == Decimal("-34.7")
    assert _loaded(minimum=2, maximum=2).minimum == 2
    assert _loaded().minimum is None


@pytest.mark.parametrize(
    ("extra", "expected"),
    [
        ({"kind": "string", "minimum": 0}, "only valid on a numeric, date"),
        ({"kind": "boolean", "minimum": 0}, "only valid on a numeric, date"),
        ({"kind": "json", "minimum": 0}, "only valid on a numeric, date"),
        ({"minimum": "0"}, "minimum must be a finite number"),
        ({"minimum": None}, "minimum must be a finite number"),
        ({"maximum": True}, "maximum must be a finite number"),
        ({"maximum": float("nan")}, "maximum must be a finite number"),
        ({"minimum": float("-inf")}, "minimum must be a finite number"),
        ({"minimum": 1.5, "maximum": 1}, "minimum is above maximum"),
    ],
)
def test_a_range_that_cannot_be_checked_is_rejected(
    extra: dict[str, object], expected: str
) -> None:
    with pytest.raises(ContractError, match=expected):
        _loaded(**extra)


def test_a_range_on_an_envelope_field_is_rejected() -> None:
    # The record check never reads the envelope: the rule would do nothing.
    with pytest.raises(ContractError, match="unknown field keys: minimum"):
        _contract(
            payload_format="json",
            record_locator="items",
            envelope_fields=[_field("total", "integer", minimum=0)],
        )

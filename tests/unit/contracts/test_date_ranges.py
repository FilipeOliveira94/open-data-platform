"""The valid ranges of date and timestamp contract fields (ODP-196).

The expected bounds are written out here, as Filipe confirmed them on
2026-12-22 in issue #196, so a wrong bound in the generator spec fails.
"""

from __future__ import annotations

import io
import logging
from collections import Counter
from collections.abc import Iterator
from datetime import date, datetime, timedelta
from pathlib import Path

import pytest
import yaml

from open_data_platform.contracts import temporal
from open_data_platform.contracts.load import (
    contract_from_mapping,
    default_contracts_dir,
    load_contracts,
)
from open_data_platform.contracts.model import (
    ContractError,
    ContractField,
    DataContract,
    ExportDay,
)
from open_data_platform.contracts.records import (
    InvalidRecord,
    classify_records,
    encode_findings,
    parsed_csv_record,
)
from open_data_platform.contracts.stream import classify_stream, iter_payload_records
from open_data_platform.ingestion.bioguardia import AGENCY_TZ, DROP_DATASET, SOURCES
from open_data_platform.lakehouse.quarantine_stage import parse_finding_line
from open_data_platform.simulators.bioguardia.catalog import CATALOGS
from open_data_platform.simulators.bioguardia.context import DayContext
from open_data_platform.simulators.bioguardia.spec import TableSpec
from open_data_platform.simulators.bioguardia.world import WorldConfig, build_world

# A number is days from the export date, a text is a fixed day.
Limits = tuple[int | str, int | str]
RECENT: Limits = (-30, 0)
NEAR: Limits = (-30, 30)
YEAR: Limits = (-365, 0)
RECORDS: Limits = ("2015-01-01", 0)
REGISTERED: Limits = ("2015-01-01", 1)
CAREER: Limits = ("1980-01-01", 0)
RANGES: dict[tuple[str, str], Limits] = {
    ("acoustic_detections", "detected_at"): RECENT,
    ("acoustic_recordings", "started_at"): RECENT,
    ("camera_trap_images", "captured_at"): RECENT,
    ("canopy_surveys", "flown_on"): YEAR,
    ("citizen_reporters", "anonymized_at"): RECORDS,
    ("citizen_reporters", "consent_changed_at"): RECORDS,
    ("citizen_reporters", "registered_at"): REGISTERED,
    ("citizen_reporters", "updated_at"): REGISTERED,
    ("citizen_reports", "received_at"): RECENT,
    ("citizen_reports", "updated_at"): RECENT,
    ("deforestation_alerts", "detected_on"): YEAR,
    ("deforestation_alerts", "updated_at"): RECENT,
    ("deforestation_alerts", "validated_at"): RECENT,
    ("deleted_records", "deleted_at"): RECENT,
    ("device_daily_counters", "utc_date"): RECENT,
    ("devices", "calibrated_at"): RECORDS,
    ("devices", "decommissioned_on"): YEAR,
    ("devices", "installed_on"): RECORDS,
    ("devices", "status_changed_at"): RECORDS,
    ("devices", "updated_at"): RECORDS,
    ("erasure_requests", "effective_on"): NEAR,
    ("erasure_requests", "requested_at"): RECENT,
    ("fine_payments", "paid_on"): YEAR,
    ("fine_payments", "posted_on"): RECENT,
    ("fire_hotspots", "detected_at"): RECENT,
    ("incidents", "reported_at"): YEAR,
    ("incidents", "status_changed_at"): RECENT,
    ("incidents", "updated_at"): RECENT,
    ("infraction_notices", "due_on"): (-365, 365),
    ("infraction_notices", "issued_on"): YEAR,
    ("infraction_notices", "status_changed_at"): RECENT,
    ("infraction_notices", "updated_at"): RECENT,
    ("patrol_track_points", "recorded_at"): RECENT,
    ("patrols", "ended_at"): RECENT,
    ("patrols", "planned_start"): NEAR,
    ("patrols", "started_at"): RECENT,
    ("patrols", "updated_at"): RECENT,
    ("planting_lots", "last_check_on"): RECENT,
    ("planting_lots", "planted_on"): (-730, 0),
    ("planting_lots", "updated_at"): RECENT,
    ("reserves", "area_revised_on"): RECORDS,
    ("reserves", "established_on"): ("1930-01-01", 0),
    ("reserves", "manager_assigned_on"): CAREER,
    ("reserves", "updated_at"): RECORDS,
    ("soil_lab_results", "collected_on"): YEAR,
    ("soil_lab_results", "received_at"): RECENT,
    ("soil_lab_results", "updated_at"): RECENT,
    ("species", "assessed_on"): CAREER,
    ("species", "updated_at"): RECORDS,
    ("staff", "assignment_effective_from"): ("1980-01-01", 30),
    ("staff", "birth_date"): ("1920-01-01", -5840),
    ("staff", "hire_date"): CAREER,
    ("staff", "termination_date"): YEAR,
    ("staff", "updated_at"): CAREER,
    ("zones", "risk_assessed_on"): YEAR,
    ("zones", "updated_at"): RECORDS,
}
CONTRACTS = {
    c.dataset: c
    for c in load_contracts()
    if c.source_id in SOURCES and c.dataset != DROP_DATASET
}
DAY = date(2026, 12, 4)
# These tests read only the range findings, so no id has to exist (ODP-189).
NO_IDS: dict[str, frozenset[object]] = {"species": frozenset(), "zones": frozenset()}


def _day(limit: int | str, export_date: date) -> date:
    if isinstance(limit, str):
        return date.fromisoformat(limit)
    return export_date + timedelta(days=limit)


def _reasons(contract: DataContract, name: str, value: object) -> list[str]:
    findings = classify_records(contract, [{name: value}], parents=NO_IDS)
    return [f.reason for f in findings if f.field == name]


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
            "fields": [_field("id", "string"), *fields],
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


# --- The confirmed bounds ------------------------------------------------------------


def test_the_shipped_contracts_have_exactly_the_confirmed_bounds() -> None:
    shipped = {
        (c.dataset, f.name): tuple(
            b.offset_days
            if isinstance(b, ExportDay)
            else b.isoformat()
            if isinstance(b, date)
            else b
            for b in (f.minimum, f.maximum)
        )
        for c in load_contracts()
        for f in c.fields
        if f.field_type in {"date", "timestamp"}
        and (f.minimum is not None or f.maximum is not None)
    }
    assert len(RANGES) == 56
    assert shipped == RANGES


def test_every_bioguardia_date_and_timestamp_has_a_range() -> None:
    """A new date column cannot leave the rule out."""
    named = {
        (c.dataset, f.name)
        for c in CONTRACTS.values()
        for f in c.fields
        if f.field_type in {"date", "timestamp"}
    }
    assert named == set(RANGES)


@pytest.mark.parametrize("export_date", [DAY, date(2028, 2, 29)])
@pytest.mark.parametrize(("table", "name"), RANGES)
def test_each_bound_is_valid_and_one_day_beyond_it_is_not(
    table: str, name: str, export_date: date
) -> None:
    contract = CONTRACTS[table].for_export_date(export_date)
    kind = next(f for f in contract.fields if f.name == name).field_type
    low, high = (_day(limit, export_date) for limit in RANGES[(table, name)])
    one = timedelta(days=1)
    first, last = "", ""
    if kind == "timestamp":
        first, last = "T00:00:00-03:00", "T23:59:59.999999-03:00"

    for text in (f"{low}{first}", f"{low}{last}", f"{high}{first}", f"{high}{last}"):
        assert _reasons(contract, name, text) == [], text
    for text in (f"{low - one}{last}", f"{high + one}{first}"):
        assert _reasons(contract, name, text) == ["out_of_range"], text


# --- Time zones --------------------------------------------------------------------


@pytest.mark.parametrize(
    ("text", "valid"),
    [
        # The maximum, 2026-12-04, ends at 2026-12-05T03:00:00Z.
        ("2026-12-04T23:59:59.999999-03:00", True),
        ("2026-12-05T00:00:00-03:00", False),
        ("2026-12-05T02:59:59.999999Z", True),
        ("2026-12-05T03:00:00Z", False),
        ("2026-12-05T02:59:59+00:00", True),
        ("2026-12-05T03:00:00-00:00", False),
        ("2026-12-05T16:59:59+14:00", True),
        ("2026-12-05T17:00:00+14:00", False),
        ("2026-12-04T13:00:59-13:59", True),
        ("2026-12-04T13:01:00-13:59", False),
        ("2026-12-05T08:29:59+05:30", True),
        ("2026-12-05T08:30:00+05:30", False),
        # The minimum, 2026-11-04, starts at 2026-11-04T03:00:00Z.
        ("2026-11-04T00:00:00-03:00", True),
        ("2026-11-03T23:59:59.999999-03:00", False),
        ("2026-11-04T03:00:00Z", True),
        ("2026-11-04T02:59:59.999999Z", False),
        ("2026-11-04T17:00:00+14:00", True),
        ("2026-11-04T16:59:59+14:00", False),
        ("2026-11-03T13:01:00-13:59", True),
        ("2026-11-03T13:00:59-13:59", False),
        # The first and last days a date can have.
        ("0001-01-01T00:00:00+14:00", False),
        ("0001-01-01T00:00:00Z", False),
        ("9999-12-31T23:59:59-13:59", False),
        ("9999-12-31T23:59:59-03:00", False),
    ],
)
def test_a_timestamp_is_compared_on_its_day_in_agency_time(
    text: str, valid: bool
) -> None:
    contract = CONTRACTS["fire_hotspots"].for_export_date(DAY)
    expected = [] if valid else ["out_of_range"]
    assert _reasons(contract, "detected_at", text) == expected


def test_the_day_of_a_timestamp_equals_the_one_datetime_computes() -> None:
    texts = [
        f"2026-{day}T{time}{offset}"
        for day in ("03-01", "12-31", "01-01")
        for time in ("00:00:00", "02:59:59", "03:00:00", "12:30:00", "23:59:59.5")
        for offset in ("Z", "-03:00", "+00:00", "+14:00", "-14:00", "-02:30", "+09:45")
    ]
    for source in SOURCES:
        for text in texts:
            expected = datetime.fromisoformat(text).astimezone(AGENCY_TZ).date()
            found = temporal.day_ordinal(source, "timestamp", text)
            assert found == expected.toordinal(), text


def test_only_the_drop_sources_declare_a_time_zone_for_days() -> None:
    assert dict.fromkeys(SOURCES, AGENCY_TZ) == temporal.SOURCE_DAY_ZONES


def test_a_day_beyond_the_calendar_does_not_equal_the_last_one() -> None:
    contract = _contract(
        _field("seen_at", "timestamp", minimum="0001-01-01", maximum="9999-12-31")
    )
    assert _reasons(contract, "seen_at", "0001-01-01T03:00:00Z") == []
    assert _reasons(contract, "seen_at", "0001-01-01T02:59:59Z") == ["out_of_range"]
    assert _reasons(contract, "seen_at", "9999-12-31T23:59:59Z") == []
    assert _reasons(contract, "seen_at", "9999-12-31T21:00:00-06:00") == [
        "out_of_range"
    ]


# --- The export date ---------------------------------------------------------------


@pytest.mark.parametrize("records", [[], [{"id": "a", "seen_on": "2026-12-04"}]])
@pytest.mark.parametrize("bound", ["minimum", "maximum"])
def test_a_relative_bound_is_never_checked_without_the_export_date(
    records: list[dict[str, object]], bound: str
) -> None:
    contract = _contract(_field("seen_on", "date", **{bound: "export_date"}))
    with pytest.raises(ContractError, match="needs the export date"):
        classify_records(contract, records)
    with pytest.raises(ContractError, match="needs the export date"):
        classify_stream(contract, lambda: records)
    resolved = contract.for_export_date(DAY)
    assert classify_records(resolved, records) == ()


def test_a_contract_without_relative_bounds_needs_no_export_date() -> None:
    contract = _contract(_field("seen_on", "date", minimum="2015-01-01"))
    assert contract.for_export_date(DAY) == contract
    assert _reasons(contract, "seen_on", "2014-12-31") == ["out_of_range"]


def test_the_export_date_and_the_schema_version_apply_in_either_order() -> None:
    devices = CONTRACTS["devices"]
    one = devices.for_export_date(DAY).for_schema_version(1)
    assert one == devices.for_schema_version(1).for_export_date(DAY)
    bounds = {f.name: (f.minimum, f.maximum) for f in one.fields}
    assert bounds["installed_on"] == (date(2015, 1, 1), DAY)
    assert bounds["decommissioned_on"] == (date(2025, 12, 4), DAY)
    lat = next(f for f in devices.fields if f.name == "lat")
    assert bounds["lat"] == (lat.minimum, lat.maximum)


@pytest.mark.parametrize(
    ("minimum", "maximum"),
    [("2027-01-01", "export_date"), ("export_date-1d", "2026-01-01")],
)
def test_a_fixed_bound_that_crosses_a_relative_one_raises(
    minimum: str, maximum: str
) -> None:
    contract = _contract(_field("seen_on", "date", minimum=minimum, maximum=maximum))
    with pytest.raises(ContractError, match="fixture_table: seen_on: minimum is above"):
        contract.for_export_date(DAY)


# --- Findings ----------------------------------------------------------------------


def test_a_value_has_one_finding_and_no_value_in_what_is_staged(
    caplog: pytest.LogCaptureFixture,
) -> None:
    contract = _contract(
        _field("seen_at", "timestamp", minimum="2015-01-01", maximum="export_date"),
        _field("born_on", "date", minimum="1920-01-01", maximum="export_date-5840d"),
        _field("free_on", "date"),
    ).for_export_date(DAY)
    late, early, far = "2099-07-08T09:10:11-03:00", "1901-02-03", "2098-03-04"
    body = (
        "id,seen_at,born_on,free_on\n"
        "a,2026-12-04T10:00:00-03:00,1980-05-06,2026-12-04\n"
        f"b,{late},{early},{far}\n"  # two fields, one finding each; no range on free_on
        "c,,,\n"  # null and nullable: nothing to check
        "d,2099-07-08T09:10:11,2099-02-30,\n"  # does not parse: the old reason only
        f",{late},1980-05-06,\n"
        f"e,{late},1980-05-06,\n"
        f"e,{late},1980-05-06,\n"  # a repeated key keeps both findings
    ).encode()
    records = list(iter_payload_records(contract, io.BytesIO(body)))

    with caplog.at_level(logging.DEBUG):
        findings = classify_records(contract, records)
        streamed = classify_stream(
            contract, lambda: iter_payload_records(contract, io.BytesIO(body))
        )

    assert [(f.record_index, f.field, f.reason) for f in findings] == [
        (1, "seen_at", "out_of_range"),
        (1, "born_on", "out_of_range"),
        (3, "seen_at", "type_mismatch"),
        (3, "born_on", "type_mismatch"),
        (4, "id", "null_violation"),
        (4, "seen_at", "out_of_range"),
        (5, "seen_at", "out_of_range"),
        (6, "seen_at", "out_of_range"),
        (5, None, "duplicate_primary_key"),
        (6, None, "duplicate_primary_key"),
    ]
    assert streamed.findings == findings
    assert not caplog.records
    for line in encode_findings(findings).decode().splitlines():
        staged = parse_finding_line(
            line,
            source_id=contract.source_id,
            dataset=contract.dataset,
            object_key="quarantine/bioguardia_ops/fixture_table/x.csv.jsonl",
            sidecar_line=0,
        )
        assert not [v for v in (late, early, far) if v in repr(staged)]


def _records(
    contract: DataContract, table: TableSpec, ctx: DayContext
) -> Iterator[dict[str, object]]:
    if table.payload_format == "jsonl":
        yield from (dict(row) for row in table.rows(ctx))
        return
    names = [c.name for c in table.columns_for(ctx)]
    for row in table.rows(ctx):
        cells = {n: "" if v is None else str(v) for n, v in zip(names, row)}  # noqa: B905
        yield parsed_csv_record(contract, cells)


@pytest.mark.parametrize(
    ("day", "version"),
    [
        (date(2026, 10, 1), 1),
        (date(2026, 10, 1), 2),
        (date(2026, 11, 14), 1),  # a malformed timestamp is planted
        (date(2027, 1, 1), 1),  # inside ODP-187's history, and canopy_surveys
    ],
)
def test_no_date_of_a_generated_drop_is_flagged(day: date, version: int) -> None:
    """Every table of a small day, real contracts, planted defects on."""
    ctx = DayContext(build_world(WorldConfig(seed=7, scale=0.01)), day, version)
    checked: Counter[tuple[str, str]] = Counter()
    found: list[InvalidRecord] = []
    for table in (t for tables in CATALOGS.values() for t in tables if t.present(ctx)):
        contract = (
            CONTRACTS[table.name]
            .for_schema_version(table.schema_version(ctx))
            .for_export_date(day)
        )
        dates = [name for owner, name in RANGES if owner == table.name]
        records = list(_records(contract, table, ctx))
        checked.update(
            (table.name, name) for r in records for name in dates if r.get(name)
        )
        findings = classify_records(contract, records, parents=NO_IDS)
        found += [
            f for f in findings if f.reason == "out_of_range" and f.field in dates
        ]
    assert [(f.field, f.record_index) for f in found] == []
    assert checked.total() > 10_000
    assert len(checked) >= 45


# --- The loader --------------------------------------------------------------------


def _loaded(**extra: object) -> ContractField:
    kind = str(extra.pop("kind", "date"))
    return _contract(_field("value", kind, **extra)).fields[1]


def test_a_fixed_day_a_relative_day_or_one_side_alone_load() -> None:
    field = _loaded(minimum="2015-01-01", maximum="export_date")
    assert (field.minimum, field.maximum) == (date(2015, 1, 1), ExportDay(0))
    field = _loaded(kind="timestamp", minimum="export_date-30d")
    assert (field.minimum, field.maximum) == (ExportDay(-30), None)
    assert _loaded(maximum="export_date+365d").maximum == ExportDay(365)
    assert _loaded(minimum="2026-01-01", maximum="2026-01-01").minimum is not None
    same = _loaded(minimum="export_date+1d", maximum="export_date+1d")
    assert same.minimum == same.maximum


NOT_A_DAY = "must be a quoted day or export_date"


@pytest.mark.parametrize(
    ("extra", "expected"),
    [
        ({"minimum": "2026-02-30"}, f"minimum {NOT_A_DAY}"),
        ({"minimum": "2026-1-1"}, f"minimum {NOT_A_DAY}"),
        ({"minimum": "20260101"}, f"minimum {NOT_A_DAY}"),
        ({"minimum": "2026-W01-1"}, f"minimum {NOT_A_DAY}"),
        ({"minimum": "2026-01-01\n"}, f"minimum {NOT_A_DAY}"),
        ({"minimum": "2026-01-01T00:00:00Z"}, f"minimum {NOT_A_DAY}"),
        ({"minimum": date(2026, 1, 1)}, f"minimum {NOT_A_DAY}"),
        ({"minimum": datetime(2026, 1, 1)}, f"minimum {NOT_A_DAY}"),
        ({"maximum": ""}, f"maximum {NOT_A_DAY}"),
        ({"maximum": None}, f"maximum {NOT_A_DAY}"),
        ({"maximum": 0}, f"maximum {NOT_A_DAY}"),
        ({"maximum": True}, f"maximum {NOT_A_DAY}"),
        ({"maximum": "today"}, f"maximum {NOT_A_DAY}"),
        ({"maximum": "export_date-0d"}, f"maximum {NOT_A_DAY}"),
        ({"maximum": "export_date-030d"}, f"maximum {NOT_A_DAY}"),
        ({"maximum": "export_date - 30d"}, f"maximum {NOT_A_DAY}"),
        ({"maximum": "export_date-30"}, f"maximum {NOT_A_DAY}"),
        ({"maximum": "export_date-30d\n"}, f"maximum {NOT_A_DAY}"),
        ({"maximum": "export_date+1000000d"}, f"maximum {NOT_A_DAY}"),
        ({"kind": "timestamp", "maximum": "2026-02-30"}, f"maximum {NOT_A_DAY}"),
        (
            {"minimum": "2026-01-02", "maximum": "2026-01-01"},
            "minimum is above maximum",
        ),
        (
            {"minimum": "export_date+1d", "maximum": "export_date"},
            "minimum is above maximum",
        ),
        ({"kind": "integer", "minimum": "2026-01-01"}, "must be a finite number"),
        ({"kind": "integer", "minimum": "export_date"}, "must be a finite number"),
    ],
)
def test_a_date_range_that_cannot_be_checked_is_rejected(
    extra: dict[str, object], expected: str
) -> None:
    with pytest.raises(ContractError, match=expected):
        _loaded(**extra)


@pytest.mark.parametrize(
    ("kind", "bound", "expected"),
    [
        ("date", "export_date", "only a source that lands as export drops"),
        ("timestamp", "export_date-1d", "only a source that lands as export drops"),
        ("timestamp", "2015-01-01", "no time zone for its days"),
    ],
)
def test_another_source_cannot_have_a_bound_it_has_no_day_for(
    kind: str, bound: str, expected: str
) -> None:
    with pytest.raises(ContractError, match=expected):
        _contract(
            _field("value", kind, minimum=bound), source_id="olist_brazilian_ecommerce"
        )


def test_another_source_can_have_a_fixed_range_on_a_date() -> None:
    contract = _contract(
        _field("value", "date", maximum="2018-12-31"),
        source_id="olist_brazilian_ecommerce",
    )
    assert _reasons(contract, "value", "2018-12-31") == []
    assert _reasons(contract, "value", "2019-01-01") == ["out_of_range"]


def test_an_unquoted_day_in_the_yaml_is_rejected(tmp_path: Path) -> None:
    source = default_contracts_dir() / "bioguardia_ops" / "zones.yaml"
    document = yaml.safe_load(source.read_text("utf-8"))
    field = next(f for f in document["fields"] if f["name"] == "updated_at")
    field["minimum"] = date(2015, 1, 1)
    path = tmp_path / "bioguardia_ops" / "zones.yaml"
    path.parent.mkdir()
    path.write_text(yaml.safe_dump(document), "utf-8")
    with pytest.raises(ContractError, match=f"minimum {NOT_A_DAY}"):
        load_contracts(tmp_path)

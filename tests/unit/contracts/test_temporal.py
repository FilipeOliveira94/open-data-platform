"""The timestamp and date parse rule landing, Silver and Trino share (ODP-158).

The edge values are in ``tests/fixtures/contracts/temporal_values.json``;
``tests/integration/lakehouse/test_temporal_parity.py`` runs the same values
through the Silver expressions in Spark and the Silver checks in Trino.
"""

from __future__ import annotations

import io
import json
from collections import Counter
from datetime import date
from pathlib import Path

import pytest

from open_data_platform.contracts.load import contract_from_mapping, load_contracts
from open_data_platform.contracts.model import DataContract
from open_data_platform.contracts.records import classify_records, encode_findings
from open_data_platform.contracts.stream import classify_stream, iter_payload_records
from open_data_platform.contracts.temporal import (
    DATE_PATTERN,
    SOURCE_STYLES,
    TIMESTAMP_PATTERNS,
    TimestampStyle,
    parses,
)
from open_data_platform.lakehouse.drop_checks import drop_batch_checks
from open_data_platform.lakehouse.quarantine_stage import parse_finding_line
from open_data_platform.lakehouse.silver import render_silver_sql
from open_data_platform.lakehouse.silver.cli import policy_for
from open_data_platform.simulators.bioguardia.catalog import CATALOGS
from open_data_platform.simulators.bioguardia.context import DayContext
from open_data_platform.simulators.bioguardia.world import WorldConfig, build_world

VALUES = json.loads(
    (Path(__file__).parents[2] / "fixtures/contracts/temporal_values.json").read_text(
        encoding="utf-8"
    )
)
# A source of each style, by the name the fixture file uses.
SOURCES = {"offset_required": "bioguardia_ops", "olist_csv": "olist_marketing_funnel"}
BAD_TIMESTAMP = "2026-13-45T25:61:00-03:00"
BAD_DATE = "2026-02-30"


def _cases(outcome: str) -> list[tuple[str, str]]:
    return [(kind, text) for kind in VALUES for text in VALUES[kind][outcome]]


def _parses(kind: str, text: str) -> bool:
    if kind == "date":
        return parses("bioguardia_ops", "date", text)
    return parses(SOURCES[kind], "timestamp", text)


@pytest.mark.parametrize(("kind", "text"), _cases("accepted"))
def test_a_well_formed_value_parses(kind: str, text: str) -> None:
    assert _parses(kind, text)


@pytest.mark.parametrize(("kind", "text"), _cases("rejected"))
def test_a_malformed_value_does_not_parse(kind: str, text: str) -> None:
    assert not _parses(kind, text)


def test_iso_and_offset_required_accept_the_same_text() -> None:
    iso = TIMESTAMP_PATTERNS[TimestampStyle.ISO]
    assert iso == TIMESTAMP_PATTERNS[TimestampStyle.OFFSET_REQUIRED]


def test_every_source_parses_with_the_style_its_silver_policy_has() -> None:
    contracts = load_contracts()
    assert {c.source_id for c in contracts} == set(SOURCE_STYLES)
    for contract in contracts:
        style = policy_for(contract).timestamp_style
        assert style is SOURCE_STYLES[contract.source_id], contract.dataset


def test_the_patterns_are_safe_in_a_sql_literal() -> None:
    for pattern in (DATE_PATTERN, *TIMESTAMP_PATTERNS.values()):
        assert not set(pattern) & set("'\"`\\;$")


def _contract() -> DataContract:
    def field(name: str, kind: str) -> dict[str, object]:
        return {
            "name": name,
            "type": kind,
            "nullable": name != "id",
            "classification": "internal",
            "description": name,
        }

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
                field("id", "string"),
                field("seen_at", "timestamp"),
                field("day", "date"),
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


def test_a_malformed_timestamp_and_date_are_type_mismatches_without_the_value() -> None:
    contract = _contract()
    body = (
        "id,seen_at,day\n"
        "a,2026-10-01T10:00:00-03:00,2026-10-01\n"
        f"b,{BAD_TIMESTAMP},2026-10-01\n"
        f"c,2026-10-01T10:00:00Z,{BAD_DATE}\n"
        "d,,\n"
    ).encode()
    records = list(iter_payload_records(contract, io.BytesIO(body)))

    findings = classify_records(contract, records)

    assert [(f.record_index, f.field, f.reason) for f in findings] == [
        (1, "seen_at", "type_mismatch"),
        (2, "day", "type_mismatch"),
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
        assert BAD_TIMESTAMP not in repr(staged)
        assert BAD_DATE not in repr(staged)


@pytest.mark.parametrize(
    ("day", "table_with_defect"),
    [
        (date(2026, 11, 14), "patrol_track_points"),
        (date(2026, 12, 6), "acoustic_detections"),
    ],
)
def test_a_generated_drop_is_flagged_exactly_where_a_timestamp_was_planted(
    day: date, table_with_defect: str
) -> None:
    """Every BioGuardia table of a small day, real contracts, planted defects on."""
    contracts = {(c.source_id, c.dataset): c for c in load_contracts()}
    world = build_world(WorldConfig(seed=7, scale=0.01))
    ctx = DayContext(world, day, 1)
    planted: Counter[tuple[str, str]] = Counter()
    found: Counter[tuple[str, str]] = Counter()
    checked = 0
    for source, tables in CATALOGS.items():
        for table in (t for t in tables if t.present(ctx)):
            kinds = {
                f.name: f.field_type
                for f in contracts[(source, table.name)].fields
                if f.field_type in {"timestamp", "date"}
            }
            names = [c.name for c in table.columns_for(ctx)]
            for row in table.rows(ctx):
                cells = row if isinstance(row, dict) else dict(zip(names, row))  # noqa: B905
                for name, kind in kinds.items():
                    if cells.get(name) in (None, ""):
                        continue
                    checked += 1
                    if not parses(source, kind, cells[name]):
                        found[(table.name, name)] += 1
    for defect in ctx.planted.record_defects:
        if defect["defect"] == "malformed_timestamp":
            planted[(defect["table"], defect["column"])] += 1
    assert checked > 100_000
    assert found == planted
    assert {table for table, _ in planted} == {table_with_defect}


def test_silver_and_its_checks_read_only_text_that_validation_accepts() -> None:
    contracts = {(c.source_id, c.dataset): c for c in load_contracts()}
    clicks = contracts[("demo_storefront", "clickstream")]
    sql = render_silver_sql(clicks, "odp-warehouse", policy_for(clicks))
    iso = TIMESTAMP_PATTERNS[TimestampStyle.ISO]
    assert f"CASE WHEN `event_time` RLIKE '{iso}' THEN " in sql

    notices = contracts[("bioguardia_ops", "infraction_notices")]
    lots = contracts[("bioguardia_ops", "canopy_surveys")]
    key = "raw/bioguardia_ops/{0}/dt=2026-10-01/execution_id=2026-10-01-v1/{0}.csv.gz"
    checks = "".join(
        statement
        for contract in (notices, lots)
        for _, statement in drop_batch_checks(
            contract, policy_for(contract), [key.format(contract.dataset)]
        )
    )
    assert f"'{TIMESTAMP_PATTERNS[TimestampStyle.OFFSET_REQUIRED]}'" in checks
    assert f"'{DATE_PATTERN}'" in checks

    macro = Path(__file__).parents[3] / "dbt/macros/bioguardia_reconciliation.sql"
    pattern = TIMESTAMP_PATTERNS[TimestampStyle.OFFSET_REQUIRED]
    assert f"regexp_like({{{{ expr }}}}, '{pattern}')" in macro.read_text("utf-8")

"""What the telemetry marts share (ODP-204): the replace_local_days strategy
(macros/gold_local_days.sql), when a mart is held (macros/
bioguardia_telemetry.sql) and what a mart must declare.

The SQL runs only on Trino (dbt unit tests and the live check). These tests
render it and read which days it may touch and what it carries.
"""

from __future__ import annotations

import importlib.util
import re
from pathlib import Path
from types import ModuleType, SimpleNamespace

import pytest
import yaml
from dbt_macros import CompilerError, Dbt, Relation, node

from open_data_platform.lakehouse import medallion_build
from open_data_platform.lakehouse.semantic_layer import model_refs

ROOT = Path(__file__).resolve().parents[3]
MODELS = ROOT / "dbt" / "models"
READY = {"bioguardia_telemetry_tables": "ready"}
ABSENT = {"bioguardia_telemetry_tables": "absent"}
PARTIAL = {"bioguardia_telemetry_tables": "partial"}
UNCHECKED = {**READY, "bioguardia_stream_checked": False}
MART = node(telemetry_evidence="reading_count > 0")
CHANGED = [
    # 11-26 has a new fingerprint: the row of the inputs and the mart's own.
    ("2026-11-26", "AB12", "false"),
    ("2026-11-26", None, None),
    # 11-27 is new, and its drop has not landed.
    ("2026-11-27", "CD34", "true"),
    # 11-25 left the inputs.
    ("2026-11-25", None, None),
]
INPUTS = {"telemetry": ["readings_device_hour", "alerts"], "provisional_days": True}


def _arguments() -> dict:
    columns = [
        SimpleNamespace(name=name, data_type=kind)
        for name, kind in (
            ("device_id", "varchar"),
            ("event_day", "date"),
            ("high_alerts", "bigint"),
        )
    ]
    return {
        "target_relation": Relation("gold", "mart"),
        "temp_relation": Relation("gold", "mart__dbt_tmp"),
        "unique_key": ["device_id", "event_day"],
        "dest_columns": columns,
    }


def _strategy(compiled_sql: str) -> str:
    dbt = Dbt(model=SimpleNamespace(name="mart", compiled_code=compiled_sql))
    return str(dbt.get_incremental_replace_local_days_sql(_arguments())).strip()


def _build(rows: list[tuple], **given: object) -> tuple[Dbt, dict]:
    dbt = Dbt(answer=lambda _query: rows, model=SimpleNamespace(**MART), **given)
    return dbt, dbt.gold_local_day_changes(**INPUTS)


# --- the strategy ---------------------------------------------------------------


def test_changed_new_and_gone_days_are_replaced_and_no_other() -> None:
    dbt, changes = _build(CHANGED, dbt_vars=READY)
    assert changes["days"] == ["2026-11-26", "2026-11-27", "2026-11-25"]
    merge = _strategy(f"{dbt.gold_local_days_marker(changes)}with days as (select 1)")
    assert merge.count("merge into") == 1
    scope = (
        "dbt_internal_old.\"event_day\" in (date '2026-11-26', "
        "date '2026-11-27', date '2026-11-25')"
    )
    # Rows are deleted only inside the days, and only when their key is gone.
    assert re.search(rf"where {re.escape(scope)}\s+and not exists \(", merge)
    assert len(re.findall(r"date '", merge)) == 3


def test_a_gone_day_has_no_fingerprint_to_write() -> None:
    dbt, changes = _build(CHANGED, dbt_vars=READY)
    rows = dbt.gold_local_day_rows(changes)
    assert re.findall(
        r"\(date '([^']+)', cast\('(\w+)' as varchar\), (\w+)\)", rows
    ) == [
        ("2026-11-26", "AB12", "false"),
        ("2026-11-27", "CD34", "true"),
    ]


def test_nothing_changed_runs_no_merge() -> None:
    dbt, changes = _build([], dbt_vars=READY)
    assert changes == {"days": [], "states": []}
    assert _strategy(str(dbt.gold_local_days_marker(changes))) == (
        "select 0 as nothing_changed"
    )
    assert dbt.gold_local_hours("event_hour", []) == "false"
    assert "where false" in dbt.gold_local_day_rows(changes)


@pytest.mark.parametrize("given", [UNCHECKED, PARTIAL])
def test_a_held_mart_asks_for_no_day_and_runs_no_merge(given: dict) -> None:
    dbt, changes = _build(CHANGED, dbt_vars=given)
    assert changes == {"days": [], "states": []}
    assert dbt.queries == []
    assert "merge" not in _strategy(str(dbt.gold_local_days_marker(changes)))


@pytest.mark.parametrize(
    "compiled",
    [
        "with days as (select 1) select 1",
        "-- replace_local_days: 2026-11-26\n-- replace_local_days: 2026-11-27\n",
        "-- replace_local_days: 2026-11-26 or true\n",
    ],
)
def test_a_marker_that_is_missing_repeated_or_malformed_stops_the_build(
    compiled: str,
) -> None:
    with pytest.raises(CompilerError, match="gold_local_days_marker"):
        _strategy(compiled)


def test_the_first_build_reads_every_day_and_not_the_mart() -> None:
    dbt, _ = _build([], dbt_vars=READY, incremental=False)
    (query,) = dbt.queries
    assert '"iceberg"."gold"."mart"' not in query
    dbt, _ = _build([], dbt_vars=READY)
    assert 'from "iceberg"."gold"."mart"' in dbt.queries[0]


@pytest.mark.parametrize("given", [UNCHECKED, PARTIAL, ABSENT])
def test_a_first_build_without_readable_telemetry_starts_empty(given: dict) -> None:
    dbt, _ = _build([], dbt_vars=given, incremental=False)
    assert "$files" not in dbt.queries[0]
    assert dbt.bioguardia_telemetry_readable() is False


def test_the_local_day_is_read_as_utc_hour_ranges() -> None:
    dbt = Dbt()
    # Two days in a row over a month end, one alone, one twice.
    days = ["2026-12-01", "2026-11-30", "2026-12-05", "2026-12-05"]
    text = str(dbt.gold_local_hours("event_hour", days))

    def between(first: str, end: str) -> str:
        return (
            f"(event_hour >= timestamp '{first} 00:00:00 -03:00' "
            f"and event_hour < timestamp '{end} 00:00:00 -03:00')"
        )

    first, second = (
        between("2026-11-30", "2026-12-02"),
        between("2026-12-05", "2026-12-06"),
    )
    assert text == f"({first} or {second})"
    assert dbt.gold_local_hours("event_hour", []) == "false"


def test_a_fingerprint_covers_files_drop_and_zones() -> None:
    dbt = Dbt(dbt_vars=READY)
    state = dbt.gold_local_day_state(
        ["alerts"], ["fire_hotspots"], True, zones_of="river_gauge"
    )
    assert '"silver"."bioguardia_telemetry__alerts$files"' in state
    assert "files.partition.event_hour at time zone '-03:00' as date" in state
    assert '"silver"."bioguardia_ops__fire_hotspots$files"' in state
    for part in ("data_sequence_number", "count(*)", "record_count"):
        assert state.count(part) >= 2
    assert (
        "concat_ws('|', d.drop_status, to_hex(d.files), coalesce(to_hex(z.zones)"
        in (state)
    )
    assert "device_type = 'river_gauge'" in state
    assert "p.event_day <= b.last_day" not in state
    # Without provisional days the last landed drop ends the range.
    final = dbt.gold_local_day_state(["alerts"])
    assert "p.event_day <= b.last_day" in final
    assert "devices_scd2" not in final


def test_the_statements_carry_dates_and_fingerprints_only() -> None:
    """AGENTS.md section 8: the query returns no device, zone or alert."""
    dbt, _ = _build([], dbt_vars=READY)
    (query,) = dbt.queries
    final = query[query.rindex("select") :]
    assert (
        final.split("from")[0].split()
        == (
            "select cast(coalesce(i.event_day, b.event_day) as varchar), "
            "i.day_build_id, cast(i.provisional as varchar)"
        ).split()
    )


# --- when a mart is held ----------------------------------------------------------


@pytest.mark.parametrize(
    ("given", "holds_telemetry", "held"),
    [
        (READY, True, False),
        (UNCHECKED, False, True),
        (PARTIAL, False, True),
        (ABSENT, True, True),
        # A batch-only stack: the mart may hold rows, but none from telemetry.
        (ABSENT, False, False),
    ],
)
def test_a_built_mart_is_held(given: dict, holds_telemetry: bool, held: bool) -> None:
    rows = [(1,)] if holds_telemetry else []
    relation = object()
    dbt = Dbt(
        dbt_vars=given,
        answer=lambda _query: rows,
        model=SimpleNamespace(**MART),
        graph=SimpleNamespace(nodes={"m": SimpleNamespace(**MART)}),
        adapter=SimpleNamespace(get_relation=lambda **_name: relation),
    )
    assert dbt.bioguardia_telemetry_held() is held
    # The record of loaded days gives the same answer (ODP-201).
    assert dbt.bioguardia_telemetry_marts_held() is held
    if given is ABSENT:
        assert all("where reading_count > 0 limit 1" in q for q in dbt.queries)


def test_a_first_build_is_never_held_but_names_no_day_while_unchecked() -> None:
    dbt = Dbt(dbt_vars=UNCHECKED, incremental=False, model=SimpleNamespace(**MART))
    assert dbt.bioguardia_telemetry_held() is False
    assert dbt.bioguardia_telemetry_marts_held() is True


def test_a_mart_without_evidence_cannot_ask() -> None:
    dbt = Dbt(dbt_vars=READY, model=SimpleNamespace(**node()))
    with pytest.raises(CompilerError, match="telemetry_evidence"):
        dbt.bioguardia_telemetry_held()


@pytest.mark.parametrize(
    ("found", "state"), [(0, "absent"), (1, "partial"), (2, "partial"), (3, "ready")]
)
def test_dbt_and_the_build_step_count_the_same_tables(
    found: int, state: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    dbt = Dbt(answer=lambda _query: [(found,)])
    assert dbt.bioguardia_telemetry_tables() == state
    asked: list[str] = []

    def scalar(statement: str, _env: object) -> str:
        asked.append(statement)
        return str(found)

    monkeypatch.setattr(medallion_build, "trino_scalar", scalar)
    assert medallion_build.telemetry_mart_tables({}) == state
    names = re.compile(r"'(bioguardia_telemetry__\w+)'")
    assert names.findall(asked[0]) == names.findall(dbt.queries[0])


def test_an_unknown_table_state_stops_the_build() -> None:
    with pytest.raises(CompilerError):
        Dbt(dbt_vars={"bioguardia_telemetry_tables": ""}).bioguardia_telemetry_tables()


# --- what a mart declares -----------------------------------------------------------


def _readers() -> dict[str, str]:
    texts = {
        path.stem: path.read_text(encoding="utf-8") for path in MODELS.rglob("*.sql")
    }
    return {
        name: text
        for name, text in texts.items()
        if "source('silver_telemetry_marts'" in text
    }


def _evidence() -> dict[str, str]:
    found = {}
    for path in MODELS.rglob("schema.yml"):
        document = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
        for entry in document.get("models") or ():
            meta = (entry.get("config") or {}).get("meta") or {}
            if "telemetry_evidence" in meta:
                found[entry["name"]] = meta["telemetry_evidence"]
    return found


def test_every_reader_of_telemetry_says_what_proves_it_held_some() -> None:
    evidence = _evidence()
    assert set(evidence) == set(_readers())
    assert all(isinstance(sql, str) and sql.strip() for sql in evidence.values())


def test_every_reader_of_telemetry_takes_its_days_from_the_calendar() -> None:
    # Directly or through gold_local_day_changes: a build that writes the
    # calendar then reaches the mart, which telemetry_held relies on.
    for name, text in _readers().items():
        assert "gold_bioguardia_export_days" in model_refs(text), name


def test_the_sources_name_the_tables_the_checks_count() -> None:
    document = yaml.safe_load((MODELS / "sources.yml").read_text(encoding="utf-8"))
    (source,) = [
        s for s in document["sources"] if s["name"] == "silver_telemetry_marts"
    ]
    names = tuple(table["name"] for table in source["tables"])
    assert names == medallion_build.TELEMETRY_MART_TABLES
    assert (
        tuple(
            relation.identifier for relation in Dbt().bioguardia_telemetry_mart_tables()
        )
        == names
    )


# --- the live check -------------------------------------------------------------


def _script(name: str) -> ModuleType:
    path = ROOT / "scripts" / "lib" / f"{name}.py"
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_the_query_cost_finds_the_writes_of_one_table(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.syspath_prepend(str(ROOT / "scripts" / "lib"))
    cost = _script("trino_query_cost")
    pattern = re.compile(cost.wrote("gold.mart"))

    stats = {
        "elapsedTime": "2.31s",
        "peakUserMemoryReservation": "96.4MB",
        "peakTotalMemoryReservation": "130.2MB",
        "physicalInputPositions": 81234,
    }
    figures = "2.31s peak-user=96.4MB peak-total=130.2MB rows-read=81234"
    # An incremental build writes __dbt_tmp and then merges; dbt-trino's
    # create_table_as has two spaces before the relation.
    for sql, kind in (
        (_strategy("-- replace_local_days: 2026-11-26\nselect 1"), "MERGE"),
        ('create table  "iceberg"."gold"."mart"\n as (', "CREATE"),
        ('create table  "iceberg"."gold"."mart__dbt_tmp"\n as (', "CREATE __dbt_tmp"),
    ):
        line = cost.describe("gold.mart", {"query": sql, "queryStats": stats})
        assert line == f"gold.mart {kind} {figures}"
    assert not pattern.search('create table "iceberg"."gold"."mart_two" as (')
    assert not pattern.search('create or replace view "iceberg"."gold"."mart" as')
    assert not pattern.search('select * from "iceberg"."gold"."mart" ')
    with pytest.raises(ValueError, match="schema.table"):
        cost.wrote("gold.mart' or 'a")


def test_the_kill_drill_finds_the_merge_the_strategy_writes() -> None:
    drill = _script("kill_trino_merge")

    search = re.search(r"strpos\(query, '(.+)'\)", drill.running_merge("gold.mart"))
    assert search is not None
    assert search[1] in _strategy("-- replace_local_days: 2026-11-26\nselect 1")
    with pytest.raises(ValueError, match="schema.table"):
        drill.running_merge("gold.mart' or 'a")

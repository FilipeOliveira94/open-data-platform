"""Wiring of the stream reconciliation R2 (ODP-142, macros/bioguardia_stream.sql).

The rules run on Trino (dbt unit tests, scripts/odp_142_stream_check.sh). These
checks need no stack: what selects the tables, what may delete rows, and what
the statements may carry.
"""

from __future__ import annotations

import re
from pathlib import Path

import pytest
import yaml

from open_data_platform.streaming import telemetry_silver_rules

ROOT = Path(__file__).resolve().parents[3]
DBT = ROOT / "dbt"
MODELS = DBT / "models"
FOLDER = MODELS / "bioguardia_reconciliation"
MACROS = (DBT / "macros" / "bioguardia_stream.sql").read_text(encoding="utf-8")
MERGE_MACROS = (DBT / "macros" / "gold_incremental.sql").read_text(encoding="utf-8")
LANDED = "mart_bioguardia_stream_landed"
COMPLETENESS = "mart_bioguardia_stream_completeness"
FINDINGS = "fct_bioguardia_stream_findings"
COUNTERS = "bioguardia_ops__device_daily_counters"


def _sql(model: str) -> str:
    return (FOLDER / f"{model}.sql").read_text(encoding="utf-8")


def _macro(text: str, name: str) -> str:
    match = re.search(
        rf"\{{% macro {name}\(.*?\{{%-? endmacro %\}}", text, flags=re.DOTALL
    )
    assert match, name
    return match.group(0)


def _schema(model: str) -> dict:
    document = yaml.safe_load((FOLDER / "schema.yml").read_text(encoding="utf-8"))
    return next(m for m in document["models"] if m["name"] == model)


def _accepted(model: str, column: str) -> set[str]:
    entry = next(c for c in _schema(model)["columns"] if c["name"] == column)
    return next(
        set(test["accepted_values"]["arguments"]["values"])
        for test in entry["data_tests"]
        if isinstance(test, dict) and "accepted_values" in test
    )


def _sources() -> dict[str, dict]:
    document = yaml.safe_load((MODELS / "sources.yml").read_text(encoding="utf-8"))
    return {source["name"]: source for source in document["sources"]}


# --- selection --------------------------------------------------------------


def test_the_counters_mark_selects_the_three_tables() -> None:
    assert f"-- depends_on: {{{{ source('silver', '{COUNTERS}') }}}}" in _sql(LANDED)
    assert f"ref('{LANDED}')" in _sql(COMPLETENESS)
    assert f"ref('{COMPLETENESS}')" in _sql(FINDINGS)


def test_telemetry_tables_stay_out_of_the_silver_source() -> None:
    sources = _sources()
    names = {
        table["name"]
        for source in ("silver", "bronze")
        for table in sources[source]["tables"]
    }
    assert not [name for name in names if name.startswith("bioguardia_telemetry__")]
    assert {t["name"] for t in sources["silver_telemetry"]["tables"]} == {
        f"bioguardia_telemetry__{name}"
        for name in ("readings", "readings_quarantine", "health", "health_quarantine")
    }


def test_only_r2_reads_the_telemetry_sources() -> None:
    readers = {
        path.stem
        for path in MODELS.rglob("*.sql")
        if re.search(r"source\('(silver|bronze)_telemetry'", path.read_text("utf-8"))
    }
    assert readers == {LANDED, COMPLETENESS}


def test_a_partly_missing_stream_keeps_the_tables() -> None:
    tables = _macro(MACROS, "bioguardia_stream_tables")
    for source in ("silver_telemetry", "bronze_telemetry"):
        for table in _sources()[source]["tables"]:
            assert f"source('{source}', '{table['name']}')" in tables
    removed = _macro(MACROS, "bioguardia_stream_removed")
    some = removed[removed.index("if tables['found']") :]
    assert some.index("return(true)") < some.index("endif")


# --- the replacing MERGE ----------------------------------------------------


def test_both_strategies_share_one_merge() -> None:
    periods = _macro(MERGE_MACROS, "get_incremental_replace_periods_sql")
    days = _macro(MACROS, "get_incremental_replace_days_sql")
    for strategy in (periods, days):
        assert strategy.count("gold_replace_merge_sql(arg_dict, target_scope)") == 1
        assert "merge into" not in strategy
    assert MERGE_MACROS.count("merge into") == 1


def test_the_merge_deletes_only_inside_the_scope() -> None:
    merge = _macro(MERGE_MACROS, "gold_replace_merge_sql")
    deleted = merge[merge.index("as dbt_internal_old") :]
    assert deleted.index("where {{ target_scope }}") < deleted.index("and not exists (")
    # The only DELETE is of rows marked by that branch.
    assert merge.count("then delete") == 1
    assert "when matched and dbt_internal_source.dbt_internal_delete then delete" in (
        merge
    )


def test_replace_periods_keeps_its_scope() -> None:
    periods = _macro(MERGE_MACROS, "get_incremental_replace_periods_sql")
    assert (
        "'true' if changed['all'] else _gold_in_dates('dbt_internal_old.' ~ "
        "adapter.quote(period_column), changed['periods'])"
    ) in periods


def test_an_unchecked_stream_runs_no_merge() -> None:
    days = _macro(MACROS, "get_incremental_replace_days_sql")
    guard, merge = days.split("{%- else -%}", 1)
    assert "if not bioguardia_stream_checked()" in guard
    assert "select 0" in guard
    assert "gold_replace_merge_sql" in merge


def test_removed_telemetry_tables_count_as_unchecked() -> None:
    # Otherwise "no table" reads as "nothing landed" and the strategy deletes
    # every day compared before. The step `gone` of the live check runs it.
    checked = _macro(MACROS, "bioguardia_stream_checked")
    assert "return(not bioguardia_stream_removed())" in checked
    assert f"depends_on: {{{{ ref('{LANDED}') }}}}" in _sql(FINDINGS)


@pytest.mark.parametrize("model", [LANDED, COMPLETENESS, FINDINGS])
def test_every_r2_table_uses_replace_days_with_not_null_keys(model: str) -> None:
    config = re.search(
        rf"bioguardia_stream_config\('{model}', \[([^\]]+)\], '(\w+)'\)", _sql(model)
    )
    assert config, model
    keys = re.findall(r"'(\w+)'", config.group(1))
    assert config.group(2) in keys
    not_null = {
        column["name"]
        for column in _schema(model)["columns"]
        if "not_null" in column["data_tests"]
    }
    assert set(keys) <= not_null
    assert f"model.name == '{model}'" in _macro(MACROS, "bioguardia_stream_gone")


# --- what the statements carry ------------------------------------------------


def test_compile_time_values_are_dates_streams_and_file_states() -> None:
    """AGENTS.md section 8: no event id, device or payload in a statement."""
    # The other query returns a constant: whether the landed table has a row.
    assert MACROS.count("run_query(") == 2
    assert "run_query('select 1 from ' ~ landed ~ ' limit 1')" in MACROS
    changes = _macro(MACROS, "bioguardia_stream_changes")
    query = changes[changes.index("set query") : changes.index("endset")]
    final = query[query.rindex("select cast(c.clock_date") :]
    assert (
        final.split("from")[0].split()
        == (
            "select cast(c.clock_date as varchar), h.stream,"
            " cast(h.source_state as varchar)"
        ).split()
    )
    state = _macro(MACROS, "bioguardia_stream_source_state")
    assert "bioguardia_stream_files(" in state
    for column in ("event_id", "device_id", "payload", "record_id"):
        assert column not in state
    for model in (LANDED, COMPLETENESS, FINDINGS):
        assert "run_query" not in _sql(model)


def test_r2_never_reads_the_answer_key() -> None:
    for text in (MACROS, *(_sql(m) for m in (LANDED, COMPLETENESS, FINDINGS))):
        assert "evaluation" not in text


# --- names that must agree ------------------------------------------------------


def test_every_day_status_has_a_rule_and_a_finding() -> None:
    statuses = _accepted(COMPLETENESS, "day_status")
    text = re.sub(r"\{\{.*?\}\}", "", _sql(COMPLETENESS))
    case = text.split("day_inputs as (", 1)[1].split("end as day_status")[0]
    assert set(re.findall(r"(?:then|else) '(\w+)'", case)) == statuses
    assert statuses - {"compared"} <= _accepted(FINDINGS, "reason")


def test_every_reason_is_documented_and_accepted() -> None:
    text = _sql(FINDINGS)
    reasons = _accepted(FINDINGS, "reason")
    named = set(re.findall(r"row\('(\w+)(?::gap)?', (?!')", text))
    named |= set(re.findall(r"row\('\w+', '(\w+)'", text))
    assert named | (_accepted(COMPLETENESS, "day_status") - {"compared"}) == reasons
    details = set(re.findall(r"when '([\w:]+)' then '[A-Z]", text))
    assert reasons - {"event_unidentified"} <= details


def test_the_clock_reasons_are_the_ones_silver_writes() -> None:
    clock = {
        telemetry_silver_rules.CLOCK_AHEAD,
        telemetry_silver_rules.CLOCK_BEHIND,
    }
    found = re.search(r"reason in \(([^)]+)\)", _sql(LANDED))
    assert found
    assert set(re.findall(r"'(\w+)'", found.group(1))) == clock


def test_the_buffer_matches_the_producers_default() -> None:
    project = yaml.safe_load((DBT / "dbt_project.yml").read_text(encoding="utf-8"))
    compose = (ROOT / "docker-compose.yml").read_text(encoding="utf-8")
    default = re.search(r"\$\{ODP_TELEMETRY_BUFFER_HOURS:-(\d+)\}", compose)
    assert default
    assert project["vars"]["bioguardia_stream_buffer_hours"] == int(default.group(1))

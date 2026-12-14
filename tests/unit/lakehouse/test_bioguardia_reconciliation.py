"""Reconciliation R1 (ODP-101): the dbt table list matches its sources.

The R1 models are generated from the dbt var ``bioguardia_export_tables``.
A table missing from it, a wrong key or a missing control total would make
R1 silently check less, so the var must equal the generator's table specs,
the contracts and the Silver policies. Positive controls change one entry
each and expect a problem.
"""

from __future__ import annotations

import copy
from pathlib import Path
from typing import Any

import pytest
import yaml

from open_data_platform.contracts.load import load_contracts
from open_data_platform.lakehouse.gold_boundary import Boundary, load_boundary
from open_data_platform.lakehouse.silver import bioguardia_finance, bioguardia_ops
from open_data_platform.simulators.bioguardia import drop

ROOT = Path(__file__).resolve().parents[3]
DBT = ROOT / "dbt"
VAR = "bioguardia_export_tables"
PATTERNS = {
    "snapshot": "snapshot",
    "change": "incremental_window",
    "append": "append_only",
}
# deleted_records.record_id holds the keys of patrols, incidents and reports.
RECORD_KEY_ALWAYS = frozenset({"deleted_records"})


def _var() -> list[dict[str, Any]]:
    project = yaml.safe_load((DBT / "dbt_project.yml").read_text(encoding="utf-8"))
    return project["vars"][VAR]


def _specs() -> dict[tuple[str, str], Any]:
    return {
        (source, spec.name): spec
        for source, specs in drop.CATALOGS.items()
        for spec in specs
    }


def _policies() -> dict[tuple[str, str], Any]:
    return {
        **{("bioguardia_ops", k): v for k, v in bioguardia_ops.POLICIES.items()},
        **{
            ("bioguardia_finance", k): v for k, v in bioguardia_finance.POLICIES.items()
        },
    }


def var_problems(entries: list[dict[str, Any]], boundary: Boundary) -> list[str]:
    """Every difference between the var and its sources, one line each."""
    specs = _specs()
    contracts = {(c.source_id, c.dataset): c for c in load_contracts()}
    policies = _policies()
    problems: list[str] = []
    seen = {(e["source"], e["table"]) for e in entries}
    problems += [f"{s}.{t}: missing from the var" for s, t in sorted(set(specs) - seen)]
    problems += [
        f"{s}.{t}: not a generator table" for s, t in sorted(seen - set(specs))
    ]
    if len(seen) != len(entries):
        problems.append("a table is listed twice")
    for entry in entries:
        name = f"{entry['source']}.{entry['table']}"
        spec = specs.get((entry["source"], entry["table"]))
        contract = contracts.get((entry["source"], entry["table"]))
        if spec is None or contract is None:
            continue
        if entry["change"] != spec.change_type:
            problems.append(
                f"{name}: change {entry['change']} is not {spec.change_type}"
            )
        if PATTERNS.get(entry["change"]) != contract.update_pattern:
            problems.append(
                f"{name}: contract update_pattern {contract.update_pattern}"
            )
        if (
            tuple(entry["key"]) != tuple(spec.key)
            or tuple(entry["key"]) != contract.primary_key
        ):
            problems.append(
                f"{name}: key {entry['key']} differs from the generator or contract"
            )
        totals = {t: spec.columns[spec.index(t)].scale or 0 for t in spec.totals}
        if dict(entry["totals"]) != totals:
            problems.append(f"{name}: totals {entry['totals']} are not {totals}")
        forbidden = entry["table"] in RECORD_KEY_ALWAYS or any(
            boundary.forbids(column) for column in entry["key"]
        )
        if bool(entry.get("record_key")) != forbidden:
            problems.append(f"{name}: record_key must be {forbidden}")
        policy = policies[(entry["source"], entry["table"])]
        windowed = (
            entry["change"] == "append"
            and spec.time_column is not None
            and policy.drop.event_column == spec.time_column
        )
        if bool(entry.get("windowed")) != windowed:
            problems.append(f"{name}: windowed must be {windowed}")
    return problems


@pytest.fixture(scope="module")
def boundary() -> Boundary:
    return load_boundary(DBT)


def test_the_var_lists_every_export_table_as_its_sources_do(boundary: Boundary) -> None:
    entries = _var()
    # 22 ops tables and fine_payments; an empty var would pass anything.
    assert len(entries) == 23
    assert var_problems(entries, boundary) == []


def test_every_record_key_table_keeps_its_key_out_of_gold(boundary: Boundary) -> None:
    record_key = {e["table"] for e in _var() if e.get("record_key")}
    assert {
        "patrols",
        "patrol_track_points",
        "staff",
        "citizen_reporters",
    } <= record_key


@pytest.mark.parametrize(
    ("change", "expected"),
    [
        (lambda e: e.pop(0), "missing from the var"),
        (lambda e: e[0].update(change="append"), "change append"),
        (lambda e: e[6].update(key=["patrol_id"]), "key"),
        (lambda e: e[12]["totals"].clear(), "totals"),
        (lambda e: e[12]["totals"].update(confidence=2), "totals"),
        (lambda e: e[7].pop("record_key"), "record_key must be True"),
        (lambda e: e[8].update(record_key=True), "record_key must be False"),
        (lambda e: e[12].pop("windowed"), "windowed must be True"),
        (lambda e: e[22].update(windowed=True), "windowed must be False"),
        (lambda e: e.append(dict(e[0])), "listed twice"),
    ],
)
def test_positive_controls(change, expected: str, boundary: Boundary) -> None:
    entries = copy.deepcopy(_var())
    change(entries)
    assert any(expected in problem for problem in var_problems(entries, boundary))


def test_the_bronze_source_declares_every_export_table() -> None:
    sources = yaml.safe_load(
        (DBT / "models" / "sources.yml").read_text(encoding="utf-8")
    )
    tables = {
        source["name"]: {t["name"] for t in source["tables"]}
        for source in sources["sources"]
    }
    wanted = {f"{e['source']}__{e['table']}" for e in _var()}
    manifests = {
        "bioguardia_ops__export_manifest",
        "bioguardia_finance__export_manifest",
    }
    assert wanted | manifests <= tables["bronze"]
    assert wanted | manifests <= tables["silver"]

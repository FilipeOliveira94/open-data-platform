"""Reconciliation R1 and R3 (ODP-101): the dbt lists match their sources.

The R1 models are generated from the dbt var ``bioguardia_export_tables``.
A table missing from it, a wrong key or a missing control total would make
R1 silently check less, so the var must equal the generator's table specs,
the contracts and the Silver policies. R3's classes must be the same in its
macro, the mart's accepted values and the findings' reasons, so a class can
neither vanish from the findings nor publish unchecked. Positive controls
change one entry each and expect a problem.
"""

from __future__ import annotations

import copy
import re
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


# -- R3: fines against payments ------------------------------------------------

FINES_MACRO = DBT / "macros" / "bioguardia_fines.sql"
FINDINGS_SQL = (
    DBT
    / "models"
    / "bioguardia_reconciliation"
    / "fct_bioguardia_reconciliation_findings.sql"
)
R1_REASONS = frozenset({"manifest_mismatch", "duplicate_key", "unexplained_difference"})
# Classes Filipe set as not findings (ODP-101 plan, 2026-12-13).
SILENT = frozenset({"matched", "refunded", "no_payment"})
PERSONAL = ("offender_", "payer_document", "bank_reference")


def macro_classes(text: str) -> set[str]:
    """Every class the R3 macro can assign: the literals after then or else."""
    return set(re.findall(r"(?:then|else) '([a-z_]+)'", text)) | set(
        re.findall(r"'payment',\s*p\.payment_id,\s*'([a-z_]+)'", text)
    )


def accepted(model: str, column: str) -> set[str]:
    schema = yaml.safe_load(
        (DBT / "models" / "bioguardia_reconciliation" / "schema.yml").read_text(
            encoding="utf-8"
        )
    )
    entry = next(m for m in schema["models"] if m["name"] == model)
    tests = next(c for c in entry["columns"] if c["name"] == column)["data_tests"]
    return set(
        next(t for t in tests if isinstance(t, dict) and "accepted_values" in t)[
            "accepted_values"
        ]["arguments"]["values"]
    )


def class_problems(
    classes: set[str], mart: set[str], reasons: set[str], silent_sql: set[str]
) -> list[str]:
    problems: list[str] = []
    if classes != mart:
        problems.append(f"mart classes differ from the macro: {sorted(classes ^ mart)}")
    flagged = (classes - SILENT) | R1_REASONS
    if reasons != flagged:
        problems.append(f"finding reasons differ: {sorted(reasons ^ flagged)}")
    if silent_sql != SILENT:
        problems.append(
            f"findings leave out {sorted(silent_sql)}, not {sorted(SILENT)}"
        )
    return problems


def silent_in_findings(text: str) -> set[str]:
    match = re.search(r"reconciliation_class not in \(([^)]*)\)", text)
    return set(re.findall(r"'([a-z_]+)'", match.group(1))) if match else set()


def test_the_r3_classes_agree_across_macro_mart_and_findings() -> None:
    classes = macro_classes(FINES_MACRO.read_text(encoding="utf-8"))
    # Nine notice classes and unmatched_payment (Filipe, 2026-12-13 and -15).
    assert len(classes) == 10
    assert (
        class_problems(
            classes,
            accepted("mart_bioguardia_fine_reconciliation", "reconciliation_class"),
            accepted("fct_bioguardia_reconciliation_findings", "reason"),
            silent_in_findings(FINDINGS_SQL.read_text(encoding="utf-8")),
        )
        == []
    )


@pytest.mark.parametrize(
    ("change", "expected"),
    [
        (lambda c, m, r, s: m.discard("in_transit"), "mart classes"),
        (lambda c, m, r, s: r.discard("overpaid"), "finding reasons"),
        (lambda c, m, r, s: r.add("matched"), "finding reasons"),
        (lambda c, m, r, s: s.discard("no_payment"), "findings leave out"),
    ],
)
def test_r3_class_positive_controls(change, expected: str) -> None:
    classes = macro_classes(FINES_MACRO.read_text(encoding="utf-8"))
    mart = accepted("mart_bioguardia_fine_reconciliation", "reconciliation_class")
    reasons = accepted("fct_bioguardia_reconciliation_findings", "reason")
    silent = silent_in_findings(FINDINGS_SQL.read_text(encoding="utf-8"))
    change(classes, mart, reasons, silent)
    assert any(expected in p for p in class_problems(classes, mart, reasons, silent))


def personal_columns(text: str) -> list[str]:
    return [column for column in PERSONAL if column in text]


def test_r3_reads_no_personal_or_bank_column() -> None:
    for path in (
        FINES_MACRO,
        DBT
        / "models"
        / "bioguardia_reconciliation"
        / "mart_bioguardia_fine_reconciliation.sql",
    ):
        assert personal_columns(path.read_text(encoding="utf-8")) == [], path.name
    assert personal_columns("select n.offender_document from x") == ["offender_"]

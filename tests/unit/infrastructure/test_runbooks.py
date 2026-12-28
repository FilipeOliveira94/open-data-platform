"""The runbooks of `docs/runbooks/` keep their ids, headings and rules (ODP-217).

`pipeline-oncall-agent` links to them by id and heading, and reads the whole
folder. It is evaluated on finding a cause by itself, so nothing in the folder
may point to one. What is forbidden is written here and not there.
"""

from __future__ import annotations

import re
from pathlib import Path

import pytest

from open_data_platform.contracts.load import load_contracts
from open_data_platform.contracts.model import DROP_SOURCES
from open_data_platform.step_failure import ERROR_TYPES

ROOT = Path(__file__).resolve().parents[3]
FOLDER = ROOT / "docs" / "runbooks"

pytestmark = pytest.mark.docs

# Other repositories link to these. Add one; do not rename or remove one.
IDS = (
    "source-file-rejected",
    "drop-not-delivered",
    "contract-mismatch",
    "invalid-records",
    "service-unavailable",
    "memory-or-disk-exhausted",
    "credential-rejected",
    "dbt-model-or-test-failed",
    "blocked-by-check",
    "stream-stopped-or-behind",
)
HEADINGS = ["Symptoms", "Confirm", "Next step", "Do not", "Verify the fix"]

FENCE = re.compile(r"^( *)```(\w*)\n(.*?)^\1```$", re.DOTALL | re.MULTILINE)
# A table name counts whole, also as the file `<table>.csv.gz` or in
# `<source>__<table>`. `export_manifest` is in every drop.
TABLES = {c.dataset for c in load_contracts() if c.source_id in DROP_SOURCES} - {
    "export_manifest"
}
FORBIDDEN = {
    "the simulator": r"simulat|synthetic|\bfake|\bmock|\bgenerat(?:or|ed)\b",
    "planted defects": r"\bplant|\bdefect|\binject|on purpose|deliberate",
    "the evaluation": r"evaluat|ground.truth|benchmark",
    "the export service": r"ops-export|bioguardia-export|sources-(?:up|build)",
    "a date": r"\b20\d\d-?[01]\d-?[0-3]\d\b",
    "a table of a drop": rf"(?<![A-Za-z])(?:{'|'.join(sorted(TABLES))})(?![A-Za-z])",
    "a telemetry table": r"bioguardia_telemetry__\w|telemetry\.\w+\.v\d",
    "an issue": r"\bODP-\d|issues/\d|(?<!\w)#\d",
}
# What changes state, in a command that must only read.
WRITES = re.compile(
    r"\b(?:INSERT|UPDATE|DELETE|MERGE|ALTER|DROP|TRUNCATE|CREATE)\b"
    r"|\bcompose\b[^|;]*\s(?:up|down|stop|start|restart|rm|kill)\b"
    r"|\bairflow (?:dags (?:trigger|unpause)|tasks clear)\b"
    r"|\bmc (?:rm|cp|mv|mb|rb)\b|--remove|\bprune\b|put_object|delete_object"
    r"|make (?!coverage-report\b|dbt-parse\b)"
)
# What would show a secret or the value of a record.
SHOWS = re.compile(
    r"compose config|\bprintenv\b|\benv\b(?!iron)|cat \.env|\bset -x"
    r"|business_key|\bdetail\b|SELECT \*|print\([^)]*(?:PASSWORD|SECRET)"
)


def _text(name: str) -> str:
    return (FOLDER / f"{name}.md").read_text(encoding="utf-8")


def _headings(text: str) -> list[str]:
    return re.findall(r"^## (.+)$", FENCE.sub("", text), re.MULTILINE)


def _section(text: str, heading: str) -> str:
    return re.split(r"^## ", text.split(f"\n## {heading}\n")[1], flags=re.MULTILINE)[0]


def _commands(text: str) -> list[str]:
    return [body for _, language, body in FENCE.findall(text) if language == "bash"]


def _codes(text: str) -> set[str]:
    return set(re.findall(r"`([^`]+)`", text))


def _rows(section: str) -> list[list[str]]:
    """The cells of the table in a README section, without its header."""
    lines = [line for line in section.splitlines() if line.startswith("|")]
    return [[c.strip() for c in line.strip("|").split("|")] for line in lines[2:]]


def _covers(name: str) -> set[str]:
    found = re.search(r"^Error types: (.+)$", _text(name), re.MULTILINE)
    return _codes(found[1]) if found else set()


def _found(text: str) -> list[str]:
    return [
        f"{what}: {hit[0]}"
        for what, pattern in FORBIDDEN.items()
        for hit in re.finditer(pattern, text, re.IGNORECASE)
    ]


def test_the_folder_holds_one_file_per_id() -> None:
    files = {p.relative_to(FOLDER).as_posix() for p in FOLDER.rglob("*") if p.is_file()}
    assert files == {"README.md", *(f"{name}.md" for name in IDS)}


@pytest.mark.parametrize("name", IDS)
def test_a_runbook_has_its_id_and_the_five_headings(name: str) -> None:
    text = _text(name)
    assert _headings(text) == HEADINGS
    assert f"\nId: `{name}`\n" in text
    assert _covers(name)
    assert all(_section(text, heading).strip() for heading in HEADINGS)


def test_the_readme_lists_each_runbook_with_its_types() -> None:
    listed = {
        row[0]: (row[1], _codes(row[3]))
        for row in _rows(_section(_text("README"), "Runbooks"))
    }
    assert listed == {f"`{n}`": (f"[{n}.md]({n}.md)", _covers(n)) for n in IDS}


def test_every_error_type_has_a_runbook_or_a_reason() -> None:
    covered = set().union(*(_covers(name) for name in IDS))
    rows = _rows(_section(_text("README"), "Types without a runbook"))
    without = {row[0].strip("`") for row in rows}
    assert all(row[1] and row[2] for row in rows)
    assert covered & without == set()
    assert covered | without == ERROR_TYPES


@pytest.mark.parametrize("name", ["README", *IDS])
def test_nothing_points_to_a_cause(name: str) -> None:
    assert _found(_text(name)) == []


@pytest.mark.parametrize(
    "text",
    [
        "the Simulator writes",
        "a planted value",
        "known defects",
        "the bucket odp-evaluation",
        "make bioguardia-export",
        "on 2031-02-03",
        "execution 20310203",
        "see ODP-1",
        "in silver.bioguardia_telemetry__x",
        *(f"the file {table}.csv.gz" for table in sorted(TABLES)),
        *(f"silver.bioguardia_ops__{table}" for table in sorted(TABLES)),
    ],
)
def test_the_forbidden_terms_are_found(text: str) -> None:
    assert _found(text)


@pytest.mark.parametrize("name", ["README", *IDS])
def test_links_stay_in_the_folder(name: str) -> None:
    """A page outside can say what this folder must not."""
    text = _text(name)
    links = re.findall(r"\]\(([^)]+)\)", text)
    assert [x for x in links if x not in {f"{n}.md" for n in IDS}] == []
    assert "://" not in FENCE.sub("", text)


@pytest.mark.parametrize("name", IDS)
def test_confirm_reads_and_next_step_acts(name: str) -> None:
    confirm = _commands(_section(_text(name), "Confirm"))
    assert confirm and _commands(_section(_text(name), "Next step"))
    assert [hit[0] for body in confirm for hit in WRITES.finditer(body)] == []


@pytest.mark.parametrize("name", ["README", *IDS])
def test_no_command_shows_a_secret_or_a_record(name: str) -> None:
    shown = [hit[0] for c in _commands(_text(name)) for hit in SHOWS.finditer(c)]
    assert shown == []


def _runs_stack_names(target: str, makefile: str) -> bool:
    found = re.search(rf"^{re.escape(target)}:([^#\n]*)", makefile, re.MULTILINE)
    assert found, f"no such make target: {target}"
    needs = found[1].split()
    return "stack-names" in needs or any(_runs_stack_names(n, makefile) for n in needs)


@pytest.mark.parametrize("name", ["README", *IDS])
def test_a_target_that_removes_containers_says_so(name: str) -> None:
    text = _text(name)
    makefile = (ROOT / "Makefile").read_text(encoding="utf-8")
    for block in FENCE.finditer(text):
        targets = re.findall(r"^ *make ([\w-]+)", block[3], re.MULTILINE)
        before = text[: block.start()].rstrip().splitlines()[-1]
        marked = "(stack names)" in before
        assert marked == any(_runs_stack_names(t, makefile) for t in targets), before

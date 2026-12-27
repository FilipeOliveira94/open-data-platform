"""Log text states what was observed, never that a defect was put there (ODP-219).

An agent that reads the logs to find a cause must not find the answer in them.
Checked in the check scripts and in the drop exporter. Names of files, functions
and dataset fields may keep such a word (``planted.json``, ``defect``).
"""

from __future__ import annotations

import ast
import re
from collections.abc import Iterator
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[3]
SCRIPTS = ROOT / "scripts"
SIMULATOR = ROOT / "src" / "open_data_platform" / "simulators" / "bioguardia"
WORDS = re.compile(
    r"\b(planted|inject(ed|ion|s)?|faults?|faulty|defects?|defective|sabotaged?|"
    r"tampered|deliberate(ly)?|on purpose)\b",
    re.IGNORECASE,
)
QUOTED = re.compile(r'"[^"]*"|(?<=timed )\S+')


def _python(text: str) -> Iterator[str]:
    """The prose of a module: strings with a space, without the docstrings."""
    tree = ast.parse(text)
    skip = {id(n.value) for n in ast.walk(tree) if isinstance(n, ast.Expr)}
    parts = (n.values for n in ast.walk(tree) if isinstance(n, ast.JoinedStr))
    skip |= {id(part) for values in parts for part in values}
    for node in ast.walk(tree):
        if isinstance(node, ast.JoinedStr):
            value = "".join(
                str(part.value) if isinstance(part, ast.Constant) else "{}"
                for part in node.values
            )
        elif isinstance(node, ast.Constant) and isinstance(node.value, str):
            value = "" if id(node) in skip else node.value
        else:
            continue
        if " " in value.strip():
            yield value


def _shell(text: str) -> Iterator[str]:
    for line in text.splitlines():
        if not line.lstrip().startswith("#"):
            yield from QUOTED.findall(line)


def _found(path: Path, text: str) -> list[str]:
    strings = _python(text) if path.suffix == ".py" else _shell(text)
    return [f"{path.name}: {value}" for value in strings if WORDS.search(value)]


def _sources() -> list[Path]:
    # The table modules hold column descriptions, where a seedling is planted.
    simulator = [p for p in SIMULATOR.glob("*.py") if not p.name.startswith("tables_")]
    return sorted([*SCRIPTS.rglob("*.py"), *SCRIPTS.rglob("*.sh"), *simulator])


def test_no_log_text_says_a_defect_was_planted() -> None:
    sources = _sources()
    assert len(sources) > 60
    found = [x for p in sources for x in _found(p, p.read_text(encoding="utf-8"))]
    assert found == []


@pytest.mark.parametrize(
    ("name", "text"),
    [
        ("a.py", 'print(f"wrote {n} planted rows")'),
        ("a.py", 'print("file " "defects")'),
        ("a.sh", '  log "  fault: trino stopped"'),
        ("a.sh", 'check "x" timed "$1-planted" run'),
        ("a.sh", "timed r2-planted run"),
    ],
)
def test_such_a_text_is_found(name: str, text: str) -> None:
    assert _found(Path(name), text)


def test_names_and_comments_are_not_log_text() -> None:
    assert not _found(Path("a.py"), '"""A planted row."""\nread(f"{day}/planted.json")')
    assert not _found(Path("a.sh"), '  # a planted "row"\nrun a_planted_compare.py')

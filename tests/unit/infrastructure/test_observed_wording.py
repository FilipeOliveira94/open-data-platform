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
    r"\b(plant(ed)?|inject(ed|ion|s)?|faults?|faulty|defects?|defective|sabotaged?|"
    r"tampered|deliberate(ly)?|on purpose|broken(?! links?\b)|"
    r"forced (\w+ )?(failure|write|error)|as scripted|planned gaps?|failing test|"
    r"drill(?! (PASS|FAIL)\b))\b"
    # A label such as ``fail-orders``; ``fail|fail-test`` in a usage text is not one.
    r"|(?<!\|)\bfail-"
    # A counter that is printed by its name, such as ``planted_days``.
    # The Gold columns of planted seedlings are not one.
    r"|(?-i:\bplanted_(?!compare|month)|not_planted\b)",
    re.IGNORECASE,
)
# Quoted text, a label (of ``timed``, ``build_with``) and what ``echo`` and ``log`` say.
QUOTED = re.compile(
    r'"[^"]*"|\'[^\']*\'|\b(?:timed|build_with)\s+[^\s"]+'
    r'|\b(?:echo|log|printf)\s+[^\s"\'][^|>]*'
)
# A file, a variable, or a call such as ``"$(plant batch)"``, is a name.
NAMES = re.compile(r"\S*(/|\.(json|py|sh|sql|out|log)\b)\S*|\$[({]\w+")


def _python(text: str) -> Iterator[str]:
    """The prose of a module: strings with a space, without the docstrings.

    A string without one is a name; a counter's name is prose, since it is printed.
    """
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
        if re.search(r"\s", value.strip()) or "_" in value:
            yield value


def _shell(text: str) -> Iterator[str]:
    for line in text.splitlines():
        if not line.lstrip().startswith("#"):
            yield from QUOTED.findall(line)


def _found(path: Path, text: str) -> list[str]:
    strings = _python(text) if path.suffix == ".py" else _shell(text)
    return [
        f"{path.name}: {value}"
        for value in strings
        if WORDS.search(NAMES.sub(" ", value))
    ]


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
        ("a.py", r'print("planted\t1")'),
        ("a.py", 'counts = {"planted_days": 1, "quarantined_not_planted": 0}'),
        ("a.sh", "timed r2-planted run"),
        ("a.sh", "timed plant-seed run"),
        ("a.sh", 'timed "${label}-dbt-build-broken" run'),
        ("a.sh", '  log "  plant removed"'),
        ("a.sh", "echo '### planted failure on orders'"),
        ("a.sh", "echo planted 3 rows"),
        ("a.sh", 'echo "== 1. forced Silver failure"'),
        ("a.py", 'print(f"{step}: ingestion failed as scripted: {name}")'),
        ("a.py", 'print(f"{n} planned gaps")'),
        ("a.sh", 'tm_build "${T_TAG}-fail-${mart#*.}"'),
        ("a.sh", 'build_with "fail-${model}" "${OUT}/x"'),
        ("a.sh", 'build_with fail-test "${OUT}/x"'),
        ("a.sh", 'check "failing test on planting survival" run'),
        ("a.sh", 'run="p309-reconcile-fail-${TAG}"'),
    ],
)
def test_such_a_text_is_found(name: str, text: str) -> None:
    assert _found(Path(name), text)


def test_names_and_comments_are_not_log_text() -> None:
    assert not _found(Path("a.py"), '"""A planted row."""\nread(f"{day}/planted.json")')
    shell = (
        '  # a planted "row"',
        "run a_planted_compare.py",
        'read "${OUT}/planted.json"',
        'same "one check is open" 1 "$(plant "${kind}" failed)"',
        'check "planting survival" run',
        'echo "usage: $0 seed|fail|fail-test|good" >&2',
    )
    assert not _found(Path("a.sh"), "\n".join(shell))

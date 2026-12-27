"""The files that tell agents what to run and decide name real things (ODP-225).

`.claude/skills/verify/SKILL.md` and `docs/PRODUCT.md` name make targets, files
and sections. A renamed one would send an agent to a command that does not
exist, and nothing else would notice.
"""

from __future__ import annotations

import re
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[3]
SKILL = ROOT / ".claude" / "skills" / "verify" / "SKILL.md"
PRODUCT = ROOT / "docs" / "PRODUCT.md"

pytestmark = pytest.mark.docs

CODE = re.compile(r"`([^`\n]+)`")
LINK = re.compile(r"\]\(([^)\s]+)\)")
MAKE = re.compile(r"\bmake ([a-zA-Z][\w-]*)")
PATH = re.compile(r"[\w.-]+(?:/[\w.-]+)+/?")


def _targets() -> set[str]:
    makefile = (ROOT / "Makefile").read_text(encoding="utf-8")
    return set(re.findall(r"^([a-zA-Z][\w-]*):", makefile, re.MULTILINE))


def _anchors(path: Path) -> set[str]:
    """Heading anchors as GitHub writes them."""
    headings = re.findall(r"^#+ (.+)$", path.read_text(encoding="utf-8"), re.MULTILINE)
    return {
        re.sub(r"[^\w\- ]", "", h.strip().lower()).replace(" ", "-") for h in headings
    }


def _missing(text: str, folder: Path) -> list[str]:
    """What `text`, a Markdown file in `folder`, names and the repository lacks."""
    missing = []
    for span in CODE.findall(text):
        missing += [
            f"make {t}" for t in MAKE.findall(span) if t not in _targets()
        ]
        if PATH.fullmatch(span) and not (ROOT / span).exists():
            missing.append(span)
    for link in LINK.findall(text):
        if re.match(r"[a-z]+:", link):
            continue
        name, _, anchor = link.partition("#")
        target = (folder / name).resolve()
        if not target.exists() or (anchor and anchor not in _anchors(target)):
            missing.append(link)
    return missing


@pytest.mark.parametrize("path", [SKILL, PRODUCT], ids=["verify", "product"])
def test_names_only_what_exists(path: Path) -> None:
    text = path.read_text(encoding="utf-8")
    assert LINK.search(text) and _missing(text, path.parent) == []


@pytest.mark.parametrize(
    "wrong",
    [
        "`make no-such-target`",
        "`ENV_FILE=x make no-such-target`",
        "`scripts/no_such_file.sh`",
        "[rules](NO_SUCH_FILE.md)",
        "[rules](../AGENTS.md#no-such-section)",
    ],
)
def test_a_wrong_name_is_found(wrong: str) -> None:
    good = "`make lint`, `docs/epics`, [rules](../AGENTS.md#agent-workflow)"
    assert _missing(good, ROOT / "docs") == []
    assert len(_missing(f"{good} {wrong}", ROOT / "docs")) == 1


def test_the_skill_has_a_name_and_a_description() -> None:
    head = SKILL.read_text(encoding="utf-8").split("---\n")[1]
    assert re.search(r"^name: verify$", head, re.MULTILINE)
    assert re.search(r"^description: .{40,}$", head, re.MULTILINE)


def test_agents_md_points_to_both() -> None:
    agents = (ROOT / "AGENTS.md").read_text(encoding="utf-8")
    assert "(docs/PRODUCT.md)" in agents
    assert "(.claude/skills/verify/SKILL.md)" in agents

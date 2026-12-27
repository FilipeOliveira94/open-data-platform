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

CODE = re.compile(r"```.*?\n(.*?)```|`([^`\n]+)`", re.DOTALL)
LINK = re.compile(r"\]\(([^)\s]+)")
TARGET = re.compile(r"[a-zA-Z][\w-]*")
PATH = re.compile(r"[\w.-]+(?:/[\w.-]+)+/?|[\w.-]+\.(?:md|ya?ml|py|sh|toml)")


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
    for command in (a or b for a, b in CODE.findall(text)):
        for line in command.splitlines():
            words = line.split()
            targets = words[words.index("make") + 1 :] if "make" in words else []
            missing += [
                f"make {word}"
                for word in targets
                if TARGET.fullmatch(word) and word not in _targets()
            ]
            missing += [
                word
                for word in words
                if PATH.fullmatch(word) and not (ROOT / word).exists()
            ]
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
        "`make lint no-such-target`",
        "`make -s no-such-target`",
        "```bash\nmake no-such-target\n```",
        "`scripts/no_such_file.sh`",
        "`bash scripts/no_such_file.sh --flag`",
        "`NO_SUCH_FILE.md`",
        '[rules](NO_SUCH_FILE.md "title")',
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


def test_the_rules_the_skill_names_are_in_agents_md() -> None:
    skill = SKILL.read_text(encoding="utf-8")
    agents = (ROOT / "AGENTS.md").read_text(encoding="utf-8")
    for rule in ("One lane", "Shared resources"):
        assert f'"{rule}"' in skill and f"- **{rule}" in agents


def test_agents_md_points_to_both() -> None:
    agents = (ROOT / "AGENTS.md").read_text(encoding="utf-8")
    assert "(docs/PRODUCT.md)" in agents
    assert "(.claude/skills/verify/SKILL.md)" in agents

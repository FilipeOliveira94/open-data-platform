"""Docs-only skip in .github/workflows/ci.yml (P6-11).

The `changes` job decides whether a pull request touches only the docs list;
on such a PR `lint-and-test` skips and `docs-checks` still runs the unit tests
marked `docs`. These tests run the job's script in a scratch git repository
and check that every test reading Markdown carries the marker.
"""

from __future__ import annotations

import os
import re
import subprocess
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[3]
CI_WORKFLOW = ROOT / ".github" / "workflows" / "ci.yml"
UNIT_TESTS = ROOT / "tests" / "unit"

# A test file that matches reads Markdown (or the tracked file list), so a
# docs-only PR can break it. Indirect reads through a helper are not seen.
READS_DOCS = re.compile(
    r"""\.mdx?["']|["']docs["']|["']docs/|ROADMAP|DECISIONS"""
    r"""|content["'] / ["']docs|["']ls-files["']"""
)


def _workflow() -> dict:
    return yaml.safe_load(CI_WORKFLOW.read_text(encoding="utf-8"))


def _diff_script() -> str:
    steps = _workflow()["jobs"]["changes"]["steps"]
    return next(s["run"] for s in steps if s.get("id") == "diff")


def _git(repo: Path, *args: str) -> None:
    subprocess.run(["git", *args], cwd=repo, check=True, capture_output=True)


def _docs_only(
    tmp_path: Path, base: dict[str, str], change: dict[str, str | None]
) -> str:
    """Commit `base`, then `change` (None deletes), and run the diff script."""
    repo = tmp_path / "repo"
    repo.mkdir()
    _git(repo, "init", "-q")
    _git(repo, "config", "user.email", "ci@example.invalid")
    _git(repo, "config", "user.name", "ci")
    for commit in (base, change):
        for name, text in commit.items():
            path = repo / name
            if text is None:
                path.unlink()
            else:
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text(text, encoding="utf-8")
        _git(repo, "add", "-A")
        _git(repo, "commit", "-q", "--allow-empty", "-m", "c")
    output = tmp_path / "github_output"
    subprocess.run(
        ["bash", "-c", _diff_script()],
        cwd=repo,
        check=True,
        capture_output=True,
        env={**os.environ, "GITHUB_OUTPUT": str(output)},
    )
    return output.read_text(encoding="utf-8").strip()


BASE = {"README.md": "a\n", "src/app.py": "x = 1\n", "uv.lock": "lock\n"}


@pytest.mark.parametrize(
    "change",
    [
        {"README.md": "b\n"},
        {"docs/architecture/new.md": "n\n", "docs/assets/x.png": "png\n"},
        {"site/src/content/docs/operations.md": "page\n"},
        {
            "AGENTS.md": "a\n",
            "CLAUDE.md": "c\n",
            "LICENSE": "l\n",
            ".claude/agents/r.md": "r\n",
        },
        {"README.md": None},
    ],
)
def test_docs_only_changes_skip(tmp_path: Path, change: dict[str, str | None]) -> None:
    assert _docs_only(tmp_path, BASE, change) == "docs_only=true"


@pytest.mark.parametrize(
    "change",
    [
        {"README.md": "b\n", "src/app.py": "x = 2\n"},
        {"uv.lock": "lock2\n"},
        {".github/workflows/ci.yml": "name: CI\n"},
        {"pyproject.toml": "[project]\n"},
        {"src/app.py": None, "docs/app.py": "x = 1\n"},  # a rename into docs/
        {},  # empty diff
    ],
)
def test_other_changes_run_everything(
    tmp_path: Path, change: dict[str, str | None]
) -> None:
    assert _docs_only(tmp_path, BASE, change) == "docs_only=false"


def test_heavy_job_skips_only_on_docs_only_pull_requests() -> None:
    jobs = _workflow()["jobs"]
    assert "if" not in jobs["changes"] and "continue-on-error" not in jobs["changes"]
    heavy = jobs["lint-and-test"]
    assert heavy["needs"] == "changes"
    assert heavy["if"] == (
        "github.event_name != 'pull_request'"
        " || needs.changes.outputs.docs_only != 'true'"
    )
    # docs-checks runs on every event and carries the docs-marked tests.
    assert "needs" not in jobs["docs-checks"] and "if" not in jobs["docs-checks"]
    runs = {
        name: [s.get("run", "") for s in job["steps"]] for name, job in jobs.items()
    }
    assert any("-m docs" in r for r in runs["docs-checks"])
    assert any('-m "not docs"' in r for r in runs["lint-and-test"])


def test_tests_that_read_markdown_are_marked_docs() -> None:
    unmarked = [
        str(path.relative_to(ROOT))
        for path in sorted(UNIT_TESTS.rglob("*.py"))
        if path != Path(__file__).resolve()
        and READS_DOCS.search(text := path.read_text(encoding="utf-8"))
        and "pytest.mark.docs" not in text
    ]
    assert not unmarked, f"mark these with pytest.mark.docs (P6-11): {unmarked}"

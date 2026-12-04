"""Consistency checks between the report site pages and the repository docs.

The site states status, versions and decisions that the repository records
elsewhere. These tests fail when a page drifts from its source, so a wrong
"verified" or a stale pin cannot reach the site silently.
"""

from __future__ import annotations

import hashlib
import importlib.util
import re
import struct
import sys
from pathlib import Path

import pytest
import yaml

pytestmark = pytest.mark.docs  # reads Markdown; runs in the docs-checks CI job

ROOT = Path(__file__).resolve().parents[3]
DOCS_PAGES = ROOT / "site" / "src" / "content" / "docs"
HOME = DOCS_PAGES / "index.mdx"
ARCHITECTURE = DOCS_PAGES / "architecture.mdx"
PIPELINE = DOCS_PAGES / "pipeline.mdx"
OPERATIONS = DOCS_PAGES / "operations.md"
ORCHESTRATION_DOC = ROOT / "docs" / "architecture" / "phase-3-orchestration.md"
CI_WORKFLOW = ROOT / ".github" / "workflows" / "ci.yml"
DIAGRAMS = ROOT / "docs" / "assets" / "diagrams"
REPO_URL = "https://github.com/FilipeOliveira94/open-data-platform/"


def _table_rows(text: str, header_start: str) -> list[list[str]]:
    """Return the body rows of the first table whose header starts with header_start."""
    lines = text.splitlines()
    for i, line in enumerate(lines):
        if line.startswith(header_start):
            rows = []
            for row in lines[i + 2 :]:
                if not row.startswith("|"):
                    break
                rows.append(
                    [cell.strip() for cell in row.strip().strip("|").split("|")]
                )
            return rows
    raise AssertionError(f"no table with header starting {header_start!r}")


def _section(text: str, heading: str) -> str:
    start = text.index(heading)
    nxt = text.find("\n## ", start + len(heading))
    return text[start : nxt if nxt != -1 else len(text)]


def _plain(cell: str) -> str:
    """Drop Markdown emphasis and links so a status cell compares as text."""
    cell = re.sub(r"\[([^\]]+)\]\([^)]+\)", r"\1", cell)
    return cell.replace("**", "").strip()


def test_home_status_matches_roadmap_milestones() -> None:
    milestones, _issues = _roadmap_status()
    home = _table_rows(HOME.read_text(encoding="utf-8"), "| Milestone |")
    shown = {row[0]: _plain(row[-1]) for row in home}

    assert shown == milestones


def test_architecture_adr_status_matches_decisions() -> None:
    decisions = (ROOT / "DECISIONS.md").read_text(encoding="utf-8")
    status = {}
    for line in decisions.splitlines():
        m = re.match(r"\| (D-\d{3}) \|.*\| `(\w+)` \| \[ADR-", line)
        if m:
            status[m.group(1)] = m.group(2)
    assert status["D-008"] == "proposed"
    assert status["D-014"] == "proposed"

    checked = 0
    for page in (HOME, ARCHITECTURE, PIPELINE, OPERATIONS):
        text = page.read_text(encoding="utf-8")
        for adr, stated in re.findall(
            r"\b(D-\d{3})\b[^\n|`]*`(approved|proposed|superseded)`", text
        ):
            assert status[adr] == stated, (
                f"{page.name}: {adr} is {status[adr]!r}, page says {stated!r}"
            )
            checked += 1
    assert checked >= 10


def test_architecture_versions_match_recorded_pins() -> None:
    lakehouse = (ROOT / "docs" / "architecture" / "phase-2-lakehouse.md").read_text(
        "utf-8"
    )
    decisions = (ROOT / "DECISIONS.md").read_text(encoding="utf-8")
    recorded = _section(lakehouse, "## Versions") + decisions

    # What the stack is built and run from today.
    build = (ROOT / "docker-compose.yml").read_text(encoding="utf-8") + "".join(
        f.read_text(encoding="utf-8", errors="ignore")
        for f in sorted((ROOT / "docker").rglob("*"))
        if f.is_file()
    )

    stack = _table_rows(ARCHITECTURE.read_text(encoding="utf-8"), "| Component |")
    assert stack, "Architecture stack table is empty"
    for row in stack:
        version = row[1]
        for pin in re.findall(r"`([^`]+)`", version):
            assert pin in recorded, f"{row[0]}: pin {pin!r} is not recorded"
            assert pin in build, f"{row[0]}: pin {pin!r} is not in compose or docker/"


def test_site_repo_links_point_to_existing_paths() -> None:
    pattern = re.compile(re.escape(REPO_URL) + r"(?:blob|tree)/main/([^)#\s\"']+)")
    seen = 0
    for page in sorted(DOCS_PAGES.glob("*.md*")):
        for rel in pattern.findall(page.read_text(encoding="utf-8")):
            assert (ROOT / rel).exists(), f"{page.name} links to missing {rel}"
            seen += 1
    assert seen > 0


REFERENCE = DOCS_PAGES / "reference.md"
PAGES_URL = "https://filipeoliveira94.github.io/open-data-platform/"


def test_reference_links_repo_adrs_roadmap_and_setup() -> None:
    text = REFERENCE.read_text(encoding="utf-8")
    assert f"]({REPO_URL.rstrip('/')})" in text, "Reference does not link GitHub"
    for rel in (
        "blob/main/DECISIONS.md",
        "tree/main/docs/decisions",
        "blob/main/ROADMAP.md",
        "blob/main/README.md",
        "blob/main/site/README.md",
    ):
        assert f"]({REPO_URL}{rel})" in text, f"Reference does not link {rel}"


def test_reference_figure_manifest_is_planned_until_odp_78() -> None:
    _milestones, issues = _roadmap_status()
    assert issues["ODP-78"] not in DONE, (
        "ODP-78 is done: link the figure manifest on Reference and update this test"
    )
    lines = [
        line
        for line in REFERENCE.read_text(encoding="utf-8").splitlines()
        if "figure manifest" in line.lower()
    ]
    assert lines, "Reference no longer mentions the figure manifest"
    assert all("planned" in line and "ODP-78" in line for line in lines), lines


def test_readme_report_site_links_pages_url() -> None:
    readme = (ROOT / "README.md").read_text(encoding="utf-8")
    heading = re.search(r"^### \S+ Report site$", readme, re.MULTILINE)
    assert heading, "README has no Report site section"
    block = readme[heading.start() :]
    block = block[: block.index("\n### ", 1)]
    assert f"]({PAGES_URL})" in block


DIAGRAM_PAGES = (ARCHITECTURE, PIPELINE)


@pytest.mark.parametrize("page_path", DIAGRAM_PAGES, ids=lambda p: p.name)
def test_diagram_figure_sources_exist(page_path: Path) -> None:
    page = page_path.read_text(encoding="utf-8")
    assert f"export const repo = '{REPO_URL}blob/main/';" in page
    sources = re.findall(r"source=\{`\$\{repo\}([^`]+)`\}", page)
    assert sources, f"{page_path.name} has no DiagramFigure"
    assert len(sources) == page.count("<DiagramFigure")
    for rel in sources:
        assert (ROOT / rel).is_file(), f"diagram source {rel} is missing"


def _load_builder():
    spec = importlib.util.spec_from_file_location(
        "build_diagrams", DIAGRAMS / "build_diagrams.py"
    )
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    # dataclasses resolve the defining module through sys.modules.
    sys.modules[spec.name] = module
    try:
        spec.loader.exec_module(module)
    finally:
        del sys.modules[spec.name]
    return module


@pytest.mark.parametrize("name", ["lakehouse", "orchestration", "quality-gate"])
def test_diagram_sources_match_generator(name: str, tmp_path: Path) -> None:
    builder = _load_builder()
    builder.HERE = tmp_path
    builder.main()
    for suffix in ("", "-dark"):
        committed = (DIAGRAMS / f"{name}{suffix}.html").read_text(encoding="utf-8")
        generated = (tmp_path / f"{name}{suffix}.html").read_text(encoding="utf-8")
        assert committed == generated, (
            f"{name}{suffix}.html is stale: rerun build_diagrams.py"
        )
        png = (DIAGRAMS / f"{name}{suffix}.png").read_bytes()
        width, height = struct.unpack(">II", png[16:24])
        view_w, view_h = re.search(r'viewBox="0 0 (\d+) (\d+)"', committed).groups()
        assert (width, height) == (2 * int(view_w), 2 * int(view_h))

    recorded = {}
    for line in (DIAGRAMS / "exports.sha256").read_text(encoding="utf-8").splitlines():
        digest, png_name = line.split()
        recorded[png_name] = digest
    for suffix in ("", "-dark"):
        html = (DIAGRAMS / f"{name}{suffix}.html").read_bytes()
        assert recorded[f"{name}{suffix}.png"] == hashlib.sha256(html).hexdigest(), (
            f"{name}{suffix}.png was exported from another HTML: re-export, then "
            "run build_diagrams.py --record-exports"
        )


def test_site_diagrams_come_from_docs() -> None:
    imports = []
    for page_path in DIAGRAM_PAGES:
        page = page_path.read_text(encoding="utf-8")
        found = re.findall(r"from '([^']+\.png)'", page)
        assert found, f"{page_path.name} imports no diagram"
        for rel in found:
            target = (page_path.parent / rel).resolve()
            assert target.parent == DIAGRAMS, f"{rel} is not under docs/assets/diagrams"
            assert target.is_file()
        imports += found

    owners = {
        "lakehouse": ROOT / "docs" / "architecture" / "phase-2-lakehouse.md",
        "orchestration": ORCHESTRATION_DOC,
        "quality-gate": ORCHESTRATION_DOC,
    }
    for name, doc in owners.items():
        assert f"assets/diagrams/{name}.png" in doc.read_text(encoding="utf-8")
        assert any(f"/{name}.png" in rel for rel in imports)


def test_pipeline_schedules_match_orchestration_doc() -> None:
    doc = _table_rows(
        _section(ORCHESTRATION_DOC.read_text(encoding="utf-8"), "## Schedules"),
        "| DAG |",
    )
    page = _table_rows(PIPELINE.read_text(encoding="utf-8"), "| DAG |")
    assert [[_plain(c) for c in row[:4]] for row in page] == [
        [_plain(c) for c in row[:4]] for row in doc
    ]


def test_operations_ci_matches_workflow() -> None:
    workflow = yaml.safe_load(CI_WORKFLOW.read_text(encoding="utf-8"))
    jobs = workflow["jobs"]
    steps = [step for job in jobs.values() for step in job["steps"]]
    # The `changes` job's script is described in prose, not in the step table.
    expected = [
        (job_id, s["name"], s["run"].strip())
        for job_id, job in jobs.items()
        if job_id != "changes"
        for s in job["steps"]
        if "run" in s
    ]
    page = OPERATIONS.read_text(encoding="utf-8")
    shown = [
        (row[0].strip("`"), row[1], row[2].strip("`"))
        for row in _table_rows(page, "| Job | Step | Command |")
    ]
    assert shown == expected
    for job_id in jobs:
        assert f"`{job_id}`" in page, f"CI job {job_id} is not on the page"

    setup = next(s for s in steps if s.get("uses", "").startswith("astral-sh/setup-uv"))
    assert f"uv `{setup['with']['version']}`" in page
    assert f"Python {setup['with']['python-version']}" in page
    # PyYAML reads the bare key `on` as True (YAML 1.1).
    triggers = workflow.get("on", workflow.get(True))
    assert "pull_request" in triggers and "pull request" in page
    for branch in triggers["push"]["branches"]:
        assert f"`{branch}`" in page, f"CI push branch {branch} is not on the page"


DONE = {"Delivered", "Verified"}
STATUSES = {"Planned", "In progress", "Withdrawn"} | DONE
_MILESTONE = re.compile(r"#{2,3} (v\d+\.\d+\.\d+) ")
_ISSUE_ROW = re.compile(r"\| \[(ODP-\d+)\]\(")


def _roadmap_status() -> tuple[dict[str, str], dict[str, str]]:
    """Milestone and issue status from ROADMAP.md.

    A milestone under "## Delivered" is Delivered. An open milestone is
    Planned while every row is Planned, Delivered once every row is done, and
    In progress otherwise.
    """
    roadmap = (ROOT / "ROADMAP.md").read_text(encoding="utf-8")
    milestones: dict[str, str] = {}
    rows: dict[str, list[str]] = {}
    issues: dict[str, str] = {}
    current = None
    delivered = False
    for line in roadmap.splitlines():
        if line.startswith("## "):
            delivered = line.strip() == "## Delivered"
            current = None
        m = _MILESTONE.match(line)
        if m:
            current = m.group(1)
            rows[current] = []
            if delivered:
                milestones[current] = "Delivered"
            continue
        m = _ISSUE_ROW.match(line)
        if m:
            cells = line.strip().strip("|").split("|")
            assert len(cells) == 8, (
                f"ROADMAP.md row {m.group(1)} has {len(cells)} cells"
            )
            status = _plain(cells[7])
            assert status in STATUSES, f"ROADMAP.md {m.group(1)} status {status!r}"
            issues[m.group(1)] = status
            if current is not None:
                rows[current].append(status)
    for name, statuses in rows.items():
        if name in milestones:
            continue
        assert statuses, f"ROADMAP.md milestone {name} has no rows"
        if all(s == "Planned" for s in statuses):
            milestones[name] = "Planned"
        elif all(s in DONE for s in statuses):
            milestones[name] = "Delivered"
        else:
            milestones[name] = "In progress"
    return milestones, issues


@pytest.mark.parametrize(
    "page_path", (PIPELINE, OPERATIONS, REFERENCE), ids=lambda p: p.name
)
def test_planned_items_are_not_verified(page_path: Path) -> None:
    """A sentence that says planned names its milestone or issue, which is not done.

    The status comes from ROADMAP.md, so when a later issue delivers an item
    this test fails until that area's site update relabels the page.
    """
    milestones, issues = _roadmap_status()
    seen = 0
    lines = [
        line
        for line in page_path.read_text(encoding="utf-8").splitlines()
        if not line.startswith("#")
    ]
    sentences = [part for line in lines for part in re.split(r"(?<=[.;])\s+", line)]
    for line in sentences:
        if not re.search(r"\bplanned\b|not started", line, re.IGNORECASE):
            continue
        named = re.findall(r"\b(v\d+\.\d+\.\d+)\b", line)
        ids = re.findall(r"\b(ODP-\d+)\b", line)
        for low, high in re.findall(r"\bODP-(\d+) to ODP-(\d+)\b", line):
            span = (f"ODP-{n}" for n in range(int(low) + 1, int(high)))
            ids.extend(i for i in span if i in issues)
        assert named or ids, (
            f"{page_path.name}: planned line names no milestone or issue: {line}"
        )
        for milestone in named:
            assert milestones[milestone] not in DONE, (
                f"{page_path.name}: {milestone} is done but labeled planned"
            )
        for issue in ids:
            assert issues[issue] not in DONE, (
                f"{page_path.name}: {issue} is done but labeled planned"
            )
        seen += 1
    assert seen > 0


_LINK = re.compile(
    r"\]\((" + re.escape(REPO_URL) + r"(?:blob|tree)/main/([^)#\s]+)[^)]*)\)"
)
_NUMBER = re.compile(r"(?<![\w.\-/#])\d+(?:[._,:\-]\d+)*")


def _page_sections(text: str) -> list[str]:
    body = text.split("\n---\n", 1)[1] if text.startswith("---\n") else text
    body = "\n".join(
        line
        for line in body.splitlines()
        if not line.startswith(("import ", "export "))
    )
    return re.split(r"\n(?=## )", body)


@pytest.mark.parametrize("page_path", (PIPELINE, OPERATIONS), ids=lambda p: p.name)
def test_page_numbers_come_from_linked_docs(page_path: Path) -> None:
    """Each number in a section appears in a repo file linked from that section."""
    checked = 0
    for section in _page_sections(page_path.read_text(encoding="utf-8")):
        sources = ""
        for _url, rel in _LINK.findall(section):
            path = ROOT / rel
            if path.is_file():
                sources += path.read_text(encoding="utf-8")
        prose = _LINK.sub("]", section)
        prose = re.sub(r"Phases? \d+(?:\s*(?:–|to|and)\s*\d+)?", "", prose)
        prose = re.sub(r"<DiagramFigure[\s\S]*?/>", "", prose)
        heading = section.splitlines()[0]
        for number in _NUMBER.findall(prose):
            whole = rf"(?<![\d.]){re.escape(number)}(?![\d]|\.\d)"
            assert re.search(whole, sources), (
                f"{page_path.name} {heading!r}: {number} is not in a linked repo file"
            )
            checked += 1
    assert checked > 0


RESULTS_RUN = ROOT / "docs" / "architecture" / "odp-126-gold-run.md"
_SAMPLE_HEADER = "| Purchase year |"
_PERSONAL_COLUMN = re.compile(
    r"\bid\b|_id\b|name|e-?mail|review|state|month|city|zip|seller|customer",
    re.IGNORECASE,
)


def test_home_run_numbers_match_pipeline_results() -> None:
    """The Home summary of the latest run repeats the Pipeline Results numbers."""
    home = _section(HOME.read_text(encoding="utf-8"), "## Latest verified run")
    results = _section(PIPELINE.read_text(encoding="utf-8"), "## Results")
    numbers = _NUMBER.findall(_LINK.sub("]", home))
    assert len(numbers) >= 4, "Home names at least four run numbers"
    for number in numbers:
        whole = rf"(?<![\d.]){re.escape(number)}(?![\d]|\.\d)"
        assert re.search(whole, results), f"Home number {number} is not in Results"


def test_results_section_cites_the_run_doc() -> None:
    results = _section(PIPELINE.read_text(encoding="utf-8"), "## Results")
    linked = {rel for _url, rel in _LINK.findall(results)}
    assert RESULTS_RUN.relative_to(ROOT).as_posix() in linked


def test_results_sample_is_a_yearly_national_rollup() -> None:
    """The mart sample shows aggregates only: one row per year, no person columns."""
    results = _section(PIPELINE.read_text(encoding="utf-8"), "## Results")
    header = next(
        line for line in results.splitlines() if line.startswith(_SAMPLE_HEADER)
    )
    columns = [c.strip() for c in header.strip().strip("|").split("|")]
    for column in columns:
        assert not _PERSONAL_COLUMN.search(column), f"sample column {column!r}"
    rows = _table_rows(results, _SAMPLE_HEADER)
    assert rows, "the sample has rows"
    years = [row[0] for row in rows]
    assert all(re.fullmatch(r"20\d\d", y) for y in years), years
    assert len(set(years)) == len(years), "one row per year"
    for row in rows:
        delivered, on_time, late = (int(c.replace(",", "")) for c in row[1:4])
        assert on_time + late == delivered, f"{row[0]}: on time + late != delivered"
    assert _table_rows(RESULTS_RUN.read_text(encoding="utf-8"), _SAMPLE_HEADER) == rows

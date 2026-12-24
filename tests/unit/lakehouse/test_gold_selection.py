"""Gold refresh per source (ODP-147): marks, dbt selection, and completion."""

from __future__ import annotations

import json
import re
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
import yaml
from fake_s3 import FakeS3

from open_data_platform.contracts.load import load_contracts
from open_data_platform.lakehouse import medallion_build, refresh
from open_data_platform.lakehouse.medallion_build import MedallionBuildError
from open_data_platform.lakehouse.promotion_registry import (
    GOLD,
    GOLD_DATASET,
    SILVER,
    InMemoryPromotionRegistry,
    RegistryError,
)
from open_data_platform.lakehouse.silver.common import silver_table_name

REPO = Path(__file__).resolve().parents[3]
FIXTURE = REPO / "tests" / "fixtures" / "dbt_artifacts"
ENV = {"ODP_REPO": str(REPO), "ODP_DBT_ARTIFACTS_BUCKET": "odp-dbt-artifacts"}
OLIST_SYNTH = ("olist_synth_cdc", "orders")
STOREFRONT = ("demo_storefront", "clickstream")
DECLARED = frozenset(
    {
        "olist_synth_cdc__orders",
        "olist_synth_cdc__customers",
        "demo_storefront__clickstream",
    }
)
T0 = datetime(2026, 12, 10, 9, 0, tzinfo=UTC)


@pytest.fixture(autouse=True)
def _telemetry_checked(monkeypatch: pytest.MonkeyPatch) -> None:
    """dbt-build asks the state database about telemetry Silver (ODP-142)."""
    monkeypatch.setattr(medallion_build, "telemetry_checked", lambda _env: True)
    monkeypatch.setattr(medallion_build, "telemetry_mart_tables", lambda _env: "ready")


class _Dbt:
    def __init__(self, status: int = 0) -> None:
        self.status = status
        self.calls: list[list[str]] = []

    def __call__(self, command, env) -> int:
        del env
        self.calls.append(list(command))
        return self.status


@pytest.fixture
def static_missing(monkeypatch: pytest.MonkeyPatch) -> dict[str, bool]:
    state = {"missing": False}
    monkeypatch.setattr(
        medallion_build, "gold_static_missing", lambda _env: state["missing"]
    )
    return state


def _marked(*datasets: tuple[str, str]) -> InMemoryPromotionRegistry:
    """Gold pending for ``datasets`` through Silver completion, checks passed."""
    registry = InMemoryPromotionRegistry()
    for dataset in datasets:
        registry.complete(SILVER, dataset, None, run_label="s", mark_next=GOLD)
    for dataset, check in registry.open_checks(SILVER).items():
        registry.record_check(
            SILVER, dataset, check.marked_at, passed=True, run_label="s"
        )
    return registry


def _artifacts(work: Path) -> FakeS3:
    target = work / "dbt-target"
    target.mkdir(parents=True, exist_ok=True)
    for name in ("manifest.json", "semantic_manifest.json"):
        (target / name).write_bytes((FIXTURE / name).read_bytes())
    return FakeS3()


def _build(registry, work: Path, dbt: _Dbt, *, full_rebuild: bool = False) -> bool:
    return medallion_build.run_step(
        "dbt-build",
        work,
        ENV,
        dbt,
        full_rebuild=full_rebuild,
        registry=registry,
        artifact_client=_artifacts(work),
    )


def _selected(command: list[str]) -> list[str] | None:
    if "--select" not in command:
        return None
    start = command.index("--select") + 1
    return command[start : command.index("--exclude")]


# --- selector ---------------------------------------------------------------


def test_one_pending_dataset_selects_its_source_and_descendants() -> None:
    selection = refresh.gold_selection([OLIST_SYNTH], DECLARED)
    assert selection.select == ("source:silver.olist_synth_cdc__orders+",)
    assert selection.unread == ()


def test_several_sources_are_sorted_and_deduplicated() -> None:
    marks = [STOREFRONT, OLIST_SYNTH, ("olist_synth_cdc", "customers"), STOREFRONT]
    assert refresh.gold_selection(marks, DECLARED).select == (
        "source:silver.demo_storefront__clickstream+",
        "source:silver.olist_synth_cdc__customers+",
        "source:silver.olist_synth_cdc__orders+",
    )


def test_a_dataset_no_gold_model_reads_is_reported_not_selected() -> None:
    selection = refresh.gold_selection(
        [("bioguardia", "readings"), STOREFRONT], DECLARED
    )
    assert selection.select == ("source:silver.demo_storefront__clickstream+",)
    assert selection.unread == ("bioguardia__readings",)


def test_nothing_pending_selects_nothing() -> None:
    assert refresh.gold_selection([], DECLARED).select == ()


def test_full_rebuild_and_the_pre_odp_147_flag_build_every_model() -> None:
    assert (
        refresh.gold_selection([OLIST_SYNTH], DECLARED, full_rebuild=True).select
        is None
    )
    assert refresh.gold_selection([GOLD_DATASET, OLIST_SYNTH], DECLARED).select is None


# --- dbt command and dbt sources --------------------------------------------


def test_build_command_adds_the_selection_and_keeps_the_exclusions(
    tmp_path: Path,
) -> None:
    command = medallion_build.dbt_command(
        "build", tmp_path, ENV, ("source:silver.a__b+", "tag:gold_static")
    )
    assert _selected(command) == ["source:silver.a__b+", "tag:gold_static"]
    assert command[-4:] == [
        "--exclude",
        "tag:reconciliation",
        "test_type:unit",
        "tag:test_control",
    ]
    assert "--select" not in medallion_build.dbt_command("build", tmp_path, ENV)
    with pytest.raises(MedallionBuildError, match="empty"):
        medallion_build.dbt_command("build", tmp_path, ENV, ())
    with pytest.raises(MedallionBuildError, match="no selection"):
        medallion_build.dbt_command("reconcile", tmp_path, ENV, ("x",))


def test_every_dbt_silver_source_is_a_silver_contract_table() -> None:
    """A name that differs from ``silver_table_name`` would select nothing."""
    contracts = load_contracts()
    tables = {silver_table_name(c.source_id, c.dataset) for c in contracts}
    declared = medallion_build.dbt_silver_sources(ENV)
    assert declared, "no silver source declared"
    assert sorted(declared - tables) == []


def test_every_silver_source_a_model_reads_is_declared() -> None:
    used = {
        match
        for path in (REPO / "dbt" / "models").rglob("*.sql")
        for match in re.findall(
            r"source\('silver',\s*'([a-z0-9_]+)'\)", path.read_text(encoding="utf-8")
        )
    }
    assert used
    assert sorted(used - medallion_build.dbt_silver_sources(ENV)) == []


_MODELS = {path.stem: path for path in (REPO / "dbt" / "models").rglob("*.sql")}


def _silver_ancestors(model: str, seen: set[str] | None = None) -> set[str]:
    """Silver tables a model reaches through ``ref`` and ``source`` calls."""
    seen = set() if seen is None else seen
    if model in seen:
        return set()
    seen.add(model)
    text = _MODELS[model].read_text(encoding="utf-8")
    found = set(re.findall(r"source\('silver',\s*'([a-z0-9_]+)'\)", text))
    for parent in re.findall(r"ref\('([a-z0-9_]+)'\)", text):
        found |= _silver_ancestors(parent, seen)
    return found


def _filtered_datasets(text: str) -> set[str]:
    """``source.dataset`` names a quality-findings model reads from quarantine."""
    found = set(re.findall(r"'([a-z0-9_]+\.[a-z0-9_]+)'", text))
    for source, datasets in re.findall(
        r"source_id = '([a-z0-9_]+)'\s+and dataset in \(([^)]*)\)", text
    ):
        found |= {f"{source}.{d}" for d in re.findall(r"'([a-z0-9_]+)'", datasets)}
    return found


@pytest.mark.parametrize(
    "model", sorted(m for m in _MODELS if m.endswith("_quality_findings"))
)
def test_a_quality_findings_model_descends_from_every_dataset_it_reads(
    model: str,
) -> None:
    """Otherwise a refresh of that dataset alone leaves its findings stale."""
    text = _MODELS[model].read_text(encoding="utf-8")
    quarantine = text.split("source('gold_staging', 'quarantine_findings')", 1)[1]
    filtered = _filtered_datasets(quarantine.split("\n),", 1)[0])
    assert filtered, "no quarantine filter found"
    ancestors = {t.replace("__", ".", 1) for t in _silver_ancestors(model)}
    assert sorted(filtered - ancestors) == []


def test_only_gold_static_models_have_no_silver_parent() -> None:
    # A model with no Silver parent is reached only by tag:gold_static: in
    # gold_shared (folder tag), or tagged in its config and listed in
    # GOLD_STATIC_TABLES so dbt-build notices when its table is missing.
    project = yaml.safe_load((REPO / "dbt" / "dbt_project.yml").read_text())
    shared = project["models"]["open_data_platform"]["gold_shared"]
    assert shared["+tags"] == ["gold_static"]
    listed = {table for _, table in medallion_build.GOLD_STATIC_TABLES}
    outside = set()
    for path in (REPO / "dbt" / "models").rglob("*.sql"):
        text = path.read_text(encoding="utf-8")
        if "source('silver'" in text or "ref('" in text:
            continue
        if path.parent.name == "gold_shared":
            continue
        assert "tags=['gold_static']" in text, path.name
        outside.add(path.stem)
        assert (path.parent.name, path.stem) in medallion_build.GOLD_STATIC_TABLES
    assert outside == listed


def test_missing_dbt_sources_fail_instead_of_clearing_marks(tmp_path: Path) -> None:
    with pytest.raises(MedallionBuildError, match="cannot read the dbt silver sources"):
        medallion_build.dbt_silver_sources({"ODP_REPO": str(tmp_path)})


def test_gold_static_missing_asks_trino_for_gold_shared_tables(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    statements: list[str] = []

    def scalar(statement: str, _env) -> str:
        statements.append(statement)
        return answer

    monkeypatch.setattr(medallion_build, "trino_scalar", scalar)
    answer = "1"
    assert medallion_build.gold_static_missing(ENV)
    answer = "0"
    assert not medallion_build.gold_static_missing(ENV)
    statement = statements[0]
    assert "information_schema.tables" in statement
    assert "count_if(table_schema = 'gold_shared') = 0" in statement
    # Each gold_static model outside gold_shared (the ODP-140 time spines).
    for schema, table in medallion_build.GOLD_STATIC_TABLES:
        assert f"('{schema}', '{table}')" in statement
    assert f"< {len(medallion_build.GOLD_STATIC_TABLES)} " in statement


class _Response:
    def __init__(self, body: bytes) -> None:
        self.body = body

    def read(self) -> bytes:
        return self.body

    def __enter__(self) -> _Response:
        return self

    def __exit__(self, *exc: object) -> None:
        return None


@pytest.mark.parametrize(("value", "missing"), [(1, True), (0, False), (True, False)])
def test_gold_static_missing_reads_what_trino_scalar_returns(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, value: object, missing: bool
) -> None:
    # Through the real trino_scalar: a JSON integer renders as "1"/"0", and a
    # JSON boolean as "True", which must never read as missing.
    secret = tmp_path / "odp.password"
    secret.write_text("x\n", encoding="utf-8")
    body = json.dumps({"data": [[value]]}).encode("utf-8")
    real = medallion_build.trino_scalar

    def scalar(statement: str, env) -> str:
        return real(statement, env, opener=lambda _request, timeout: _Response(body))

    monkeypatch.setattr(medallion_build, "trino_scalar", scalar)
    env = {"ODP_TRINO_PASSWORD_FILE": str(secret)}
    assert medallion_build.gold_static_missing(env) is missing


# --- dbt-build step ---------------------------------------------------------


def test_dbt_build_builds_only_the_pending_sources(
    tmp_path: Path, static_missing: dict[str, bool]
) -> None:
    registry = _marked(OLIST_SYNTH)
    dbt = _Dbt()
    assert _build(registry, tmp_path / "r", dbt)
    assert _selected(dbt.calls[0]) == ["source:silver.olist_synth_cdc__orders+"]
    assert refresh.gold_marks(registry) == {}


def test_a_fresh_gold_shared_adds_the_static_models(
    tmp_path: Path, static_missing: dict[str, bool]
) -> None:
    static_missing["missing"] = True
    registry = _marked(STOREFRONT)
    dbt = _Dbt()
    assert _build(registry, tmp_path / "r", dbt)
    assert _selected(dbt.calls[0]) == [
        "source:silver.demo_storefront__clickstream+",
        "tag:gold_static",
    ]


def test_full_rebuild_builds_every_model_and_clears_every_mark(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def no_trino(_env) -> bool:
        raise AssertionError("a full build needs no gold_shared probe")

    monkeypatch.setattr(medallion_build, "gold_static_missing", no_trino)
    registry = _marked(OLIST_SYNTH, STOREFRONT)
    dbt = _Dbt()
    assert _build(registry, tmp_path / "r", dbt, full_rebuild=True)
    assert _selected(dbt.calls[0]) is None
    assert refresh.gold_marks(registry) == {}


def test_the_pre_odp_147_flag_with_new_marks_builds_all_and_clears_all(
    tmp_path: Path, static_missing: dict[str, bool]
) -> None:
    registry = _marked(OLIST_SYNTH)
    registry.pending_rows[(GOLD, *GOLD_DATASET)] = ("old", T0)
    dbt = _Dbt()
    assert _build(registry, tmp_path / "r", dbt)
    assert _selected(dbt.calls[0]) is None
    assert refresh.gold_marks(registry) == {}


def test_a_failed_build_clears_no_mark(
    tmp_path: Path, static_missing: dict[str, bool]
) -> None:
    registry = _marked(OLIST_SYNTH, STOREFRONT)
    before = refresh.gold_marks(registry)
    with pytest.raises(MedallionBuildError, match="exited with status 1"):
        _build(registry, tmp_path / "r", _Dbt(1))
    assert refresh.gold_marks(registry) == before


def test_a_mark_written_during_the_build_stays_pending(
    tmp_path: Path, static_missing: dict[str, bool]
) -> None:
    registry = _marked(OLIST_SYNTH, STOREFRONT)

    class _SilverDuringBuild(_Dbt):
        def __call__(self, command, env) -> int:
            # Silver rewrites the storefront table while dbt runs.
            registry.pending_rows[(GOLD, *STOREFRONT)] = (
                "late",
                T0 + timedelta(days=1),
            )
            return super().__call__(command, env)

    assert _build(registry, tmp_path / "r", _SilverDuringBuild())
    assert set(refresh.gold_marks(registry)) == {STOREFRONT}


def test_only_unread_datasets_pending_clears_them_without_dbt(
    tmp_path: Path,
    static_missing: dict[str, bool],
    capsys: pytest.CaptureFixture[str],
) -> None:
    registry = _marked(("bioguardia", "readings"))
    dbt = _Dbt()
    assert not _build(registry, tmp_path / "r", dbt)
    assert dbt.calls == []
    assert refresh.gold_marks(registry) == {}
    assert "no Gold model reads silver.bioguardia__readings" in capsys.readouterr().out


def test_a_trino_error_on_the_static_probe_keeps_the_marks(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def broken(_env) -> bool:
        raise MedallionBuildError("trino query failed: TIMEOUT")

    monkeypatch.setattr(medallion_build, "gold_static_missing", broken)
    registry = _marked(OLIST_SYNTH)
    dbt = _Dbt()
    with pytest.raises(MedallionBuildError, match="trino query failed"):
        _build(registry, tmp_path / "r", dbt)
    assert dbt.calls == []
    assert set(refresh.gold_marks(registry)) == {OLIST_SYNTH}


def test_stage_quarantine_still_skips_without_marks_and_is_gated(
    tmp_path: Path,
) -> None:
    registry = InMemoryPromotionRegistry()
    dbt = _Dbt()
    assert not medallion_build.run_step(
        "stage-quarantine", tmp_path, ENV, dbt, registry=registry
    )
    registry.complete(SILVER, OLIST_SYNTH, None, run_label="s", mark_next=GOLD)
    # The Silver check is still open: both Gold steps are blocked (P3-16).
    for step in ("stage-quarantine", "dbt-build"):
        with pytest.raises(MedallionBuildError, match="gold blocked"):
            medallion_build.run_step(step, tmp_path, ENV, dbt, registry=registry)
    assert dbt.calls == []


# --- the stream reconciliation's gate (ODP-142) --------------------------------


def test_an_unchecked_telemetry_run_tells_dbt_to_leave_r2_alone(
    tmp_path: Path,
    static_missing: dict[str, bool],
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.setattr(medallion_build, "telemetry_checked", lambda _env: False)
    registry = _marked(STOREFRONT)
    dbt = _Dbt()
    assert _build(registry, tmp_path / "r", dbt)
    command = dbt.calls[0]
    given = json.loads(command[command.index("--vars") + 1])
    assert given == {"bioguardia_stream_checked": False}
    # The batch marts build as always, and their marks clear.
    assert _selected(command) == ["source:silver.demo_storefront__clickstream+"]
    assert refresh.gold_marks(registry) == {}
    assert "R2" in capsys.readouterr().out


def test_a_checked_telemetry_run_passes_no_var(
    tmp_path: Path, static_missing: dict[str, bool]
) -> None:
    dbt = _Dbt()
    assert _build(_marked(STOREFRONT), tmp_path / "r", dbt)
    assert "--vars" not in dbt.calls[0]


def test_a_state_error_on_the_telemetry_gate_keeps_the_marks(
    tmp_path: Path,
    static_missing: dict[str, bool],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def broken(_env) -> bool:
        raise RegistryError("telemetry silver statement failed: OperationalError")

    monkeypatch.setattr(medallion_build, "telemetry_checked", broken)
    registry = _marked(STOREFRONT)
    dbt = _Dbt()
    with pytest.raises(MedallionBuildError, match="telemetry silver"):
        _build(registry, tmp_path / "r", dbt)
    assert dbt.calls == []
    assert set(refresh.gold_marks(registry)) == {STOREFRONT}


# --- the telemetry tables of the Gold marts (ODP-204) ---------------------------

TELEMETRY_MART_TABLES_STATE = medallion_build.telemetry_mart_tables


@pytest.mark.parametrize(
    ("found", "state"), [("3", "ready"), ("2", "partial"), ("0", "absent")]
)
def test_the_state_of_the_telemetry_tables_is_read_once_from_trino(
    monkeypatch: pytest.MonkeyPatch, found: str, state: str
) -> None:
    asked: list[str] = []

    def scalar(statement: str, _env) -> str:
        asked.append(statement)
        return found

    monkeypatch.setattr(medallion_build, "trino_scalar", scalar)
    assert TELEMETRY_MART_TABLES_STATE(ENV) == state
    assert len(asked) == 1
    for table in medallion_build.TELEMETRY_MART_TABLES:
        assert f"'{table}'" in asked[0]


@pytest.mark.parametrize("state", ["partial", "absent"])
def test_missing_telemetry_tables_reach_dbt_as_a_var(
    tmp_path: Path,
    static_missing: dict[str, bool],
    monkeypatch: pytest.MonkeyPatch,
    state: str,
) -> None:
    monkeypatch.setattr(medallion_build, "telemetry_mart_tables", lambda _env: state)
    dbt = _Dbt()
    assert _build(_marked(STOREFRONT), tmp_path / "r", dbt)
    command = dbt.calls[0]
    assert json.loads(command[command.index("--vars") + 1]) == {
        "bioguardia_telemetry_tables": state
    }


def test_a_trino_error_on_the_telemetry_tables_keeps_the_marks(
    tmp_path: Path,
    static_missing: dict[str, bool],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def broken(_env) -> str:
        raise MedallionBuildError("trino request failed: URLError")

    monkeypatch.setattr(medallion_build, "telemetry_mart_tables", broken)
    registry = _marked(STOREFRONT)
    dbt = _Dbt()
    with pytest.raises(MedallionBuildError, match="trino request failed"):
        _build(registry, tmp_path / "r", dbt)
    assert dbt.calls == []
    assert set(refresh.gold_marks(registry)) == {STOREFRONT}

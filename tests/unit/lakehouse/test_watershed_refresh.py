"""The hourly watershed refresh step, ``gold-watershed`` (ODP-205).

It may write its two marts and nothing else: no Gold mark, no published dbt
artifact, no other model. With an input that is not ready it must not start
dbt at all.
"""

from __future__ import annotations

import json
import re
from pathlib import Path

import pytest
from fake_s3 import FakeS3

from open_data_platform.lakehouse import medallion_build, refresh
from open_data_platform.lakehouse.medallion_build import MedallionBuildError
from open_data_platform.lakehouse.promotion_registry import (
    BRONZE,
    GOLD,
    SILVER,
    InMemoryPromotionRegistry,
    RegistryError,
)
from open_data_platform.lakehouse.run_log import DATASET_FAILED, DATASET_RAN

REPO = Path(__file__).resolve().parents[3]
MODELS = REPO / "dbt" / "models"
ENV = {"ODP_REPO": str(REPO), "ODP_DBT_ARTIFACTS_BUCKET": "odp-dbt-artifacts"}
STEP = "gold-watershed"
MARTS = ["mart_bioguardia_river_gauge_hours", "mart_bioguardia_soil_drought"]
OPS_DATASET = ("bioguardia_ops", "device_daily_counters")


class _Dbt:
    def __init__(self, status: int = 0, results: dict | None = None) -> None:
        self.status = status
        self.results = results
        self.calls: list[list[str]] = []

    def __call__(self, command, env) -> int:
        del env
        self.calls.append(list(command))
        if self.results is not None:
            target = Path(command[command.index("--target-path") + 1])
            target.mkdir(parents=True, exist_ok=True)
            (target / "run_results.json").write_text(
                json.dumps(self.results), encoding="utf-8"
            )
        return self.status


class _RunLog:
    def __init__(self) -> None:
        self.steps: list[str] = []
        self.datasets: list[tuple[str, str, str]] = []

    def record_step(self, run) -> None:
        self.steps.append(run.status)

    def record_datasets(self, run_label, runs) -> None:
        self.datasets += [(run_label, item.dataset, item.status) for item in runs]


@pytest.fixture(autouse=True)
def tables(monkeypatch: pytest.MonkeyPatch) -> dict[str, object]:
    """Inputs that are ready; a test changes one of them."""
    state: dict[str, object] = {"checked": True, "telemetry": "ready", "gold": "3"}
    monkeypatch.setattr(
        medallion_build, "telemetry_checked", lambda _env: state["checked"]
    )
    monkeypatch.setattr(
        medallion_build, "telemetry_mart_tables", lambda _env: state["telemetry"]
    )
    monkeypatch.setattr(
        medallion_build, "trino_scalar", lambda _statement, _env: state["gold"]
    )
    return state


def _registry(*, marked: bool = False, checked: bool = True):
    registry = InMemoryPromotionRegistry()
    if marked:
        registry.complete(SILVER, OPS_DATASET, None, run_label="s", mark_next=GOLD)
        if checked:
            for dataset, check in registry.open_checks(SILVER).items():
                registry.record_check(
                    SILVER, dataset, check.marked_at, passed=True, run_label="s"
                )
    return registry


def _refresh(registry, work: Path, dbt, **kwargs) -> bool:
    return medallion_build.run_step(STEP, work, ENV, dbt, registry=registry, **kwargs)


def test_it_builds_the_two_marts_and_their_tests_only(tmp_path: Path) -> None:
    dbt = _Dbt()
    assert _refresh(_registry(), tmp_path, dbt)
    assert len(dbt.calls) == 1
    command = dbt.calls[0]
    assert command[1] == "build"
    start = command.index("--select") + 1
    # Bare model names: no "+", so no parent and no child is built.
    assert command[start : command.index("--exclude")] == MARTS
    assert command[command.index("--exclude") + 1 :] == [
        "tag:reconciliation",
        "test_type:unit",
        "tag:test_control",
    ]
    assert "--full-refresh" not in command
    assert "--vars" not in command


def test_gold_marks_stay_and_no_artifact_is_published(tmp_path: Path) -> None:
    registry = _registry(marked=True)
    before = refresh.gold_marks(registry)
    assert set(before) == {OPS_DATASET}
    s3 = FakeS3()
    # What a real build leaves behind: publishing would find it.
    target = tmp_path / "dbt-target"
    target.mkdir()
    for artifact in (REPO / "tests" / "fixtures" / "dbt_artifacts").glob("*.json"):
        (target / artifact.name).write_bytes(artifact.read_bytes())
    dbt = _Dbt()
    assert _refresh(registry, tmp_path, dbt, artifact_client=s3)
    assert len(dbt.calls) == 1
    assert refresh.gold_marks(registry) == before
    assert s3.objects == {}


@pytest.mark.parametrize("layer", [BRONZE, SILVER])
@pytest.mark.parametrize("failed", [False, True])
def test_an_open_batch_check_skips_it(tmp_path: Path, layer: str, failed: bool) -> None:
    registry = _registry()
    registry.mark_check(layer, OPS_DATASET, run_label="s")
    if failed:
        check = registry.open_checks(layer)[OPS_DATASET]
        registry.record_check(
            layer, OPS_DATASET, check.marked_at, passed=False, run_label="s"
        )
    dbt, log = _Dbt(), _RunLog()
    assert not _refresh(registry, tmp_path, dbt, run_log=log)
    assert dbt.calls == []
    assert log.steps == ["skipped"]
    assert OPS_DATASET in registry.open_checks(layer)


@pytest.mark.parametrize(
    ("changed", "said"),
    [
        ({"checked": False}, "telemetry Silver run has not passed"),
        ({"telemetry": "partial"}, "telemetry Silver tables are partial"),
        ({"telemetry": "absent"}, "telemetry Silver tables are absent"),
        ({"gold": "0"}, "first Gold build"),
        ({"gold": "2"}, "first Gold build"),
    ],
)
def test_an_input_that_is_not_ready_skips_it(
    tmp_path: Path,
    tables: dict[str, object],
    capsys: pytest.CaptureFixture[str],
    changed: dict[str, object],
    said: str,
) -> None:
    tables.update(changed)
    registry = _registry(marked=True)
    before = refresh.gold_marks(registry)
    dbt, log = _Dbt(), _RunLog()
    assert not _refresh(registry, tmp_path, dbt, run_log=log)
    assert dbt.calls == []
    assert log.steps == ["skipped"]
    assert refresh.gold_marks(registry) == before
    assert said in capsys.readouterr().out


def test_the_first_build_probe_names_the_marts_and_the_calendar(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    asked: list[str] = []

    def scalar(statement: str, _env) -> str:
        asked.append(statement)
        return "3"

    monkeypatch.setattr(medallion_build, "trino_scalar", scalar)
    assert _refresh(_registry(), tmp_path, _Dbt())
    assert len(asked) == 1
    pairs = asked[0].partition("(table_schema, table_name) IN")[2]
    # The calendar the marts read, not the record of loaded days (ODP-201).
    assert set(re.findall(r"\('(\w+)', '(\w+)'\)", pairs)) == {
        ("bioguardia_watershed", MARTS[0]),
        ("bioguardia_watershed", MARTS[1]),
        ("gold_audit", "gold_bioguardia_export_days"),
    }


def test_a_state_error_fails_it_before_dbt(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def broken(_env) -> bool:
        raise RegistryError("telemetry silver statement failed: OperationalError")

    monkeypatch.setattr(medallion_build, "telemetry_checked", broken)
    dbt = _Dbt()
    with pytest.raises(MedallionBuildError, match="telemetry silver"):
        _refresh(_registry(), tmp_path, dbt)
    assert dbt.calls == []


def test_a_failed_dbt_build_fails_it(tmp_path: Path) -> None:
    registry = _registry(marked=True)
    before = refresh.gold_marks(registry)
    log = _RunLog()
    with pytest.raises(MedallionBuildError, match="gold-watershed.*status 1"):
        _refresh(registry, tmp_path, _Dbt(1), run_log=log)
    assert log.steps == ["failed"]
    assert refresh.gold_marks(registry) == before


@pytest.mark.parametrize("status", [0, 1])
def test_each_mart_is_recorded_in_the_run_log(tmp_path: Path, status: int) -> None:
    """dbt writes its results on a failure too, and the run log keeps them."""
    outcomes = ["success", "error" if status else "success"]
    results = {
        "results": [
            {
                "unique_id": f"model.odp.{mart}",
                "status": outcome,
                "relation_name": f'"iceberg"."bioguardia_watershed"."{mart}"',
            }
            for mart, outcome in zip(MARTS, outcomes, strict=True)
        ]
    }
    log = _RunLog()
    if status:
        with pytest.raises(MedallionBuildError, match="status 1"):
            _refresh(_registry(), tmp_path, _Dbt(1, results), run_log=log)
    else:
        assert _refresh(_registry(), tmp_path, _Dbt(0, results), run_log=log)
    assert log.datasets == [
        (tmp_path.name, MARTS[0], DATASET_RAN),
        (tmp_path.name, MARTS[1], DATASET_FAILED if status else DATASET_RAN),
    ]


def test_a_full_rebuild_is_refused(tmp_path: Path) -> None:
    """The flag means every table elsewhere; here it would do nothing."""
    dbt = _Dbt()
    with pytest.raises(MedallionBuildError, match="full-rebuild"):
        _refresh(_registry(), tmp_path, dbt, full_rebuild=True)
    assert dbt.calls == []


def test_the_selected_models_exist_and_replace_local_days() -> None:
    folder = MODELS / "bioguardia_watershed"
    for mart in MARTS:
        sql = (folder / f"{mart}.sql").read_text(encoding="utf-8")
        # A hook would write a table that is not the mart.
        assert "gold_local_days_config(" in sql
        assert "hook" not in sql
        assert "provisional_days=true" in sql

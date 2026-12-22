"""The BioGuardia Gold history loader (ODP-187): what it refuses and skips."""

from __future__ import annotations

import importlib.util
import json
import sys
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace

import pytest
import yaml

from open_data_platform.ingestion.bioguardia import FINANCE_SOURCE, OPS_SOURCE, landing
from open_data_platform.ingestion.paths import build_completion_marker_key
from open_data_platform.simulators.bioguardia import drop
from open_data_platform.simulators.bioguardia.catalog import CATALOGS
from open_data_platform.simulators.bioguardia.context import DayContext
from open_data_platform.simulators.bioguardia.world import WorldConfig, build_world

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "tests" / "unit" / "lakehouse"))
from fake_s3 import FakeS3  # noqa: E402

NOW = datetime(2026, 12, 23, tzinfo=UTC)
LANDING = "odp-landing"
RAW = "odp-raw"


@pytest.fixture(scope="module")
def history():
    name = "bioguardia_history"
    spec = importlib.util.spec_from_file_location(name, ROOT / "scripts" / f"{name}.py")
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module  # dataclasses look their module up
    try:
        spec.loader.exec_module(module)
        yield module
    finally:
        del sys.modules[name]


def _put_manifest(s3: FakeS3, day: date, **changes: object) -> None:
    manifest = {
        "source_id": OPS_SOURCE,
        "export_date": day.isoformat(),
        "seed": 7,
        "scale": 0.1,
        **changes,
    }
    key = f"{drop.drop_prefix(OPS_SOURCE, day, 1)}/{drop.MANIFEST}"
    s3.put_object(Bucket=LANDING, Key=key, Body=json.dumps(manifest).encode())


# --- The plan against the generator ---------------------------------------------


def test_planned_gaps_and_versions_are_the_generators(history) -> None:
    config = WorldConfig.from_env(history.IDENTITY)
    assert (config.seed, config.scale) == (history.SEED, history.SCALE)
    world = build_world(config)
    rejected = {}
    redelivered = set()
    for day in history.days():
        for source, specs in CATALOGS.items():
            ctx = DayContext(world, day, 1)
            files = [
                SimpleNamespace(spec=s, size=1000) for s in specs if s.present(ctx)
            ]
            defects = drop._file_defects(world, source, day, 1, files)
            if drop.versions_of(world, source, day) == [1, 2]:
                redelivered.add((source, day))
            if defects:
                rejected[(source, day)] = ", ".join(
                    f"{d['defect'].removesuffix('_file')} {d['table']}" for d in defects
                )
    assert rejected == history.REJECTED
    assert redelivered == history.REDELIVERED
    # A version 2 would fill the gap of a rejected version 1.
    assert not set(rejected) & redelivered


def test_chunks_cover_the_range_once_and_end_on_sundays(history) -> None:
    covered = [d for first, last in history.chunks() for d in history.days(first, last)]
    assert covered == history.days()
    assert all(last.isoweekday() == 7 for _, last in history.chunks())


# --- Another seed or scale is refused --------------------------------------------


@pytest.mark.parametrize(
    ("name", "value"),
    [("ODP_BIOGUARDIA_SEED", "8"), ("ODP_BIOGUARDIA_SCALE", "1")],
)
def test_settings_refuse_another_identity(history, name: str, value: str) -> None:
    with pytest.raises(history.HistoryError, match=name):
        history.settings({"HOME": "/home/someone", name: value})


def test_settings_replace_the_checkouts_own(history) -> None:
    env = history.settings(
        {"HOME": "/home/someone", "COMPOSE_PROJECT_NAME": "worktree", "MINE": "kept"}
    )
    # .env.example says scale 1; the pin comes after it.
    assert env["ODP_BIOGUARDIA_SCALE"] == "0.1"
    assert env["COMPOSE_PROJECT_NAME"] == "odp-bioguardia-history"
    assert env["COMPOSE_ENV_FILES"] == ".env.example"
    assert env["MINE"] == "kept"


@pytest.mark.parametrize("changes", [{"seed": 8}, {"scale": 1.0}, {"scale": None}])
def test_a_foreign_manifest_is_refused(history, changes: dict) -> None:
    s3 = FakeS3()
    _put_manifest(s3, date(2026, 11, 3))
    assert history.check_manifests(s3, LANDING) == 1
    _put_manifest(s3, date(2026, 11, 4), **changes)
    with pytest.raises(history.HistoryError, match="refusing this bucket"):
        history.check_manifests(s3, LANDING)


def test_a_manifest_outside_the_range_is_refused(history) -> None:
    s3 = FakeS3()
    _put_manifest(s3, date(2026, 12, 21))
    with pytest.raises(history.HistoryError, match="outside the range"):
        history.check_manifests(s3, LANDING)


def test_the_compose_override_pins_the_generator_and_every_volume(history) -> None:
    base, override = (
        yaml.safe_load((ROOT / name).read_text(encoding="utf-8"))
        for name in history.COMPOSE_FILES
    )
    pinned = override["services"]["bioguardia-ops-export"]["environment"]
    assert pinned == history.IDENTITY
    # A volume missing here would land on Docker's data root, on `/`.
    assert set(override["volumes"]) == set(base["volumes"])
    for name, volume in override["volumes"].items():
        assert volume["driver_opts"] == {
            "type": "none",
            "o": "bind",
            "device": f"${{ODP_HISTORY_ROOT:?}}/volumes/{name}",
        }


# --- Landing ---------------------------------------------------------------------


class Lander:
    """Stands in for ``landing.land``: rejects some drops, marks the others."""

    def __init__(self, s3: FakeS3, rejects: set[tuple[str, date]]) -> None:
        self.s3 = s3
        self.rejects = rejects
        self.calls: list[tuple[str, date, int]] = []

    def __call__(self, client: FakeS3, **kwargs) -> None:
        source, day = kwargs["source_id"], kwargs["export_date"]
        assert kwargs["lookback_days"] == 0
        self.calls.append((source, day, kwargs["version"]))
        if (source, day) in self.rejects:
            raise landing.DropRejected(f"{source} {day}: file is short")
        key = build_completion_marker_key(
            source_id=source,
            dataset="export_manifest",
            execution_id=landing.execution_id_of(day, kwargs["version"]),
            ingestion_date=day,
        )
        self.s3.put_object(Bucket=RAW, Key=key, Body=b"{}")


@pytest.fixture
def env(tmp_path: Path) -> dict[str, str]:
    return {
        "ODP_LANDING_BUCKET": LANDING,
        "ODP_RAW_BUCKET": RAW,
        "ODP_BIOGUARDIA_WORK_DIR": str(tmp_path),
    }


def _land(history, s3: FakeS3, env: dict, lander: Lander) -> list[str]:
    return history.land_days(s3, env, history.FIRST, history.LAST, now=NOW, land=lander)


def test_landing_keeps_the_planned_gaps_and_resumes(history, env) -> None:
    s3 = FakeS3()
    lander = Lander(s3, set(history.REJECTED))
    landed = _land(history, s3, env, lander)
    # 50 dates, two sources, one version 2, five rejections.
    assert len(landed) == 50 * 2 + 1 - 5
    assert history.missing_drops(s3, RAW) == []
    again = Lander(s3, set(history.REJECTED))
    assert _land(history, s3, env, again) == []
    # Only the gaps are tried again; no landed drop is rewritten.
    assert {(s, d) for s, d, _ in again.calls} == set(history.REJECTED)


def test_an_unplanned_rejection_stops_the_load(history, env) -> None:
    s3 = FakeS3()
    extra = (FINANCE_SOURCE, date(2026, 11, 5))
    with pytest.raises(history.HistoryError, match="unplanned rejection"):
        _land(history, s3, env, Lander(s3, {*history.REJECTED, extra}))


def test_a_landed_planned_gap_stops_the_load(history, env) -> None:
    s3 = FakeS3()
    with pytest.raises(history.HistoryError, match="should reject it"):
        _land(history, s3, env, Lander(s3, set()))


# --- Volumes and the seal --------------------------------------------------------


def test_the_root_disk_is_refused(history, tmp_path, monkeypatch) -> None:
    monkeypatch.setattr(history, "on_root_disk", lambda path: True)
    with pytest.raises(history.HistoryError, match="disk of /"):
        history.prepare_root(tmp_path / "history", ["a"])
    assert not (tmp_path / "history").exists()


def test_on_root_disk_reads_the_nearest_parent(history) -> None:
    assert history.on_root_disk(Path("/no-such-folder/deeper"))


def test_foreign_volume_data_is_refused(history, tmp_path, monkeypatch) -> None:
    monkeypatch.setattr(history, "on_root_disk", lambda path: False)
    (tmp_path / "volumes" / "a" / "data").mkdir(parents=True)
    with pytest.raises(history.HistoryError, match="without a state.json"):
        history.prepare_root(tmp_path, ["a"])


def test_prepared_volumes_are_accepted_again(history, tmp_path, monkeypatch) -> None:
    monkeypatch.setattr(history, "on_root_disk", lambda path: False)
    history.prepare_root(tmp_path, ["a"])
    (tmp_path / "volumes" / "a" / "data").mkdir()
    state = history.prepare_root(tmp_path, ["a"])
    assert state.data["chunks"] == []


def test_a_sealed_history_starts_no_command(history, tmp_path, monkeypatch) -> None:
    state = history.State(tmp_path)
    state.data = {"chunks": [], "sealed_at": "2026-12-23T00:00:00+00:00"}
    monkeypatch.setattr(history.subprocess, "run", lambda *a, **k: pytest.fail("ran"))
    with pytest.raises(history.HistoryError, match="sealed"):
        history.load(history.History({"ODP_HISTORY_ROOT": str(tmp_path)}, state))


# --- The published build ---------------------------------------------------------


def test_a_commit_after_the_publish_is_found(history) -> None:
    published = datetime(2026, 12, 23, 12, tzinfo=UTC)
    commits = {
        "early": published - timedelta(seconds=1),
        "rebuilt": published + timedelta(minutes=2),
    }

    def query(statement: str) -> str:
        name = statement.split('"')[1].removesuffix("$snapshots")
        return commits[name].isoformat().replace("+00:00", "Z")

    tables = ["bioguardia_shared.early", "bioguardia_shared.rebuilt"]
    assert history.unpublished_tables(query, tables, published) == [tables[1]]

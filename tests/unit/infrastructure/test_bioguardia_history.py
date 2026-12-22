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
END = date(2026, 12, 20)
# An end that is not the earliest one, so a step that ignores state.json fails.
LATER = date(2027, 1, 3)
LANDING = "odp-landing"
RAW = "odp-raw"


@pytest.fixture(scope="module")
def history():
    yield from _script("bioguardia_history")


@pytest.fixture(scope="module")
def compare():
    yield from _script("odp_101_planted_compare")


def _script(name: str):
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
    for day in history.days(history.FIRST, history.PLANNED_TO):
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


@pytest.mark.parametrize("end", [END, date(2027, 1, 3), date(2027, 1, 31)])
def test_chunks_cover_the_range_once_and_end_on_sundays(history, end: date) -> None:
    chunks = history.chunks(end)
    covered = [d for first, last in chunks for d in history.days(first, last)]
    assert covered == history.days(history.FIRST, end)
    assert all(last.isoweekday() == 7 for _, last in chunks)


@pytest.mark.parametrize(
    ("now", "end"),
    [
        # Finance is released at 06:00 BRT (09:00 UTC) on the Monday.
        ("2026-12-21T09:00:00", date(2026, 12, 20)),
        ("2026-12-28T08:59:59", date(2026, 12, 20)),
        ("2026-12-28T09:00:00", date(2026, 12, 27)),
        ("2027-01-03T23:00:00", date(2026, 12, 27)),
        ("2027-02-07T12:00:00", date(2027, 1, 31)),
    ],
)
def test_the_end_is_the_last_released_sunday(history, now: str, end: date) -> None:
    instant = datetime.fromisoformat(now).replace(tzinfo=UTC)
    assert history.last_released_sunday(instant) == end


@pytest.mark.parametrize(
    ("now", "message"),
    [
        ("2026-12-21T08:59:59", "not all released"),
        ("2027-02-08T09:00:00", "extend REJECTED"),
    ],
)
def test_no_end_outside_the_known_plan(history, now: str, message: str) -> None:
    instant = datetime.fromisoformat(now).replace(tzinfo=UTC)
    with pytest.raises(history.HistoryError, match=message):
        history.last_released_sunday(instant)


def test_a_resumed_load_keeps_its_end(history, tmp_path) -> None:
    state = history.State(tmp_path)
    with pytest.raises(history.HistoryError, match="no end date yet"):
        _ = state.end
    state.fix_end(NOW)
    resumed = history.State(tmp_path)
    resumed.fix_end(NOW + timedelta(days=14))
    assert resumed.end == END


def test_load_uses_the_fixed_end_throughout(history, tmp_path, monkeypatch) -> None:
    """A resumed load generates and builds the saved range, whatever the clock."""
    state = history.State(tmp_path)
    state.data = {"chunks": [], "end": LATER.isoformat()}
    monkeypatch.setattr(
        history, "last_released_sunday", lambda now: pytest.fail("recomputed")
    )
    env = {
        "ODP_HISTORY_ROOT": str(tmp_path),
        **{f"ODP_{n}_BUCKET": n for n in ("LANDING", "EVALUATION", "RAW", "WAREHOUSE")},
    }
    item = history.History(env, state)
    commands, landed, builds = [], [], []
    monkeypatch.setattr(history, "require_space", lambda *a: None)
    monkeypatch.setattr(history, "verify", lambda h: None)
    monkeypatch.setattr(
        history, "land_chunk", lambda env, first, last: landed.append(last) or []
    )
    monkeypatch.setattr(
        "open_data_platform.object_storage.ensure_bucket", lambda *a: None
    )
    s3 = FakeS3()
    _put_manifest(s3, LATER)  # inside the saved range, so not refused
    monkeypatch.setattr(item, "client", lambda: s3)
    monkeypatch.setattr(item, "warm_ivy", lambda: None)
    monkeypatch.setattr(item, "run", lambda n, c: commands.append(list(c)) or 0.0)
    monkeypatch.setattr(item, "medallion", lambda s, label: builds.append((s, label)))
    history.load(item)
    generate = next(c for c in commands if "generate" in c)
    assert generate[-1] == "2027-01-03"
    assert landed[-1] == LATER
    assert len(landed) == 9
    assert builds[-1] == ("dbt-build", "bioguardia-history-20270103")
    assert history.State(tmp_path).sealed


def test_status_shows_the_saved_range_and_its_gaps(history, tmp_path, capsys) -> None:
    item = history.History({"ODP_HISTORY_ROOT": str(tmp_path)}, history.State(tmp_path))
    history.status(item)
    assert "before it fixed the end date" in capsys.readouterr().out
    item.state.data = {"chunks": ["one"], "end": LATER.isoformat()}
    history.status(item)
    out = capsys.readouterr().out
    assert "range 2026-11-01 to 2027-01-03" in out
    assert "chunks loaded: 1 of 9" in out
    assert "gap: bioguardia_ops 2026-12-22 (truncated planting_lots)" in out
    assert "2027-01-09" not in out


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
        {
            "HOME": "/home/someone",
            "COMPOSE_PROJECT_NAME": "worktree",
            "ODP_101_R3_PLANTED": "0",
            "MINE": "kept",
        }
    )
    assert env["ODP_101_R3_PLANTED"] == "1"
    # .env.example says scale 1; the pin comes after it.
    assert env["ODP_BIOGUARDIA_SCALE"] == "0.1"
    assert env["COMPOSE_PROJECT_NAME"] == "odp-bioguardia-history"
    assert env["COMPOSE_ENV_FILES"] == ".env.example"
    assert env["MINE"] == "kept"


@pytest.mark.parametrize("changes", [{"seed": 8}, {"scale": 1.0}, {"scale": None}])
def test_a_foreign_manifest_is_refused(history, changes: dict) -> None:
    s3 = FakeS3()
    _put_manifest(s3, date(2026, 11, 3))
    assert history.check_manifests(s3, LANDING, END) == 1
    _put_manifest(s3, date(2026, 11, 4), **changes)
    with pytest.raises(history.HistoryError, match="refusing this bucket"):
        history.check_manifests(s3, LANDING, END)


def test_a_manifest_outside_the_range_is_refused(history) -> None:
    s3 = FakeS3()
    _put_manifest(s3, date(2026, 12, 21))
    with pytest.raises(history.HistoryError, match="outside the range"):
        history.check_manifests(s3, LANDING, END)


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
    return history.land_days(s3, env, history.FIRST, END, now=NOW, land=lander)


def test_landing_keeps_the_planned_gaps_and_resumes(history, env) -> None:
    s3 = FakeS3()
    lander = Lander(s3, set(history.rejected_to(END)))
    landed = _land(history, s3, env, lander)
    # 50 dates, two sources, one version 2, five rejections.
    assert len(landed) == 50 * 2 + 1 - 5
    assert history.missing_drops(s3, RAW, END) == []
    again = Lander(s3, set(history.rejected_to(END)))
    assert _land(history, s3, env, again) == []
    # Only the gaps are tried again; no landed drop is rewritten.
    assert {(s, d) for s, d, _ in again.calls} == set(history.rejected_to(END))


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


# --- verify ----------------------------------------------------------------------


@pytest.mark.parametrize(
    ("end", "drops", "after_last_landed"),
    [
        (END, 96, {(OPS_SOURCE, "2026-12-20")}),
        (date(2026, 12, 27), 109, set()),
        (date(2027, 1, 31), 175, set()),
    ],
)
def test_the_planted_compare_accepts_exactly_the_planned_gaps(
    history, compare, end: date, drops: int, after_last_landed: set
) -> None:
    executions = [e.split(" ") for e in history.planned_executions(end)]
    assert len(executions) == drops
    landed = {(source, e.rpartition("-v")[0]) for source, e in executions}
    rejected = {(source, day.isoformat()) for source, day in history.rejected_to(end)}
    last = {s: max(d for x, d in landed if x == s) for s in history.SOURCES}
    # What mart_bioguardia_export_days shows: gaps up to each last landed date.
    shown = {(s, d) for s, d in rejected if d < last[s]}
    assert rejected - shown == after_last_landed
    assert not any(compare.is_missing_gap(s, d, landed, shown) for s, d in rejected)
    # Without the gap rows, every one inside the range is reported.
    missing = {
        (s, d) for s, d in rejected if compare.is_missing_gap(s, d, landed, set())
    }
    assert missing == shown


class Trino:
    """Answers verify's queries for a complete, published history."""

    def __init__(self, history) -> None:
        self.answers = {
            history.ACTIVITY: "38,5",
            history.R1_EXECUTIONS: ",".join(history.planned_executions(LATER)),
            history.R1_CONTROL: "900,0",
            history.R1_LINEAGE: "800,0",
        }
        self.commit = "2026-12-23T11:59:00Z"
        self.readable = "bioguardia_shared.a"

    def __call__(self, statement: str) -> str:
        if statement in self.answers:
            return self.answers[statement]
        if "$snapshots" in statement:
            return self.commit
        if "iceberg_readonly.information_schema" in statement:
            return self.readable
        if "information_schema" in statement:
            return "bioguardia_shared.a"
        assert statement.startswith("SELECT count(*) FROM iceberg_readonly.")
        return "1"


@pytest.fixture
def loaded(history, tmp_path, monkeypatch):
    """A history whose stack answers every check well."""
    s3 = FakeS3()
    _put_run_json(s3, history.run_label(LATER))
    trino = Trino(history)
    monkeypatch.setattr(history, "trino_as", lambda env, user: trino)
    manifests, missing = {LATER: 129}, {LATER: []}
    monkeypatch.setattr(history, "check_manifests", lambda c, b, end: manifests[end])
    monkeypatch.setattr(history, "missing_drops", lambda c, b, end: missing[end])
    monkeypatch.setattr(history, "gold_models", lambda: ["bioguardia_shared.a"])
    saved = history.State(tmp_path)
    saved.data["end"] = LATER.isoformat()
    saved.save()
    item = history.History(
        {
            "ODP_HISTORY_ROOT": str(tmp_path),
            "ODP_LANDING_BUCKET": LANDING,
            "ODP_RAW_BUCKET": RAW,
            "ODP_DBT_ARTIFACTS_BUCKET": "artifacts",
        },
        history.State(tmp_path),
    )
    monkeypatch.setattr(item, "client", lambda: s3)
    monkeypatch.setattr(item, "run", lambda *a: 0.0)
    monkeypatch.setattr(item, "disk_use", lambda names: {})
    return SimpleNamespace(history=item, trino=trino, s3=s3)


def _put_run_json(s3: FakeS3, label: str) -> None:
    body = {
        "run_label": label,
        "invocation_id": "abc",
        "published_at": "2026-12-23T12:00:00Z",
    }
    s3.put_object(
        Bucket="artifacts", Key="latest/run.json", Body=json.dumps(body).encode()
    )


def test_verify_records_the_published_build(history, loaded) -> None:
    history.verify(loaded.history)
    result = loaded.history.state.data["result"]
    assert result["run_label"] == "bioguardia-history-20270103"
    assert (result["reserves_with_activity"], result["states_with_activity"]) == (38, 5)


def test_verify_fails_on_each_broken_fact(history, loaded, monkeypatch) -> None:
    def fails(name: str) -> None:
        with pytest.raises(history.HistoryError, match=name):
            history.verify(loaded.history)
        assert "result" not in loaded.history.state.data

    trino = loaded.trino
    good = dict(trino.answers)
    for statement, answer, name in (
        (history.ACTIVITY, "1,1", "activity"),
        (history.R1_EXECUTIONS, good[history.R1_EXECUTIONS][:-60], "every landed drop"),
        (history.R1_CONTROL, "900,1", "R1 control"),
        (history.R1_LINEAGE, "0,0", "R1 lineage"),
    ):
        trino.answers = {**good, statement: answer}
        fails(name)
    trino.answers = good
    trino.commit = "2026-12-23T12:02:00Z"
    fails("published build")
    trino.commit = "2026-12-23T11:59:00Z"
    trino.readable = ""
    fails("governed-metrics-mcp")
    trino.readable = "bioguardia_shared.a"
    _put_run_json(loaded.s3, "make-20261224T000000Z")
    fails("published build")
    _put_run_json(loaded.s3, history.run_label(LATER))
    # A telemetry model with no Silver input: dbt-build skips it silently.
    models = ["bioguardia_shared.a", "bioguardia_telemetry.b"]
    with monkeypatch.context() as patch:
        patch.setattr(history, "gold_models", lambda: models)
        fails("every BioGuardia model is built")

    def failing_run(name: str, command: object) -> float:
        raise history.HistoryError(f"{name} failed")

    monkeypatch.setattr(loaded.history, "run", failing_run)
    fails("dbt-reconciliation, dbt-unit, planted-compare")


# --- The published build ---------------------------------------------------------


def test_gold_models_are_tables_named_by_folder_and_file(history) -> None:
    """The assumption behind the check that every model is built."""
    models = history.gold_models()
    assert "bioguardia_shared.dim_bioguardia_zones" in models
    project = yaml.safe_load((ROOT / "dbt/dbt_project.yml").read_text(encoding="utf-8"))
    config = project["models"]["open_data_platform"]
    assert config["+materialized"] == "table"
    for schema in {model.partition(".")[0] for model in models}:
        assert config[schema]["+schema"] == schema
        assert "+materialized" not in config[schema]
        assert (ROOT / "dbt/tests/reconciliation" / schema).is_dir()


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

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


@pytest.fixture
def loading(history, tmp_path, monkeypatch):
    """A load whose range is saved, on a stack that records every step.

    ``events`` holds them in order: a command by its log name, a chunk's
    landing, and a refresh step with its run label.
    """
    state = history.State(tmp_path)
    state.data = {"chunks": [], "end": LATER.isoformat()}
    monkeypatch.setattr(
        history, "last_released_sunday", lambda now: pytest.fail("recomputed")
    )
    monkeypatch.setattr(history, "missing_blockers", list)
    monkeypatch.setattr(
        history, "utc_now", lambda: datetime(2027, 1, 5, 0, 0, 1, tzinfo=UTC)
    )
    monkeypatch.setattr(history.time, "sleep", lambda s: pytest.fail("slept"))
    env = {
        "ODP_HISTORY_ROOT": str(tmp_path),
        **{f"ODP_{n}_BUCKET": n for n in ("LANDING", "EVALUATION", "RAW", "WAREHOUSE")},
    }
    item = history.History(env, state)
    commands, landed, events = {}, [], []

    def run(name: str, command: list) -> float:
        events.append(name)
        commands[name] = [str(part) for part in command]
        return 0.0

    def land(env, first: date, last: date) -> list[str]:
        landed.append(last)
        return []

    monkeypatch.setattr(history, "require_space", lambda *a: None)
    monkeypatch.setattr(history, "verify", lambda h: events.append("verify"))
    monkeypatch.setattr(history, "land_chunk", land)
    monkeypatch.setattr(
        "open_data_platform.object_storage.ensure_bucket", lambda *a: None
    )
    s3 = FakeS3()
    _put_manifest(s3, LATER)  # inside the saved range, so not refused
    monkeypatch.setattr(item, "client", lambda: s3)
    monkeypatch.setattr(item, "warm_ivy", lambda: None)
    monkeypatch.setattr(item, "run", run)
    monkeypatch.setattr(item, "medallion", lambda s, label: events.append((s, label)))
    return SimpleNamespace(
        item=item, commands=commands, landed=landed, events=events, path=tmp_path
    )


LAST_LABEL = "bioguardia-history-20270103"


def test_load_uses_the_fixed_end_throughout(history, loading) -> None:
    """A resumed load generates and builds the saved range, whatever the clock."""
    history.load(loading.item)
    assert loading.commands["generate"][-1] == "2027-01-03"
    assert loading.landed[-1] == LATER
    assert len(loading.landed) == 9
    builds = [e for e in loading.events if isinstance(e, tuple)]
    assert builds[-1] == ("dbt-build", LAST_LABEL)
    assert history.State(loading.path).sealed


def test_telemetry_runs_once_before_the_published_build(history, loading) -> None:
    history.load(loading.item)
    events = loading.events
    assert events.count("telemetry") == 1
    at = events.index("telemetry")
    assert events[at - 1] == ("stage-quarantine", LAST_LABEL)
    assert events[at + 1 : at + 3] == ["stop-kafka", ("dbt-build", LAST_LABEL)]
    # Nothing writes a table after the published build.
    assert events[at + 3 :] == ["up-trino", "verify"]
    # One UTC day more on each side of 1 November to 3 January.
    assert loading.commands["telemetry"] == [
        "scripts/telemetry_backfill.sh",
        "2026-10-31",
        "2027-01-04",
        "bioguardia-history-telemetry",
    ]


def test_a_resumed_load_does_not_repeat_the_telemetry(history, loading) -> None:
    """The published build failed after the backfill had finished."""
    state = loading.item.state
    earlier = [history.run_label(last) for _, last in history.chunks(LATER)[:-1]]
    state.data |= {"generated": True, "chunks": earlier, "telemetry_to": "2027-01-04"}
    history.load(loading.item)
    assert "telemetry" not in loading.events
    assert loading.events[-3] == ("dbt-build", LAST_LABEL)


def test_a_resumed_backfill_meets_no_other_kafka_command(history, loading) -> None:
    """Another start of Kafka's services deletes days Bronze has not read."""
    state = loading.item.state
    earlier = [history.run_label(last) for _, last in history.chunks(LATER)[:-1]]
    state.data |= {"generated": True, "chunks": earlier}

    def failing(name: str, command: list) -> float:
        if name == "telemetry":
            raise history.HistoryError("telemetry failed")
        return run(name, command)

    run = loading.item.run
    loading.item.run = failing
    with pytest.raises(history.HistoryError, match="telemetry failed"):
        history.load(loading.item)
    loading.item.run = run
    history.load(loading.item)
    before = loading.events[: loading.events.index("telemetry")]
    commands = [loading.commands[e] for e in before if isinstance(e, str)]
    assert commands
    assert not any("streaming" in c or "kafka" in c for c in commands)


def test_the_volumes_are_probed_before_anything_is_generated(history, loading) -> None:
    history.load(loading.item)
    events = loading.events
    probes = ["probe-kafka", "stop-kafka", "probe-telemetry-state", "generate"]
    at = events.index("probe-kafka")
    assert events[at : at + 4] == probes
    assert events.count("probe-kafka") == 1


def test_the_backfill_waits_for_its_last_day_to_end(history, monkeypatch) -> None:
    clock = [datetime(2027, 1, 4, 23, 45, tzinfo=UTC)]
    slept = []

    def sleep(seconds: float) -> None:
        slept.append(seconds)
        clock[0] += timedelta(seconds=seconds)

    monkeypatch.setattr(history, "utc_now", lambda: clock[0])
    monkeypatch.setattr(history.time, "sleep", sleep)
    history.wait_until_over(date(2027, 1, 4))
    assert clock[0] == datetime(2027, 1, 5, tzinfo=UTC)
    assert slept == [600, 300]


def test_load_needs_every_blocker_in_the_checkout(
    history, loading, tmp_path, monkeypatch
) -> None:
    monkeypatch.undo()
    repo = tmp_path / "repo"
    for path in list(history.BLOCKERS.values())[:-1]:
        (repo / path).mkdir(parents=True)
    assert history.missing_blockers(repo) == ["ODP-102"]
    monkeypatch.setattr(history, "missing_blockers", lambda: ["ODP-102"])
    monkeypatch.setattr(loading.item, "run", lambda *a: pytest.fail("ran"))
    with pytest.raises(history.HistoryError, match="lacks ODP-102"):
        history.load(loading.item)


def test_load_needs_a_day_check_for_each_telemetry_mart(
    history, loading, monkeypatch
) -> None:
    models = ["bioguardia_shared.mart_a", "bioguardia_watershed.fct_b"]
    unchecked = ["bioguardia_watershed.mart_b", "bioguardia_wildfire.mart_c"]
    monkeypatch.setattr(history, "gold_models", lambda: models + unchecked)
    with pytest.raises(history.HistoryError, match=", ".join(unchecked)):
        history.load(loading.item)
    assert loading.events == []
    monkeypatch.setattr(history, "MART_DAYS", dict.fromkeys(unchecked, "local_date"))
    history.load(loading.item)
    assert loading.events[-1] == "verify"


def test_a_resumed_backfill_does_not_ask_for_its_space_again(
    history, loading, monkeypatch
) -> None:
    asked = []
    monkeypatch.setattr(history, "require_space", lambda root, n: asked.append(n))
    monkeypatch.setattr(loading.item, "stop_kafka", lambda: None)
    run = loading.item.run

    def failing(name: str, command: list) -> float:
        raise history.HistoryError("telemetry failed")

    loading.item.run = failing
    with pytest.raises(history.HistoryError, match="telemetry failed"):
        loading.item.telemetry()
    loading.item.run = run
    # A new process reads what the stopped one saved.
    loading.item.state = history.State(loading.path)
    loading.item.telemetry()
    assert asked == [history.MIN_FREE_TELEMETRY, history.MIN_FREE_PIECE]


def test_each_telemetry_mart_is_listed_with_a_column_it_has(history) -> None:
    models = history.gold_models()
    assert history.marts_without_a_day_check(models) == []
    assert set(history.MART_DAYS) <= set(models)
    for model in history.MART_DAYS:
        schema, _, name = model.partition(".")
        path = ROOT / "dbt" / "models" / schema / "schema.yml"
        described = yaml.safe_load(path.read_text(encoding="utf-8"))["models"]
        columns = next(m["columns"] for m in described if m["name"] == name)
        column = history.MART_DAYS[model]
        assert column is None or column in {c["name"] for c in columns}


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
    [
        ("ODP_BIOGUARDIA_SEED", "8"),
        ("ODP_BIOGUARDIA_SCALE", "1"),
        ("ODP_TELEMETRY_RATE_SCALE", "0.5"),
    ],
)
def test_settings_refuse_another_identity(history, name: str, value: str) -> None:
    with pytest.raises(history.HistoryError, match=name):
        history.settings({"HOME": "/home/someone", name: value})


def test_only_the_spark_memory_follows_the_shell(history) -> None:
    """The way out when telemetry Silver runs out of memory (ODP-199)."""
    memory = "ODP_SPARK_DRIVER_MEMORY"
    home = {"HOME": "/home/someone"}
    assert history.settings(home)[memory] == "2g"
    assert history.settings({**home, memory: "4g"})[memory] == "4g"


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
    for service in ("bioguardia-ops-export", "bioguardia-telemetry"):
        assert override["services"][service]["environment"] == history.IDENTITY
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
    with pytest.raises(history.HistoryError, match="landed, but REJECTED lists it"):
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


# The rejected ops drops up to LATER: R2 has no counters for those days.
UNCOUNTED = ("2026-11-12", "2026-11-23", "2026-11-25", "2026-12-20", "2026-12-22")
# 31 October to 4 January, in UTC.
STREAMED = [str(date(2026, 10, 31) + timedelta(days=n)) for n in range(66)]


def _joined(entries: list[str]) -> str:
    return ",".join(sorted(entries))


def _telemetry_answers(history) -> dict[str, str]:
    """What the checks read when all 66 days are loaded and R2 is clean."""
    inside = STREAMED[1:-1]
    status = [f"{d} {'no_counters' if d in UNCOUNTED else 'compared'}" for d in inside]
    reasons = [f"{d} no_counters" for d in UNCOUNTED]
    for reason in history.R2_PLANTED:
        reasons += [f"{d} {reason}" for d in inside if d not in UNCOUNTED]
    completeness, findings = (
        "mart_bioguardia_stream_completeness",
        "fct_bioguardia_stream_findings",
    )
    # A late upload of 30 October comes with 31 October, so a day more shows.
    hourly = _joined(["2026-10-30 12", *(f"{d} 24" for d in STREAMED)])
    return {
        history.stream_hours("readings"): hourly,
        history.stream_hours("health"): hourly,
        history.stream_hours("alerts"): _joined([f"{d} 5" for d in STREAMED]),
        history.r2_days("day_status", completeness, LATER): _joined(status),
        history.r2_days("reason", findings, LATER): _joined(reasons),
        history.RECORD: _joined(history.planned_record(LATER)),
    }


class Trino:
    """Answers verify's queries for a complete, published history."""

    def __init__(self, history) -> None:
        self.rows = "1"
        self.answers = _telemetry_answers(history) | {
            history.ACTIVITY: "38,5",
            history.R1_EXECUTIONS: ",".join(history.planned_executions(LATER)),
            history.R1_CONTROL: "900,0",
            history.R1_LINEAGE: "800,0",
        }
        held = _joined([str(d) for d in history.days(history.FIRST, LATER)])
        for table, column in history.MART_DAYS.items():
            if column is not None:
                self.answers[history.mart_days(table, column)] = held
        self.commit = "2026-12-23T11:59:00Z"
        self.readable = "bioguardia_shared.mart_a"

    def __call__(self, statement: str) -> str:
        if statement in self.answers:
            return self.answers[statement]
        if "$snapshots" in statement:
            return self.commit
        if "iceberg_readonly.information_schema" in statement:
            return self.readable
        if "information_schema" in statement:
            return "bioguardia_shared.mart_a"
        assert statement.startswith("SELECT count(*) FROM iceberg_readonly.")
        return self.rows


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
    monkeypatch.setattr(history, "gold_models", lambda: ["bioguardia_shared.mart_a"])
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
    trino.readable = "bioguardia_shared.mart_a"
    trino.rows = "0"
    fails("every mart has rows")
    trino.rows = "1"
    _put_run_json(loaded.s3, "make-20261224T000000Z")
    fails("published build")
    _put_run_json(loaded.s3, history.run_label(LATER))
    # A telemetry model with no Silver input: dbt-build skips it silently.
    models = ["bioguardia_shared.mart_a", "bioguardia_watershed.mart_b"]
    with monkeypatch.context() as patch:
        patch.setattr(history, "gold_models", lambda: models)
        fails("every BioGuardia model is built")

    def failing_run(name: str, command: object) -> float:
        raise history.HistoryError(f"{name} failed")

    monkeypatch.setattr(loaded.history, "run", failing_run)
    fails("dbt-reconciliation, dbt-unit, list-compare, telemetry-compare")


@pytest.mark.parametrize(
    ("query", "old", "new", "check"),
    [
        # A day short at either end, a thin day, and a stream that is not there.
        ("readings", "2026-10-31 24", "2026-10-31 23", "telemetry of every UTC day"),
        ("health", ",2027-01-04 24", "", "telemetry of every UTC day"),
        ("alerts", ",2026-12-25 5", "", "telemetry of every UTC day"),
        ("alerts", None, "", "telemetry of every UTC day"),
        # The stream did not reach 15:00 UTC of the day after the end.
        ("status", "2027-01-03 compared", "2027-01-03 open", "R2 compares"),
        ("status", "2026-12-15 compared", "2026-12-15 no_counters", "R2 compares"),
        ("status", "2026-12-22 no_counters", "2026-12-22 compared", "R2 compares"),
        ("status", None, "", "R2 compares"),
        *(
            ("reasons", "2026-12-01 clock_skew", f"2026-12-01 {reason}", "R2 compares")
            for reason in (
                "unexplained_loss",
                "gateway_skipped",
                "explained_above_missing",
                "unexpected_event",
                "counters_missing",
                "event_unidentified",
                "no_counters",
            )
        ),
        # The record stopped a day early, or lost a gap.
        ("record", ",bioguardia_ops 2027-01-03 landed", "", "record of loaded days"),
        ("record", "ops 2026-12-22 gap", "ops 2026-12-22 landed", "record of loaded"),
    ],
)
def test_verify_fails_on_telemetry_that_is_not_whole(
    history, loaded, query: str, old: str | None, new: str, check: str
) -> None:
    answers = loaded.trino.answers
    names = ("readings", "health", "alerts", "status", "reasons", "record")
    statement = dict(zip(names, _telemetry_answers(history), strict=True))[query]
    good = answers[statement]
    assert old is None or good.count(old) == 1
    answers[statement] = new if old is None else good.replace(old, new)
    with pytest.raises(history.HistoryError, match=check):
        history.verify(loaded.history)


def test_verify_fails_on_a_telemetry_mart_that_lacks_a_day(
    history, loaded, monkeypatch
) -> None:
    table = "bioguardia_wildfire.mart_c"
    monkeypatch.setattr(history, "MART_DAYS", {table: "local_date"})
    statement = history.mart_days(table, "local_date")
    assert "local_date" in statement
    assert statement.endswith(f" FROM iceberg.{table}")
    held = [str(d) for d in history.days(history.FIRST, LATER)]
    loaded.trino.answers[statement] = _joined(held)
    history.verify(loaded.history)
    loaded.trino.answers[statement] = _joined(held[:-1])
    with pytest.raises(history.HistoryError, match="telemetry mart holds every day"):
        history.verify(loaded.history)


def test_a_mart_may_end_at_the_last_landed_ops_drop(history, monkeypatch) -> None:
    """The ops drop of 20 December, the first possible end, was rejected."""
    marts = {"bioguardia_wildfire.mart_a": "d", "bioguardia_wildfire.mart_b": None}
    monkeypatch.setattr(history, "MART_DAYS", marts)
    held = [str(d) for d in history.days(history.FIRST, date(2026, 12, 19))]
    # mart_b has one row per event, so it is not asked.
    answers = {history.mart_days("bioguardia_wildfire.mart_a", "d"): _joined(held)}
    assert history.short_marts(answers.__getitem__, END) == []
    lacking = history.short_marts(lambda _: _joined(held[:-1]), END)
    assert lacking == ["bioguardia_wildfire.mart_a lacks 1 days from 2026-12-19"]


def test_verify_fails_on_a_telemetry_mart_without_a_day_check(
    history, loaded, monkeypatch
) -> None:
    models = ["bioguardia_shared.mart_a", "bioguardia_wildfire.mart_c"]
    monkeypatch.setattr(history, "gold_models", lambda: models)
    with pytest.raises(history.HistoryError, match="telemetry mart holds every day"):
        history.verify(loaded.history)


def test_the_telemetry_statements_name_their_tables_and_days(history) -> None:
    """The fake above answers whatever these builders return."""
    for stream in ("readings", "health", "alerts"):
        table = f" FROM iceberg.silver.bioguardia_telemetry__{stream} "
        assert table in history.stream_hours(stream)
    # Without 31 October and the Monday: R2 never compares those two.
    assert history.r2_days("day_status", "mart_x", LATER).endswith(
        " FROM iceberg.bioguardia_reconciliation.mart_x"
        " WHERE utc_date BETWEEN DATE '2026-11-01' AND DATE '2027-01-03'"
    )


def test_the_planned_record_ends_at_each_sources_last_landed_date(history) -> None:
    """The ops drop of the first possible end was rejected; finance landed."""
    record = history.planned_record(END)
    assert "bioguardia_finance 2026-12-20 landed" in record
    assert "bioguardia_ops 2026-12-19 landed" in record
    assert not [e for e in record if e.startswith("bioguardia_ops 2026-12-20")]
    assert len(record) == 50 + 49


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

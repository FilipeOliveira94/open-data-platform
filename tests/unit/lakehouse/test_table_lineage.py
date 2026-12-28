"""Lineage of the Bronze and Silver steps (ODP-241), through ``medallion_build``.

The raw objects are written by the real landing. Spark is a stub that leaves
the metrics files a script leaves; PostgreSQL and Trino are not there.
"""

# The fixtures come from the Bronze tests of the drops.
# ruff: noqa: F811

from __future__ import annotations

import json
import os
import re
import shlex
import signal
import time
from collections.abc import Callable, Mapping, Sequence
from datetime import UTC, datetime
from pathlib import Path

import psycopg
import pytest
from botocore.exceptions import ClientError, EndpointConnectionError
from fake_s3 import FakeS3
from test_bronze_drops import (  # noqa: F401
    OPS,
    RAW,
    WAREHOUSE,
    generated,
    landed,
    raw,
)
from test_run_metadata import COMMIT_LINE, TABLE, _scan_node

from open_data_platform import lineage
from open_data_platform.contracts import load
from open_data_platform.lakehouse import medallion_build, refresh
from open_data_platform.lakehouse.fixtures import land_complete_execution
from open_data_platform.lakehouse.promotion_registry import (
    BRONZE,
    SILVER,
    InMemoryPromotionRegistry,
)
from open_data_platform.lakehouse.run_log import InMemoryRunLog
from open_data_platform.lakehouse.table_lineage import STEPS_WITH_EVENTS, TableLineage

RUN_ID = "scheduled__2026-12-07T03:00:00+00:00"
CPF, EMAIL, PASSWORD = "111.444.777-35", "ana.souza@example.com", "s3cr3t-Pa55-word"
CLICKS = ("demo_storefront", "clickstream")
INCIDENTS, DELETES = (OPS, "incidents"), (OPS, "deleted_records")
FEW = {(OPS, "export_manifest"), INCIDENTS, DELETES, CLICKS}
ALL = load.load_bronze_contracts()
SKIPPED = 99
TRINO = "trino://trino:8443"
Names = set[tuple[str, str]]


class Spark:
    """What a script reads and writes, by the tables in its SQL."""

    def __init__(self) -> None:
        # By script: called after the commit; its result is the exit status.
        self.after: dict[str, Callable[[], int]] = {}
        # Scripts that end with status 1 before their first statement.
        self.dead: set[str] = set()
        self.garbled = False

    def __call__(self, command: Sequence[str], env: Mapping[str, str]) -> int:
        path = Path(env["ODP_SPARK_SQL"])
        if path.stem in self.dead:
            return 1
        target = f"{command[1].split('run_')[1].removesuffix('.sh')}.{path.stem}"
        tables = r"\b(bronze|silver|silver_audit)\.`?(\w+)"
        named = re.findall(tables, path.read_text("utf-8"))
        start = "org.apache.spark.sql.execution.ui.SparkListenerSQLExecutionStart"
        nodes = [
            _scan_node(f"local.{schema}.{table}", 10 * n)
            for n, (schema, table) in enumerate(sorted(set(named)), 1)
        ]
        plan = {"nodeName": "Project", "metrics": [], "children": nodes}
        event = {"Event": start, "executionId": 1, "sparkPlanInfo": plan}
        event["description"] = f"SELECT '{CPF} {EMAIL}'"
        text = "{" if self.garbled else json.dumps(event)
        Path(env["ODP_SPARK_EVENT_DIR"], "local-1").write_text(f"{text}\n")
        audit = {f"{s}.{t}" for s, t in named if s == "silver_audit"}
        assert bool(audit) == target.startswith("silver.")
        commits = [COMMIT_LINE.replace(TABLE, table) for table in (target, *audit)]
        Path(env["ODP_SPARK_METRICS_FILE"]).write_text("\n".join(commits))
        return self.after.get(path.stem, lambda: 0)()


class Platform:
    """One store and one registry, for the steps of a run."""

    def __init__(self, s3: FakeS3, work: Path, capfd) -> None:
        self.s3, self.work, self.capfd = s3, work, capfd
        self.registry, self.spark = InMemoryPromotionRegistry(), Spark()
        self.run_log = InMemoryRunLog()
        self.contracts = [c for c in ALL if (c.source_id, c.dataset) in FEW]

    def step(self, name: str) -> tuple[int, str, dict[str, str]]:
        """Exit status, stderr, and the fields of its failure line."""
        argv = [name, "--work-root", str(self.work), "--run-label", RUN_ID]
        status = medallion_build.main([*argv, "--skip-exit-code", str(SKIPPED)])
        err = self.capfd.readouterr().err
        return status, err, _line(err)

    def pass_checks(self, layer: str) -> None:
        for dataset, check in self.registry.open_checks(layer).items():
            self.registry.record_check(
                layer, dataset, check.marked_at, passed=True, run_label="checks"
            )

    def events(self) -> list[dict]:
        found = sorted(
            (key, item["Body"])
            for (bucket, key), item in self.s3.objects.items()
            if bucket == "odp-lineage"
        )
        return [json.loads(body) for _, body in found]

    def ends(self) -> dict[str, tuple[str, Names, Names]]:
        """Dataset ("" for the step) to how its run ended, inputs and outputs."""
        kinds: dict[str, list[str]] = {}
        found = {}
        for event in self.events():
            kinds.setdefault(event["run"]["runId"], []).append(event["eventType"])
            if event["eventType"] != "START":
                facet = event["run"]["facets"]["odp_run"]
                name = facet["dataset"] and f"{facet['source_id']}.{facet['dataset']}"
                assert name not in found
                sides = (_names(event[side]) for side in ("inputs", "outputs"))
                found[name] = (event["eventType"], *sides)
        assert all(k[0] == "START" and len(k) == 2 for k in kinds.values())
        return found

    def forget_events(self) -> None:
        for key in [k for k in self.s3.objects if k[0] == "odp-lineage"]:
            del self.s3.objects[key]


def _line(err: str) -> dict[str, str]:
    lines = err.splitlines()
    found = [i for i, x in enumerate(lines) if x.startswith("event=step_failed")]
    assert found in ([], [len(lines) - 1]), "one failure line at most, and the last"
    fields = shlex.split(lines[-1]) if found else []
    return dict(field.split("=", 1) for field in fields)


def _names(items: list[dict]) -> Names:
    """A raw dataset once per delivery."""
    found = set()
    for item in items:
        facets = item.get("inputFacets") or {}
        where = facets.get("subset", {}).get("inputCondition", {}).get("locations")
        for part in where or [""]:
            found.add((item["namespace"], f"{item['name']}/{part}".rstrip("/")))
    return found


def _table(layer: str, dataset: tuple[str, str]) -> tuple[str, str]:
    return TRINO, f"iceberg.{layer}.{'__'.join(dataset)}"


def _deliveries(s3: FakeS3, dataset: tuple[str, str]) -> Names:
    """The folders of the landing, with those of its quarantine sidecars."""
    folders = tuple(f"{zone}/{'/'.join(dataset)}/" for zone in ("raw", "quarantine"))
    return {
        (f"s3://{RAW}", key.rsplit("/", 1)[0])
        for bucket, key in s3.objects
        if bucket == RAW and key.startswith(folders)
    }


@pytest.fixture
def platform(raw: FakeS3, tmp_path: Path, monkeypatch, capfd) -> Platform:
    for name in list(os.environ):
        if name.startswith(("ODP_", "POSTGRES_", "MINIO_", "ICEBERG_")):
            monkeypatch.delenv(name)
    for name, value in {
        "ODP_RAW_BUCKET": RAW,
        "ODP_WAREHOUSE_BUCKET": WAREHOUSE,
        "AIRFLOW_CTX_DAG_ID": "transform_lakehouse",
        "POSTGRES_PASSWORD": PASSWORD,
    }.items():
        monkeypatch.setenv(name, value)
    _click(raw, "run-a", "{}")
    one = Platform(raw, tmp_path, capfd)
    monkeypatch.setattr(load, "load_bronze_contracts", lambda: one.contracts)
    runner = medallion_build.spark_runner
    build = "open_data_platform.lakehouse.medallion_build"
    for target, value in {
        "open_data_platform.object_storage.client_from_env": lambda *_: one.s3,
        "open_data_platform.lakehouse.run_log.BestEffortRunLog": lambda _: one.run_log,
        f"{build}._registry": lambda _env: one.registry,
        f"{build}.ensure_catalog_database": lambda _env: None,
        f"{build}._bronze_partition_reader": lambda *_: lambda _table: None,
        f"{build}._bronze_shape_reader": lambda *_: lambda _table: None,
        f"{build}.spark_runner": lambda name, env, _run: runner(name, env, one.spark),
    }.items():
        monkeypatch.setattr(target, value)
    return one


def _click(s3: FakeS3, execution_id: str, properties: str) -> None:
    event = {
        "event_id": f"e-{execution_id}",
        "event_time": "2026-12-01T00:00:00.000Z",
        "event_type": "page_view",
        "session_id": "s",
        "user_id": properties,
        "product_id": None,
    }
    land_complete_execution(
        s3,  # type: ignore[arg-type]
        bucket=RAW,
        body=json.dumps(event).encode() + b"\n",
        source_id=CLICKS[0],
        dataset=CLICKS[1],
        execution_id=execution_id,
        object_name="events.jsonl",
        content_type="application/x-ndjson",
        ingestion_ts=datetime(2026, 12, 1, 3, tzinfo=UTC),
    )


@pytest.fixture
def promoted(platform: Platform) -> Platform:
    """Bronze is written and checked: every table waits for Silver."""
    assert platform.step("bronze")[0] == 0
    platform.pass_checks(BRONZE)
    platform.forget_events()
    return platform


def _refuse(*_args: object, **_kwargs: object) -> None:
    text = f'FATAL:  password authentication failed for user "{EMAIL}"'
    raise psycopg.OperationalError(text)


# --- What a step that works says ----------------------------------------------------


def test_bronze_reads_what_the_landing_wrote(platform: Platform) -> None:
    """Every table of the drops, by the folders that the landing left."""
    platform.contracts[:] = ALL
    status, err, line = platform.step("bronze")
    assert (status, err, line) == (0, "", {})
    ends = platform.ends()
    assert ends.pop("") == ("COMPLETE", set(), set())
    drops = {(c.source_id, c.dataset) for c in ALL if c.source_id == OPS}
    drops = {dataset for dataset in drops if _deliveries(platform.s3, dataset)}
    assert len(drops) > 20
    assert ends == {
        ".".join(dataset): (
            "COMPLETE",
            _deliveries(platform.s3, dataset),
            {_table("bronze", dataset)},
        )
        for dataset in {*drops, CLICKS}
    }
    read = {name for _, inputs, _ in ends.values() for _, name in inputs}
    assert any(name.startswith("quarantine/") for name in read)


def test_silver_reads_bronze_and_what_spark_measured(promoted: Platform) -> None:
    status, err, line = promoted.step("silver")
    assert (status, err, line) == (0, "", {})
    ends = promoted.ends()
    assert ends.pop("") == ("COMPLETE", set(), set())
    assert set(ends) == {".".join(dataset) for dataset in FEW}
    for dataset in FEW:
        kind, inputs, outputs = ends[".".join(dataset)]
        assert (kind, outputs) == ("COMPLETE", {_table("silver", dataset)})
        # The change table also reads the deleted keys.
        more = {_table("silver", DELETES)} if dataset == INCIDENTS else set()
        assert inputs == {_table("bronze", dataset)} | more


def test_a_run_from_raw_to_the_silver_checks_and_one_with_nothing_new(
    platform: Platform, monkeypatch
) -> None:
    monkeypatch.setattr(medallion_build, "run_checks", lambda *_: 1)
    monkeypatch.setattr(medallion_build, "trino_scalar", lambda *_: "1")

    def last(step: str) -> tuple[int, str, int]:
        platform.forget_events()
        status = platform.step(step)[0]
        facet = platform.events()[-1]["run"]["facets"]["odp_run"]
        ends = platform.ends()
        assert ends[""] == ("COMPLETE", set(), set())
        return status, facet["status"], len(ends) - 1

    # A check writes no table, so it has no dataset run.
    assert last("bronze") == (0, "ran", len(FEW))
    assert last("bronze-checks") == (0, "ran", 0)
    assert last("silver") == (0, "ran", len(FEW))
    assert last("silver-checks") == (0, "ran", 0)
    # Nothing new in raw, but Gold still waits.
    assert last("bronze") == (0, "ran", 0)
    marks = refresh.gold_marks(platform.registry)
    refresh.complete_gold(platform.registry, "gold", marks)
    for step in ("bronze", "bronze-checks", "silver", "silver-checks"):
        assert last(step) == (SKIPPED, "skipped", 0)


@pytest.mark.parametrize("step", medallion_build.STEPS)
def test_which_steps_have_events(platform: Platform, monkeypatch, step: str) -> None:
    monkeypatch.setattr(medallion_build, "_run_step", lambda *_a, **_k: True)
    assert platform.step(step)[0] == 0
    ends = {"": ("COMPLETE", set(), set())} if step in STEPS_WITH_EVENTS else {}
    assert platform.ends() == ends


# --- What a step that fails says ----------------------------------------------------


def _failed(platform: Platform, step: str, dataset: tuple[str, str]) -> set[str]:
    """Run a step that fails at ``dataset``; the datasets it had finished.

    The events and the failure line say the same, and both failed runs name
    the same tables.
    """
    status, err, line = platform.step(step)
    assert (status, "lineage: " in err) == (1, False)
    assert (line["source_id"], line["dataset"]) == dataset
    facet = platform.events()[-1]["run"]["facets"]["odp_run"]
    assert all(facet[k] == line[k] for k in ("run_id", "step", "layer", "error_type"))
    ends = platform.ends()
    assert ends[""][0] == "FAIL"
    assert ends.pop(".".join(dataset)) == ends.pop("")
    assert {kind for kind, _, _ in ends.values()} <= {"COMPLETE"}
    return set(ends)


@pytest.mark.parametrize("step", ["bronze", "silver"])
@pytest.mark.parametrize("problem", ["dead", "after", "garbled", "registration"])
def test_a_table_that_fails_is_named_with_what_it_read(
    request, monkeypatch, step: str, problem: str
) -> None:
    """Spark fails before its first statement, or after its commit; its
    metrics cannot be read; PostgreSQL refuses to register the table."""
    platform = request.getfixturevalue("platform" if step == "bronze" else "promoted")
    script = "__".join(INCIDENTS)
    if problem == "dead":
        platform.spark.dead.add(script)
    elif problem == "registration":
        method = "record_promotion" if step == "bronze" else "complete"
        real = getattr(platform.registry, method)

        def register(*args: object, **kwargs: object) -> object:
            if "incidents" in str(args[:2]):
                _refuse()
            return real(*args, **kwargs)

        monkeypatch.setattr(platform.registry, method, register)
    else:
        platform.spark.after[script] = lambda: 1
        platform.spark.garbled = problem == "garbled"
    finished = _failed(platform, step, INCIDENTS)
    assert finished, "the tables before it are complete"
    _, inputs, outputs = platform.ends()[""]
    assert outputs == {_table(step, INCIDENTS)}
    if step == "bronze":
        assert inputs == _deliveries(platform.s3, INCIDENTS)
    else:
        measured = problem in {"after", "registration"}
        more = {_table("silver", DELETES)} if measured else set()
        assert inputs == {_table("bronze", INCIDENTS)} | more
    if problem == "registration":
        facet = platform.events()[-1]["run"]["facets"]["odp_run"]
        assert facet["error_type"] == "postgres_login"


def test_a_delivery_bronze_cannot_read(platform: Platform) -> None:
    """No table has a plan yet, so the delivery is not known."""
    key = next(k for b, k in platform.s3.objects if "/incidents/" in k and ".gz" in k)
    platform.s3.objects[(RAW, key)]["Body"] = f"{CPF} {EMAIL}".encode()
    assert _failed(platform, "bronze", INCIDENTS) == set()
    names = ({(f"s3://{RAW}", f"raw/{OPS}/incidents")}, {_table("bronze", INCIDENTS)})
    assert platform.ends()[""] == ("FAIL", *names)


@pytest.mark.parametrize("step", sorted(STEPS_WITH_EVENTS))
def test_a_failure_before_any_table_names_none(platform, monkeypatch, step) -> None:
    monkeypatch.setattr(medallion_build, "_run_step", _refuse)
    status, _, line = platform.step(step)
    assert (status, line["error_type"]) == (1, "postgres_login")
    assert platform.ends() == {"": ("FAIL", set(), set())}


def test_a_failed_check_names_its_table(platform: Platform, monkeypatch) -> None:
    def check(checks: Sequence[tuple[str, str]], _query: object) -> int:
        if "incidents" in str(checks):
            message = "live check failed"
            raise medallion_build.MedallionBuildError(
                message, failure_type="check_failed"
            )
        return 1

    assert platform.step("bronze")[0] == 0
    platform.forget_events()
    monkeypatch.setattr(medallion_build, "run_checks", check)
    assert platform.step("bronze-checks")[2]["error_type"] == "check_failed"
    assert platform.ends() == {"": ("FAIL", {_table("bronze", INCIDENTS)}, set())}
    # By hand, Silver can start after that; in Airflow the failed task stops it.
    platform.forget_events()
    assert platform.step("silver")[2]["error_type"] == "blocked_by_check"
    assert platform.ends() == {"": ("FAIL", {_table("bronze", INCIDENTS)}, set())}


def test_a_retry_has_runs_of_its_own(platform: Platform) -> None:
    script = "__".join(INCIDENTS)
    platform.spark.dead.add(script)
    assert platform.step("bronze")[0] == 1
    first = platform.events()
    platform.spark.dead.clear()
    assert platform.step("bronze")[0] == 0
    second = platform.events()[len(first) :]
    ids, again = ({e["run"]["runId"] for e in part} for part in (first, second))
    assert ids.isdisjoint(again)
    assert len({k.split("/")[4] for b, k in platform.s3.objects if "runs/" in k}) == 2
    done = [
        e["run"]["facets"]["odp_run"]["dataset"]
        for e in second
        if e["eventType"] == "COMPLETE"
    ]
    assert "incidents" in done, "the retry writes the table that had failed"


@pytest.mark.parametrize("step", ["bronze", "silver"])
def test_sigterm_names_the_table_in_work(request, tmp_path, step: str) -> None:
    platform = request.getfixturevalue("platform" if step == "bronze" else "promoted")
    kept = tmp_path / "events"
    kept.mkdir()

    def stop() -> int:
        os.kill(os.getpid(), signal.SIGTERM)
        return 0

    def keep(**kwargs: object) -> None:
        if kwargs["Bucket"] == "odp-lineage":
            name = str(kwargs["Key"]).replace("/", "|")
            (kept / name).write_bytes(kwargs["Body"])  # type: ignore[arg-type]

    pid = os.fork()
    if pid == 0:
        try:
            platform.s3.put_object = keep  # type: ignore[method-assign]
            platform.spark.after["__".join(INCIDENTS)] = stop
            argv = [step, "--work-root", str(tmp_path), "--run-label", RUN_ID]
            medallion_build.main(argv)
        finally:
            os._exit(3)
    assert os.WTERMSIG(os.waitpid(pid, 0)[1]) == signal.SIGTERM
    line = _line(platform.capfd.readouterr().err)
    assert (line["error_type"], line["dataset"]) == ("terminated", "incidents")
    for path in kept.iterdir():
        body = {"Body": path.read_bytes()}
        platform.s3.objects[("odp-lineage", path.name)] = body
    ends = platform.ends()
    assert ends[""] == ends[".".join(INCIDENTS)]
    kind, inputs, outputs = ends[""]
    assert (kind, outputs) == ("FAIL", {_table(step, INCIDENTS)})
    if step == "bronze":
        assert inputs == _deliveries(platform.s3, INCIDENTS)
    else:
        assert inputs == {_table("bronze", INCIDENTS)}


# --- Lineage never changes a step ---------------------------------------------------


def _refused(**_kwargs: object) -> None:
    raise ClientError({"Error": {"Code": "AccessDenied", "Message": ""}}, "Head")


def _down(**_kwargs: object) -> None:
    raise EndpointConnectionError(endpoint_url="http://minio:9000")


def _hangs(**_kwargs: object) -> None:
    time.sleep(3)


@pytest.mark.parametrize("problem", [_refused, _down, _hangs])
@pytest.mark.parametrize("fails", [False, True])
def test_a_lineage_bucket_that_does_not_work_changes_nothing(
    platform: Platform, monkeypatch, problem, fails: bool
) -> None:
    if fails:
        platform.spark.after["__".join(INCIDENTS)] = lambda: 1

    def left() -> tuple[object, ...]:
        rows = {key: run.status for key, run in platform.run_log.datasets.items()}
        return rows, set(platform.registry.pending(SILVER))

    status, _, line = platform.step("bronze")
    before = left()
    platform.registry, platform.run_log = InMemoryPromotionRegistry(), InMemoryRunLog()
    platform.forget_events()

    monkeypatch.setattr(lineage, "WAIT_SECONDS", 0.2)
    monkeypatch.setattr(lineage, "ensure_bucket", problem)
    again, err, second = platform.step("bronze")
    assert (again, second, left()) == (status, line, before)
    assert platform.events() == []
    made = re.search(r"lineage: (\d+) of (\d+) events not written: ", err)
    assert made and made[1] == made[2]


@pytest.mark.parametrize("fails", [False, True])
def test_an_error_in_the_names_changes_nothing(
    platform: Platform, monkeypatch, fails: bool
) -> None:
    def broken(*_args: object) -> None:
        raise KeyError(CPF)

    monkeypatch.setattr(TableLineage, "_deliveries", broken)
    if fails:
        platform.spark.after["__".join(INCIDENTS)] = lambda: 1
    status, err, line = platform.step("bronze")
    assert (status, bool(line)) == (int(fails), fails)
    assert "lineage: events missing after promoting: KeyError\n" in err
    assert CPF not in err
    assert platform.ends()[""][0] == ("FAIL" if fails else "COMPLETE")


# --- Planted values -----------------------------------------------------------------


def test_no_planted_value_reaches_an_event(platform: Platform, monkeypatch) -> None:
    """In a raw row, the SQL's rows, Spark's event log, an error and a setting."""
    monkeypatch.setenv("PLAIN_SETTING", "planted-plain-setting")
    planted = (CPF, EMAIL, PASSWORD, "planted-plain-setting")
    _click(platform.s3, "run-b", f"{CPF} {EMAIL}")
    platform.spark.after["__".join(INCIDENTS)] = lambda: 1
    assert platform.step("bronze")[0] == 1
    platform.spark.after.clear()
    assert platform.step("bronze")[0] == 0
    platform.pass_checks(BRONZE)
    monkeypatch.setattr(platform.registry, "complete", _refuse)
    assert platform.step("silver")[0] == 1
    text = json.dumps(platform.events())
    assert text.count('"FAIL"') == 4
    assert [value for value in planted if value in text] == []

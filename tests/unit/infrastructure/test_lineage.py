"""The writer of OpenLineage events (ODP-235): what is in one, and its failures."""

from __future__ import annotations

import json
import os
import signal
import sys
import threading
import time
from datetime import UTC, datetime
from pathlib import Path
from uuid import UUID

import pytest
from botocore.exceptions import ClientError, EndpointConnectionError

from open_data_platform import lineage
from open_data_platform.lineage import Dataset, StepLineage

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "lakehouse"))
from fake_s3 import FakeS3  # noqa: E402

RUN_ID = "scheduled__2026-12-03T03:00:00+00:00"
CPF, EMAIL, PASSWORD = "111.444.777-35", "ana.souza@example.com", "s3cr3t-Pa55-word"
ENV = {
    "AIRFLOW_CTX_DAG_ID": "ingest_bioguardia_ops",
    "MINIO_ROOT_USER": "minioadmin",
    "POSTGRES_PASSWORD": PASSWORD,
    "PLAIN_SETTING": "planted-plain-setting",
}
NOW = datetime(2026, 12, 3, 5, tzinfo=UTC)
IN = Dataset("s3://odp-landing", "bioguardia_ops/export_date=2026-12-02/x.csv.gz")
OUT = Dataset("s3://odp-raw", "raw/bioguardia_ops/zones", ("dt=2026-12-02/v1",))


def step(client: object, run_id: str = RUN_ID, env: dict = ENV) -> StepLineage:
    def connect(_env: object) -> object:
        if isinstance(client, Exception):
            raise client
        return client

    return StepLineage(
        env,
        step="land-drop",
        run_id=run_id,
        layer="raw",
        source_id="bioguardia_ops",
        connect=connect,
    )


def run(one: StepLineage, error_type: str = "") -> None:
    """A step with one dataset: four events."""
    one.start()
    names = {"inputs": [IN], "outputs": [OUT], "error_type": error_type}
    one.dataset("bioguardia_ops", "zones", began=NOW, **names)
    one.end(**(names if error_type else {}))


def events(s3: FakeS3, bucket: str = "odp-lineage") -> dict[str, dict]:
    return {
        key: json.loads(item["Body"])
        for (where, key), item in sorted(s3.objects.items())
        if where == bucket
    }


def paths(value: object, at: str = "") -> set[str]:
    """Every key of an event, as a path; also a key with an empty value."""
    if value and isinstance(value, dict):
        return {p for k, v in value.items() for p in paths(v, f"{at}.{k}")}
    if value and isinstance(value, list):
        return {p for item in value for p in paths(item, f"{at}[]")}
    return {at.lstrip(".")}


# --- What is in an event ----------------------------------------------------------


def test_the_events_of_a_run_are_in_one_folder_in_order() -> None:
    s3 = FakeS3()
    run(step(s3))
    folders = {key.rsplit("/", 1)[0] for key in events(s3)}
    [folder] = folders
    dag, run_id, name, began = folder.removeprefix("runs/").split("/")
    assert (dag, name) == ("ingest_bioguardia_ops", "land-drop")
    assert run_id == "scheduled__2026-12-03T03_00_00_00_00"
    assert datetime.fromisoformat(began).tzinfo is not None
    assert [key.rsplit("/", 1)[1] for key in events(s3)] == [
        "0001-START-land-drop.json",
        "0002-START-land-drop.bioguardia_ops.zones.json",
        "0003-COMPLETE-land-drop.bioguardia_ops.zones.json",
        "0004-COMPLETE-land-drop.json",
    ]


def test_an_event_names_its_run_job_and_datasets() -> None:
    s3 = FakeS3()
    run(step(s3), "input_rejected")
    whole_start, start, failed, whole = events(s3).values()
    kinds = [event["eventType"] for event in (whole_start, start, failed, whole)]
    assert kinds == ["START", "START", "FAIL", "FAIL"]
    assert start["run"]["runId"] == failed["run"]["runId"] != whole["run"]["runId"]
    assert whole_start["run"]["runId"] == whole["run"]["runId"]
    assert UUID(whole["run"]["runId"])
    assert failed["run"]["facets"]["parent"]["run"]["runId"] == whole["run"]["runId"]
    assert start["eventTime"] == "2026-12-03T05:00:00.000Z"
    assert failed["job"]["name"] == (
        "ingest_bioguardia_ops.land-drop.bioguardia_ops.zones"
    )
    facet = failed["run"]["facets"]["odp_run"]
    assert {k: v for k, v in facet.items() if not k.startswith("_")} == {
        "run_id": RUN_ID,
        "dag_id": "ingest_bioguardia_ops",
        "step": "land-drop",
        "layer": "raw",
        "source_id": "bioguardia_ops",
        "dataset": "zones",
        "status": "failed",
        "error_type": "input_rejected",
    }
    for event in (failed, whole):
        [read], [written] = event["inputs"], event["outputs"]
        assert (read["namespace"], read["name"]) == (IN.namespace, IN.name)
        assert (written["namespace"], written["name"]) == (OUT.namespace, OUT.name)
        subset = written["outputFacets"]["subset"]["outputCondition"]
        assert subset == {"locations": ["dt=2026-12-02/v1"], "type": "location"}
    assert not start["inputs"] and not whole_start["outputs"]


def test_an_event_has_no_key_outside_the_list() -> None:
    """A new version of the client that adds a facet or a field fails here."""
    s3 = FakeS3()
    run(step(s3), "input_rejected")
    found = set().union(*(paths(event) for event in events(s3).values()))
    allowed = """
        eventTime eventType producer schemaURL inputs outputs
        job.facets job.name job.namespace run.runId
        run.facets.odp_run: _producer _schemaURL run_id dag_id step layer
            source_id dataset status error_type
        run.facets.parent: _producer _schemaURL job.facets job.name job.namespace
            run.facets run.runId
        inputs[]: name namespace facets inputFacets
        outputs[]: name namespace facets
        outputs[].outputFacets.subset: _producer _schemaURL
            outputCondition.type outputCondition.locations[]
    """
    group, expected = "", set()
    for word in allowed.split():
        if word.endswith(":"):
            group = f"{word[:-1]}."
        else:
            expected.add(group + word)
    assert found == expected


def test_each_attempt_has_a_folder_and_ids_of_its_own() -> None:
    s3 = FakeS3()
    run(step(s3))
    first = events(s3)
    time.sleep(0.002)
    run(step(s3))
    both = events(s3)
    assert {key: both[key] for key in first} == first
    assert len({key.rsplit("/", 1)[0] for key in both}) == 2
    assert len({event["run"]["runId"] for event in both.values()}) == 4


def test_a_run_by_hand_is_under_make() -> None:
    s3 = FakeS3()
    run(step(s3, "make-20261203T050000Z", {}))
    assert all(key.startswith("runs/make/make-20261203T") for key in events(s3))


# --- What must not be in one ------------------------------------------------------


@pytest.mark.parametrize("value", [CPF, "11144477735", EMAIL, PASSWORD, "a b", "x'y"])
@pytest.mark.parametrize("field", ["name", "namespace", "part", "run_id", "error_type"])
def test_a_planted_value_stops_its_event(value: str, field: str, capfd) -> None:
    s3 = FakeS3()
    text = f"raw/{value}"
    one = step(s3, text if field == "run_id" else RUN_ID)
    item = {
        "name": Dataset("s3://odp-raw", text),
        "namespace": Dataset(text, "raw/zones"),
        "part": Dataset("s3://odp-raw", "raw/zones", (text,)),
    }.get(field, OUT)
    one.start()
    one.end(outputs=[item], error_type=text if field == "error_type" else "")
    err = capfd.readouterr().err
    left = 0 if field == "run_id" else 1
    assert len(events(s3)) == left
    assert f"lineage: {2 - left} of 2 events not written: a name" in err
    assert value not in err + str(s3.objects)


def test_no_variable_of_the_environment_is_in_an_event() -> None:
    s3 = FakeS3()
    env = {**ENV, "OPENLINEAGE__FACETS__ENVIRONMENT_VARIABLES": '["PLAIN_SETTING"]'}
    run(step(s3, env=env), "input_rejected")
    text = str(events(s3))
    assert "land-drop" in text
    names = [name for name, value in env.items() if value in text]
    assert names == ["AIRFLOW_CTX_DAG_ID"]


# --- When an event cannot be written ----------------------------------------------


def denied(name: str) -> ClientError:
    text = f"{EMAIL} {PASSWORD}"
    return ClientError({"Error": {"Code": "AccessDenied", "Message": text}}, name)


class Broken(FakeS3):
    """Fails in the methods given; counts what it was asked."""

    def __init__(self, **methods: Exception) -> None:
        super().__init__()
        self.asked: list[str] = []
        for name, exc in methods.items():
            setattr(self, name, self._failing(name, exc))

    def _failing(self, name: str, exc: Exception):
        def fail(**_kwargs: object) -> None:
            self.asked.append(name)
            raise exc

        return fail


@pytest.mark.parametrize(
    ("client", "reason", "asked"),
    [
        (
            Broken(head_bucket=EndpointConnectionError(endpoint_url="http://minio")),
            "s3_unavailable",
            ["head_bucket"],
        ),
        (
            Broken(head_bucket=denied("HeadBucket"), create_bucket=denied("Create")),
            "s3_access_denied",
            ["head_bucket", "create_bucket"],
        ),
        (Broken(put_object=denied("Put")), "s3_access_denied", ["put_object"]),
        (KeyError("MINIO_ENDPOINT_URL"), "KeyError", None),
    ],
    ids=["down", "bucket refused", "object refused", "no setting"],
)
def test_the_first_failure_ends_the_uploads_and_all_are_counted(
    client, reason: str, asked: list[str] | None, capfd
) -> None:
    began = time.monotonic()
    run(step(client))
    assert time.monotonic() - began < 2
    err = capfd.readouterr().err
    assert err == f"lineage: 4 of 4 events not written: {reason}\n"
    assert asked is None or client.asked == asked


def test_a_bucket_that_hangs_holds_the_step_only_for_the_wait(
    monkeypatch, capfd
) -> None:
    monkeypatch.setattr(lineage, "WAIT_SECONDS", 0.3)
    called, release = threading.Event(), threading.Event()

    class Hangs(FakeS3):
        def put_object(self, **kwargs: object) -> None:
            while signal.getsignal(signal.SIGTERM) != signal.SIG_IGN:
                time.sleep(0.01)
            os.kill(os.getpid(), signal.SIGTERM)  # during the wait: no effect
            called.set()
            release.wait(10)

    began = time.monotonic()
    run(step(Hangs()))
    seconds = time.monotonic() - began
    release.set()
    assert called.is_set()
    assert 0.3 <= seconds < 2
    assert "lineage: 4 of 4 events not written: not uploaded" in capfd.readouterr().err


def test_a_stop_while_the_step_ends_leaves_no_event_uncounted(monkeypatch) -> None:
    """Also before the wait, while the last event is built."""
    stops: list[int] = []
    s3 = FakeS3()
    one, emit = step(s3), StepLineage._emit

    def stopped(self: StepLineage, kind: str, *args: object) -> None:
        if kind == "COMPLETE":
            os.kill(os.getpid(), signal.SIGTERM)
        emit(self, kind, *args)  # type: ignore[arg-type]

    monkeypatch.setattr(StepLineage, "_emit", stopped)
    previous = signal.signal(signal.SIGTERM, lambda *_: stops.append(1))
    try:
        one.start()
        one.end(skipped=True)
        assert signal.getsignal(signal.SIGTERM) != signal.SIG_IGN
    finally:
        signal.signal(signal.SIGTERM, previous)
    assert stops == []
    _, last = events(s3).values()
    assert last["run"]["facets"]["odp_run"]["status"] == "skipped"


def test_a_refused_rule_does_not_hold_the_events_back(capfd) -> None:
    s3 = Broken(put_bucket_lifecycle_configuration=denied("PutLifecycle"))
    run(step(s3))
    assert len(events(s3)) == 4 and len(s3.asked) == 1
    err = capfd.readouterr().err
    assert err == "lineage: the 30-day rule is not set: s3_access_denied\n"


def test_the_rule_deletes_the_events_after_30_days() -> None:
    s3 = FakeS3()
    run(step(s3))
    [rule] = s3.rules["LifecycleConfiguration"]["Rules"]
    assert s3.rules["Bucket"] == "odp-lineage"
    assert rule["Filter"] == {"Prefix": "runs/"} and rule["Status"] == "Enabled"
    assert rule["Expiration"] == {"Days": 30}


def test_a_bucket_that_another_step_has_just_created_is_used(capfd) -> None:
    code = {"Error": {"Code": "BucketAlreadyOwnedByYou", "Message": ""}}
    s3 = Broken(create_bucket=ClientError(code, "CreateBucket"))
    run(step(s3))
    assert s3.asked == ["create_bucket"]
    assert len(events(s3)) == 4 and capfd.readouterr().err == ""


def test_an_error_in_one_event_leaves_the_others(monkeypatch, capfd) -> None:
    s3 = FakeS3()
    one = step(s3)
    one.start()
    one.dataset("bioguardia_ops", "zones", began="not a time", outputs=[OUT])  # type: ignore[arg-type]
    one.end()
    kinds = [event["eventType"] for event in events(s3).values()]
    assert kinds == ["START", "COMPLETE", "COMPLETE"]
    err = capfd.readouterr().err
    assert err == "lineage: 1 of 4 events not written: AttributeError\n"


def test_without_the_client_package_lineage_is_off_with_one_line(
    monkeypatch, capfd
) -> None:
    for name in [n for n in sys.modules if n.startswith("openlineage")]:
        monkeypatch.delitem(sys.modules, name)
    monkeypatch.setitem(sys.modules, "openlineage.client", None)
    s3 = FakeS3()
    run(step(s3))
    assert events(s3) == {}
    err = capfd.readouterr().err
    assert err == "lineage: 4 of 4 events not written: ModuleNotFoundError\n"

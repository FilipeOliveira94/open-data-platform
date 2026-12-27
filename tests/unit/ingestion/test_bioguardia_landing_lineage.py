"""Lineage of the BioGuardia landing (ODP-235), through its CLI."""

# The fixtures come from the landing's own tests.
# ruff: noqa: F811

from __future__ import annotations

import hashlib
import json
import os
import signal
import time
from datetime import date
from pathlib import Path

import pytest
from botocore.exceptions import ClientError, EndpointConnectionError
from test_bioguardia_landing import (  # noqa: F401
    CPF,
    DAY,
    EMAIL,
    LANDING,
    LATER,
    NO_LEDGER,
    OPS,
    PASSWORD,
    RAW,
    RUN_ID,
    FakeS3,
    _add_version_2,
    _data,
    _manifest,
    _put_manifest,
    _refuses,
    _rewrite,
    _s3_error,
    _set_cell,
    cli,
    generated,
    store,
)

from open_data_platform import lineage
from open_data_platform.ingestion.bioguardia import landing

BUCKET = "odp-lineage"
Names = list[tuple[str, str]]


@pytest.fixture
def released(store: FakeS3, monkeypatch) -> FakeS3:
    """The CLI reads the real clock: every drop is released since 2020."""
    monkeypatch.setenv("AIRFLOW_CTX_DAG_ID", "ingest_bioguardia_ops")
    _release(store)
    return store


def _release(s3: FakeS3) -> None:
    for (bucket, key), item in list(s3.objects.items()):
        if bucket == LANDING and key.endswith("_manifest.json"):
            manifest = json.loads(item["Body"])
            manifest["released_at"] = "2020-01-01T00:00:00+00:00"
            item["Body"] = json.dumps(manifest).encode()
            success = s3.objects[(bucket, key.replace("_manifest.json", "_SUCCESS"))]
            digest = hashlib.sha256(item["Body"]).hexdigest()
            body = {**json.loads(success["Body"]), "manifest_sha256": digest}
            success["Body"] = json.dumps(body).encode()


def _events(s3: FakeS3) -> list[dict]:
    found = sorted((k, v["Body"]) for (b, k), v in s3.objects.items() if b == BUCKET)
    return [json.loads(body) for _, body in found]


def _ends(s3: FakeS3) -> list[tuple[str, str, Names, Names]]:
    """(dataset, type, inputs, outputs) of each event that ends a run."""
    kinds: dict[str, list[str]] = {}
    for event in _events(s3):
        kinds.setdefault(event["run"]["runId"], []).append(event["eventType"])
    assert all(k[0] == "START" and len(k) == 2 for k in kinds.values()), "one end each"
    return [
        (
            event["run"]["facets"]["odp_run"]["dataset"],
            event["eventType"],
            [(d["namespace"], d["name"]) for d in event["inputs"]],
            [
                (d["namespace"], f"{d['name']}/{location}")
                for d in event["outputs"]
                for location in d["outputFacets"]["subset"]["outputCondition"][
                    "locations"
                ]
            ],
        )
        for event in _events(s3)
        if event["eventType"] != "START"
    ]


def _file(name: str, version: int = 1) -> tuple[str, str]:
    folder = f"{OPS}/export_date={DAY}/export_version={version}"
    return f"s3://{LANDING}", f"{folder}/{name}"


def _written(dataset: str, version: int = 1, zone: str = "raw") -> tuple[str, str]:
    part = f"dt={DAY}/execution_id={DAY}-v{version}"
    return f"s3://{RAW}", f"{zone}/{OPS}/{dataset}/{part}"


def _whole_drop(s3: FakeS3) -> tuple[Names, Names]:
    tables = [(t["table"], t["file"]) for t in _manifest(s3)["tables"]]
    tables.append(("export_manifest", "_manifest.json"))
    return [_file(file) for _, file in tables], [_written(name) for name, _ in tables]


ONE_DAY = ("--lookback-days", "0")


# --- A drop that lands -------------------------------------------------------------


def test_a_landing_names_the_files_it_read_and_every_dataset_it_wrote(
    cli, released: FakeS3
) -> None:
    status, err, _ = cli(released, "land", DAY, *NO_LEDGER["land"])
    assert (status, err) == (0, "")
    assert signal.getsignal(signal.SIGTERM) == signal.SIG_DFL, "as before the landing"
    *datasets, whole = _ends(released)
    assert whole == ("", "COMPLETE", [], [])
    assert {kind for _, kind, _, _ in datasets} == {"COMPLETE"}
    inputs = {item for _, _, read, _ in datasets for item in read}
    outputs = {item for _, _, _, written in datasets for item in written}
    assert inputs == set(_whole_drop(released)[0])
    assert all((LANDING, name) in released.objects for _, name in inputs)
    # As the bucket has it: raw files, the manifest and the quarantine sidecars.
    folders = {key.rsplit("/", 1)[0] for key in _data(released)}
    assert {name for _, name in outputs} == folders
    assert any(folder.startswith("quarantine/") for folder in folders)
    events = _events(released)
    assert {e["run"]["facets"]["odp_run"]["run_id"] for e in events} == {RUN_ID}


def test_a_run_with_two_drops_names_both(
    cli, released: FakeS3, generated: Path
) -> None:
    _add_version_2(released, generated)
    _release(released)
    assert cli(released, "land", LATER, "--no-coverage")[0] == 0
    outputs = {name for _, _, _, written in _ends(released) for _, name in written}
    assert outputs == {key.rsplit("/", 1)[0] for key in _data(released)}
    assert {name[-13:] for name in outputs} == {f"{LATER}-v1", f"{DAY}-v2"}


def test_a_rejected_older_drop_fails_only_its_own_run(
    cli, released: FakeS3, generated: Path
) -> None:
    _add_version_2(released, generated)
    _release(released)
    _put_manifest(released, {**_manifest(released, 2), "table_count": 1}, 2)
    assert cli(released, "land", LATER, "--no-coverage")[0] == 0
    *_, older, whole = _ends(released)
    assert whole == ("", "COMPLETE", [], [])
    assert older[:3] == ("export_manifest", "FAIL", [_file("_manifest.json", 2)])
    assert _written("incidents", 2) in older[3]
    assert [kind for _, kind, _, _ in _ends(released)].count("FAIL") == 1


# --- A landing that fails ----------------------------------------------------------


def _failed(s3: FakeS3) -> dict[str, tuple[Names, Names]]:
    """Dataset ("" for the step) to its names; nothing may have completed."""
    ends = _ends(s3)
    assert {kind for _, kind, _, _ in ends} == {"FAIL"}
    assert len({name for name, _, _, _ in ends}) == len(ends)
    return {name: (read, written) for name, _, read, written in ends}


def test_a_rejected_file_is_named_with_its_dataset(cli, released: FakeS3) -> None:
    del released.objects[(LANDING, _file("incidents.csv.gz")[1])]
    status, _, line = cli(released, "land", DAY, *NO_LEDGER["land"])
    assert status == landing.REJECTED_EXIT_CODE
    names = ([_file("incidents.csv.gz")], [_written("incidents")])
    assert _failed(released) == {"incidents": names, "": names}
    facet = _events(released)[-1]["run"]["facets"]["odp_run"]
    assert all(facet[name] == line[name] for name in ("error_type", "run_id"))


def test_a_rejected_manifest_is_named_with_every_dataset(cli, released: FakeS3) -> None:
    _put_manifest(released, {**_manifest(released), "table_count": 1})
    assert cli(released, "land", DAY, *ONE_DAY)[0] == landing.REJECTED_EXIT_CODE
    failed = _failed(released)
    assert set(failed) == {"export_manifest", ""}
    read, written = failed[""]
    assert read == [_file("_manifest.json")]
    assert sorted(written) == sorted(_whole_drop(released)[1])
    assert failed["export_manifest"] == failed[""]


def test_the_sensor_names_a_rejected_manifest(cli, released: FakeS3) -> None:
    _put_manifest(released, {**_manifest(released), "table_count": 1})
    assert cli(released, "status", DAY)[0] == landing.REJECTED_EXIT_CODE
    assert _failed(released) == {"": ([_file("_manifest.json")], [])}


def test_a_day_without_a_drop_names_the_manifest_it_wanted(cli, released) -> None:
    status = cli(released, "land", date(2020, 1, 1), *NO_LEDGER["land"])[0]
    assert status == landing.WAIT_EXIT_CODE
    [(read, written)] = _failed(released).values()
    assert read[0][1].endswith("export_date=2020-01-01/export_version=1/_manifest.json")
    assert len(written) > 5


def test_an_s3_error_halfway_names_the_whole_drop(cli, released, monkeypatch) -> None:
    put, writes = released.put_object, []

    def fail_on_the_fourth(**kwargs: object) -> None:
        if kwargs["Bucket"] == RAW:
            writes.append(kwargs["Key"])
            if len(writes) == 4:
                raise _s3_error("SlowDown")
        put(**kwargs)

    monkeypatch.setattr(released, "put_object", fail_on_the_fourth)
    status, _, line = cli(released, "land", DAY, *NO_LEDGER["land"])
    assert (status, line["error_type"], len(writes)) == (1, "s3_unavailable", 4)
    assert _failed(released) == {"": _whole_drop(released)}


def test_a_drop_whose_coverage_fails_has_not_completed(
    cli, released, monkeypatch
) -> None:
    import psycopg

    def refuse(**_kwargs: object) -> None:
        text = f'FATAL:  password authentication failed for user "{EMAIL}"'
        raise psycopg.OperationalError(text)

    monkeypatch.setattr(psycopg, "connect", refuse)
    status, _, line = cli(released, "land", DAY, *ONE_DAY)
    assert (status, line["error_type"]) == (1, "postgres_login")
    assert _data(released), "the files were written before the coverage"
    assert _failed(released) == {"": _whole_drop(released)}
    assert EMAIL not in str(_events(released))


@pytest.mark.parametrize("command", ["status", "land"])
def test_a_failure_before_any_drop_names_nothing(cli, command, monkeypatch) -> None:
    client = _refuses(_s3_error("InvalidAccessKeyId"))
    assert cli(client, command, DAY, *NO_LEDGER[command])[0] == 1
    assert _failed(client) == {"": ([], [])}
    facet = _events(client)[-1]["run"]["facets"]["odp_run"]
    assert facet["error_type"] == "s3_access_denied"


def test_the_sensor_writes_events_only_when_it_gives_up(cli, released) -> None:
    assert cli(released, "status", DAY)[0] == 0
    assert cli(released, "status", date(2100, 1, 1))[0] == landing.WAIT_EXIT_CODE
    assert _events(released) == []
    assert cli(released, "status", date(2020, 1, 1))[0] == landing.OVERDUE_EXIT_CODE
    assert [e["eventType"] for e in _events(released)] == ["START", "FAIL"]
    [(read, written)] = _failed(released).values()
    assert read[0][1].endswith("export_date=2020-01-01/export_version=1/_manifest.json")
    assert written == []


def test_sigterm_gives_a_fail_and_still_ends_the_process(
    cli, released, tmp_path
) -> None:
    get = released.get_object

    def stop_at_the_first_file(*, Bucket: str, Key: str) -> dict[str, object]:
        if Key.endswith(".gz"):
            released.get_object = get  # once: a landing that goes on is not stopped
            os.kill(os.getpid(), signal.SIGTERM)
        return get(Bucket=Bucket, Key=Key)

    def keep(**kwargs: object) -> None:
        name = str(kwargs["Key"]).rsplit("/", 1)[1]
        (tmp_path / name).write_bytes(kwargs["Body"])  # type: ignore[arg-type]

    pid = os.fork()
    if pid == 0:
        try:
            released.get_object, released.put_object = stop_at_the_first_file, keep
            cli(released, "land", DAY, *NO_LEDGER["land"])
        finally:
            os._exit(3)
    assert os.WTERMSIG(os.waitpid(pid, 0)[1]) == signal.SIGTERM
    for path in tmp_path.iterdir():
        released.objects[(BUCKET, path.name)] = {"Body": path.read_bytes()}
    assert [e["eventType"] for e in _events(released)] == ["START", "FAIL"]
    assert _failed(released) == {"": _whole_drop(released)}
    facet = _events(released)[-1]["run"]["facets"]["odp_run"]
    assert facet["error_type"] == "terminated"


# --- Lineage never changes a landing -------------------------------------------------


def _refused(**_kwargs: object) -> None:
    raise ClientError({"Error": {"Code": "AccessDenied", "Message": ""}}, "Head")


def _down(**_kwargs: object) -> None:
    raise EndpointConnectionError(endpoint_url="http://minio:9000")


def _hangs(**_kwargs: object) -> None:
    time.sleep(5)


@pytest.mark.parametrize("problem", [_refused, _down, _hangs])
@pytest.mark.parametrize("rejected", [False, True])
def test_a_lineage_bucket_that_does_not_work_changes_nothing(
    cli, released, monkeypatch, problem, rejected
) -> None:
    monkeypatch.setattr(lineage, "WAIT_SECONDS", 0.2)
    if rejected:
        del released.objects[(LANDING, _file("incidents.csv.gz")[1])]
    before = cli(released, "land", DAY, *NO_LEDGER["land"])
    data = _data(released)
    for key in [k for k in released.objects if k[0] in {RAW, BUCKET}]:
        del released.objects[key]
    head = released.head_bucket

    def head_bucket(*, Bucket: str) -> object:
        return problem() if Bucket == BUCKET else head(Bucket=Bucket)

    monkeypatch.setattr(released, "head_bucket", head_bucket)
    monkeypatch.setattr(released, "create_bucket", _refused)
    status, err, line = cli(released, "land", DAY, *NO_LEDGER["land"])
    assert (status, line) == (before[0], before[2])
    assert _data(released) == data
    assert _events(released) == []
    assert "events not written: " in err


def test_an_error_in_the_names_changes_nothing(cli, released, monkeypatch) -> None:
    from open_data_platform.ingestion.bioguardia.landing_lineage import LandingLineage

    def broken(*_args: object) -> None:
        raise KeyError(CPF)

    monkeypatch.setattr(LandingLineage, "_file", broken)
    status, err, _ = cli(released, "land", DAY, *NO_LEDGER["land"])
    assert status == 0 and _data(released)
    assert err == "lineage: events missing after drop_landed: KeyError\n"
    del released.objects[
        (LANDING, f"{OPS}/export_date={DAY}/export_version=1/_SUCCESS")
    ]
    assert cli(released, "land", DAY, *ONE_DAY)[0] == landing.WAIT_EXIT_CODE
    assert _ends(released)[-1] == ("", "FAIL", [], [])


# --- Planted values ------------------------------------------------------------------


def test_no_planted_value_reaches_an_event(cli, released, monkeypatch) -> None:
    """In a row that lands, in a row of a rejected file, in an S3 error and in
    the environment."""
    monkeypatch.setenv("PLAIN_SETTING", "planted-plain-setting")
    planted = (CPF, EMAIL, PASSWORD, "planted-plain-setting")
    row = f"{CPF} {EMAIL}"
    _rewrite(released, "devices", _set_cell("updated_at", row, row=0))
    assert cli(released, "land", DAY, *NO_LEDGER["land"])[0] == 0
    sidecars = b"".join(v for k, v in _data(released).items() if "quarantine" in k)
    assert CPF.encode() in sidecars, "the landing read the planted row"
    entry = {**_manifest(released)}
    entry["tables"] = [
        {**t, "rows": t["rows"] + 1} if t["table"] == "devices" else t
        for t in entry["tables"]
    ]
    _put_manifest(released, entry)
    status = cli(released, "land", DAY, *NO_LEDGER["land"])[0]
    assert status == landing.REJECTED_EXIT_CODE
    broken = _refuses(_s3_error("SlowDown"))
    assert cli(broken, "land", DAY, *NO_LEDGER["land"])[0] == 1
    text = json.dumps([*_events(released), *_events(broken)])
    assert text.count('"FAIL"') == 3
    assert [value for value in planted if value in text] == []

"""BioGuardia drop landing (ODP-94): checks before writes, keys, versions, reads."""

from __future__ import annotations

import csv
import gzip
import hashlib
import io
import json
import logging
import shlex
import sys
from collections.abc import Sequence
from dataclasses import replace
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace

import pytest
from botocore.exceptions import ClientError, EndpointConnectionError

from open_data_platform.contracts.load import load_contracts
from open_data_platform.contracts.model import ContractError
from open_data_platform.ingestion import bioguardia
from open_data_platform.ingestion.bioguardia import landing
from open_data_platform.ingestion.coverage import (
    SOURCE_CADENCES,
    CoverageRecord,
    coverage_report,
    report_datasets,
)
from open_data_platform.simulators.bioguardia.catalog import all_tables
from open_data_platform.simulators.bioguardia.drop import (
    DirectoryTarget,
    drop_prefix,
    generate_drop,
)
from open_data_platform.simulators.bioguardia.world import WorldConfig, build_world

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "lakehouse"))
from fake_s3 import FakeS3  # noqa: E402

OPS = bioguardia.OPS_SOURCE
LANDING = "odp-landing"
RAW = "odp-raw"
EVALUATION = "odp-evaluation"
DAY = date(2026, 12, 2)
LATER = DAY + timedelta(days=4)  # version 2 of DAY is released on this run
TOO_LATE = DAY + timedelta(days=bioguardia.LOOKBACK_DAYS + 1)
NOW = datetime(2026, 12, 12, 12, tzinfo=UTC)
INGESTED = datetime(2026, 12, 12, 12, 30, tzinfo=UTC)
# Version 1 of DAY is released at 2026-12-03 05:00Z, version 2 at 12-06 05:00Z.
BETWEEN_RELEASES = datetime(2026, 12, 4, tzinfo=UTC)


class Ledger:
    """A coverage sink that keeps what it receives."""

    def __init__(self, fail: bool = False) -> None:
        self.calls: list[list[CoverageRecord]] = []
        self.fail = fail

    def record(self, records: Sequence[CoverageRecord]) -> None:
        if self.fail:
            from open_data_platform.ingestion.coverage import CoverageError

            msg = "ledger down"
            raise CoverageError(msg)
        self.calls.append(list(records))

    @property
    def records(self) -> list[CoverageRecord]:
        return [item for call in self.calls for item in call]


@pytest.fixture(scope="module")
def generated(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """Small clean ops drops on local disk: DAY v1 and v2, LATER, TOO_LATE."""
    root = tmp_path_factory.mktemp("bioguardia")
    world = build_world(WorldConfig(seed=11, scale=0.003))
    for day, version in ((DAY, 1), (DAY, 2), (LATER, 1), (TOO_LATE, 1)):
        summary = generate_drop(
            world,
            OPS,
            day,
            version,
            DirectoryTarget(root / "landing"),
            DirectoryTarget(root / "evaluation"),
        )
        assert summary.file_defects == []
    return root


@pytest.fixture
def store(generated: Path) -> FakeS3:
    """Landing holds DAY v1, LATER and TOO_LATE; evaluation holds every list."""
    s3 = FakeS3()
    _upload(s3, generated / "landing", LANDING, {(DAY, 1), (LATER, 1), (TOO_LATE, 1)})
    _upload(s3, generated / "evaluation", EVALUATION, None)
    s3.buckets.add(RAW)
    s3.calls.clear()
    return s3


def _upload(
    s3: FakeS3, root: Path, bucket: str, wanted: set[tuple[date, int]] | None
) -> None:
    for path in sorted(root.rglob("*")):
        if not path.is_file():
            continue
        key = path.relative_to(root).as_posix()
        if wanted is not None:
            day = date.fromisoformat(key.split("export_date=")[1][:10])
            version = int(key.split("export_version=")[1].split("/")[0])
            if (day, version) not in wanted:
                continue
        s3.put_object(Bucket=bucket, Key=key, Body=path.read_bytes())


def _add_version_2(s3: FakeS3, generated: Path) -> None:
    _upload(s3, generated / "landing", LANDING, {(DAY, 2)})


def _prefix(version: int = 1, day: date = DAY) -> str:
    return drop_prefix(OPS, day, version).rstrip("/") + "/"


def _manifest(s3: FakeS3, version: int = 1) -> dict:
    return json.loads(
        s3.objects[(LANDING, _prefix(version) + "_manifest.json")]["Body"]
    )


def _put_manifest(s3: FakeS3, manifest: dict, version: int = 1) -> None:
    """Replace the manifest and keep ``_SUCCESS`` consistent with it."""
    body = json.dumps(manifest).encode()
    prefix = _prefix(version)
    s3.objects[(LANDING, prefix + "_manifest.json")]["Body"] = body
    success = json.loads(s3.objects[(LANDING, prefix + "_SUCCESS")]["Body"])
    success["manifest_sha256"] = hashlib.sha256(body).hexdigest()
    s3.objects[(LANDING, prefix + "_SUCCESS")]["Body"] = json.dumps(success).encode()


def _table_key(s3: FakeS3, table: str) -> str:
    entry = next(t for t in _manifest(s3)["tables"] if t["table"] == table)
    return _prefix() + entry["file"]


def _land(s3: FakeS3, ledger: Ledger | None = None, **overrides) -> landing.LandResult:
    kwargs: dict[str, object] = {
        "landing_bucket": LANDING,
        "raw_bucket": RAW,
        "source_id": OPS,
        "export_date": DAY,
        "now": NOW,
        "ingestion_ts": INGESTED,
        "coverage": ledger,
    }
    kwargs.update(overrides)
    return landing.land(s3, **kwargs)  # type: ignore[arg-type]


def _raw(s3: FakeS3) -> dict[str, bytes]:
    return {
        key: item["Body"] for (bucket, key), item in s3.objects.items() if bucket == RAW
    }


def _data(s3: FakeS3) -> dict[str, bytes]:
    """Raw and quarantine objects without the markers (whose body has a time)."""
    return {k: v for k, v in _raw(s3).items() if not k.endswith("/_COMPLETE")}


def _raw_writes(s3: FakeS3) -> list[str]:
    return [key for op, bucket, key in s3.calls if op == "put_object" and bucket == RAW]


DROP_DIR = f"raw/{OPS}/export_manifest/dt=2026-12-02/execution_id=2026-12-02-v1/"


# --- A clean drop ---------------------------------------------------------------


def test_lands_every_table_byte_for_byte_and_the_drop_marker_last(
    store: FakeS3,
) -> None:
    result = _land(store, Ledger(), lookback_days=0)

    assert result.landed == ("2026-12-02-v1",)
    manifest = _manifest(store)
    for entry in manifest["tables"]:
        folder = f"raw/{OPS}/{entry['table']}/dt=2026-12-02/execution_id=2026-12-02-v1/"
        item = store.objects[(RAW, folder + entry["file"])]
        assert hashlib.sha256(item["Body"]).hexdigest() == entry["sha256"]
        assert item["Metadata"]["execution_id"] == "2026-12-02-v1"
        marker = json.loads(store.objects[(RAW, folder + "_COMPLETE")]["Body"])
        assert marker["object_names"] == [entry["file"]]
    landed_manifest = store.objects[(RAW, DROP_DIR + "manifest.json")]["Body"]
    assert (
        landed_manifest
        == store.objects[(LANDING, _prefix() + "_manifest.json")]["Body"]
    )
    writes = _raw_writes(store)
    assert writes[-2:] == [DROP_DIR + "manifest.json", DROP_DIR + "_COMPLETE"]


def test_records_coverage_once_after_the_drop_marker(store: FakeS3) -> None:
    ledger = Ledger()
    _land(store, ledger, lookback_days=0)

    assert len(ledger.calls) == 1
    manifest = _manifest(store)
    by_dataset = {r.dataset: r for r in ledger.records}
    assert set(by_dataset) == {
        *(t["table"] for t in manifest["tables"]),
        bioguardia.DROP_DATASET,
    }
    window = (
        datetime(2026, 12, 2, 3, tzinfo=UTC),
        datetime(2026, 12, 3, 3, tzinfo=UTC),
    )
    assert all((r.window_start, r.window_end) == window for r in ledger.records)
    assert all(r.frequency == "daily" for r in ledger.records)
    for entry in manifest["tables"]:
        assert by_dataset[entry["table"]].row_count == entry["rows"]


def test_invalid_records_go_to_the_quarantine_sidecar(store: FakeS3) -> None:
    _land(store, lookback_days=0)
    sidecars = [k for k in _raw(store) if k.startswith("quarantine/")]
    assert sidecars, "the generator plants record defects; some table must flag them"
    for key in sidecars:
        raw_key = "raw/" + key.removeprefix("quarantine/").removesuffix(".jsonl")
        assert (RAW, raw_key) in store.objects
        lines = store.objects[(RAW, key)]["Body"].decode().splitlines()
        assert lines and all(json.loads(line)["record_index"] >= 0 for line in lines)


def test_reads_only_its_source_prefix_and_never_the_evaluation_bucket(
    store: FakeS3,
) -> None:
    _land(store, Ledger())
    assert store.calls
    for operation, bucket, key in store.calls:
        assert bucket != EVALUATION, (operation, key)
        if bucket == LANDING:
            assert key.startswith(f"{OPS}/export_date="), (operation, key)
            assert operation in {"get_object", "list_objects_v2"}
        else:
            assert bucket == RAW, (operation, bucket)


# --- Defective drops land nothing -----------------------------------------------


def _assert_rejected(store: FakeS3, ledger: Ledger, *phrases: str) -> None:
    with pytest.raises(landing.DropRejected) as caught:
        _land(store, ledger, lookback_days=0)
    message = str(caught.value)
    assert "bioguardia_ops 2026-12-02 v1" in message
    for phrase in phrases:
        assert phrase in message
    assert _raw(store) == {}
    assert _raw_writes(store) == []
    assert ledger.calls == []


def test_a_truncated_file_fails_the_drop_and_lands_nothing(store: FakeS3) -> None:
    key = _table_key(store, "patrol_track_points")
    body = store.objects[(LANDING, key)]["Body"]
    store.objects[(LANDING, key)]["Body"] = body[: len(body) * 3 // 4]
    _assert_rejected(store, Ledger(), "patrol_track_points.csv.gz", "bytes")
    _assert_no_file_downloaded(store)


def test_a_missing_file_fails_the_drop_and_lands_nothing(store: FakeS3) -> None:
    del store.objects[(LANDING, _table_key(store, "incidents"))]
    _assert_rejected(store, Ledger(), "incidents.csv.gz", "missing")
    _assert_no_file_downloaded(store)


def _assert_no_file_downloaded(store: FakeS3) -> None:
    """The listing caught the defect: only _SUCCESS and the manifest were read."""
    reads = [key for op, bucket, key in store.calls if op == "get_object"]
    assert reads and all(k.endswith(("/_SUCCESS", "/_manifest.json")) for k in reads)


def test_a_same_size_corruption_fails_on_the_sha256(store: FakeS3) -> None:
    key = _table_key(store, "zones")
    body = bytearray(store.objects[(LANDING, key)]["Body"])
    body[-9] ^= 0xFF
    store.objects[(LANDING, key)]["Body"] = bytes(body)
    _assert_rejected(store, Ledger(), "zones.csv.gz", "SHA-256")


def test_a_row_count_mismatch_fails_the_drop(store: FakeS3) -> None:
    manifest = _manifest(store)
    entry = next(t for t in manifest["tables"] if t["table"] == "devices")
    entry["rows"] += 1
    _put_manifest(store, manifest)
    _assert_rejected(store, Ledger(), "devices.csv.gz", "records")


def test_a_manifest_that_does_not_match_success_fails_the_drop(store: FakeS3) -> None:
    key = _prefix() + "_manifest.json"
    store.objects[(LANDING, key)]["Body"] += b" "
    _assert_rejected(store, Ledger(), "_SUCCESS")


def test_corrupt_gzip_with_a_matching_manifest_fails_as_unreadable(
    store: FakeS3,
) -> None:
    key = _table_key(store, "species")
    corrupt = gzip.compress(b"species_id\n")[:-6] + b"\x00" * 6
    store.objects[(LANDING, key)]["Body"] = corrupt
    manifest = _manifest(store)
    entry = next(t for t in manifest["tables"] if t["table"] == "species")
    entry["bytes"] = len(corrupt)
    entry["sha256"] = hashlib.sha256(corrupt).hexdigest()
    _put_manifest(store, manifest)
    _assert_rejected(store, Ledger(), "species.csv.gz", "unreadable")


@pytest.fixture(scope="module")
def generated_v2(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """A clean ops drop of DAY with ``devices`` schema version 2 (ODP-146)."""
    root = tmp_path_factory.mktemp("bioguardia_v2")
    world = build_world(WorldConfig(seed=11, scale=0.003, schema_v2_from=DAY))
    summary = generate_drop(
        world,
        OPS,
        DAY,
        1,
        DirectoryTarget(root / "landing"),
        DirectoryTarget(root / "evaluation"),
    )
    assert summary.file_defects == []
    return root


@pytest.fixture
def store_v2(generated_v2: Path) -> FakeS3:
    s3 = FakeS3()
    _upload(s3, generated_v2 / "landing", LANDING, None)
    s3.buckets.add(RAW)
    s3.calls.clear()
    return s3


def _devices(manifest: dict) -> dict:
    return next(t for t in manifest["tables"] if t["table"] == "devices")


def test_a_schema_version_1_drop_lands_under_the_devices_contract(
    store: FakeS3,
) -> None:
    entry = _devices(_manifest(store))
    assert entry["schema_version"] == 1
    assert "power_source" not in {c["name"] for c in entry["columns"]}
    assert _land(store, Ledger(), lookback_days=0).landed == ("2026-12-02-v1",)


def test_a_schema_version_2_drop_lands_with_power_source(store_v2: FakeS3) -> None:
    entry = _devices(_manifest(store_v2))
    assert entry["schema_version"] == 2
    assert "power_source" in {c["name"] for c in entry["columns"]}

    ledger = Ledger()
    assert _land(store_v2, ledger, lookback_days=0).landed == ("2026-12-02-v1",)

    folder = f"raw/{OPS}/devices/dt=2026-12-02/execution_id=2026-12-02-v1/"
    body = gzip.decompress(store_v2.objects[(RAW, folder + entry["file"])]["Body"])
    assert "power_source" in body.split(b"\n", 1)[0].decode().split(",")
    by_dataset = {r.dataset: r for r in ledger.records}
    assert by_dataset["devices"].row_count == entry["rows"]


def test_a_schema_version_2_manifest_without_power_source_fails_the_drop(
    store: FakeS3,
) -> None:
    manifest = _manifest(store)
    _devices(manifest)["schema_version"] = 2
    _put_manifest(store, manifest)
    _assert_rejected(
        store, Ledger(), "devices", "schema version 2", "contract version 5"
    )


def test_a_schema_version_1_manifest_with_power_source_fails_the_drop(
    store: FakeS3,
) -> None:
    manifest = _manifest(store)
    _devices(manifest)["columns"].append({"name": "power_source", "type": "string"})
    _put_manifest(store, manifest)
    _assert_rejected(
        store, Ledger(), "devices", "schema version 1", "contract version 5"
    )


@pytest.mark.parametrize(
    ("version", "phrase"),
    [
        (3, "schema version 3 is not one contract version 5 accepts"),
        (0, "schema version 0 is not one contract version 5 accepts"),
        ("2", "schema version is not an integer"),
        (True, "schema version is not an integer"),
        (None, "schema version is not an integer"),
    ],
)
def test_an_unknown_schema_version_fails_the_drop(
    store: FakeS3, version: object, phrase: str
) -> None:
    manifest = _manifest(store)
    if version is None:
        del _devices(manifest)["schema_version"]
    else:
        _devices(manifest)["schema_version"] = version
    _put_manifest(store, manifest)
    _assert_rejected(store, Ledger(), "devices", phrase)


@pytest.mark.parametrize("field", ["schema_version", "columns"])
def test_a_schema_mismatch_message_holds_no_manifest_value(
    store: FakeS3, field: str
) -> None:
    planted = "PLANTED-SCHEMA-VALUE-4821"
    manifest = _manifest(store)
    if field == "schema_version":
        _devices(manifest)["schema_version"] = planted
    else:
        _devices(manifest)["columns"].append({"name": planted, "type": "string"})
    _put_manifest(store, manifest)
    with pytest.raises(landing.DropRejected) as caught:
        _land(store, Ledger(), lookback_days=0)
    assert planted not in str(caught.value)


def test_another_table_with_schema_version_2_fails_the_drop(store: FakeS3) -> None:
    manifest = _manifest(store)
    next(t for t in manifest["tables"] if t["table"] == "species")["schema_version"] = 2
    _put_manifest(store, manifest)
    _assert_rejected(
        store, Ledger(), "species", "schema version 2 is not one contract version 2"
    )


def test_a_manifest_without_an_expected_table_fails_the_drop(store: FakeS3) -> None:
    """A consistent manifest that omits a daily table is not a complete drop."""
    manifest = _manifest(store)
    manifest["tables"] = [t for t in manifest["tables"] if t["table"] != "incidents"]
    manifest["table_count"] = len(manifest["tables"])
    _put_manifest(store, manifest)
    success_key = _prefix() + "_SUCCESS"
    success = json.loads(store.objects[(LANDING, success_key)]["Body"])
    success["table_count"] = manifest["table_count"]
    store.objects[(LANDING, success_key)]["Body"] = json.dumps(success).encode()
    _assert_rejected(store, Ledger(), "lacks expected tables incidents")


def test_first_of_month_tables_match_the_generator() -> None:
    """Only the tables the generator writes on the 1st alone are optional."""
    second = SimpleNamespace(day=date(2026, 12, 2))
    first = SimpleNamespace(day=date(2026, 12, 1))
    optional = {
        spec.name
        for spec in all_tables()
        if not spec.present(second) and spec.present(first)
    }
    assert optional == bioguardia.FIRST_OF_MONTH_TABLES
    names = [spec.name for spec in all_tables() if spec.source == OPS]
    assert bioguardia.FIRST_OF_MONTH_TABLES <= bioguardia.expected_tables(
        names, date(2026, 12, 1)
    )
    assert not bioguardia.FIRST_OF_MONTH_TABLES & bioguardia.expected_tables(
        names, date(2026, 12, 2)
    )


def test_a_file_name_outside_the_contract_pattern_is_rejected(store: FakeS3) -> None:
    manifest = _manifest(store)
    manifest["tables"][0]["file"] = "../../other/" + manifest["tables"][0]["file"]
    _put_manifest(store, manifest)
    _assert_rejected(store, Ledger(), "manifest file")


def test_a_late_file_failure_leaves_earlier_files_unwritten(store: FakeS3) -> None:
    """The last table fails: nothing of the earlier, valid tables is in raw."""
    last = _manifest(store)["tables"][-1]
    del store.objects[(LANDING, _prefix() + last["file"])]
    _assert_rejected(store, Ledger(), last["file"])


def test_rejection_messages_carry_no_record_value(store: FakeS3) -> None:
    key = _table_key(store, "incidents")
    text = gzip.decompress(store.objects[(LANDING, key)]["Body"]).decode()
    header, first = text.split("\n")[:2]
    secret = first.split(",")[0]
    store.objects[(LANDING, key)]["Body"] = gzip.compress(
        (header + "\n" + first + ",extra-cell\n").encode()
    )
    manifest = _manifest(store)
    entry = next(t for t in manifest["tables"] if t["table"] == "incidents")
    body = store.objects[(LANDING, key)]["Body"]
    entry["bytes"], entry["sha256"] = len(body), hashlib.sha256(body).hexdigest()
    _put_manifest(store, manifest)
    with pytest.raises(landing.DropRejected) as caught:
        _land(store, lookback_days=0)
    assert secret not in str(caught.value)
    assert secret not in repr(caught.value.__cause__)


# --- Partial writes, re-runs and versions ----------------------------------------


def test_a_failure_while_writing_leaves_no_drop_marker_and_a_retry_completes(
    store: FakeS3, monkeypatch: pytest.MonkeyPatch
) -> None:
    calls = {"n": 0}
    real = landing.write_completion_marker

    def flaky(*args, **kwargs):
        calls["n"] += 1
        if calls["n"] == 3:
            raise OSError("raw store went away")
        return real(*args, **kwargs)

    monkeypatch.setattr(landing, "write_completion_marker", flaky)
    ledger = Ledger()
    with pytest.raises(OSError):
        _land(store, ledger, lookback_days=0)
    assert (RAW, DROP_DIR + "_COMPLETE") not in store.objects
    assert ledger.calls == []

    monkeypatch.setattr(landing, "write_completion_marker", real)
    _land(store, ledger, lookback_days=0)
    assert (RAW, DROP_DIR + "_COMPLETE") in store.objects
    assert len(ledger.calls) == 1


def test_a_ledger_failure_fails_the_run_and_clears_the_drop_marker(
    store: FakeS3,
) -> None:
    with pytest.raises(landing.LandingError):
        _land(store, Ledger(fail=True), lookback_days=0)
    assert (RAW, DROP_DIR + "_COMPLETE") not in store.objects
    ledger = Ledger()
    _land(store, ledger, lookback_days=0)
    assert (RAW, DROP_DIR + "_COMPLETE") in store.objects
    assert len(ledger.calls) == 1


class _FailsFor(Ledger):
    """A ledger that is down while it records one execution."""

    def __init__(self, execution_id: str) -> None:
        super().__init__()
        self.execution_id = execution_id

    def record(self, records: Sequence[CoverageRecord]) -> None:
        if any(r.execution_id == self.execution_id for r in records):
            from open_data_platform.ingestion.coverage import CoverageError

            msg = "ledger down"
            raise CoverageError(msg)
        super().record(records)


def test_a_ledger_failure_on_a_lookback_version_2_is_recorded_by_the_retry(
    store: FakeS3, generated: Path
) -> None:
    """The retry lands the version 2 again: its marker was cleared."""
    _land(store, lookback_days=0)
    _add_version_2(store, generated)
    with pytest.raises(landing.LandingError):
        _land(store, _FailsFor("2026-12-02-v2"), export_date=LATER)
    v2_marker = DROP_DIR.replace("-v1/", "-v2/") + "_COMPLETE"
    assert (RAW, v2_marker) not in store.objects

    ledger = Ledger()
    retry = _land(store, ledger, export_date=LATER)
    assert retry.landed == ("2026-12-06-v1", "2026-12-02-v2")
    assert (RAW, v2_marker) in store.objects
    assert {r.execution_id for r in ledger.records} == {
        "2026-12-06-v1",
        "2026-12-02-v2",
    }


def test_a_rejected_lookback_version_2_does_not_fail_the_run(
    store: FakeS3, generated: Path
) -> None:
    _land(store, lookback_days=0)
    _add_version_2(store, generated)
    success = _prefix(2) + "_SUCCESS"
    body = json.loads(store.objects[(LANDING, success)]["Body"])
    body["manifest_sha256"] = "0" * 64
    store.objects[(LANDING, success)]["Body"] = json.dumps(body).encode()

    result = _land(store, Ledger(), export_date=LATER)
    assert result.landed == ("2026-12-06-v1",)
    assert result.rejected == ("2026-12-02-v2",)
    assert not any("-v2/" in k for k in _raw(store))
    with pytest.raises(landing.DropRejected):
        _land(store, version=2, lookback_days=0)


def test_rerun_on_another_day_rewrites_the_same_keys(store: FakeS3) -> None:
    _land(store, Ledger(), lookback_days=0)
    first = _data(store)
    _land(
        store,
        Ledger(),
        ingestion_ts=INGESTED + timedelta(days=3),
        now=NOW + timedelta(days=3),
        lookback_days=0,
    )
    assert _data(store) == first
    assert all("/dt=2026-12-02/" in key for key in _raw(store))


def test_a_drop_released_after_now_is_not_taken(store: FakeS3) -> None:
    early = datetime(2026, 12, 3, 4, 59, tzinfo=UTC)  # released at 05:00Z
    with pytest.raises(landing.DropNotReady):
        _land(store, now=early, lookback_days=0)
    assert _raw(store) == {}
    by_table = landing._contracts_for(OPS, None)
    assert (
        landing.drop_status(store, LANDING, OPS, DAY, by_table, now=early) == "waiting"
    )


def test_status_is_ready_waiting_or_overdue(store: FakeS3) -> None:
    by_table = landing._contracts_for(OPS, None)
    assert landing.drop_status(store, LANDING, OPS, DAY, by_table, now=NOW) == "ready"
    missing = DAY - timedelta(days=20)
    # Expected release 02:00 local plus a 12-hour deadline: 17:00Z the next day.
    due = datetime(2026, 11, 13, 17, tzinfo=UTC)
    assert (
        landing.drop_status(store, LANDING, OPS, missing, by_table, now=due)
        == "waiting"
    )
    assert (
        landing.drop_status(
            store, LANDING, OPS, missing, by_table, now=due + timedelta(seconds=1)
        )
        == "overdue"
    )


def test_version_2_lands_beside_version_1_and_leaves_it_untouched(
    store: FakeS3, generated: Path
) -> None:
    first = Ledger()
    _land(store, first, lookback_days=0)
    v1 = {k: v for k, v in _data(store).items() if "-v1/" in k}
    _add_version_2(store, generated)
    second = Ledger()
    result = _land(store, second, lookback_days=0)

    assert result.landed == ("2026-12-02-v2",)
    assert {k: v for k, v in _data(store).items() if "-v1/" in k} == v1
    assert any("execution_id=2026-12-02-v2/" in k for k in _raw(store))
    report = coverage_report(
        "daily",
        [*first.records, *second.records],
        datasets=report_datasets(OPS),
        as_of=NOW,
        cadence=SOURCE_CADENCES[OPS]["daily"],
    )
    assert report.overlaps == ()
    assert report.rerun_windows == (bioguardia.export_window(DAY),)


def test_an_unreleased_version_2_does_not_hide_a_released_version_1(
    store: FakeS3, generated: Path
) -> None:
    _add_version_2(store, generated)
    result = _land(store, now=BETWEEN_RELEASES, lookback_days=0)
    assert result.landed == ("2026-12-02-v1",)
    assert not any("-v2/" in k for k in _raw(store))


def test_a_later_run_lands_a_released_version_2_once(
    store: FakeS3, generated: Path
) -> None:
    _land(store, lookback_days=0)
    _add_version_2(store, generated)

    first = _land(store, export_date=LATER)
    assert first.landed == ("2026-12-06-v1", "2026-12-02-v2")
    second = _land(store, export_date=LATER)
    assert second.landed == ("2026-12-06-v1",)
    assert second.skipped == ("2026-12-02-v2",)


def test_a_version_2_older_than_the_lookback_is_not_picked_up(
    store: FakeS3, generated: Path
) -> None:
    _add_version_2(store, generated)
    result = _land(store, export_date=TOO_LATE)
    assert result.landed == (f"{TOO_LATE.isoformat()}-v1",)
    assert not any("-v2/" in k for k in _raw(store))
    # DAY is the date that has just left the window: its version 2 is logged.
    assert result.outside_lookback == "2026-12-02-v2"
    _land(store, version=2, lookback_days=0)
    assert _land(store, export_date=TOO_LATE).outside_lookback is None


def test_an_explicit_version_lands_that_version(store: FakeS3, generated: Path) -> None:
    _add_version_2(store, generated)
    assert _land(store, version=1, lookback_days=0).landed == ("2026-12-02-v1",)
    assert _land(store, version=2, lookback_days=0).landed == ("2026-12-02-v2",)


def test_window_start_must_be_local_midnight() -> None:
    start, _ = bioguardia.export_window(DAY)
    assert landing.export_date_of_window(start) == DAY
    with pytest.raises(landing.LandingError):
        landing.export_date_of_window(start + timedelta(hours=1))


def test_coverage_report_counts_a_drop_not_its_tables() -> None:
    """``canopy_surveys`` is absent by design on most days: not a gap."""
    cadence = SOURCE_CADENCES[OPS]["daily"]
    start, end = bioguardia.export_window(bioguardia.FIRST_EXPORT_DATE)
    rows = [
        CoverageRecord(OPS, "reserves", "x-v1", "daily", start, end, 1),
        CoverageRecord(OPS, bioguardia.DROP_DATASET, "x-v1", "daily", start, end, 1),
    ]
    as_of = end + cadence.run_delay
    report = coverage_report(
        "daily", rows, datasets=report_datasets(OPS), as_of=as_of, cadence=cadence
    )
    assert report.clean
    missing = coverage_report(
        "daily",
        rows,
        datasets=report_datasets(OPS),
        as_of=as_of + timedelta(days=1),
        cadence=cadence,
    )
    assert [gap.missing_datasets for gap in missing.gaps] == [
        (bioguardia.DROP_DATASET,)
    ]


def test_cadence_matches_the_sensor_deadline() -> None:
    for source in bioguardia.SOURCES:
        cadence = SOURCE_CADENCES[source]["daily"]
        assert cadence.first_start == datetime(2026, 11, 26, 3, tzinfo=UTC)
        assert cadence.run_delay == (
            bioguardia.RELEASE_LAG[source] + bioguardia.RELEASE_DEADLINE
        )


def test_logs_carry_no_record_value(
    store: FakeS3, caplog: pytest.LogCaptureFixture
) -> None:
    """A value planted in a free-text field never reaches a log line."""
    canary = "CANARY-ODP94-PLANTED-VALUE"
    key = _table_key(store, "incidents")
    text = gzip.decompress(store.objects[(LANDING, key)]["Body"]).decode()
    header = text.split("\n", 1)[0].split(",")
    row = ["INC-X", "RSV-1", "ZON-1", "poaching", "high", "2026-12-02T10:00:00-03:00"]
    row += [""] * (len(header) - len(row))
    row[header.index("notes")] = canary
    row[header.index("incident_id")] = canary  # also a key value
    body = gzip.compress((text + ",".join(row) + "\n").encode())
    store.objects[(LANDING, key)]["Body"] = body
    manifest = _manifest(store)
    entry = next(t for t in manifest["tables"] if t["table"] == "incidents")
    entry["rows"] += 1
    entry["bytes"], entry["sha256"] = len(body), hashlib.sha256(body).hexdigest()
    _put_manifest(store, manifest)

    # A CLI test earlier in the session may have set propagate=False on this
    # logger (configure_cli_logging), so attach the capture handler directly.
    logger = logging.getLogger("open_data_platform.ingestion")
    caplog.set_level("INFO", logger=logger.name)
    logger.addHandler(caplog.handler)
    try:
        _land(store, Ledger(), lookback_days=0)
    finally:
        logger.removeHandler(caplog.handler)

    assert "stage=drop_landed" in caplog.text
    assert canary not in caplog.text
    sidecar = next(
        k for k in _raw(store) if k.startswith("quarantine/") and "incidents" in k
    )
    assert canary.encode() in store.objects[(RAW, sidecar)]["Body"]


# --- The failure line (ODP-219) ----------------------------------------------------

RUN_ID = "scheduled__2026-12-03T03:00:00+00:00"
CPF, EMAIL, PASSWORD = "111.444.777-35", "ana.souza@example.com", "s3cr3t-Pa55-word"


@pytest.fixture
def cli(monkeypatch: pytest.MonkeyPatch, capfd):
    """Run the CLI on a store; returns the exit status, stderr and its line."""
    for name, value in {
        "ODP_LANDING_BUCKET": LANDING,
        "ODP_RAW_BUCKET": RAW,
        "AIRFLOW_CTX_DAG_RUN_ID": RUN_ID,
        "POSTGRES_USER": "odp",
        "POSTGRES_PASSWORD": PASSWORD,
    }.items():
        monkeypatch.setenv(name, value)
    monkeypatch.delenv("ODP_BIOGUARDIA_LANDING_WORK_DIR", raising=False)

    def run(client: object, command: str, day: date, *more: str):
        monkeypatch.setattr(
            "open_data_platform.object_storage.client_from_env",
            lambda _env, _config=None: client,
        )
        argv = [command, "--source", OPS, "--export-date", day.isoformat(), *more]
        status = landing.main(argv)
        err = capfd.readouterr().err
        lines = err.splitlines()
        found = [i for i, x in enumerate(lines) if x.startswith("event=step_failed")]
        assert found in ([], [len(lines) - 1])  # one line at most, and the last
        fields = shlex.split(lines[-1]) if found else []
        return status, err, dict(field.split("=", 1) for field in fields[0:])

    return run


def _refuses(exc: Exception):
    class Refusing(FakeS3):
        def list_objects_v2(self, **_kwargs: object) -> dict[str, object]:
            raise exc

    return Refusing()


def _s3_error(code: str) -> ClientError:
    text = f"{EMAIL} {CPF} {PASSWORD}"
    return ClientError({"Error": {"Code": code, "Message": text}}, "ListObjectsV2")


@pytest.mark.parametrize("command", ["status", "land"])
@pytest.mark.parametrize(
    ("exc", "kind"),
    [
        (_s3_error("InvalidAccessKeyId"), "s3_access_denied"),
        (EndpointConnectionError(endpoint_url="http://minio:9000"), "s3_unavailable"),
        (ValueError(f"{EMAIL} {CPF} {PASSWORD}"), "unexpected"),
        (landing.LandingError(f"{EMAIL} {CPF} {PASSWORD}"), "configuration"),
    ],
)
def test_a_failed_landing_step_ends_with_one_line(cli, command, exc, kind) -> None:
    status, _, line = cli(_refuses(exc), command, DAY, *NO_LEDGER[command])
    assert status == 1
    assert (line["run_id"], line["source_id"]) == (RUN_ID, OPS)
    assert line["step"] == {"status": "wait-for-drop", "land": "land-drop"}[command]
    assert line["error_type"] == kind and line["message"]
    assert not any(value in str(line) for value in (CPF, EMAIL, PASSWORD))


NO_LEDGER = {"status": (), "land": ("--no-coverage", "--lookback-days", "0")}


def test_the_sensor_writes_a_line_only_when_it_gives_up(cli, store: FakeS3) -> None:
    status, _, line = cli(store, "status", date(2020, 1, 1))
    assert (status, line["error_type"]) == (landing.OVERDUE_EXIT_CODE, "drop_overdue")
    assert "2020-01-01: no released drop by the release deadline" in line["message"]
    assert cli(store, "status", date(2100, 1, 1))[::2] == (landing.WAIT_EXIT_CODE, {})
    status, _, line = cli(store, "land", date(2020, 1, 1), *NO_LEDGER["land"])
    assert (status, line["error_type"]) == (landing.WAIT_EXIT_CODE, "drop_overdue")


def test_a_rejected_drop_names_its_table(cli, store: FakeS3) -> None:
    del store.objects[(LANDING, _table_key(store, "incidents"))]
    # Released in 2026-12: the CLI reads the real clock.
    manifest = _manifest(store)
    _put_manifest(store, {**manifest, "released_at": "2020-01-01T00:00:00+00:00"})
    status, _, line = cli(store, "land", DAY, *NO_LEDGER["land"])
    assert status == landing.REJECTED_EXIT_CODE
    assert (line["error_type"], line["dataset"]) == ("input_rejected", "incidents")
    # A file the store no longer has is not an S3 failure either.
    del store.objects[(LANDING, _prefix() + "_manifest.json")]
    status, _, line = cli(store, "status", DAY)
    assert status == landing.REJECTED_EXIT_CODE
    assert line["error_type"] == "input_rejected"
    assert line["message"].endswith("_manifest.json is missing")


def test_a_rejected_version_2_keeps_its_reason_without_a_line(
    cli, store: FakeS3, generated: Path
) -> None:
    """The run succeeds, and its log is the only place that says why."""
    _add_version_2(store, generated)
    _put_manifest(store, {**_manifest(store, 2), "table_count": 1}, 2)
    for key, item in store.objects.items():
        if key[1].endswith("_manifest.json"):
            item["Body"] = item["Body"].replace(
                b'"released_at":"2026', b'"released_at":"2020'
            )
            success = (LANDING, key[1].replace("_manifest.json", "_SUCCESS"))
            body = json.loads(store.objects[success]["Body"])
            body["manifest_sha256"] = hashlib.sha256(item["Body"]).hexdigest()
            store.objects[success]["Body"] = json.dumps(body).encode()
    status, err, line = cli(store, "land", LATER, "--no-coverage")
    assert (status, line) == (0, {})
    assert f"{OPS} 2026-12-02 v2: table_count does not match" in err


def test_a_refused_ledger_login_is_named(cli, store: FakeS3, monkeypatch) -> None:
    import psycopg

    def refuse(**_kwargs: object) -> None:
        text = f'FATAL:  password authentication failed for user "{EMAIL}"'
        raise psycopg.OperationalError(text)

    monkeypatch.setattr(psycopg, "connect", refuse)
    manifest = _manifest(store)
    _put_manifest(store, {**manifest, "released_at": "2020-01-01T00:00:00+00:00"})
    status, _, line = cli(store, "land", DAY, "--lookback-days", "0")
    assert (status, line["error_type"]) == (1, "postgres_login")
    assert EMAIL not in str(line)


# --- References to species and zones of the same drop (ODP-189) -------------------


def _rewrite(s3: FakeS3, table: str, edit, version: int = 1) -> None:
    """Replace a CSV table of the landed drop with ``edit(header, rows)``."""
    manifest = _manifest(s3, version)
    entry = next(t for t in manifest["tables"] if t["table"] == table)
    key = _prefix(version) + entry["file"]
    text = gzip.decompress(s3.objects[(LANDING, key)]["Body"]).decode()
    header, *rows = csv.reader(io.StringIO(text))
    rows = edit(header, rows)
    out = io.StringIO()
    csv.writer(out, lineterminator="\n").writerows([header, *rows])
    body = gzip.compress(out.getvalue().encode(), mtime=0)
    s3.objects[(LANDING, key)]["Body"] = body
    entry["rows"], entry["bytes"] = len(rows), len(body)
    entry["sha256"] = hashlib.sha256(body).hexdigest()
    _put_manifest(s3, manifest, version)


def _set_zone(zone: str, row: int = 0):
    def edit(header: list[str], rows: list[list[str]]) -> list[list[str]]:
        rows[row][header.index("zone_id")] = zone
        return rows

    return edit


def _missing(s3: FakeS3, version: int = 1) -> list[tuple[str, int, str]]:
    """(table, record index, field) of each staged ``missing_reference``."""
    found = []
    for key, body in _raw(s3).items():
        if not key.startswith("quarantine/") or f"-v{version}/" not in key:
            continue
        for line in body.decode().splitlines():
            finding = json.loads(line)
            if finding["reason"] == "missing_reference":
                found.append(
                    (key.split("/")[2], finding["record_index"], finding["field"])
                )
    return sorted(found)


def _planted(generated: Path, version: int) -> list[str]:
    path = generated / "evaluation" / drop_prefix(OPS, DAY, version) / "planted.json"
    return [
        d["table"]
        for d in json.loads(path.read_text())["record_defects"]
        if d["defect"] == "orphan_fk" and d["table"] != "zones"
    ]


def test_a_missing_zone_is_flagged_and_its_id_stays_in_the_sidecar(
    store: FakeS3, generated: Path, caplog: pytest.LogCaptureFixture
) -> None:
    assert _planted(generated, 1) == []
    planted = "ZON-PLANTED-189"
    _rewrite(store, "devices", _set_zone(planted, row=3))
    logger = logging.getLogger("open_data_platform.ingestion")
    caplog.set_level("INFO", logger=logger.name)
    logger.addHandler(caplog.handler)
    try:
        _land(store, lookback_days=0)
    finally:
        logger.removeHandler(caplog.handler)
    assert _missing(store) == [("devices", 3, "zone_id")]
    assert "stage=drop_landed" in caplog.text
    assert planted not in caplog.text


def test_the_order_of_the_manifest_does_not_change_the_findings(
    store: FakeS3,
) -> None:
    _rewrite(store, "devices", _set_zone("ZON-X"))
    results = []
    for parents_last in (False, True):
        manifest = _manifest(store)
        manifest["tables"].sort(
            key=lambda t: (t["table"] in {"species", "zones"}) == parents_last
        )
        _put_manifest(store, manifest)
        _land(store, lookback_days=0)
        results.append(
            {k: v for k, v in _data(store).items() if k.startswith("quarantine/")}
        )
    assert results[0] == results[1]
    assert _missing(store) == [("devices", 0, "zone_id")]


def test_version_2_is_checked_against_its_own_zones(
    store: FakeS3, generated: Path
) -> None:
    """The zone is only in version 2, and version 1 is judged without it."""
    assert _planted(generated, 2) == []
    _add_version_2(store, generated)

    def add_zone(header: list[str], rows: list[list[str]]) -> list[list[str]]:
        new = list(rows[0])
        new[header.index("zone_id")] = "ZON-NEW"
        return [*rows, new]

    _rewrite(store, "zones", add_zone, version=2)
    for version in (1, 2):
        _rewrite(store, "devices", _set_zone("ZON-NEW"), version=version)
        _land(store, lookback_days=0, version=version)
    assert _missing(store, 1) == [("devices", 0, "zone_id")]
    assert _missing(store, 2) == []


@pytest.mark.parametrize("table", ["species", "zones"])
def test_a_drop_whose_species_or_zones_file_has_no_ids_is_rejected(
    store: FakeS3, table: str
) -> None:
    _rewrite(store, table, lambda header, rows: [])
    _assert_rejected(store, Ledger(), f"{table}.csv.gz has no ids")


# --- Dates against the export date of the drop (ODP-196) ---------------------------


def _set_cell(column: str, value: str, row: int = 0):
    def edit(header: list[str], rows: list[list[str]]) -> list[list[str]]:
        rows[row][header.index(column)] = value
        return rows

    return edit


def _date_findings(s3: FakeS3, day: date, version: int) -> list[tuple[str, int, str]]:
    """(table, record index, field) of the staged findings on ``updated_at``."""
    folder = f"/execution_id={day.isoformat()}-v{version}/"
    found = []
    for key, body in _raw(s3).items():
        if key.startswith("quarantine/") and folder in key:
            for line in body.decode().splitlines():
                item = json.loads(line)
                if (item["reason"], item["field"]) == ("out_of_range", "updated_at"):
                    found.append(
                        (key.split("/")[2], item["record_index"], item["field"])
                    )
    return sorted(found)


def test_a_date_in_2099_is_flagged_and_stays_in_the_sidecar(
    store: FakeS3, caplog: pytest.LogCaptureFixture
) -> None:
    planted = "2099-07-08T09:10:11-03:00"
    _rewrite(store, "devices", _set_cell("updated_at", planted, row=3))
    logger = logging.getLogger("open_data_platform.ingestion")
    caplog.set_level("INFO", logger=logger.name)
    logger.addHandler(caplog.handler)
    try:
        _land(store, lookback_days=0)
    finally:
        logger.removeHandler(caplog.handler)
    assert _date_findings(store, DAY, 1) == [("devices", 3, "updated_at")]
    assert "stage=drop_landed" in caplog.text
    assert "2099" not in caplog.text
    folder = f"raw/{OPS}/devices/dt=2026-12-02/execution_id=2026-12-02-v1/"
    landed = store.objects[(RAW, folder + "devices.csv.gz")]["Body"]
    assert planted in gzip.decompress(landed).decode()


def test_each_drop_is_checked_against_its_own_export_date(
    store: FakeS3, generated: Path
) -> None:
    """A lookback version 2 uses its date, not the date of the run."""
    _add_version_2(store, generated)
    next_day = f"{(DAY + timedelta(days=1)).isoformat()}T00:00:00-03:00"
    last_moment = f"{DAY.isoformat()}T23:59:59-03:00"
    _rewrite(store, "devices", _set_cell("updated_at", next_day, row=0), version=2)
    _rewrite(store, "devices", _set_cell("updated_at", last_moment, row=1), version=2)
    result = _land(store, export_date=LATER)
    assert result.landed == (f"{LATER.isoformat()}-v1", f"{DAY.isoformat()}-v2")
    assert _date_findings(store, DAY, 2) == [("devices", 0, "updated_at")]
    assert _date_findings(store, LATER, 1) == []


def test_bounds_that_cross_on_the_export_date_land_nothing(store: FakeS3) -> None:
    contracts = [
        replace(
            contract,
            fields=tuple(
                replace(f, minimum=DAY + timedelta(days=1))
                if (contract.dataset, f.name) == ("zones", "updated_at")
                else f
                for f in contract.fields
            ),
        )
        for contract in load_contracts()
    ]
    ledger = Ledger()
    with pytest.raises(ContractError, match="zones: updated_at: minimum is above"):
        _land(store, ledger, lookback_days=0, contracts=contracts)
    assert _raw_writes(store) == []
    assert ledger.calls == []

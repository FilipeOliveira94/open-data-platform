"""Bronze for the BioGuardia export drops (ODP-95), against landed drops in fake S3.

The drops are generated and landed by the real generator and landing
(ODP-94), so the layout, markers, metadata and sidecars are the ones Bronze
meets in MinIO. Spark is not run here: the tests check the plan (what is
listed, read, staged and registered) and the rendered SQL.
"""

from __future__ import annotations

import copy
import csv
import gzip
import io
import json
from collections.abc import Callable
from datetime import UTC, date, datetime
from pathlib import Path

import pytest
from fake_s3 import FakeS3

from open_data_platform.contracts.load import load_bronze_contracts
from open_data_platform.contracts.model import DataContract
from open_data_platform.ingestion import bioguardia
from open_data_platform.ingestion.bioguardia import landing
from open_data_platform.lakehouse import bronze_drops, refresh
from open_data_platform.lakehouse.bronze import (
    BronzeError,
    BronzeParseError,
    DatasetPromotion,
    bronze_columns,
    promote_bronze,
)
from open_data_platform.lakehouse.iceberg_catalog import TableShape
from open_data_platform.lakehouse.promotion_registry import (
    InMemoryPromotionRegistry,
)
from open_data_platform.lakehouse.quarantine_stage import iter_quarantine_rows
from open_data_platform.simulators.bioguardia.drop import (
    DirectoryTarget,
    generate_drop,
)
from open_data_platform.simulators.bioguardia.world import WorldConfig, build_world

OPS = bioguardia.OPS_SOURCE
LANDING = "odp-landing"
RAW = "odp-raw"
WAREHOUSE = "odp-warehouse"
DAY = date(2026, 12, 2)
LATER = date(2026, 12, 6)
NOW = datetime(2026, 12, 12, 12, tzinfo=UTC)
INGESTED = datetime(2026, 12, 12, 12, 30, tzinfo=UTC)
RUN = "run-1"
EXECUTIONS = ("2026-12-02-v1", "2026-12-02-v2", "2026-12-06-v1")
MANIFESTS = f"raw/{OPS}/export_manifest/"


def _manifest_key(execution_id: str) -> str:
    dt = execution_id[:10]
    return f"{MANIFESTS}dt={dt}/execution_id={execution_id}/manifest.json"


def _table_prefix(dataset: str, execution_id: str) -> str:
    dt = execution_id[:10]
    return f"raw/{OPS}/{dataset}/dt={dt}/execution_id={execution_id}/"


@pytest.fixture(scope="module")
def generated(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """Small clean ops drops on disk: DAY v1 and v2, LATER v1."""
    root = tmp_path_factory.mktemp("bioguardia-bronze")
    world = build_world(WorldConfig(seed=11, scale=0.003))
    for day, version in ((DAY, 1), (DAY, 2), (LATER, 1)):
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


def _upload(s3: FakeS3, root: Path, wanted: set[tuple[date, int]]) -> None:
    for path in sorted(root.rglob("*")):
        if not path.is_file():
            continue
        key = path.relative_to(root).as_posix()
        day = date.fromisoformat(key.split("export_date=")[1][:10])
        version = int(key.split("export_version=")[1].split("/")[0])
        if (day, version) in wanted:
            s3.put_object(Bucket=LANDING, Key=key, Body=path.read_bytes())


def _land(s3: FakeS3, export_date: date) -> tuple[str, ...]:
    result = landing.land(
        s3,  # type: ignore[arg-type]
        landing_bucket=LANDING,
        raw_bucket=RAW,
        source_id=OPS,
        export_date=export_date,
        now=NOW,
        ingestion_ts=INGESTED,
        lookback_days=0,
    )
    return result.landed


@pytest.fixture(scope="module")
def landed(generated: Path) -> FakeS3:
    """Raw holds the three landed drops, as the ODP-94 landing wrote them."""
    s3 = FakeS3()
    s3.buckets.update({RAW, WAREHOUSE})
    _upload(s3, generated / "landing", {(DAY, 1), (LATER, 1)})
    assert _land(s3, DAY) == ("2026-12-02-v1",)
    _upload(s3, generated / "landing", {(DAY, 2)})
    assert _land(s3, DAY) == ("2026-12-02-v2",)
    assert _land(s3, LATER) == ("2026-12-06-v1",)
    for bucket, key in [k for k in s3.objects if k[0] == LANDING]:
        del s3.objects[(bucket, key)]
    return s3


@pytest.fixture
def raw(landed: FakeS3) -> FakeS3:
    """A copy of the landed store that one test may change."""
    s3 = copy.deepcopy(landed)
    s3.calls.clear()
    s3.reads.clear()
    s3.uploads.clear()
    return s3


def _contract(dataset: str) -> DataContract:
    return next(
        c for c in load_bronze_contracts() if (c.source_id, c.dataset) == (OPS, dataset)
    )


def _index(
    s3: FakeS3,
    registered: tuple[str, ...] = (),
    *,
    full_rebuild: bool = False,
) -> bronze_drops.DropIndex:
    return bronze_drops.drop_index(
        s3,  # type: ignore[arg-type]
        raw_bucket=RAW,
        source_id=OPS,
        registered_manifests={_manifest_key(e): "etag" for e in registered},
        full_rebuild=full_rebuild,
    )


class Uploads(dict[str, str]):
    """Staged files by warehouse key, read before Bronze deletes the local copy."""

    def __call__(self, local: Path, key: str) -> None:
        assert key not in self
        self[key] = local.read_text(encoding="utf-8")


def _no_table(_table: str) -> TableShape | None:
    return None


def _promote(
    s3: FakeS3,
    dataset: str,
    tmp_path: Path,
    *,
    index: bronze_drops.DropIndex | None = None,
    registered: dict[str, str] | None = None,
    full_rebuild: bool = False,
    shape: Callable[[str], TableShape | None] | None = _no_table,
    uploads: Uploads | None = None,
) -> tuple[DatasetPromotion, str | None, Uploads]:
    staged = Uploads() if uploads is None else uploads
    entry, script = bronze_drops.promote_drop_dataset(
        s3,  # type: ignore[arg-type]
        _contract(dataset),
        _index(s3, full_rebuild=full_rebuild) if index is None else index,
        registered=registered or {},
        warehouse_bucket=WAREHOUSE,
        run_label=RUN,
        full_rebuild=full_rebuild,
        staging_dir=tmp_path,
        upload=staged,
        table_shape=shape,
    )
    return entry, None if script is None else script[1], staged


def _manifest(s3: FakeS3, execution_id: str) -> dict:
    return json.loads(s3.objects[(RAW, _manifest_key(execution_id))]["Body"])


def _entry(s3: FakeS3, execution_id: str, dataset: str) -> dict:
    tables = _manifest(s3, execution_id)["tables"]
    return next(t for t in tables if t["table"] == dataset)


def _raw_key(s3: FakeS3, execution_id: str, dataset: str) -> str:
    return (
        _table_prefix(dataset, execution_id) + _entry(s3, execution_id, dataset)["file"]
    )


def _csv_rows(s3: FakeS3, key: str) -> list[dict[str, str]]:
    body = gzip.decompress(s3.objects[(RAW, key)]["Body"]).decode("utf-8")
    return list(csv.DictReader(io.StringIO(body, newline="")))


def _rewrite_gzip(s3: FakeS3, key: str, edit: Callable[[str], str]) -> None:
    item = s3.objects[(RAW, key)]
    text = gzip.decompress(item["Body"]).decode("utf-8")
    item["Body"] = gzip.compress(edit(text).encode("utf-8"))


# --- Which drops a run reads ------------------------------------------------------


def test_every_marked_drop_is_a_candidate_until_its_manifest_is_registered(
    raw: FakeS3,
) -> None:
    assert _index(raw).candidates == tuple(
        _manifest_key(e).removesuffix("manifest.json") for e in EXECUTIONS
    )
    later_only = _index(raw, ("2026-12-02-v1", "2026-12-02-v2"))
    assert later_only.candidates == (_table_prefix("export_manifest", EXECUTIONS[2]),)
    rebuild = _index(raw, EXECUTIONS, full_rebuild=True)
    assert len(rebuild.candidates) == 3


def test_a_drop_without_its_marker_is_not_a_candidate(raw: FakeS3) -> None:
    del raw.objects[
        (RAW, _table_prefix("export_manifest", EXECUTIONS[2]) + "_COMPLETE")
    ]
    assert [c.split("execution_id=")[1] for c in _index(raw).candidates] == [
        "2026-12-02-v1/",
        "2026-12-02-v2/",
    ]


def test_an_unexpected_object_in_the_manifest_dataset_fails(raw: FakeS3) -> None:
    stray = _table_prefix("export_manifest", EXECUTIONS[0]) + "extra.json"
    raw.put_object(Bucket=RAW, Key=stray, Body=b"{}")
    with pytest.raises(BronzeError, match="unexpected object"):
        _index(raw)


def test_a_run_lists_the_manifests_and_only_the_candidate_table_prefixes(
    raw: FakeS3, tmp_path: Path
) -> None:
    index = _index(raw, ("2026-12-02-v1", "2026-12-02-v2"))
    entry, sql, _ = _promote(raw, "incidents", tmp_path, index=index)

    listed = [key for op, _b, key in raw.calls if op == "list_objects_v2"]
    assert listed == [MANIFESTS, _table_prefix("incidents", EXECUTIONS[2])]
    assert [o.raw_object_key for o in entry.objects] == [
        _raw_key(raw, EXECUTIONS[2], "incidents")
    ]
    assert sql is not None and "2026-12-02" not in sql
    # Only the candidate's manifest is read; registered drops are never opened.
    assert _manifest_key(EXECUTIONS[0]) not in raw.reads


# --- Table datasets ---------------------------------------------------------------


def test_each_execution_is_one_partition_overwrite_with_the_manifest_rows(
    raw: FakeS3, tmp_path: Path
) -> None:
    entry, sql, _ = _promote(raw, "incidents", tmp_path)

    keys = [_raw_key(raw, e, "incidents") for e in EXECUTIONS]
    rows = [_entry(raw, e, "incidents")["rows"] for e in EXECUTIONS]
    assert [o.raw_object_key for o in entry.objects] == keys
    assert [o.row_count for o in entry.objects] == rows
    assert entry.rows_staged == sum(rows)
    assert entry.objects_listed == 3
    assert entry.script == "bioguardia_ops__incidents.sql"
    assert sql is not None
    assert "CREATE TABLE IF NOT EXISTS bronze.`bioguardia_ops__incidents` (" in sql
    assert "PARTITIONED BY (`dt`, `execution_id`)" in sql
    for execution_id in EXECUTIONS:
        partition = (
            f"PARTITION (`dt` = '{execution_id[:10]}', "
            f"`execution_id` = '{execution_id}')"
        )
        assert sql.count(partition) == 1
    assert sql.count("INSERT OVERWRITE bronze.`bioguardia_ops__incidents`") == 3
    assert "mode 'FAILFAST'" in sql and "multiLine 'true'" in sql
    assert "monotonically_increasing_id() & 8589934591" in sql
    assert sql.rstrip().endswith(
        "SELECT COUNT(*) AS row_count FROM bronze.`bioguardia_ops__incidents`;"
    )


@pytest.mark.parametrize("full_rebuild", [False, True])
def test_each_partition_is_checked_against_the_manifest_count(
    raw: FakeS3, tmp_path: Path, full_rebuild: bool
) -> None:
    shape = None if full_rebuild else _no_table
    _entry_, sql, _ = _promote(
        raw, "incidents", tmp_path, full_rebuild=full_rebuild, shape=shape
    )
    assert sql is not None
    checks = [line for line in sql.splitlines() if "assert_true(COUNT(*) =" in line]
    assert len(checks) == 3
    for execution_id, check in zip(EXECUTIONS, checks, strict=True):
        rows = _entry(raw, execution_id, "incidents")["rows"]
        assert check.startswith(f"SELECT assert_true(COUNT(*) = {rows}, ")
        assert (
            f"WHERE `dt` = '{execution_id[:10]}' AND `execution_id` = '{execution_id}';"
        ) in check
    repair = "rerun make live-rebuild" if full_rebuild else "next refresh rewrites"
    assert all(repair in check for check in checks)
    # Each check follows its own write: the next check after a PARTITION line
    # names the same execution.
    if not full_rebuild:
        lines = sql.splitlines()
        for i, line in enumerate(lines):
            if line.startswith("PARTITION ("):
                execution = line.split("`execution_id` = '")[1].split("'")[0]
                after = next(x for x in lines[i:] if "assert_true(COUNT" in x)
                assert f"`execution_id` = '{execution}';" in after


def test_the_manifest_partition_is_checked_against_its_table_count(
    raw: FakeS3, tmp_path: Path
) -> None:
    _entry_, sql, _ = _promote(raw, "export_manifest", tmp_path)
    assert sql is not None
    tables = len(_manifest(raw, EXECUTIONS[0])["tables"])
    assert (
        f"SELECT assert_true(COUNT(*) = {tables}, 'bioguardia_ops.export_manifest "
        f"{EXECUTIONS[0]}: " in sql
    )


def test_a_row_count_that_is_not_a_count_is_never_rendered() -> None:
    bad = bronze_drops._ManifestRows(  # noqa: SLF001
        dt="2026-12-02",
        execution_id="2026-12-02-v1",
        key=_manifest_key("2026-12-02-v1"),
        etag="0" * 32,
        rows=True,  # type: ignore[arg-type]
        ingestion_ts="2026-12-12T12:30:00Z",
        completed_at="2026-12-12T12:30:00Z",
        staging_key="bronze/_staging/run-1/x.rows.jsonl",
    )
    with pytest.raises(BronzeError, match="not a count"):
        bronze_drops._count_check("bronze.`t`", "s.d", bad)  # noqa: SLF001


def test_a_registered_table_execution_is_not_written_again(
    raw: FakeS3, tmp_path: Path
) -> None:
    done = {_raw_key(raw, EXECUTIONS[0], "incidents"): "etag"}
    entry, sql, _ = _promote(raw, "incidents", tmp_path, registered=done)
    assert [
        o.raw_object_key.split("execution_id=")[1][:13] for o in entry.objects
    ] == list(EXECUTIONS[1:])
    assert sql is not None and "'2026-12-02-v1'" not in sql


def test_no_row_value_reaches_the_sql(raw: FakeS3, tmp_path: Path) -> None:
    """AGENTS.md section 8: values stay in the files Spark reads by path."""
    for dataset, columns in (
        ("incidents", ("notes",)),
        ("staff", ("full_name", "cpf", "email")),
        ("citizen_reporters", ("full_name", "cpf", "phone")),
    ):
        _entry_, sql, staged = _promote(raw, dataset, tmp_path)
        assert sql is not None
        values = {
            row[column]
            for execution_id in EXECUTIONS
            for row in _csv_rows(raw, _raw_key(raw, execution_id, dataset))
            for column in columns
            if len(row[column]) >= 6
        }
        assert values, dataset
        leaked = sorted(v for v in values if v in sql)
        assert leaked == [], dataset
        for text in staged.values():
            assert not any(v in text for v in values)


def test_a_jsonl_table_is_read_as_text_and_rejects_keys_outside_the_manifest(
    raw: FakeS3, tmp_path: Path
) -> None:
    _entry_, sql, _ = _promote(raw, "camera_trap_images", tmp_path)
    assert sql is not None
    assert "USING text" in sql and "USING json\n" not in sql.split("reasons_")[0]
    assert "from_json(value, 'MAP<STRING, STRING>'" in sql
    assert "map_filter(m, (k, v) -> NOT array_contains(array(" in sql
    columns = [
        c["name"] for c in _entry(raw, EXECUTIONS[0], "camera_trap_images")["columns"]
    ]
    allowed = ", ".join(f"'{c}'" for c in columns)
    assert f"array({allowed})" in sql


def test_a_csv_header_that_differs_from_the_manifest_fails(
    raw: FakeS3, tmp_path: Path
) -> None:
    key = _raw_key(raw, EXECUTIONS[0], "incidents")

    def swap(text: str) -> str:
        header, rest = text.split("\n", 1)
        names = header.split(",")
        names[0], names[1] = names[1], names[0]
        return ",".join(names) + "\n" + rest

    _rewrite_gzip(raw, key, swap)
    with pytest.raises(BronzeParseError, match="CSV header does not match") as caught:
        _promote(raw, "incidents", tmp_path)
    assert key in str(caught.value)


def test_the_table_marker_must_list_the_file(raw: FakeS3, tmp_path: Path) -> None:
    marker = _table_prefix("incidents", EXECUTIONS[0]) + "_COMPLETE"
    body = json.loads(raw.objects[(RAW, marker)]["Body"])
    body["object_names"] = ["other.csv.gz"]
    raw.objects[(RAW, marker)]["Body"] = json.dumps(body).encode()
    with pytest.raises(BronzeError, match="marker does not list the file"):
        _promote(raw, "incidents", tmp_path)


def test_an_extra_object_in_a_table_prefix_fails(raw: FakeS3, tmp_path: Path) -> None:
    stray = _table_prefix("incidents", EXECUTIONS[0]) + "incidents_copy.csv.gz"
    raw.put_object(Bucket=RAW, Key=stray, Body=b"x")
    with pytest.raises(BronzeError, match="exactly the manifest's file"):
        _promote(raw, "incidents", tmp_path)


def test_object_metadata_must_name_the_execution(raw: FakeS3, tmp_path: Path) -> None:
    key = _raw_key(raw, EXECUTIONS[1], "incidents")
    raw.objects[(RAW, key)]["Metadata"]["execution_id"] = EXECUTIONS[0]
    with pytest.raises(BronzeParseError, match="metadata does not match"):
        _promote(raw, "incidents", tmp_path)


def test_a_malformed_ingestion_time_is_never_rendered(
    raw: FakeS3, tmp_path: Path
) -> None:
    key = _raw_key(raw, EXECUTIONS[0], "incidents")
    raw.objects[(RAW, key)]["Metadata"]["_ingestion_ts"] = "2026-12-12' OR '1"
    with pytest.raises(BronzeError, match="not in its expected format"):
        _promote(raw, "incidents", tmp_path)


# --- Quarantine sidecars ----------------------------------------------------------


def _flagged(raw: FakeS3) -> tuple[str, str, str]:
    """(dataset, execution id, sidecar key) of a landed sidecar."""
    for _bucket, key in sorted(raw.objects):
        if key.startswith(f"quarantine/{OPS}/"):
            dataset = key.split("/")[2]
            execution_id = key.split("execution_id=")[1].split("/")[0]
            return dataset, execution_id, key
    pytest.fail("the generator plants record defects; some table must flag them")


def test_sidecar_reasons_are_staged_by_record_index_and_joined(
    raw: FakeS3, tmp_path: Path
) -> None:
    dataset, execution_id, sidecar = _flagged(raw)
    entry, sql, staged = _promote(raw, dataset, tmp_path)

    reasons_key = f"bronze/_staging/{RUN}/{OPS}/{dataset}/{execution_id}.reasons.jsonl"
    assert reasons_key in entry.staging_keys
    assert entry.staging_key is None
    lines = [json.loads(line) for line in staged[reasons_key].splitlines()]
    landed = [
        json.loads(line)
        for line in raw.objects[(RAW, sidecar)]["Body"].decode().splitlines()
    ]
    assert {int(row["record_index"]) for row in lines} == {
        row["record_index"] for row in landed
    }
    assert all(isinstance(row["record_index"], str) for row in lines)
    assert sql is not None
    assert f"OPTIONS (path 's3a://{WAREHOUSE}/{reasons_key}'" in sql
    assert "LEFT JOIN `reasons_" in sql
    for row in lines:
        assert row["reasons"] not in sql


def test_a_sidecar_index_past_the_payload_fails(raw: FakeS3, tmp_path: Path) -> None:
    dataset, execution_id, sidecar = _flagged(raw)
    rows = _entry(raw, execution_id, dataset)["rows"]
    line = {"record_index": rows, "reason": "planted"}
    raw.objects[(RAW, sidecar)]["Body"] += (json.dumps(line) + "\n").encode()
    with pytest.raises(BronzeParseError, match="past the payload"):
        _promote(raw, dataset, tmp_path)


# --- The manifest dataset ---------------------------------------------------------


def test_the_manifest_lands_one_row_per_table_entry(
    raw: FakeS3, tmp_path: Path
) -> None:
    entry, sql, staged = _promote(raw, "export_manifest", tmp_path)

    assert [o.raw_object_key for o in entry.objects] == [
        _manifest_key(e) for e in EXECUTIONS
    ]
    manifest = _manifest(raw, EXECUTIONS[0])
    assert entry.objects[0].row_count == len(manifest["tables"])
    rows_key = f"bronze/_staging/{RUN}/{OPS}/export_manifest/{EXECUTIONS[0]}.rows.jsonl"
    assert rows_key in entry.staging_keys
    rows = [json.loads(line) for line in staged[rows_key].splitlines()]
    assert [row["table"] for row in rows] == [t["table"] for t in manifest["tables"]]
    assert [row["record_index"] for row in rows] == [str(i) for i in range(len(rows))]
    first = manifest["tables"][0]
    assert rows[0]["rows"] == str(first["rows"])
    assert rows[0]["sha256"] == first["sha256"]
    assert json.loads(rows[0]["columns"]) == first["columns"]
    assert rows[0]["export_date"] == "2026-12-02"
    assert rows[0]["export_version"] == "1"
    assert all(isinstance(v, str) or v is None for r in rows for v in r.values())
    assert sql is not None
    assert first["sha256"] not in sql
    assert f"OPTIONS (path 's3a://{WAREHOUSE}/{rows_key}'" in sql


def test_a_manifest_that_does_not_match_its_key_fails(raw: FakeS3) -> None:
    key = _manifest_key(EXECUTIONS[1])
    manifest = _manifest(raw, EXECUTIONS[1])
    manifest["export_version"] = 1
    raw.objects[(RAW, key)]["Body"] = json.dumps(manifest).encode()
    with pytest.raises(BronzeParseError, match="does not match its key"):
        _index(raw).drops()


@pytest.mark.parametrize(
    ("mutate", "phrase"),
    [
        (lambda t: t.append(dict(t[0])), "listed twice"),
        (lambda t: t[0].update(file="../escape.csv.gz"), "file name"),
        (lambda t: t[0].update(format="jsonl"), "format does not match"),
        (lambda t: t[0].update(rows=-1), "rows is not a count"),
        (lambda t: t[0].update(rows=True), "rows is not a count"),
        (lambda t: t[0]["columns"].append({"name": "a`b"}), "not an identifier"),
        (lambda t: t[0]["columns"].append(dict(t[0]["columns"][0])), "listed twice"),
    ],
)
def test_a_malformed_manifest_entry_fails(
    raw: FakeS3, mutate: Callable[[list[dict]], None], phrase: str
) -> None:
    key = _manifest_key(EXECUTIONS[0])
    manifest = _manifest(raw, EXECUTIONS[0])
    mutate(manifest["tables"])
    raw.objects[(RAW, key)]["Body"] = json.dumps(manifest).encode()
    with pytest.raises(BronzeParseError, match=phrase):
        _index(raw).drops()


# --- Table shape, schema evolution and rebuild ------------------------------------


def test_a_table_not_partitioned_by_execution_needs_a_rebuild(
    raw: FakeS3, tmp_path: Path
) -> None:
    columns = bronze_columns(_contract("incidents"))

    def old_spec(_table: str) -> TableShape:
        return TableShape(columns=columns, partition_columns=("dt",))

    with pytest.raises(BronzeError, match="make live-rebuild"):
        _promote(raw, "incidents", tmp_path, shape=old_spec)
    with pytest.raises(BronzeError, match="needs the table shape"):
        _promote(raw, "incidents", tmp_path, shape=None)


def test_new_contract_columns_are_added_and_the_insert_follows_the_table(
    raw: FakeS3, tmp_path: Path
) -> None:
    wanted = bronze_columns(_contract("incidents"))
    missing = wanted[-1]
    table_columns = (*wanted[:-1], "retired_field")

    def current(_table: str) -> TableShape:
        return TableShape(
            columns=table_columns, partition_columns=("dt", "execution_id")
        )

    _entry_, sql, _ = _promote(raw, "incidents", tmp_path, shape=current)
    assert sql is not None
    assert "CREATE TABLE" not in sql
    table = "bronze.`bioguardia_ops__incidents`"
    assert f"ALTER TABLE {table} ADD COLUMNS (`{missing}` STRING);" in sql
    insert = sql.split("INSERT OVERWRITE", 1)[1].split(" FROM (", 1)[0]
    targets = [c for c in (*table_columns, missing) if c not in ("dt", "execution_id")]
    selected = insert.split("SELECT ", 1)[1]
    expected = [
        "CAST(NULL AS STRING) AS `retired_field`" if c == "retired_field" else f"`{c}`"
        for c in targets
    ]
    assert selected == ", ".join(expected)


def test_a_full_rebuild_is_one_create_or_replace_over_every_execution(
    raw: FakeS3, tmp_path: Path
) -> None:
    done = {_raw_key(raw, e, "incidents"): "etag" for e in EXECUTIONS}
    entry, sql, _ = _promote(
        raw, "incidents", tmp_path, registered=done, full_rebuild=True, shape=None
    )
    assert len(entry.objects) == 3
    assert sql is not None
    assert "CREATE OR REPLACE TABLE bronze.`bioguardia_ops__incidents`" in sql
    assert "PARTITIONED BY (`dt`, `execution_id`)" in sql
    assert sql.count("UNION ALL") == 2
    assert "INSERT OVERWRITE" not in sql and "ALTER TABLE" not in sql


def test_a_full_rebuild_without_a_drop_fails(tmp_path: Path) -> None:
    empty = FakeS3()
    empty.buckets.update({RAW, WAREHOUSE})
    with pytest.raises(BronzeError, match="would empty the table"):
        _promote(empty, "incidents", tmp_path, full_rebuild=True, shape=None)


# --- Wiring into promote_bronze ---------------------------------------------------


def test_promote_bronze_writes_the_manifest_after_its_source_tables(
    raw: FakeS3, tmp_path: Path
) -> None:
    contracts = [
        _contract("export_manifest"),
        _contract("incidents"),
        _contract("staff"),
    ]
    result = promote_bronze(
        raw,  # type: ignore[arg-type]
        raw_bucket=RAW,
        warehouse_bucket=WAREHOUSE,
        contracts=contracts,
        run_label=RUN,
        work_dir=tmp_path,
        table_shape=_no_table,
    )
    assert [d.dataset for d in result.datasets] == [
        "incidents",
        "staff",
        "export_manifest",
    ]
    assert result.sql.index("bioguardia_ops__staff") < result.sql.index(
        "bioguardia_ops__export_manifest"
    )
    # The manifest dataset is listed once for the source, not once per table.
    listed = [key for op, _b, key in raw.calls if op == "list_objects_v2"]
    assert listed.count(MANIFESTS) == 1
    staged = [key for _b, key in raw.objects if key.startswith("bronze/_staging/")]
    assert staged and all(
        key.startswith(f"bronze/_staging/{RUN}/{OPS}/") for key in staged
    )


# --- Refresh: registration, recovery, and what stays out of Silver ----------------


class _Spark:
    """Records the SQL files Spark would run; fails once on request."""

    def __init__(self, fail_on: str | None = None) -> None:
        self.files: list[str] = []
        self.fail_on = fail_on

    def __call__(self, path: Path) -> None:
        self.files.append(path.name)
        if path.name == self.fail_on:
            msg = f"spark failed for {path.name}"
            raise RuntimeError(msg)


def _refresh(
    s3: FakeS3,
    registry: InMemoryPromotionRegistry,
    work: Path,
    label: str,
    spark: _Spark,
    datasets: tuple[str, ...] = ("incidents", "export_manifest"),
) -> refresh.BronzeRefresh:
    return refresh.refresh_bronze(
        s3,  # type: ignore[arg-type]
        contracts=tuple(_contract(d) for d in datasets),
        registry=registry,
        run_label=label,
        work=work / label,
        raw_bucket=RAW,
        warehouse_bucket=WAREHOUSE,
        run_spark=spark,
        table_shape=_no_table,
    )


def test_a_failed_manifest_write_reruns_only_the_manifest(
    raw: FakeS3, tmp_path: Path
) -> None:
    registry = InMemoryPromotionRegistry()
    first = _Spark(fail_on="bioguardia_ops__export_manifest.sql")
    with pytest.raises(RuntimeError):
        _refresh(raw, registry, tmp_path, "first", first)
    assert first.files == [
        "bioguardia_ops__incidents.sql",
        "bioguardia_ops__export_manifest.sql",
    ]
    incidents = registry.promoted(OPS, "incidents")
    assert set(incidents) == {_raw_key(raw, e, "incidents") for e in EXECUTIONS}
    assert registry.promoted(OPS, "export_manifest") == {}

    second = _Spark()
    result = _refresh(raw, registry, tmp_path, "second", second)
    # The drops stay candidates, but their table executions are registered.
    assert second.files == ["bioguardia_ops__export_manifest.sql"]
    assert set(registry.promoted(OPS, "export_manifest")) == {
        _manifest_key(e) for e in EXECUTIONS
    }
    assert result.table_rows == {f"{OPS}.export_manifest": 3 * 21}
    assert not any(k.startswith("bronze/_staging/second/") for _b, k in raw.objects)

    raw.calls.clear()
    third = _Spark()
    _refresh(raw, registry, tmp_path, "third", third)
    assert third.files == []
    listed = [key for op, _b, key in raw.calls if op == "list_objects_v2"]
    assert listed == [MANIFESTS]


def test_drop_datasets_are_silver_work(raw: FakeS3, tmp_path: Path) -> None:
    # ODP-149: a promoted drop table marks its Silver pending.
    registry = InMemoryPromotionRegistry()
    _refresh(raw, registry, tmp_path, "first", _Spark())
    pending = refresh.silver_pending(registry)
    assert (OPS, "incidents") in pending
    assert (OPS, "export_manifest") in pending


def test_quarantine_staging_reads_drop_sidecars(raw: FakeS3) -> None:
    dataset, _execution_id, sidecar = _flagged(raw)
    rows = list(iter_quarantine_rows(raw, RAW, keys=(sidecar,)))  # type: ignore[arg-type]
    assert rows
    assert {(row.source_id, row.dataset) for row in rows} == {(OPS, dataset)}
    assert {row.silver_action for row in rows} == {"flagged"}

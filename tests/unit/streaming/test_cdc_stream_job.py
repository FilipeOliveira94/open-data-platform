"""olist_synth CDC consumer: the Spark job's writes and its namespace (ODP-46).

A fake Spark session records what :func:`apply_plan` runs, so CI checks the
write order, the SQL text and the table ownership without PySpark.
"""

from __future__ import annotations

import re
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest

from open_data_platform.streaming import olist_synth_cdc_spark as job
from open_data_platform.streaming.olist_synth_cdc import (
    KafkaRecord,
    plan_batch,
    topic_tables,
)

ROOT = Path(__file__).resolve().parents[3]
PLANTED = "planted-odp46-sql"
NOW = datetime(2026, 12, 7, 12, 0, tzinfo=UTC)
REBUILD = "20261207t120000z_0123abcd"


class FakeFrame:
    def __init__(self, spark: FakeSpark, rows: list[tuple], schema: str) -> None:
        self.spark, self.rows, self.schema = spark, rows, schema
        self.options: dict[str, str] = {}
        self.target = ""

    def createOrReplaceTempView(self, name: str) -> None:  # noqa: N802
        self.spark.events.append(("view", name, len(self.rows)))
        self.spark.data[name] = self.rows

    def writeTo(self, table: str) -> FakeFrame:  # noqa: N802
        self.target = table
        return self

    def option(self, key: str, value: str) -> FakeFrame:
        self.options[key] = value
        return self

    def append(self) -> None:
        self.spark.events.append(("append", self.target, dict(self.options)))
        self.spark.data[self.target] = self.rows


class FakeSpark:
    def __init__(self) -> None:
        self.events: list[tuple[Any, ...]] = []
        self.data: dict[str, list[tuple]] = {}

    def createDataFrame(self, rows: list[tuple], schema: str) -> FakeFrame:  # noqa: N802
        return FakeFrame(self, rows, schema)

    def sql(self, text: str) -> None:
        self.events.append(("sql", text))


def _record(
    table: str, offset: int, op: str, seq: tuple[int, int], value: str
) -> KafkaRecord:
    import json

    rows = {
        "sellers": {
            "seller_id": "s1",
            "seller_zip_code_prefix": 1000,
            "seller_city": value,
            "seller_state": "SP",
            "updated_at": "2026-12-06T10:00:00Z",
        }
    }
    row = rows[table]
    envelope = {
        "before": row if op == "d" else None,
        "after": row if op in {"c", "u", "r"} else None,
        "op": op,
        "source": {"sequence": json.dumps([str(seq[0]), str(seq[1])]), "ts_ms": 1},
    }
    key = None if op == "t" else json.dumps({"seller_id": "s1"}).encode()
    return KafkaRecord(
        f"odp.cdc.olist_synth.{table}",
        0,
        offset,
        key,
        json.dumps(envelope).encode(),
        NOW,
    )


def _plan(records: list[KafkaRecord]):
    return plan_batch(
        records,
        {},
        topics=topic_tables(),
        rebuild_id=REBUILD,
        batch_id=3,
        applied_at=NOW,
    )


def test_apply_plan_writes_log_then_merges_then_floors(monkeypatch) -> None:
    monkeypatch.setattr(job, "_log_appended", lambda *_: False)
    spark = FakeSpark()
    plan = _plan(
        [
            _record("sellers", 0, "c", (10, 10), PLANTED),
            _record("sellers", 1, "t", (20, 20), ""),
            _record("sellers", 2, "c", (30, 30), PLANTED),
        ]
    )
    job.apply_plan(spark, "stream", plan, job.batch_tag(REBUILD, 3))
    kinds = [event[0] for event in spark.events]
    assert kinds == ["append", "view", "sql", "view", "sql"]
    append = spark.events[0]
    assert append[1] == "stream.olist_synth__changes"
    assert append[2] == {f"snapshot-property.{job.BATCH_PROPERTY}": f"{REBUILD}:3"}
    merge = spark.events[2][1]
    assert merge.startswith("MERGE INTO stream.`olist_synth__sellers` AS t")
    assert merge.endswith("WHEN NOT MATCHED BY SOURCE THEN DELETE")
    floors = spark.events[4][1]
    assert floors.startswith("MERGE INTO stream.`olist_synth__floors` AS t")


def test_a_batch_already_in_the_log_is_not_appended_again(monkeypatch) -> None:
    monkeypatch.setattr(job, "_log_appended", lambda *_: True)
    spark = FakeSpark()
    plan = _plan([_record("sellers", 0, "c", (10, 10), "Campinas")])
    job.apply_plan(spark, "stream", plan, job.batch_tag(REBUILD, 3))
    assert [event[0] for event in spark.events] == ["view", "sql"]
    assert "BY SOURCE" not in spark.events[1][1]


def test_planted_value_is_in_the_data_never_in_the_sql(monkeypatch) -> None:
    monkeypatch.setattr(job, "_log_appended", lambda *_: False)
    spark = FakeSpark()
    plan = _plan(
        [
            _record("sellers", 0, "c", (10, 10), PLANTED),
            _record("sellers", 1, "t", (20, 20), ""),
            _record("sellers", 2, "u", (30, 30), PLANTED),
        ]
    )
    job.apply_plan(spark, "stream", plan, job.batch_tag(REBUILD, 3))
    statements = [event[1] for event in spark.events if event[0] == "sql"]
    assert statements
    assert all(PLANTED not in text for text in statements)
    assert any(PLANTED in repr(rows) for rows in spark.data.values())


# --- names, ids, arguments ---------------------------------------------------


def test_namespace_must_be_stream() -> None:
    assert job.parse_args(["status"]).namespace == "stream"
    assert (
        job.parse_args(["--namespace", "stream_t46", "status"]).namespace
        == "stream_t46"
    )
    for other in ("silver", "bronze", "streamx", "stream_"):
        with pytest.raises(SystemExit):
            job.parse_args(["--namespace", other, "status"])


def test_each_namespace_keeps_its_own_checkpoint(tmp_path: Path) -> None:
    default = job.DEFAULT_CHECKPOINT
    assert job.require_checkpoint("stream", None) == default
    scratch = job.require_checkpoint("stream_t46", None)
    assert scratch != default and scratch.parent == default.parent
    assert job.require_checkpoint("stream_t46", tmp_path / "cp") == tmp_path / "cp"
    with pytest.raises(job.StreamStateError):
        job.require_checkpoint("stream_t46", default)
    with pytest.raises(job.StreamStateError):
        job.require_checkpoint("stream", tmp_path / "cp")


def test_rebuild_ids_are_checked_before_they_reach_sql() -> None:
    rebuild_id = job.new_rebuild_id(NOW)
    assert job.require_rebuild_id(rebuild_id) == rebuild_id
    assert rebuild_id.startswith("20261207t120000z_")
    with pytest.raises(job.StreamStateError):
        job.require_rebuild_id("x' OR '1'='1")
    with pytest.raises(job.StreamStateError):
        job.batch_tag("bad", 1)


def test_table_locations_stay_in_the_stream_prefix() -> None:
    assert (
        job.table_location("odp-warehouse", "stream", "olist_synth__orders")
        == "s3a://odp-warehouse/stream/olist_synth/olist_synth__orders"
    )
    with pytest.raises(job.StreamStateError):
        job.table_location("", "stream", "x")


def test_ddl_marks_required_columns() -> None:
    assert job.ddl(job.FLOOR_COLUMNS) == (
        "`table_name` STRING NOT NULL, `floor_commit_lsn` BIGINT NOT NULL,"
        " `floor_lsn` BIGINT NOT NULL"
    )


def test_job_imports_pyspark_only_inside_functions() -> None:
    for path in (
        ROOT / "src/open_data_platform/streaming/olist_synth_cdc_spark.py",
        ROOT / "src/open_data_platform/streaming/olist_synth_cdc.py",
    ):
        text = path.read_text(encoding="utf-8")
        assert not re.search(r"^(from pyspark|import pyspark)", text, re.MULTILINE)


# --- ownership (ADR-0014) -----------------------------------------------------


_STREAM_REF = re.compile(r"\bstream\.[a-z_]")


def test_the_batch_path_never_names_a_stream_table() -> None:
    batch = [
        *sorted((ROOT / "src/open_data_platform/lakehouse").rglob("*.py")),
        *sorted((ROOT / "dbt").rglob("*.sql")),
        *sorted((ROOT / "dbt").rglob("*.yml")),
        *sorted((ROOT / "docker/spark").glob("run_*.sh")),
    ]
    offenders = [
        str(path.relative_to(ROOT))
        for path in batch
        if _STREAM_REF.search(path.read_text(encoding="utf-8"))
    ]
    assert offenders == []


def test_the_stream_job_names_only_its_own_namespace() -> None:
    text = (
        ROOT / "src/open_data_platform/streaming/olist_synth_cdc_spark.py"
    ).read_text(encoding="utf-8")
    for namespace in ("bronze.", "silver.", "silver_audit.", "gold."):
        assert namespace not in text

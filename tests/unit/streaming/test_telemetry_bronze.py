"""The telemetry stream to Bronze without Spark (ODP-98)."""

from __future__ import annotations

import ast
import json
import subprocess
import sys
from pathlib import Path

import pytest
import yaml

from open_data_platform.streaming import telemetry_bronze as tb
from open_data_platform.streaming import telemetry_bronze_spark as job

ROOT = Path(__file__).resolve().parents[3]
TOPICS = ROOT / "docker" / "kafka" / "create-topics.sh"


# --- tables --------------------------------------------------------------


def test_one_table_per_topic_named_by_the_bronze_convention() -> None:
    assert tb.TOPICS == {
        "readings": "bioguardia.telemetry.readings.v1",
        "health": "bioguardia.telemetry.health.v1",
        "alerts": "bioguardia.telemetry.alerts.v1",
        "gateway": "bioguardia.telemetry.gateway.v1",
    }
    script = TOPICS.read_text(encoding="utf-8")
    for topic in tb.TOPICS.values():
        assert f"topic {topic} " in script
    assert tb.qualified("readings") == "bronze.bioguardia_telemetry__readings"
    assert tb.qualified("gateway", "telemetry_scratch_d5") == (
        "telemetry_scratch_d5.bioguardia_telemetry__gateway"
    )


@pytest.mark.parametrize("dataset", list(tb.TOPICS))
def test_columns_keep_the_kafka_coordinates_and_the_raw_payload(dataset: str) -> None:
    cols = {c.name: c for c in tb.columns(dataset)}
    ident = "record_id" if dataset == "gateway" else "event_id"
    assert list(cols) == [
        "topic",
        "kafka_partition",
        "kafka_offset",
        "kafka_ts",
        "kafka_key",
        "payload",
        ident,
        "event_time",
        "event_day",
        "_ingested_at",
    ]
    required = {n for n, c in cols.items() if not c.nullable}
    # The key and the partition never null; anything read from the payload may be.
    assert required == {
        "topic",
        "kafka_partition",
        "kafka_offset",
        "kafka_ts",
        "event_day",
        "_ingested_at",
    }
    assert cols["payload"].sql_type == "BINARY"
    assert cols["kafka_key"].sql_type == "BINARY"


def test_create_table_is_partitioned_by_event_day_with_metadata_cleanup() -> None:
    sql = tb.create_table_sql("odp-warehouse", "bronze", "readings")
    assert sql.startswith(
        "CREATE TABLE IF NOT EXISTS bronze.bioguardia_telemetry__readings ("
    )
    assert "PARTITIONED BY (`event_day`)" in sql
    assert "LOCATION 's3a://odp-warehouse/bronze/bioguardia_telemetry/readings'" in sql
    assert "'format-version' = '2'" in sql
    assert "'write.metadata.delete-after-commit.enabled' = 'true'" in sql
    assert "`kafka_offset` BIGINT NOT NULL" in sql
    with pytest.raises(tb.TelemetryBronzeError):
        tb.create_table_sql("s3://bad", "bronze", "readings")


def test_select_reads_only_id_and_time_and_filters_nothing() -> None:
    exprs = tb.select_expressions("health")
    joined = " ".join(exprs)
    assert "'$.event_id'" in joined
    assert "'$.event_time'" in joined
    assert "try_to_timestamp" in joined  # an unparsable time is null, not an error
    assert "value AS payload" in exprs  # bytes as Kafka holds them
    assert any(e.startswith("to_date(coalesce(") and "timestamp)" in e for e in exprs)
    assert "WHERE" not in joined.upper() and "FILTER" not in joined.upper()
    gateway = " ".join(tb.select_expressions("gateway"))
    assert "'$.record_id'" in gateway
    assert "CAST(NULL AS TIMESTAMP) AS event_time" in gateway


# --- reader options and namespaces ----------------------------------------


def test_reader_fails_on_data_loss_unless_the_drain_allows_it() -> None:
    opts = tb.reader_options(
        "bioguardia.telemetry.readings.v1", "kafka:9092", max_offsets_per_trigger=10
    )
    assert opts == {
        "kafka.bootstrap.servers": "kafka:9092",
        "subscribe": "bioguardia.telemetry.readings.v1",
        "startingOffsets": "earliest",
        "failOnDataLoss": "true",
        "maxOffsetsPerTrigger": "10",
    }
    loose = tb.reader_options(
        "t", "kafka:9092", max_offsets_per_trigger=10, allow_data_loss=True
    )
    assert loose["failOnDataLoss"] == "false"
    with pytest.raises(tb.TelemetryBronzeError):
        tb.reader_options("t", "k", max_offsets_per_trigger=0)


def test_only_drain_takes_allow_data_loss() -> None:
    assert job.parse_args(["drain", "--allow-data-loss"]).allow_data_loss is True
    assert not hasattr(job.parse_args(["run"]), "allow_data_loss")
    with pytest.raises(SystemExit):
        job.parse_args(["run", "--allow-data-loss"])


def test_namespaces_and_topic_overrides() -> None:
    assert tb.is_scratch("bronze") is False
    assert tb.is_scratch("telemetry_scratch_d5") is True
    for bad in ("silver", "telemetry_scratch_", "bronze_x", "Telemetry_scratch_a"):
        with pytest.raises(tb.TelemetryBronzeError):
            tb.require_namespace(bad)
    with pytest.raises(tb.TelemetryBronzeError, match="scratch"):
        tb.resolve_topics("bronze", {"readings": "odp.scratch.x"})
    topics = tb.resolve_topics("telemetry_scratch_d5", {"readings": "odp.scratch.x"})
    assert topics["readings"] == "odp.scratch.x"
    assert topics["health"] == tb.TOPICS["health"]
    with pytest.raises(tb.TelemetryBronzeError, match="unknown"):
        tb.resolve_topics("telemetry_scratch_d5", {"nope": "x"})


def test_each_namespace_and_dataset_has_its_own_checkpoint(tmp_path: Path) -> None:
    paths = {
        tb.checkpoint_dir(tmp_path, ns, d)
        for ns in ("bronze", "telemetry_scratch_a")
        for d in tb.TOPICS
    }
    assert len(paths) == 8
    assert tb.checkpoint_dir(tmp_path, "bronze", "alerts") == tmp_path / "bronze/alerts"
    assert tb.progress_path(tmp_path, "bronze", "alerts") == (
        tmp_path / "bronze/progress/alerts.json"
    )


def test_drop_scratch_refuses_the_real_namespace(tmp_path: Path) -> None:
    code = job.main(
        ["--namespace", "bronze", "--checkpoint-root", str(tmp_path), "drop-scratch"]
    )
    assert code == 1
    assert not (tmp_path / "bronze").exists()


# --- single writer ----------------------------------------------------------


def test_a_second_writer_on_the_namespace_fails(tmp_path: Path) -> None:
    holder = (
        "import sys, time\n"
        "from pathlib import Path\n"
        "from open_data_platform.streaming.telemetry_bronze import writer_lock\n"
        "with writer_lock(Path(sys.argv[1]), 'bronze'):\n"
        "    print('locked', flush=True)\n"
        "    time.sleep(30)\n"
    )
    proc = subprocess.Popen(
        [sys.executable, "-c", holder, str(tmp_path)], stdout=subprocess.PIPE, text=True
    )
    try:
        assert proc.stdout is not None and proc.stdout.readline().strip() == "locked"
        with pytest.raises(tb.TelemetryBronzeError, match="another process"):
            with tb.writer_lock(tmp_path, "bronze"):
                pass
        # Another namespace is not blocked.
        with tb.writer_lock(tmp_path, "telemetry_scratch_a"):
            pass
    finally:
        proc.kill()
        proc.wait()
    # The lock goes with the killed process.
    with tb.writer_lock(tmp_path, "bronze"):
        pass


# --- errors -----------------------------------------------------------------


SPARK_LOSS = (
    "[KAFKA_DATA_LOSS.START_OFFSET_RESET] Some data may have been lost because they "
    "are not available in Kafka any more; either the data was aged out by Kafka or "
    "the topic may have been deleted before all the data in the topic was "
    "processed. Starting offset for topic partition "
    "bioguardia.telemetry.readings.v1-4 was changed from 1200 to 1500. "
    'Payload {"event_id":"PLANTED-SECRET-VALUE"} '
    'If you want your streaming query to fail on such cases, set "failOnDataLoss".'
)


def test_data_loss_names_topic_and_partition_and_drops_the_rest() -> None:
    message = tb.data_loss_message(SPARK_LOSS, tb.TOPICS.values())
    assert message == "data loss on bioguardia.telemetry.readings.v1 partition 4"
    assert "PLANTED" not in message
    assert tb.data_loss_message("some other error", tb.TOPICS.values()) is None
    unnamed = tb.data_loss_message("failOnDataLoss PLANTED", tb.TOPICS.values())
    assert unnamed is not None and "PLANTED" not in unnamed


def test_a_failed_query_is_reported_without_spark_text() -> None:
    class Query:
        def exception(self):
            return RuntimeError(SPARK_LOSS)

    with pytest.raises(tb.TelemetryBronzeError) as loss:
        job._raise_failure(Query(), "readings", dict(tb.TOPICS))
    assert "PLANTED" not in str(loss.value)

    class Other:
        def exception(self):
            return RuntimeError('boom {"event_id":"PLANTED"}')

    with pytest.raises(tb.TelemetryBronzeError) as other:
        job._raise_failure(Other(), "health", dict(tb.TOPICS))
    assert str(other.value) == "query health stopped: RuntimeError"


# --- offset checks ------------------------------------------------------------


def test_partition_offsets_count_gaps_and_duplicates() -> None:
    parts = tb.partition_offsets([(0, 5), (0, 6), (0, 6), (0, 9), (1, 0)])
    assert [(p.partition, p.rows, p.distinct_offsets) for p in parts] == [
        (0, 4, 3),
        (1, 1, 1),
    ]
    assert parts[0].duplicates == 1
    assert parts[0].missing == 2  # 7 and 8
    assert parts[1].missing == 0 and parts[1].duplicates == 0
    assert tb.partition_offsets([]) == []
    assert tb.offset_gaps([9, 5, 6, 6, 12]) == [(7, 8), (10, 11)]
    assert tb.offset_gaps([]) == [] and tb.offset_gaps([3]) == []


def test_landed_offsets_against_the_broker_end() -> None:
    landed = tb.partition_offsets([(0, 0), (0, 1), (0, 2), (1, 0)])
    assert tb.compare_end_offsets(landed, {0: 3, 1: 1, 2: 0}) == []
    problems = tb.compare_end_offsets(landed, {0: 4, 1: 1, 2: 5})
    assert problems == [
        "partition 0: last landed 2, broker end 4",
        "partition 2: last landed None, broker end 5",
    ]
    assert tb.compare_end_offsets(landed, {0: 3}) == [
        "partition 1: landed but unknown to the broker"
    ]


def test_from_start_wants_every_partition_from_offset_zero() -> None:
    landed = tb.partition_offsets([(0, 0), (0, 1), (1, 0), (2, 40), (2, 41)])
    assert tb.head_problems(landed[:2]) == [] and tb.head_problems([]) == []
    assert tb.head_problems(landed) == ["partition 2: first landed 40, not 0"]


def test_broker_end_file_is_read_by_topic(tmp_path: Path) -> None:
    path = tmp_path / "end.txt"
    path.write_text(
        "bioguardia.telemetry.readings.v1:0:120\n"
        "bioguardia.telemetry.readings.v1:1:7\n"
        "bioguardia.telemetry.alerts.v1:0:3\n"
        "some.other.topic:0:9\n",
        encoding="utf-8",
    )
    ends = job._broker_end(path, dict(tb.TOPICS))
    assert ends["bioguardia.telemetry.readings.v1"] == {0: 120, 1: 7}
    assert ends["bioguardia.telemetry.alerts.v1"] == {0: 3}
    assert ends["bioguardia.telemetry.gateway.v1"] == {}


# --- progress ----------------------------------------------------------------


PROGRESS = {
    "id": "q",
    "batchId": 12,
    "timestamp": "2026-12-20T13:00:00.000Z",
    "numInputRows": 4200,
    "durationMs": {"triggerExecution": 3100, "addBatch": 2500},
    "sources": [
        {
            "description": "KafkaV2[Subscribe[bioguardia.telemetry.health.v1]]",
            "startOffset": {"bioguardia.telemetry.health.v1": {"0": 10, "1": 20}},
            "endOffset": {"bioguardia.telemetry.health.v1": {"0": 110, "1": 220}},
            "latestOffset": {"bioguardia.telemetry.health.v1": {"0": 150, "1": 220}},
            "numInputRows": 4200,
        }
    ],
    "sink": {"description": "iceberg"},
}


def test_progress_record_keeps_offsets_and_counts_only(tmp_path: Path) -> None:
    record = tb.progress_record(PROGRESS, "2026-12-20T13:00:01+00:00")
    assert record == {
        "batch_id": 12,
        "timestamp": "2026-12-20T13:00:00.000Z",
        "num_input_rows": 4200,
        "trigger_ms": 3100,
        "end": {"0": 110, "1": 220},
        "latest": {"0": 150, "1": 220},
        "written_at": "2026-12-20T13:00:01+00:00",
    }
    # Offsets may come as JSON text.
    as_text = {**PROGRESS, "sources": [{"endOffset": json.dumps({"t": {"0": 5}})}]}
    assert tb.progress_record(as_text, "x")["end"] == {"0": 5}
    assert tb.progress_record({}, "x")["end"] == {}
    path = tb.progress_path(tmp_path, "bronze", "health")
    tb.write_progress(path, record)
    assert json.loads(path.read_text(encoding="utf-8")) == record
    assert not path.with_suffix(".tmp").exists()


# --- source text, Compose and Make ----------------------------------------------


def test_spark_module_prints_no_rows_and_puts_no_secret_in_conf() -> None:
    source = (
        ROOT / "src/open_data_platform/streaming/telemetry_bronze_spark.py"
    ).read_text(encoding="utf-8")
    tree = ast.parse(source)
    # Only the driver-side aggregates are collected, never a table of rows.
    collects = [
        node
        for node in ast.walk(tree)
        if isinstance(node, ast.Attribute) and node.attr in {"collect", "show", "take"}
    ]
    assert len(collects) == 3  # totals, per partition, gap ranges
    # The payload is only counted when null, never selected.
    assert source.count('"payload"') == 1
    assert 'F.col("payload").isNull()' in source
    assert "--conf" not in source
    assert source.count("print(") == 1  # the _say helper


def test_compose_service_runs_outside_airflow_and_restarts() -> None:
    compose = yaml.safe_load((ROOT / "docker-compose.yml").read_text(encoding="utf-8"))
    service = compose["services"]["telemetry-bronze"]
    assert service["restart"] == "unless-stopped"
    assert service["init"] is True
    assert service["entrypoint"] == [
        "python",
        "-m",
        "open_data_platform.streaming.telemetry_bronze_service",
    ]
    assert service["command"] == ["run"]
    assert not any(name.startswith("airflow") for name in service["depends_on"])
    assert "odp_stream_checkpoints:/opt/odp/checkpoints" in service["volumes"]
    assert "odp_stream_checkpoints" in compose["volumes"]
    init = compose["services"]["stream-checkpoints-init"]
    assert init["user"] == "0:0" and init["restart"] == "no"
    # Airflow reads the progress files, never writes them.
    airflow_volumes = compose["x-airflow-common"]["volumes"]
    assert "odp_stream_checkpoints:/opt/odp/checkpoints:ro" in airflow_volumes


def test_make_targets_exist() -> None:
    makefile = (ROOT / "Makefile").read_text(encoding="utf-8")
    for target in (
        "telemetry-bronze-up:",
        "telemetry-bronze-stop:",
        "telemetry-bronze:",
        "telemetry-bronze-drill:",
    ):
        assert f"\n{target}" in makefile

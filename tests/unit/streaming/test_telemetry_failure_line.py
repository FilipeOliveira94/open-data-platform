"""The failure line of the telemetry steps and of the stream service (ODP-219).

The error texts are what Spark 3.5.8 with the PostgreSQL driver 42.7 and the
Kafka client 3.4 print, with values planted in them. No Spark, no Compose.
"""

from __future__ import annotations

import ast
import importlib
import json
import re
import shlex
from pathlib import Path

import pytest

from open_data_platform import step_failure
from open_data_platform.lakehouse.child_failure import (
    ExitStatus,
    SparkScan,
    job_cause,
    left_cause,
)
from open_data_platform.step_failure import ERROR_TYPES, describe
from open_data_platform.streaming import telemetry_bronze as tb
from open_data_platform.streaming import telemetry_bronze_service as service
from open_data_platform.streaming import telemetry_bronze_spark as job
from open_data_platform.streaming import telemetry_landing as tl
from open_data_platform.streaming import telemetry_silver as ts
from open_data_platform.streaming import telemetry_silver_spark as silver_job

SRC = Path(step_failure.__file__).parent
RUN_ID = "scheduled__2026-12-26T03:00:00+00:00"
CPF, EMAIL, PASSWORD = "111.444.777-35", "ana.souza@example.com", "s3cr3t-Pa55-word"
VALUES = f"{EMAIL} {CPF} {PASSWORD}"

REFUSED = (
    "Caused by: org.postgresql.util.PSQLException: FATAL: password authentication "
    f'failed for user "{EMAIL}"'
)
NO_LOGIN = (
    "org.apache.iceberg.jdbc.UncheckedSQLException: Failed to connect\n"
    f'Caused by: org.postgresql.util.PSQLException: FATAL: role "{EMAIL}" is not '
    "permitted to log in"
)
NOT_THERE = (
    "Caused by: org.postgresql.util.PSQLException: Connection to postgres:5432 refused."
)
KAFKA_DOWN = (
    "26/12/27 10:00:00 ERROR MicroBatchExecution: Query terminated with error\n"
    "java.util.concurrent.ExecutionException: org.apache.kafka.common.errors."
    f"TimeoutException: Timed out waiting for a node assignment. {VALUES}"
)
KAFKA_TOPIC = (
    "java.util.concurrent.ExecutionException: org.apache.kafka.common.errors."
    f"UnknownTopicOrPartitionException: This server does not host this. {VALUES}"
)
KAFKA_GONE = f"org.apache.spark.SparkException: [KAFKA_DATA_LOSS.X] {VALUES}"
S3 = f"com.amazonaws.services.s3.model.AmazonS3Exception: {VALUES}; NoSuchBucket"


@pytest.mark.parametrize(
    ("text", "kind"),
    [
        (REFUSED, "postgres_login"),
        (NO_LOGIN, "postgres_login"),
        (NOT_THERE, "spark_catalog"),
        (KAFKA_DOWN, "kafka_unavailable"),
        (KAFKA_TOPIC, "kafka_error"),
        (KAFKA_GONE, "kafka_data_loss"),
        (S3, "spark_storage"),
        ("Exception in thread main", "spark_error"),
    ],
)
def test_spark_names_the_system_that_failed(text: str, kind: str) -> None:
    scan = SparkScan()
    for line in text.splitlines():
        scan.feed(line)
    found, detail = scan.cause(1)
    assert found == kind
    assert not any(value in detail for value in (CPF, EMAIL, PASSWORD))


def test_an_error_the_service_survived_is_forgotten(monkeypatch) -> None:
    clock = [1000.0]
    monkeypatch.setattr(
        "open_data_platform.lakehouse.child_failure.time.monotonic", lambda: clock[0]
    )
    scan = SparkScan(memory=120)
    scan.feed(REFUSED)
    clock[0] += 60
    assert scan.cause(1)[0] == "postgres_login"
    clock[0] += 61
    scan.feed(KAFKA_DOWN)  # ranks below a refused login
    assert scan.cause(1)[0] == "kafka_unavailable"
    clock[0] += 119
    scan.feed(KAFKA_DOWN)  # again: it still counts
    clock[0] += 119
    assert scan.cause(1)[0] == "kafka_unavailable"
    scan.feed(REFUSED)
    clock[0] += 119
    scan.feed("[CAST_INVALID_INPUT] x")  # does not renew the refused login
    clock[0] += 2
    assert scan.cause(1)[0] == "spark_bad_value"
    clock[0] += 121
    assert scan.cause(1)[0] == "spark_error"


# -- the service -------------------------------------------------------------


def _fields(err: str) -> dict[str, str]:
    lines = err.splitlines()
    assert [x for x in lines if x.startswith("event=step_failed")] == lines[-1:]
    fields = dict(field.split("=", 1) for field in shlex.split(lines[-1]))
    assert fields["error_type"] in ERROR_TYPES
    assert not any(value in lines[-1] for value in (CPF, EMAIL, PASSWORD))
    return fields


@pytest.fixture
def run_service(tmp_path: Path, monkeypatch, capfd):
    """The service with a stand-in for ``run_spark_kafka.sh``."""
    monkeypatch.setenv("ODP_SPARK_DIR", str(tmp_path))
    monkeypatch.setenv("POSTGRES_PASSWORD", PASSWORD)

    def run(script: str) -> tuple[int, str]:
        (tmp_path / "text").write_text(script, encoding="utf-8")
        (tmp_path / "run_spark_kafka.sh").write_text(script, encoding="utf-8")
        status = service.main(["run"])
        return status, capfd.readouterr().err

    return run


def _left(**cause: str) -> str:
    return f'echo {shlex.quote(json.dumps(cause))} > "${tb.CAUSE_FILE}"\n'


LOSS = {
    "error_type": "kafka_data_loss",
    "message": "data loss on bioguardia.telemetry.readings.v1 partition 4",
    "dataset": "readings",
}
STOPPED = {
    "error_type": "spark_error",
    "message": "query health stopped: StreamingQueryException",
    "dataset": "health",
}


@pytest.mark.parametrize(
    ("script", "kind", "words"),
    [
        (_left(**LOSS) + "exit 1", "kafka_data_loss", "readings.v1 partition 4"),
        (
            f"echo {shlex.quote(KAFKA_DOWN)} >&2\n{_left(**STOPPED)}exit 1",
            "kafka_unavailable",
            "query health stopped: StreamingQueryException: Kafka does not answer",
        ),
        (
            f"echo {shlex.quote(REFUSED)} >&2\n"
            + _left(error_type="unexpected", message="Py4JJavaError at x.py:1")
            + "exit 1",
            "postgres_login",
            "Py4JJavaError at x.py:1: PostgreSQL refused the login",
        ),
        (_left(**STOPPED) + "exit 1", "spark_error", "query health stopped"),
        ("kill -9 $$", "spark_error", "killed by signal 9"),
        ("exit 137", "spark_error", "killed by signal 9"),
        (  # the Python part outlived the JVM
            _left(error_type="unexpected", message="Py4JNetworkError at x.py:1")
            + "exit 137",
            "spark_error",
            "the Spark job ended with status 137: killed by signal 9",
        ),
        ("echo 'ModuleNotFoundError: x' >&2; exit 1", "spark_error", "status 1"),
        (
            "echo 'run.sh: line 25: POSTGRES_USER: POSTGRES_USER is required' >&2\n"
            "exit 1",
            "configuration",
            "environment variable POSTGRES_USER is not set",
        ),
    ],
)
def test_a_failed_service_ends_with_one_line(run_service, script, kind, words) -> None:
    status, err = run_service(script)
    assert status > 0
    line = _fields(err)
    assert (line["step"], line["layer"]) == ("telemetry-bronze", "bronze")
    assert line["source_id"] == "bioguardia_telemetry"
    assert re.fullmatch(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ", line["run_id"])
    assert line["error_type"] == kind
    assert words in line["message"]


def test_a_service_that_ends_well_writes_no_line(run_service) -> None:
    status, err = run_service("exit 0")
    assert status == 0 and "step_failed" not in err


class _Query:
    def __init__(self, text: str) -> None:
        self.text = text

    def exception(self) -> Exception:
        return RuntimeError(self.text)


@pytest.mark.parametrize(
    ("text", "kind"),
    [(f"failOnDataLoss {VALUES}", "kafka_data_loss"), (VALUES, "spark_error")],
)
def test_the_job_leaves_its_cause(tmp_path: Path, monkeypatch, text, kind) -> None:
    monkeypatch.setenv(tb.CAUSE_FILE, str(tmp_path / "cause"))

    def stream(_args: object) -> int:
        job._raise_failure(_Query(text), "health", dict(tb.TOPICS))
        return 0

    monkeypatch.setattr(job, "_stream", stream)
    assert job.main(["run"]) == 1
    cause = json.loads((tmp_path / "cause").read_text())
    assert (cause["error_type"], cause["dataset"]) == (kind, "health")
    assert not any(value in cause["message"] for value in (CPF, EMAIL, PASSWORD))


@pytest.mark.parametrize(
    ("text", "kind"),
    [
        (VALUES, "unexpected"),
        # As Py4JJavaError prints it, on stdout only (seen live).
        (
            f"An error occurred while calling o54.sql.\n{REFUSED} {VALUES}",
            "postgres_login",
        ),
    ],
)
def test_an_unknown_error_of_the_job_leaves_no_text(
    tmp_path, monkeypatch, text, kind
) -> None:
    monkeypatch.setenv(tb.CAUSE_FILE, str(tmp_path / "cause"))

    def stream(_args: object) -> int:
        raise ValueError(text)

    monkeypatch.setattr(job, "_stream", stream)
    with pytest.raises(ValueError, match="ana"):  # Python prints it, as before
        job.main(["run"])
    cause = json.loads((tmp_path / "cause").read_text())
    assert cause["error_type"] == kind
    assert not any(value in cause["message"] for value in (CPF, EMAIL, PASSWORD))


def test_a_cause_that_cannot_be_written_does_not_hide_the_error(
    tmp_path, monkeypatch
) -> None:
    monkeypatch.setenv(tb.CAUSE_FILE, str(tmp_path / "no such folder" / "cause"))

    def stream(_args: object) -> int:
        raise ValueError("the job's own error")

    monkeypatch.setattr(job, "_stream", stream)
    with pytest.raises(ValueError, match="own error"):
        job.main(["run"])


# -- the hourly steps --------------------------------------------------------

STEPS = [
    (tl, "report", ["report", "--interval-end", RUN_ID[11:]], "landing-report"),
    (ts, "run", ["run", "--run-label", RUN_ID], "telemetry-silver"),
    (ts, "check", ["check"], "telemetry-silver-checks"),
]


@pytest.mark.parametrize(("module", "name", "argv", "step"), STEPS)
@pytest.mark.parametrize("own", [True, False])
def test_a_failed_hourly_step_ends_with_one_line(
    monkeypatch, capfd, module, name, argv, step, own
) -> None:
    def fail(*_args: object, **_kwargs: object) -> int:
        if own:
            raise ts.TelemetrySilverError("own words", failure_type="check_failed")
        raise ValueError(VALUES)

    monkeypatch.setenv("AIRFLOW_CTX_DAG_RUN_ID", RUN_ID)
    monkeypatch.setattr(module, name, fail)
    monkeypatch.setattr(
        "open_data_platform.object_storage.client_from_env", lambda _env: None
    )
    assert module.main(argv) == 1
    err = capfd.readouterr().err
    assert not any(value in err for value in (CPF, EMAIL, PASSWORD))
    line = _fields(err)
    assert (line["run_id"], line["step"]) == (RUN_ID, step)
    assert line["source_id"] == "bioguardia_telemetry"
    assert line["error_type"] == ("check_failed" if own else "unexpected")


def test_a_stale_stream_keeps_its_exit_status(monkeypatch, capfd) -> None:
    def stale(*_args: object, **_kwargs: object) -> None:
        raise tl.StreamStale("readings: last progress 25.0 min ago")

    monkeypatch.setattr(tl, "report", stale)
    monkeypatch.setattr(
        "open_data_platform.object_storage.client_from_env", lambda _env: None
    )
    status = tl.main(["report", "--interval-end", RUN_ID[11:]])
    assert status == tl.STALE_EXIT_CODE
    line = _fields(capfd.readouterr().err)
    assert line["error_type"] == "stream_stale"
    assert line["message"] == "readings: last progress 25.0 min ago"
    assert line["run_id"].startswith("make-")


@pytest.mark.parametrize(
    ("exc", "logged", "kind", "words"),
    [
        (ts.TelemetrySilverError("no schema"), "", "configuration", "no schema"),
        (ValueError(VALUES), "", "unexpected", "ValueError"),
        (ValueError(VALUES), REFUSED, "postgres_login", "PostgreSQL refused the login"),
    ],
)
def test_the_silver_job_leaves_its_cause(
    tmp_path, monkeypatch, capfd, exc, logged, kind, words
) -> None:
    def fail(*_args: object) -> None:
        raise exc

    monkeypatch.setattr(silver_job.JobPlan, "from_json", fail)
    (tmp_path / "plan").write_text("{}")
    result = tmp_path / "result.json"
    argv = ["--plan", str(tmp_path / "plan"), "--result", str(result)]
    assert silver_job.main(argv) == 1
    status = ExitStatus(1)
    status.scan = SparkScan()
    status.scan.feed(logged)
    left = left_cause(result.with_suffix(silver_job.CAUSE_SUFFIX))
    error_type, message = job_cause(status, left)
    assert error_type == kind and words in message
    text = message + capfd.readouterr().out
    assert not any(value in text for value in (CPF, EMAIL, PASSWORD))


def test_every_error_class_of_these_steps_has_a_type() -> None:
    """Subclasses included; a new class must say what it means."""
    seen = 0
    for path in [
        *SRC.glob("streaming/telemetry_*.py"),
        SRC / "ingestion/bioguardia/landing.py",
    ]:
        name = ".".join(path.relative_to(SRC.parent).with_suffix("").parts)
        for node in ast.parse(path.read_text(encoding="utf-8")).body:
            if not isinstance(node, ast.ClassDef):
                continue
            cls = getattr(importlib.import_module(name), node.name)
            if issubclass(cls, Exception):
                seen += 1
                assert describe(cls("x"), {}).error_type != "unexpected", node.name
    assert seen == 7

"""The failure line of a step (ODP-54). No Spark, Trino, dbt or Compose.

The error texts are what Spark 3.5.8, dbt 1.12.6, Trino through dbt and
psycopg 3.3.6 printed in the runtime image, with values planted in them.
"""

from __future__ import annotations

import ast
import io
import json
import os
import re
import shlex
import signal
import subprocess
import sys
import textwrap
import time
import urllib.error
from pathlib import Path

import psycopg
import pytest
from botocore.exceptions import ClientError, EndpointConnectionError
from fake_s3 import FakeS3

from open_data_platform import step_failure
from open_data_platform.lakehouse import child_failure, medallion_build
from open_data_platform.lakehouse.bronze import BronzeError, BronzeParseError
from open_data_platform.lakehouse.child_failure import DbtRun, SparkScan, run_process
from open_data_platform.lakehouse.medallion_build import (
    STEPS,
    MedallionBuildError,
    TrinoQueryError,
)
from open_data_platform.lakehouse.promotion_registry import (
    BRONZE,
    GOLD,
    SILVER,
    InMemoryPromotionRegistry,
    RegistryError,
)
from open_data_platform.lakehouse.refresh import RefreshError
from open_data_platform.lakehouse.run_log import InMemoryRunLog
from open_data_platform.lakehouse.silver.common import SilverError
from open_data_platform.step_failure import ERROR_TYPES, Failure, describe, working_on

REPO = Path(__file__).resolve().parents[3]
SRC = REPO / "src" / "open_data_platform"
RUN_ID = "scheduled__2026-12-26T03:00:00+00:00"
CPF = "111.444.777-35"
EMAIL = "maria.silva@example.com"
SHORT_PASSWORD = "pw9"
PASSWORD = "planted-password-7f3a"
PLANTED = (CPF, EMAIL, SHORT_PASSWORD, PASSWORD, "Maria da Silva")
ENV = {"POSTGRES_PASSWORD": SHORT_PASSWORD, "MINIO_ROOT_PASSWORD": PASSWORD}
VALUES = f"{EMAIL} {CPF} {SHORT_PASSWORD} {PASSWORD} Maria da Silva"


def _caused(outer: BaseException, inner: BaseException) -> BaseException:
    outer.__cause__ = inner
    return outer


# -- format ------------------------------------------------------------------


def test_the_line_has_the_documented_fields_in_order() -> None:
    line = Failure(
        error_type="spark_bad_value",
        message='stopped: "x"\nand more',
        run_id=RUN_ID,
        step="silver",
        layer="silver",
        source_id="bioguardia_ops",
        dataset="incidents",
    ).line()
    assert line == (
        f'event=step_failed run_id="{RUN_ID}" step=silver layer=silver '
        "source_id=bioguardia_ops dataset=incidents error_type=spark_bad_value "
        'message="stopped: \\"x\\"\\nand more"'
    )
    # A field that does not apply is left out.
    assert Failure("unexpected", "x", step="storage").line() == (
        "event=step_failed step=storage error_type=unexpected message=x"
    )


@pytest.mark.docs
def test_the_docs_list_every_error_type() -> None:
    text = (REPO / "docs/architecture/failure-log.md").read_text(encoding="utf-8")
    section = text.split("## Error types", 1)[1].split("\n## ", 1)[0]
    listed = re.findall(r"^\| `([a-z0-9_]+)` \|", section, re.MULTILINE)
    assert sorted(listed) == sorted(ERROR_TYPES)


def test_a_wrong_error_type_is_a_bug_of_the_raiser() -> None:
    with pytest.raises(ValueError, match="unknown error type"):
        MedallionBuildError("x", failure_type="spark")


# -- type and message of each system -----------------------------------------

SPARK_CAST = (
    f"[CAST_INVALID_INPUT] The value '{VALUES}' of the type \"STRING\" cannot be "
    'cast to "INT" because it is malformed.\n== SQL(line 1, position 9) ==\n'
    f" SELECT CAST('{VALUES}' AS INT)\n"
    "\torg.apache.spark.SparkNumberFormatException: x\n"
)
SPARK_RAISE = (
    "26/12/26 20:53:39 ERROR Executor: Exception in task 0.0 in stage 0.0 (TID 0)\n"
    f"java.lang.RuntimeException: {VALUES}\n"
    "\tat org.apache.spark.sql.errors.QueryExecutionErrors$.x(Q.scala:1)\n"
)
SPARK_OOM = (
    "26/12/26 20:53:39 ERROR Executor: Exception in task 0.0 in stage 0.0 (TID 0)\n"
    "java.lang.OutOfMemoryError: Java heap space\n"
)
SPARK_GUARD = (
    "java.lang.RuntimeException: volume guard: bioguardia_ops.zones new execution "
    "has 1 rows, previous has 12; min_row_ratio 0.5\n"
)
SPARK_S3 = (
    "26/12/26 20:53:39 WARN FileSystem: java.lang.OutOfMemoryError in a warning\n"
    "java.nio.file.AccessDeniedException: s3a://odp-warehouse/x: getFileStatus on "
    "s3a://odp-warehouse/x: com.amazonaws.services.s3.model.AmazonS3Exception: "
    "The Access Key Id you provided does not exist in our records. (Service: Amazon "
    f"S3; Status Code: 403; Error Code: InvalidAccessKeyId; Request ID: {VALUES})\n"
)
SPARK_CATALOG = (
    'org.apache.iceberg.jdbc.UncheckedSQLException: Failed to connect: jdbc user "x"\n'
    "Caused by: org.postgresql.util.PSQLException: FATAL: password authentication "
    f'failed for user "{VALUES}"\n'
)
SPARK_CUT_FILE = (
    "26/12/27 12:52:02 ERROR Executor: Exception in task 0.0 in stage 0.0 (TID 0)\n"
    "org.apache.spark.SparkException: [FAILED_READ_FILE.NO_HINT] Encountered error "
    f"while reading file s3a://odp-raw/{VALUES}. SQLSTATE: KD001\n"
    "Caused by: java.lang.IllegalStateException: Error reading from input\n"
    f"Parsed content: {VALUES}\n"
    "Caused by: java.io.EOFException: Unexpected end of input stream\n"
    "\tat org.apache.hadoop.io.compress.DecompressorStream.decompress(D.java:165)\n"
)
SPARK_CASES = [
    (SPARK_CAST, 1, "spark_bad_value", "Spark CAST_INVALID_INPUT"),
    (SPARK_RAISE, 1, "spark_error", ""),
    (SPARK_CUT_FILE, 1, "input_rejected", "a compressed input file is cut short"),
    # S3 broke off the read: the file itself may be whole.
    (SPARK_CUT_FILE + SPARK_S3, 1, "spark_storage", "InvalidAccessKeyId"),
    # The end of another stream says nothing about a file.
    ("Caused by: java.io.EOFException: End of stream\n", 1, "spark_error", ""),
    (SPARK_OOM, 52, "spark_out_of_memory", "java.lang.OutOfMemoryError"),
    ("", 52, "spark_out_of_memory", "out-of-memory status"),
    ("java.io.IOException: No space left on device\n", 1, "spark_disk_full", "disk"),
    (SPARK_GUARD, 1, "volume_drop", "min_row_ratio"),
    # The text of a check in a statement that Spark quotes is not its failure.
    (
        "  WHERE assert_true(n = 3, 'x: Bronze rows differ from the manifest count')\n"
        + SPARK_S3,
        1,
        "spark_storage",
        "InvalidAccessKeyId",
    ),
    (
        "java.lang.RuntimeException: x: Bronze rows differ from the manifest count\n",
        1,
        "check_failed",
        "manifest count",
    ),
    (
        f"silver-scd2 failed: fines: Bronze has no row for {VALUES}; nothing written\n",
        1,
        "volume_drop",
        "--allow-volume-drop",
    ),
    (SPARK_S3, 1, "spark_storage", "InvalidAccessKeyId"),
    (SPARK_CATALOG, 1, "postgres_login", "PostgreSQL refused the login"),
    (
        f"[TABLE_OR_VIEW_NOT_FOUND] The table or view `{EMAIL}` cannot be found.\n",
        1,
        "spark_missing_object",
        "Spark TABLE_OR_VIEW_NOT_FOUND",
    ),
    (
        "/opt/odp/spark/run_silver.sh: line 10: MINIO_ROOT_USER: MINIO_ROOT_USER is "
        "required\n",
        1,
        "configuration",
        "environment variable MINIO_ROOT_USER is not set",
    ),
    ("", -9, "spark_error", "killed by signal 9"),
]


@pytest.mark.parametrize(("text", "status", "kind", "word"), SPARK_CASES)
def test_spark_errors(text: str, status: int, kind: str, word: str) -> None:
    scan = SparkScan()
    for line in text.splitlines():
        scan.feed(line)
    code = child_failure.ExitStatus(status)
    code.scan = scan
    failure = describe(
        medallion_build.SparkScriptError("spark run_silver.sh failed", None, code), ENV
    )
    assert failure.error_type == kind
    assert failure.message.startswith("spark run_silver.sh failed")
    assert word in failure.message
    assert not any(value in failure.message for value in PLANTED)


def _psycopg(name: str, text: str) -> psycopg.Error:
    return getattr(psycopg.errors, name)(text)


KEY_DETAIL = f"duplicate key value\nDETAIL:  Key (e)=({VALUES}) already exists."
EXCEPTION_CASES = [
    (_psycopg("UniqueViolation", KEY_DETAIL), "postgres_error", "SQLSTATE 23505"),
    (
        _psycopg("InvalidTextRepresentation", f'invalid input syntax: "{VALUES}"'),
        "postgres_error",
        "SQLSTATE 22P02",
    ),
    (
        psycopg.OperationalError(
            f'FATAL:  password authentication failed for user "{VALUES}"'
        ),
        "postgres_login",
        "refused the login",
    ),
    (
        psycopg.OperationalError("connection to server failed: Connection refused"),
        "postgres_unavailable",
        "cannot connect",
    ),
    (_psycopg("AdminShutdown", VALUES), "postgres_unavailable", "57P01"),
    (EndpointConnectionError(endpoint_url=VALUES), "s3_unavailable", "S3"),
    (
        ClientError({"Error": {"Code": "InvalidAccessKeyId", "Message": VALUES}}, "x"),
        "s3_access_denied",
        "S3 InvalidAccessKeyId",
    ),
    (ClientError({"Error": {"Code": "404"}}, "HeadObject"), "s3_not_found", "S3 404"),
    (ClientError({"Error": {"Code": VALUES}}, "x"), "s3_error", "S3 ClientError"),
    (KeyError("ODP_RAW_BUCKET"), "configuration", "ODP_RAW_BUCKET is not set"),
    # The key of a failed lookup can be a row value, also in capitals.
    (KeyError("MARIA_SILVA"), "unexpected", "KeyError"),
    (KeyError(VALUES), "unexpected", "KeyError"),
    (ValueError(f"{VALUES}\n{VALUES}"), "unexpected", "ValueError"),
    (OSError(28, VALUES), "unexpected", "OSError ENOSPC"),
    (ValueError(""), "unexpected", "ValueError"),
    (TrinoQueryError("DIVISION_BY_ZERO", "USER_ERROR", 8), "trino_user_error", "ZERO"),
    (
        TrinoQueryError("EXCEEDED_TIME_LIMIT", "INSUFFICIENT_RESOURCES", 1),
        "trino_timeout",
        "EXCEEDED_TIME_LIMIT",
    ),
    (
        TrinoQueryError("SERVER_SHUTTING_DOWN", "INTERNAL_ERROR", 1),
        "trino_unavailable",
        "SERVER_SHUTTING_DOWN",
    ),
    (
        TrinoQueryError("GENERIC_INTERNAL_ERROR", "INTERNAL_ERROR", 1, VALUES),
        "trino_internal",
        "GENERIC_INTERNAL_ERROR",
    ),
    (KeyboardInterrupt(), "terminated", "interrupted"),
]


@pytest.mark.parametrize(("exc", "kind", "word"), EXCEPTION_CASES)
@pytest.mark.parametrize("wrapped", [False, True])
def test_the_type_is_the_cause_not_the_wrapper(
    exc: BaseException, kind: str, word: str, wrapped: bool
) -> None:
    """Alone, and below two of the platform's own exceptions."""
    if wrapped:
        inner = _caused(RegistryError("run log statement failed"), exc)
        exc = _caused(MedallionBuildError("silver: run log statement failed"), inner)
    failure = describe(exc, ENV)
    assert failure.error_type == kind
    assert word in failure.message
    assert "\n" not in failure.message
    assert not any(value in failure.message for value in PLANTED)
    if wrapped:
        assert failure.message.startswith("silver: run log statement failed: ")


@pytest.mark.parametrize(
    ("exc", "kind"),
    [
        (BronzeError("x: header differs"), "input_rejected"),
        (BronzeParseError("x: header differs"), "input_rejected"),
        (SilverError("x: unsupported on_invalid"), "configuration"),
    ],
)
def test_the_platforms_own_errors_have_a_type(exc: Exception, kind: str) -> None:
    wrapped = _caused(MedallionBuildError("bronze: x failed"), exc)
    assert [describe(e, ENV).error_type for e in (exc, wrapped)] == [kind, kind]


def _opener(error: Exception):
    def open_(*_args: object, **_kwargs: object) -> object:
        raise error

    return open_


@pytest.mark.parametrize(
    ("error", "kind"),
    [
        (urllib.error.HTTPError("u", 401, VALUES, None, None), "trino_login"),  # type: ignore[arg-type]
        (urllib.error.HTTPError("u", 503, VALUES, None, None), "trino_unavailable"),  # type: ignore[arg-type]
        (urllib.error.HTTPError("u", 500, VALUES, None, None), "trino_internal"),  # type: ignore[arg-type]
        (urllib.error.URLError(VALUES), "trino_unavailable"),
        (ConnectionRefusedError(111, VALUES), "trino_unavailable"),
    ],
)
def test_trino_that_does_not_answer(
    tmp_path: Path, error: Exception, kind: str
) -> None:
    (tmp_path / "password").write_text(PASSWORD, encoding="utf-8")
    env = {"ODP_TRINO_PASSWORD_FILE": str(tmp_path / "password")}
    with pytest.raises(MedallionBuildError) as caught:
        medallion_build.trino_scalar("SELECT 1", env, opener=_opener(error))
    failure = describe(caught.value, ENV)
    assert failure.error_type == kind
    assert not any(value in failure.message for value in PLANTED)


def test_a_query_cut_by_a_stopping_trino(tmp_path: Path) -> None:
    (tmp_path / "password").write_text(PASSWORD, encoding="utf-8")
    env = {"ODP_TRINO_PASSWORD_FILE": str(tmp_path / "password")}
    error = {
        "errorName": "GENERIC_INTERNAL_ERROR",
        "errorType": "INTERNAL_ERROR",
        "message": f"{TRINO_CUT} {VALUES}",
    }
    answer = io.BytesIO(json.dumps({"error": error}).encode())
    with pytest.raises(TrinoQueryError) as caught:
        medallion_build.trino_scalar("SELECT 1", env, opener=lambda *_a, **_k: answer)
    failure = describe(caught.value, ENV)
    assert failure.error_type == "trino_unavailable"
    assert TRINO_CUT not in failure.message
    assert not any(value in failure.message for value in PLANTED)


def test_the_own_text_is_filtered_and_never_empty() -> None:
    own = MedallionBuildError(f"\n  drop of {EMAIL}, {CPF} and {PASSWORD}\nmore")
    failure = describe(own, ENV)
    assert failure.message == "drop of [email], [cpf] and [MINIO_ROOT_PASSWORD]"
    assert describe(MedallionBuildError(), ENV).message == "MedallionBuildError"
    assert describe(MedallionBuildError("\n \n"), ENV).message == "MedallionBuildError"
    assert len(describe(MedallionBuildError("x" * 900), ENV).message) == 500


def test_without_the_safeguards_the_values_would_be_found(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The planted values are where the tests above look for them."""
    for text, *_ in SPARK_CASES[:2]:
        assert all(value in text for value in PLANTED)
    never = re.compile(r"(?!)")
    monkeypatch.setattr(step_failure, "_EMAIL", never)
    monkeypatch.setattr(step_failure, "_CPF", never)
    monkeypatch.setattr(step_failure, "secret_values", lambda _env: {})
    monkeypatch.setattr(step_failure, "_is_own", lambda _exc: True)
    failure = describe(ValueError(VALUES), ENV)
    assert all(value in failure.message for value in PLANTED)


# -- dbt ---------------------------------------------------------------------

TRINO_IN_DBT = (
    "Database Error in model mart_x (models/marts/mart_x.sql)\n"
    "  TrinoUserError(type=USER_ERROR, name=INVALID_CAST_ARGUMENT, "
    f"message=\"Cannot cast '{VALUES}' to BIGINT\", query_id=q1)"
)
MANIFEST = {
    "nodes": {
        "model.odp.mart_x": {"schema": "bioguardia_shared", "name": "mart_x"},
        "test.odp.not_null_mart_x_id.ab12": {"attached_node": "model.odp.mart_x"},
        "test.odp.reconcile_x": {"depends_on": {"nodes": ["model.odp.mart_x"]}},
    },
    "unit_tests": {
        "unit_test.odp.mart_x.keeps_nulls": {
            "depends_on": {"nodes": ["model.odp.mart_x"]}
        }
    },
}


def _dbt_leaves(
    work: Path, results: list[dict[str, object]] | None, logged: str = ""
) -> None:
    target, logs = work / "dbt-target", work / "dbt-logs"
    target.mkdir(parents=True, exist_ok=True)
    logs.mkdir(parents=True, exist_ok=True)
    if results is not None:
        (target / "manifest.json").write_text(json.dumps(MANIFEST), encoding="utf-8")
        (target / "run_results.json").write_text(
            json.dumps({"results": results}), encoding="utf-8"
        )
    if logged:
        event = {"info": {"name": "MainEncounteredError"}, "data": {"exc": logged}}
        with (logs / "dbt.log").open("a", encoding="utf-8") as log:
            log.write(json.dumps(event) + "\n")


def _item(node: str, status: str, **fields: object) -> dict[str, object]:
    return {"unique_id": node, "status": status, **fields}


def _internal(name: str, text: str) -> str:
    return (
        "Database Error in model x (models/x.sql)\n"
        f"  TrinoQueryError(type=INTERNAL_ERROR, name={name}, "
        f'message="{text}", query_id=q1)'
    )


# As dbt-trino wrote them when Trino was stopped during dbt-build (ODP-225).
TRINO_LOST = (
    "Database Error in model x (models/x.sql)\n"
    "  failed to fetch: HTTPSConnectionPool(host='trino', port=8443): Max retries "
    f"exceeded with url: /v1/statement/executing/{VALUES} (Caused by "
    "NewConnectionError(\"HTTPSConnection(host='trino', port=8443): Failed to "
    'establish a new connection: [Errno 111] Connection refused"))'
)
TRINO_CUT = "Cannot get a client from a closed pool"
TRINO_BUG = _internal("GENERIC_INTERNAL_ERROR", VALUES)

DBT_CASES = [
    # Trino stopped: the node that lost it is named, whatever failed before it.
    (
        [
            _item("model.odp.other", "error", message=TRINO_BUG),
            _item("test.odp.reconcile_y", "fail", failures=1),
            _item("model.odp.mart_x", "error", message=TRINO_LOST),
        ],
        "",
        "trino_unavailable",
        "dbt model mart_x and 2 more: cannot connect to Trino",
    ),
    # The only failed node was cut in the middle of its query.
    (
        [
            _item(
                "model.odp.mart_x",
                "error",
                message=_internal("GENERIC_INTERNAL_ERROR", TRINO_CUT),
            )
        ],
        "",
        "trino_unavailable",
        "dbt model mart_x: Trino stopped during the query",
    ),
    (
        [
            _item(
                "model.odp.mart_x",
                "error",
                message=_internal("SERVER_SHUTTING_DOWN", VALUES),
            )
        ],
        "",
        "trino_unavailable",
        "dbt model mart_x: Trino SERVER_SHUTTING_DOWN",
    ),
    # No node lost the connection. A test that found rows can hold any text.
    (
        [
            _item("model.odp.mart_x", "error", message=TRINO_BUG),
            _item("test.odp.reconcile_x", "fail", failures=1, message=TRINO_LOST),
        ],
        "",
        "trino_internal",
        "dbt model mart_x and 1 more: Trino GENERIC_INTERNAL_ERROR",
    ),
    (
        [_item("model.odp.mart_x", "error", message=TRINO_IN_DBT)],
        "",
        "trino_user_error",
        "dbt model mart_x: Trino INVALID_CAST_ARGUMENT",
    ),
    (
        [
            _item("model.odp.other", "success"),
            _item(
                "test.odp.not_null_mart_x_id.ab12", "fail", failures=3, message=VALUES
            ),
            _item("test.odp.reconcile_x", "fail", failures=1),
        ],
        "",
        "dbt_test_failed",
        "dbt test not_null_mart_x_id and 1 more failed with 3 rows",
    ),
    (
        [_item("unit_test.odp.mart_x.keeps_nulls", "fail", failures=1)],
        "",
        "dbt_test_failed",
        "dbt unit test keeps_nulls failed",
    ),
    (
        [_item("test.odp.reconcile_x", "error", message=f"Runtime Error {VALUES}")],
        "",
        "dbt_error",
        "dbt test reconcile_x: Runtime Error",
    ),
    (
        None,
        f"Compilation Error in model mart_bioguardia_soil_drought (m.sql)\n  {VALUES}",
        "dbt_compile",
        "dbt model mart_bioguardia_soil_drought: Compilation Error",
    ),
    # The other form, for a ref to a model that does not exist.
    (
        None,
        "Compilation Error\n  Model 'model.odp.mart_bioguardia_soil_drought' "
        f"(m.sql) depends on a node named '{VALUES}' which was not found",
        "dbt_compile",
        "dbt model mart_bioguardia_soil_drought: Compilation Error",
    ),
    # A name that is no file of the dbt project is not repeated.
    (
        None,
        f"Compilation Error in model maria_da_silva (m.sql)\n  {VALUES}",
        "dbt_compile",
        "exited with status 2: Compilation Error",
    ),
    (
        None,
        "Database Error\n  HTTPSConnectionPool(host='trino', port=8443): Max retries "
        f"exceeded with url: /v1/statement {VALUES}",
        "trino_unavailable",
        "cannot connect to Trino",
    ),
    (None, f"Database Error\n  error 401: {VALUES}", "trino_login", "login"),
    (None, f"{VALUES}", "dbt_error", "dbt error"),
    (None, "", "dbt_error", "dbt-build exited with status 2"),
]


@pytest.mark.parametrize(("results", "logged", "kind", "words"), DBT_CASES)
def test_dbt_errors(
    tmp_path: Path,
    results: list[dict[str, object]] | None,
    logged: str,
    kind: str,
    words: str,
) -> None:
    def dbt(_command: object, _env: object) -> int:
        _dbt_leaves(tmp_path, results, logged)
        return 2

    env = {**ENV, "ODP_REPO": str(REPO)}
    with pytest.raises(MedallionBuildError) as caught:
        medallion_build._call_dbt("dbt-build", ["dbt"], tmp_path, env, dbt)
    failure = describe(caught.value, env)
    assert failure.error_type == kind
    assert words in failure.message
    assert failure.message.startswith("dbt-build exited with status 2")
    assert not any(value in failure.line() for value in PLANTED)
    if results is not None:
        assert (failure.source_id, failure.dataset) == ("bioguardia_shared", "mart_x")


def test_a_retry_does_not_report_the_attempt_before_it(tmp_path: Path) -> None:
    failed = [_item("model.odp.mart_x", "error", message=TRINO_IN_DBT)]
    _dbt_leaves(tmp_path, failed, "Compilation Error in model mart_x (m)")
    run = DbtRun(tmp_path, REPO / "dbt")
    assert not run.results.exists()
    assert run.failure(2).error_type == "dbt_error"
    _dbt_leaves(tmp_path, None, "Database Error\n  error 401: x")
    assert run.failure(2).error_type == "trino_login"


# -- the child's error stream ------------------------------------------------


def test_the_error_stream_is_copied_unchanged(capfdbinary) -> None:
    line = b"0123456789abcde\n"
    count = 10 * 1024 * 1024 // len(line)
    script = (
        "import os, sys\n"
        f"sys.stderr.buffer.write({line!r} * {count})\n"
        "sys.stderr.buffer.write(b'java.lang.OutOfMemoryError: x, no newline')\n"
    )
    status = run_process([sys.executable, "-c", script], os.environ)
    copied = capfdbinary.readouterr().err
    assert len(copied) == count * len(line) + 41
    assert copied.startswith(line * 3) and copied.endswith(b"x, no newline")
    assert status == 0
    assert child_failure.spark_cause(status)[0] == "spark_out_of_memory"


def test_a_closed_stderr_does_not_stop_the_child(monkeypatch) -> None:
    def broken(_data: bytes) -> None:
        raise BrokenPipeError

    monkeypatch.setattr(child_failure, "_write_all", broken)
    script = "import sys; sys.stderr.write('x' * 1_000_000 + '\\nPSQLException')"
    status = run_process(["timeout", "20", sys.executable, "-c", script], os.environ)
    assert status == 0
    assert child_failure.spark_cause(status)[0] == "spark_catalog"


def test_a_process_left_behind_does_not_hang_the_step(monkeypatch) -> None:
    monkeypatch.setattr(child_failure, "STREAM_GRACE_SECONDS", 0.2)
    started = time.monotonic()
    status = run_process(["bash", "-c", "sleep 4 & exit 3"], os.environ)
    assert status == 3
    assert time.monotonic() - started < 3


# -- every step --------------------------------------------------------------


@pytest.fixture
def run_log(monkeypatch: pytest.MonkeyPatch) -> InMemoryRunLog:
    log = InMemoryRunLog()
    monkeypatch.setattr(
        "open_data_platform.lakehouse.run_log.BestEffortRunLog", lambda _env: log
    )
    return log


def _main(tmp_path: Path, step: str, capfd: pytest.CaptureFixture[str]) -> str:
    """Run a step that fails; return its one line, checked to be the last."""
    argv = [step, "--work-root", str(tmp_path), "--run-label", RUN_ID]
    assert medallion_build.main(argv) == 1
    lines = capfd.readouterr().err.splitlines()
    assert [i for i, x in enumerate(lines) if "event=step_failed" in x] == [
        len(lines) - 1
    ]
    return lines[-1]


def _fields(line: str) -> dict[str, str]:
    assert line.startswith("event=step_failed ")
    fields = dict(token.split("=", 1) for token in shlex.split(line))
    assert fields["error_type"] in ERROR_TYPES
    return fields


@pytest.mark.parametrize("step", STEPS)
def test_every_step_ends_with_one_line(
    tmp_path: Path, monkeypatch, capfd, run_log: InMemoryRunLog, step: str
) -> None:
    for name in list(os.environ):
        if name.startswith(("ODP_", "POSTGRES_", "MINIO_", "ICEBERG_")):
            monkeypatch.delenv(name)
    # What makes the steps without PostgreSQL or MinIO fail.
    monkeypatch.setenv("ODP_DBT_BIN", "false")
    monkeypatch.setenv("ODP_WORK_RETENTION_DAYS", "many")
    fields = _fields(_main(tmp_path, step, capfd))
    assert fields["run_id"] == RUN_ID
    assert fields["step"] == step
    assert fields["message"]
    assert fields.get("layer") == medallion_build.STEP_LAYERS.get(step)
    dbt = step in {"dbt-parse", "dbt-reconcile", "dbt-unit"}
    assert fields["error_type"] == ("dbt_error" if dbt else "configuration")
    # The run record holds the same id, type and message.
    (row,) = run_log.steps
    assert (row.run_label, row.step, row.status) == (RUN_ID, step, "failed")
    assert (row.error_type, row.error_message) == (
        fields["error_type"],
        fields["message"],
    )


def test_an_unknown_error_prints_no_text_of_its_own(
    tmp_path: Path, monkeypatch, capfd, run_log: InMemoryRunLog
) -> None:
    def broken(*_args: object, **_kwargs: object) -> bool:
        with working_on("bioguardia_ops", "incidents"):
            raise ValueError(VALUES)

    monkeypatch.setattr(medallion_build, "_run_step", broken)
    argv = ["silver", "--work-root", str(tmp_path), "--run-label", RUN_ID]
    assert medallion_build.main(argv) == 1
    err = capfd.readouterr().err
    assert "test_step_failure.py" in err  # the place, for whoever fixes it
    assert not any(value in err for value in PLANTED)
    fields = _fields(err.splitlines()[-1])
    assert fields["dataset"] == "incidents"
    assert fields["error_type"] == "unexpected"


def test_a_trino_error_leaves_its_values_out_of_the_line_and_the_row(
    tmp_path: Path, monkeypatch, capfd, run_log: InMemoryRunLog
) -> None:
    """The whole path: Trino's answer, the step, stderr and ``step_runs``."""
    error = {"errorName": VALUES, "errorType": "USER_ERROR", "message": VALUES}
    (tmp_path / "password").write_text(PASSWORD, encoding="utf-8")
    env = {**ENV, "ODP_TRINO_PASSWORD_FILE": str(tmp_path / "password")}
    for name, value in env.items():
        monkeypatch.setenv(name, value)

    def query(*_args: object, **_kwargs: object) -> bool:
        answer = io.BytesIO(json.dumps({"error": error}).encode())
        medallion_build.trino_scalar("SELECT 1", env, opener=lambda *_a, **_k: answer)
        return True

    monkeypatch.setattr(medallion_build, "_run_step", query)
    line = _main(tmp_path, "silver-checks", capfd)
    assert _fields(line)["error_type"] == "trino_user_error"
    (row,) = run_log.steps
    assert row.error_type == "trino_user_error"
    assert row.error_message
    assert not any(value in f"{line} {row}" for value in PLANTED)


def _open_checks(layer: str) -> InMemoryPromotionRegistry:
    registry = InMemoryPromotionRegistry()
    for dataset in ("zones", "incidents"):
        registry.mark_check(layer, ("bioguardia_ops", dataset), run_label="r")
    return registry


@pytest.mark.parametrize(
    ("answer", "kind"),
    [
        (MedallionBuildError("x", failure_type="trino_unavailable"), None),
        ("-1", "check_failed"),
    ],
)
def test_several_failed_checks_are_one_line(
    tmp_path: Path, monkeypatch, answer: object, kind: str | None
) -> None:
    def scalar(_statement: str, _env: object) -> str:
        if isinstance(answer, Exception):
            raise answer
        return str(answer)

    monkeypatch.setattr(medallion_build, "trino_scalar", scalar)
    registry = _open_checks(BRONZE)
    monkeypatch.setattr(
        "open_data_platform.lakehouse.reconciliation.bronze_count_checks",
        lambda _counts, _contracts: [("5", "SELECT 1")],
    )
    for check, _run in registry.checks.values():
        object.__setattr__(check, "expected_rows", 5)
    with pytest.raises(MedallionBuildError) as caught:
        medallion_build.run_step("bronze-checks", tmp_path, {}, registry=registry)
    failure = describe(caught.value, {})
    assert failure.error_type == (kind or "trino_unavailable")
    assert (failure.source_id, failure.dataset) == ("bioguardia_ops", "incidents")
    assert "bioguardia_ops.incidents, bioguardia_ops.zones" in failure.message


def test_a_blocked_step_says_so(tmp_path: Path) -> None:
    registry = _open_checks(SILVER)
    registry.complete(SILVER, ("a", "b"), None, run_label="r", mark_next=GOLD)
    with pytest.raises(MedallionBuildError) as caught:
        medallion_build.run_step("dbt-build", tmp_path, {}, registry=registry)
    assert isinstance(caught.value.__cause__, RefreshError)
    assert describe(caught.value, {}).error_type == "blocked_by_check"


def test_one_run_id_in_every_place(tmp_path: Path, monkeypatch) -> None:
    """step_runs, dataset_runs and the published run.json (the line: above)."""
    monkeypatch.setattr(medallion_build, "gold_static_missing", lambda _env: False)
    monkeypatch.setattr(medallion_build, "telemetry_checked", lambda _env: True)
    monkeypatch.setattr(medallion_build, "telemetry_mart_tables", lambda _env: "ready")
    work = medallion_build.run_dir(tmp_path, RUN_ID)
    assert work.name == "scheduled__2026-12-26T03_00_00_00_00"

    def dbt(_command: object, _env: object) -> int:
        relation = '"iceberg"."bioguardia_shared"."mart_x"'
        model = _item("model.odp.mart_x", "success", relation_name=relation)
        _dbt_leaves(work, [model])
        for artifact in (REPO / "tests/fixtures/dbt_artifacts").glob("*.json"):
            (work / "dbt-target" / artifact.name).write_bytes(artifact.read_bytes())
        return 0

    log, s3 = InMemoryRunLog(), FakeS3()
    env = {"ODP_DBT_ARTIFACTS_BUCKET": "dbt", "ODP_REPO": str(REPO)}
    assert medallion_build.run_step(
        "dbt-build",
        work,
        env,
        dbt,
        full_rebuild=True,
        registry=InMemoryPromotionRegistry(),
        run_log=log,
        artifact_client=s3,
        run_id=RUN_ID,
    )
    assert [row.run_label for row in log.steps] == [RUN_ID]
    assert {key[0] for key in log.datasets} == {RUN_ID}
    body = s3.get_object(Bucket="dbt", Key="latest/run.json")["Body"].read()
    run = json.loads(body)
    assert run["run_label"] == RUN_ID
    assert run["run_prefix"].endswith(f"__{work.name}/")


# -- SIGTERM -----------------------------------------------------------------


def test_sigterm_writes_the_line_and_the_row_and_runs_no_clean_up(
    tmp_path: Path,
) -> None:
    """As Airflow stops a task: the whole process group gets the signal."""
    script = textwrap.dedent(
        f"""
        import sys
        from pathlib import Path
        from open_data_platform.lakehouse import medallion_build as m, run_log
        from open_data_platform.step_failure import working_on

        out = Path({str(tmp_path)!r})

        class Log:
            def __init__(self, env): pass
            def record_step(self, row):
                print("run log: step run not recorded", file=sys.stderr, flush=True)
                (out / "row").write_text(
                    f"{{row.run_label}} {{row.status}} {{row.error_type}}"
                )

        def step(*args, **kwargs):
            try:
                with working_on("bioguardia_ops", "incidents"):
                    m.run_process(["bash", "-c", "printf partial >&2; sleep 30"], {{}})
            finally:
                (out / "cleanup").touch()

        run_log.BestEffortRunLog = Log
        m._run_step = step
        sys.exit(m.main(["silver", "--work-root", str(out), "--run-label", {RUN_ID!r}]))
        """
    )
    process = subprocess.Popen(
        [sys.executable, "-c", script],
        stderr=subprocess.PIPE,
        text=True,
        start_new_session=True,
    )
    assert process.stderr is not None
    assert process.stderr.read(7) == "partial"
    os.killpg(process.pid, signal.SIGTERM)
    rest = process.stderr.read()
    assert process.wait(timeout=10) == -signal.SIGTERM
    fields = _fields(rest.splitlines()[-1])
    # Ends the partial line, counts the lineage events (there is no MinIO here),
    # then writes its own.
    assert rest.startswith("\nlineage: 2 of 2 events not written: ")
    assert rest.count("\n") == 3
    assert (fields["error_type"], fields["dataset"]) == ("terminated", "incidents")
    assert re.fullmatch(r"stopped by SIGTERM after \d+ seconds", fields["message"])
    assert (tmp_path / "row").read_text() == f"{RUN_ID} failed terminated"
    assert not (tmp_path / "cleanup").exists()


# -- the platform's own messages ---------------------------------------------

# Places that repeat the text of an exception the platform did not write, and
# why that is accepted. A new one must be fixed or argued for here.
ACCEPTED = {
    ("contracts/load.py", "load_contract_file"): "contract files of this repository",
    ("contracts/load.py", "_assert_raw_path_segments"): "names from a contract file",
    (
        "ingestion/olist_synth_cdc/__init__.py",
        "extract_olist_synth_cdc",
    ): "the raw writer's own checks: names of objects and fields",
    ("streaming/olist_synth_cdc_spark.py", "_await"): "only the text after its marker",
}


def _own_error_names(trees: dict[str, ast.Module]) -> set[str]:
    return {
        node.name
        for tree in trees.values()
        for node in ast.walk(tree)
        if isinstance(node, ast.ClassDef) and node.name.endswith("Error")
    }


def _repeats(handler: ast.ExceptHandler) -> bool:
    """``f"{exc}"`` or ``str(exc)`` anywhere in the handler."""
    for node in ast.walk(handler):
        if isinstance(node, ast.FormattedValue):
            value: ast.expr = node.value
        elif (
            isinstance(node, ast.Call)
            and isinstance(node.func, ast.Name)
            and node.func.id in {"str", "repr"}
            and node.args
        ):
            value = node.args[0]
        else:
            continue
        if isinstance(value, ast.Name) and value.id == handler.name:
            return True
    return False


def test_own_messages_do_not_repeat_foreign_errors() -> None:
    trees = {
        str(path.relative_to(SRC)): ast.parse(path.read_text(encoding="utf-8"))
        for path in SRC.rglob("*.py")
    }
    own = _own_error_names(trees)
    found: set[tuple[str, str]] = set()
    for name, tree in trees.items():
        for function in ast.walk(tree):
            if not isinstance(function, ast.FunctionDef):
                continue
            for handler in ast.walk(function):
                if not isinstance(handler, ast.ExceptHandler) or handler.name is None:
                    continue
                kind = handler.type or ast.Name("BaseException")
                kinds = kind.elts if isinstance(kind, ast.Tuple) else [kind]
                caught = {ast.unparse(item).rpartition(".")[2] for item in kinds}
                if caught - own and _repeats(handler):
                    found.add((name, function.name))
    assert found == set(ACCEPTED)

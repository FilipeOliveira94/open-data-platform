"""Unit tests for the medallion medallion_build. No Compose services."""

from __future__ import annotations

import base64
import io
import json
import urllib.error
from pathlib import Path

import pytest

from open_data_platform.lakehouse import medallion_build
from open_data_platform.lakehouse.medallion_build import MedallionBuildError


class _Recorder:
    def __init__(self, statuses: list[int] | None = None) -> None:
        self.calls: list[tuple[list[str], dict[str, str]]] = []
        self.statuses = list(statuses or [])

    def __call__(self, command, env) -> int:
        self.calls.append((list(command), dict(env)))
        return self.statuses.pop(0) if self.statuses else 0


def test_run_dir_replaces_unsafe_characters(tmp_path: Path) -> None:
    path = medallion_build.run_dir(tmp_path, "manual__2026-11-13T10:00:00+00:00")
    assert path == tmp_path / "manual__2026-11-13T10_00_00_00_00"
    assert medallion_build.run_dir(tmp_path, "../etc") == tmp_path / "etc"
    with pytest.raises(MedallionBuildError):
        medallion_build.run_dir(tmp_path, "..")


def test_catalog_db_must_be_a_simple_identifier() -> None:
    assert medallion_build.catalog_db({}) == "iceberg"
    assert medallion_build.catalog_db({"ICEBERG_CATALOG_DB": "cat_2"}) == "cat_2"
    with pytest.raises(MedallionBuildError):
        medallion_build.catalog_db({"ICEBERG_CATALOG_DB": "x; DROP DATABASE odp"})


def test_spark_scripts_run_once_per_file_in_name_order(tmp_path: Path) -> None:
    for name in ("b.sql", "a.sql", "notes.txt"):
        (tmp_path / name).write_text("SELECT 1;", encoding="utf-8")
    recorder = _Recorder()
    env = {"ODP_SPARK_DIR": "/opt/odp/spark", "MINIO_ROOT_PASSWORD": "secret"}
    count = medallion_build.run_spark_scripts(tmp_path, "run_bronze.sh", env, recorder)
    assert count == 2
    assert [call[0] for call in recorder.calls] == [
        ["bash", "/opt/odp/spark/run_bronze.sh"],
        ["bash", "/opt/odp/spark/run_bronze.sh"],
    ]
    assert [call[1]["ODP_SPARK_SQL"] for call in recorder.calls] == [
        str(tmp_path / "a.sql"),
        str(tmp_path / "b.sql"),
    ]
    # Secrets stay in the environment, never in the argument vector.
    assert all("secret" not in " ".join(call[0]) for call in recorder.calls)


def test_spark_failure_stops_at_the_failing_file(tmp_path: Path) -> None:
    for name in ("a.sql", "b.sql", "c.sql"):
        (tmp_path / name).write_text("SELECT 1;", encoding="utf-8")
    recorder = _Recorder([0, 3])
    with pytest.raises(MedallionBuildError, match="b.sql with status 3"):
        medallion_build.run_spark_scripts(tmp_path, "run_silver.sh", {}, recorder)
    assert len(recorder.calls) == 2


def test_empty_sql_directory_fails(tmp_path: Path) -> None:
    with pytest.raises(MedallionBuildError, match="no Spark SQL files"):
        medallion_build.run_spark_scripts(tmp_path, "run_bronze.sh", {}, _Recorder())


def test_checks_pass_and_fail_on_the_first_mismatch(
    capsys: pytest.CaptureFixture[str],
) -> None:
    answers = {"SELECT 1": "1", "SELECT 2": "ok", "SELECT 3": "7"}
    assert (
        medallion_build.run_checks([("1", "SELECT 1"), ("ok", "SELECT 2")], answers.get)
        == 2
    )
    with pytest.raises(MedallionBuildError, match="live check failed"):
        medallion_build.run_checks([("1", "SELECT 1"), ("8", "SELECT 3")], answers.get)
    err = capsys.readouterr().err
    assert "expected 8" in err
    assert "got 7" in err
    with pytest.raises(MedallionBuildError, match="no live checks"):
        medallion_build.run_checks([], answers.get)


def test_dbt_build_excludes_reconciliation_and_unit_tests(
    tmp_path: Path,
) -> None:
    env = {"ODP_DBT_BIN": "/opt/dbt-venv/bin/dbt", "ODP_REPO": "/opt/odp/repo"}
    build = medallion_build.dbt_command("build", tmp_path, env)
    assert build[:2] == ["/opt/dbt-venv/bin/dbt", "build"]
    assert build[-4:] == [
        "--exclude",
        "tag:reconciliation",
        "test_type:unit",
        "tag:test_control",
    ]
    assert "--project-dir" in build and "/opt/odp/repo/dbt" in build
    assert str(tmp_path / "dbt-target") in build
    reconcile = medallion_build.dbt_command("reconcile", tmp_path, env)
    assert reconcile[1] == "test"
    assert reconcile[-2:] == ["--select", "tag:reconciliation"]
    unit = medallion_build.dbt_command("unit", tmp_path, env)
    assert unit[1] == "test"
    assert unit[-3:] == ["--select", "test_type:unit", "tag:test_control"]
    assert medallion_build.dbt_command("parse", tmp_path, env)[1] == "parse"
    with pytest.raises(MedallionBuildError):
        medallion_build.dbt_command("run", tmp_path, env)


def test_dbt_step_failure_is_reported(tmp_path: Path) -> None:
    recorder = _Recorder([2])
    with pytest.raises(MedallionBuildError, match="dbt-reconcile exited with status 2"):
        medallion_build.run_step("dbt-reconcile", tmp_path / "w", {}, recorder)
    assert recorder.calls[0][0][1] == "test"


class _Response(io.BytesIO):
    def __enter__(self):
        return self

    def __exit__(self, *exc) -> None:
        self.close()


PLANTED_TRINO_PASSWORD = "planted-trino-password-4417"


@pytest.fixture
def trino_env(tmp_path: Path) -> dict[str, str]:
    """A password file holding a planted value (ODP-141)."""
    secret = tmp_path / "odp.password"
    secret.write_text(PLANTED_TRINO_PASSWORD + "\n", encoding="utf-8")
    return {"ODP_TRINO_PASSWORD_FILE": str(secret)}


def test_trino_scalar_follows_next_uri_over_https_with_the_password(
    trino_env: dict[str, str],
) -> None:
    pages = [
        {"nextUri": "https://trino:8443/v1/statement/q/1"},
        {"data": [["5571"]], "nextUri": "https://trino:8443/v1/statement/q/2"},
        {},
    ]
    seen: list[str] = []
    auth: list[str | None] = []

    def opener(request, timeout):
        seen.append(request.full_url)
        auth.append(request.get_header("Authorization"))
        return _Response(json.dumps(pages.pop(0)).encode("utf-8"))

    got = medallion_build.trino_scalar(
        "SELECT COUNT(*) FROM t", trino_env, opener=opener
    )
    assert got == "5571"
    assert seen == [
        "https://trino:8443/v1/statement",
        "https://trino:8443/v1/statement/q/1",
        "https://trino:8443/v1/statement/q/2",
    ]
    expected = "Basic " + base64.b64encode(
        f"odp:{PLANTED_TRINO_PASSWORD}".encode()
    ).decode("ascii")
    assert auth == [expected] * 3


def test_trino_scalar_sends_the_credential_only_to_its_origin(
    trino_env: dict[str, str],
) -> None:
    seen: list[str] = []

    def opener(request, timeout):
        seen.append(request.full_url)
        return _Response(
            json.dumps({"nextUri": "https://elsewhere:8443/v1/statement/q/1"}).encode()
        )

    with pytest.raises(MedallionBuildError, match="left the server origin"):
        medallion_build.trino_scalar("SELECT 1", trino_env, opener=opener)
    assert seen == ["https://trino:8443/v1/statement"]


def test_trino_scalar_refuses_without_a_password_file(tmp_path: Path) -> None:
    def opener(request, timeout):  # pragma: no cover - must not be called
        raise AssertionError("no request without a credential")

    with pytest.raises(MedallionBuildError, match="ODP_TRINO_PASSWORD_FILE is not set"):
        medallion_build.trino_scalar("SELECT 1", {}, opener=opener)
    empty = tmp_path / "empty"
    empty.write_text("\n", encoding="utf-8")
    with pytest.raises(MedallionBuildError, match="ODP_TRINO_PASSWORD_FILE is empty"):
        medallion_build.trino_scalar(
            "SELECT 1", {"ODP_TRINO_PASSWORD_FILE": str(empty)}, opener=opener
        )


def test_trino_refused_login_names_the_status_not_the_password(
    trino_env: dict[str, str],
) -> None:
    def opener(request, timeout):
        raise urllib.error.HTTPError(
            request.full_url, 401, "Unauthorized", None, io.BytesIO(b"")
        )

    with pytest.raises(MedallionBuildError) as raised:
        medallion_build.trino_scalar("SELECT 1", trino_env, opener=opener)
    assert str(raised.value) == "trino request failed: HTTPError status=401"
    assert PLANTED_TRINO_PASSWORD not in str(raised.value)


def test_trino_error_names_the_error_not_the_query(
    trino_env: dict[str, str],
) -> None:
    payload = {
        "error": {
            "errorName": "TABLE_NOT_FOUND",
            "errorType": "USER_ERROR",
            "errorCode": 46,
            "message": "row 'planted-value-731'",
        }
    }
    with pytest.raises(medallion_build.TrinoQueryError) as raised:
        medallion_build.trino_scalar(
            "SELECT 1",
            trino_env,
            opener=lambda request, timeout: _Response(
                json.dumps(payload).encode("utf-8")
            ),
        )
    assert str(raised.value) == (
        "trino query failed: errorName=TABLE_NOT_FOUND errorType=USER_ERROR "
        "errorCode=46"
    )
    assert "planted-value-731" not in str(raised.value)
    assert raised.value.error_type == "USER_ERROR"


def test_trino_polling_stops_at_the_total_timeout_and_cancels(
    trino_env: dict[str, str],
) -> None:
    """Each page is fast; the loop as a whole runs out of time (P3-08)."""
    now = [0.0]
    seen: list[tuple[str, str, float, str | None]] = []

    def opener(request, timeout):
        seen.append(
            (
                request.get_method(),
                request.full_url,
                timeout,
                request.get_header("Authorization"),
            )
        )
        now[0] += 4.0
        return _Response(
            json.dumps({"nextUri": "https://trino:8443/v1/statement/q/n"}).encode()
        )

    with pytest.raises(MedallionBuildError, match="ODP_TRINO_QUERY_TIMEOUT=10s"):
        medallion_build.trino_scalar(
            "SELECT 1",
            {**trino_env, "ODP_TRINO_QUERY_TIMEOUT": "10"},
            opener=opener,
            clock=lambda: now[0],
        )
    methods = [method for method, _url, _timeout, _auth in seen]
    assert methods == ["POST", "GET", "GET", "DELETE"]
    assert seen[-1][1] == "https://trino:8443/v1/statement/q/n"
    # The cancel authenticates too, or Trino would refuse it.
    assert seen[-1][3] is not None and seen[-1][3].startswith("Basic ")
    # Each request waits at most for the time left in the budget.
    assert [timeout for _m, _u, timeout, _a in seen[:3]] == [10.0, 6.0, 2.0]


def test_trino_timeout_must_be_positive() -> None:
    with pytest.raises(MedallionBuildError, match="must be positive"):
        medallion_build.trino_scalar("SELECT 1", {"ODP_TRINO_QUERY_TIMEOUT": "0"})


def test_dbt_gets_the_trino_password_as_a_dbt_secret(
    tmp_path: Path, trino_env: dict[str, str]
) -> None:
    """dbt scrubs DBT_ENV_SECRET_* values; Compose never holds the value (ODP-141)."""
    recorder = _Recorder([0])
    medallion_build.run_step("dbt-parse", tmp_path / "w", trino_env, recorder)
    (_command, env) = recorder.calls[0]
    assert env["DBT_ENV_SECRET_TRINO_PASSWORD"] == PLANTED_TRINO_PASSWORD
    assert PLANTED_TRINO_PASSWORD not in " ".join(_command)
    assert "DBT_ENV_SECRET_TRINO_PASSWORD" not in trino_env


def test_dbt_refuses_an_unreadable_password_file(tmp_path: Path) -> None:
    recorder = _Recorder([0])
    env = {"ODP_TRINO_PASSWORD_FILE": str(tmp_path / "missing")}
    with pytest.raises(
        MedallionBuildError, match="cannot read ODP_TRINO_PASSWORD_FILE"
    ):
        medallion_build.run_step("dbt-parse", tmp_path / "w", env, recorder)
    assert recorder.calls == []


def test_main_reports_a_failed_step(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    status = medallion_build.main(
        ["bronze-checks", "--work-root", str(tmp_path), "--run-label", "r1"]
    )
    assert status == 1
    assert "promotion registry needs POSTGRES_USER" in capsys.readouterr().err

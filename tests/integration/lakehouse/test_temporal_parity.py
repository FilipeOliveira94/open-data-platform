"""Landing, Spark and Trino read the same timestamps and dates (ODP-158).

Needs the lakehouse services (``make up`` and Trino; Spark runs in the
``spark`` service). It reads no table and writes none. The edge values of
``tests/fixtures/contracts/temporal_values.json`` go through the Silver
expressions in one ``spark-sql`` file and through the Silver checks'
expressions in one Trino query:

- a value validation accepts gives the instant (or day) Python reads;
- a value it rejects gives NULL, and never fails the statement.

The parse Silver had before, without the pattern, fails the whole Spark
statement on one of the rejected values.

Run with ``uv run pytest -m integration`` and this file's path.
"""

from __future__ import annotations

import json
import subprocess
from collections.abc import Sequence
from datetime import UTC, date, datetime
from pathlib import Path

import pytest

from open_data_platform.contracts.load import load_contracts
from open_data_platform.contracts.temporal import TimestampStyle
from open_data_platform.lakehouse import drop_checks
from open_data_platform.lakehouse.silver.common import (
    contract_timestamp_sql,
    date_sql,
    timestamp_sql,
)

pytestmark = pytest.mark.integration

ROOT = Path(__file__).resolve().parents[3]
VALUES = json.loads(
    (ROOT / "tests/fixtures/contracts/temporal_values.json").read_text(encoding="utf-8")
)
WORK = "/opt/odp/work/test-temporal-parity.sql"
EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


def _expected(kind: str, text: str) -> str:
    """Days or microseconds since 1970 of an accepted value, as Python reads it."""
    if kind == "date":
        return str((date.fromisoformat(text) - EPOCH.date()).days)
    instant = datetime.fromisoformat(text)
    if instant.tzinfo is None:
        instant = instant.replace(tzinfo=UTC)
    delta = instant - EPOCH
    return str((delta.days * 86_400 + delta.seconds) * 1_000_000 + delta.microseconds)


def _table(kind: str) -> list[tuple[str, str]]:
    """``(value, expected)`` of every edge value; ``null`` for a rejected one."""
    accepted = [(text, _expected(kind, text)) for text in VALUES[kind]["accepted"]]
    rejected = [(text, "null") for text in VALUES[kind]["rejected"]]
    assert accepted and rejected
    return accepted + rejected


def _hex(text: str) -> str:
    return text.encode("utf-8").hex().upper()


def _compose(arguments: Sequence[str], stdin: str = "") -> subprocess.CompletedProcess:
    return subprocess.run(
        ["docker", "compose", "--profile", "lakehouse", *arguments],
        cwd=ROOT,
        input=stdin,
        capture_output=True,
        text=True,
        timeout=600,
    )


def _spark(sql: str) -> subprocess.CompletedProcess:
    command = (
        f"cat > {WORK} && ODP_SPARK_SQL={WORK} bash /opt/odp/spark/run_silver.sh; "
        f"status=$?; rm -f {WORK}; exit $status"
    )
    return _compose(
        ["run", "--rm", "--no-deps", "-T", "spark", "sh", "-c", command], sql
    )


def _spark_query(kind: str, parsed: str) -> str:
    """One row per edge value, evaluated in a task, never folded by the planner."""
    unit = f"unix_date({parsed})" if kind == "date" else f"unix_micros({parsed})"
    rows = ", ".join(
        f"({n}, decode(unhex('{_hex(text)}'), 'UTF-8'))"
        for n, (text, _) in enumerate(_table(kind))
    )
    return (
        f"SELECT 'odp-result', '{kind}', n, coalesce(CAST({unit} AS STRING), 'null') "
        f"FROM (SELECT * FROM VALUES {rows} AS t(n, v) DISTRIBUTE BY n);\n"
    )


def _results(stdout: str) -> dict[tuple[str, int], str]:
    found = {}
    for line in stdout.splitlines():
        parts = line.replace('"', "").split("\t")
        if len(parts) == 4 and parts[0] == "odp-result":
            found[(parts[1], int(parts[2]))] = parts[3]
    return found


def _wanted(kinds: Sequence[str]) -> dict[tuple[str, int], str]:
    return {
        (kind, n): expected
        for kind in kinds
        for n, (_, expected) in enumerate(_table(kind))
    }


def test_silver_parses_in_spark_what_validation_accepts() -> None:
    expressions = {
        "offset_required": contract_timestamp_sql("v", TimestampStyle.OFFSET_REQUIRED),
        "olist_csv": contract_timestamp_sql("v", TimestampStyle.OLIST_CSV),
        "date": date_sql("v"),
    }
    iso = contract_timestamp_sql("v", TimestampStyle.ISO)
    sql = "SET spark.sql.session.timeZone=UTC;\n" + "".join(
        _spark_query(kind, parsed) for kind, parsed in expressions.items()
    )
    sql += _spark_query("offset_required", iso).replace("'offset_required'", "'iso'")

    completed = _spark(sql)

    assert completed.returncode == 0, completed.stderr[-2000:]
    found = _results(completed.stdout)
    wanted = _wanted(tuple(expressions))
    iso_wanted = {("iso", n): v for (_, n), v in _wanted(("offset_required",)).items()}
    assert found == wanted | iso_wanted


def test_the_parse_without_the_pattern_fails_the_spark_statement() -> None:
    completed = _spark(
        _spark_query("offset_required", timestamp_sql("v", TimestampStyle.ISO))
    )

    assert completed.returncode != 0
    assert "DATETIME_PATTERN_RECOGNITION" in completed.stderr or (
        "INCONSISTENT_BEHAVIOR_CROSS_VERSION" in completed.stderr
    )


def test_the_silver_checks_read_the_same_values_in_trino() -> None:
    notices = next(
        c
        for c in load_contracts()
        if (c.source_id, c.dataset) == ("bioguardia_ops", "infraction_notices")
    )
    expressions = {
        "offset_required": "CAST(round(to_unixtime("
        + drop_checks._timestamp('"issued_on"')
        + ") * 1e3) AS bigint) * 1000",
        "date": "date_diff('day', DATE '1970-01-01', "
        + drop_checks._event_day(notices, "issued_on")
        + ")",
    }
    query = " UNION ALL ".join(
        f"SELECT 'odp-result', '{kind}', n, coalesce(CAST({parsed} AS varchar), 'null')"
        " FROM (VALUES "
        + ", ".join(
            f"({n}, from_utf8(from_hex('{_hex(text)}')))"
            for n, (text, _) in enumerate(_table(kind))
        )
        + ') t (n, "issued_on")'
        for kind, parsed in expressions.items()
    )

    completed = _compose(
        ["exec", "-T", "trino", "odp-trino", "--output-format", "TSV"]
        + ["--execute", query]
    )

    assert completed.returncode == 0, completed.stderr[-2000:]
    wanted = {
        # from_iso8601_timestamp keeps milliseconds.
        (kind, n): v if kind == "date" or v == "null" else str(int(v) // 1000 * 1000)
        for (kind, n), v in _wanted(tuple(expressions)).items()
    }
    assert _results(completed.stdout) == wanted

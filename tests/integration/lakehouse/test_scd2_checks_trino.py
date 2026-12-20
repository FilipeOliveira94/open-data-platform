"""Positive controls of the SCD Type 2 Silver checks, in Trino (ODP-96).

Each check of ``scd2_checks.table_checks`` runs on a correct fixture of the
``zones`` Type 2 table and its Silver snapshot table, where every check
returns 0, then on a copy with one planted defect, where that check returns
more than 0. The fixtures live in a scratch schema ``iceberg.odpt<run>``,
which the test drops at the end; the checks' SQL is pointed there by
replacing its ``iceberg.silver.`` prefix. "Behind" is decided in Python and
is unit-tested. Values are synthetic.

Needs the lakehouse profile up, an Iceberg catalog that Spark has written
once (Spark creates the JDBC catalog tables; any ``make live-refresh`` does)
and ``make trino-auth`` (the ``odp`` client secrets under
``ODP_TRINO_SECRETS_DIR``).

    uv run pytest -m integration tests/integration/lakehouse/test_scd2_checks_trino.py
"""

from __future__ import annotations

import os
import uuid
from collections.abc import Callable, Iterator

import pytest

from open_data_platform import trino_auth
from open_data_platform.lakehouse.medallion_build import (
    MedallionBuildError,
    TrinoQueryError,
    trino_scalar,
)
from open_data_platform.lakehouse.silver.scd2 import SPECS, Execution
from open_data_platform.lakehouse.silver.scd2_checks import table_checks

pytestmark = pytest.mark.integration

SCHEMA = f"odpt{uuid.uuid4().hex[:8]}s"
SCD2 = f"iceberg.{SCHEMA}.bioguardia_ops__zones_scd2"
SILVER = f"iceberg.{SCHEMA}.bioguardia_ops__zones"
PROFILE = (
    "reserve_id",
    "zone_code",
    "zone_type",
    "centroid_lat",
    "centroid_lon",
    "area_ha",
    "elevation_m",
)
COLUMNS = ("zone_id", "fire_risk_class", *PROFILE)
# Check order in table_checks.
INTERVAL, UNIQUE, OVERLAP, FORMULA, ONE_CURRENT, OPEN_NOT_SILVER, SILVER_NOT_OPEN = (
    range(7)
)
# 2026-10-02-v1 ends at 2026-10-03 00:00 -03:00.
WATERMARK = Execution.parse("2026-10-02-v1")


def _env() -> dict[str, str]:
    root = trino_auth.secrets_dir(os.environ)
    client = root / trino_auth.ADMIN_CLIENT
    if not (client / "trino-cert.pem").is_file():
        pytest.skip("no Trino client secrets: run make trino-auth")
    port = os.environ.get("ODP_TRINO_HTTPS_HOST_PORT", "").strip() or "8443"
    return {
        "ODP_TRINO_HOST": "localhost",
        "ODP_TRINO_PORT": port,
        "ODP_TRINO_USER": trino_auth.ADMIN_USER,
        "ODP_TRINO_PASSWORD_FILE": str(
            trino_auth.password_path(root, trino_auth.ADMIN_USER)
        ),
        "ODP_TRINO_CA_FILE": str(client / "trino-cert.pem"),
        "ODP_TRINO_QUERY_TIMEOUT": "120",
    }


Query = Callable[[str], str]


@pytest.fixture(scope="module")
def query() -> Iterator[Query]:
    env = _env()

    def run(statement: str) -> str:
        return trino_scalar(statement, env)

    try:
        run("SELECT 1")
    except TrinoQueryError:
        raise
    except MedallionBuildError as exc:
        pytest.skip(f"Trino is not reachable: {exc}")
    run(f"CREATE SCHEMA iceberg.{SCHEMA}")
    yield run
    for table in (SCD2, SILVER):
        run(f"DROP TABLE IF EXISTS {table}")
    run(f"DROP SCHEMA IF EXISTS iceberg.{SCHEMA}")


def _ts(local: str) -> str:
    return f"TIMESTAMP '{local} -03:00'"


def _profile(zone: str) -> str:
    return f"'r1', '{zone}', 'core', -10.5, -50.25, 12.5, 300"


def _version(zone: str, risk: str, start: str, end: str | None, current: bool) -> str:
    until = "NULL" if end is None else _ts(end)
    return (
        f"('{zone}', '{risk}', {_profile(zone)}, TIMESTAMP '2026-10-01 10:00 UTC', "
        f"{_ts(start)}, {until}, {str(current).lower()}, '2026-10-02-v1')"
    )


def _build(query: Query, mutations: tuple[str, ...]) -> None:
    """The correct fixture, then ``mutations``."""
    for table in (SCD2, SILVER):
        query(f"DROP TABLE IF EXISTS {table}")
    profile = ", ".join(
        f"{c} {'double' if c.startswith(('centroid', 'area')) else 'varchar'}"
        if c != "elevation_m"
        else f"{c} integer"
        for c in PROFILE
    )
    tracked = f"zone_id varchar, fire_risk_class varchar, {profile}"
    query(
        f"CREATE TABLE {SCD2} ({tracked}, updated_at timestamp(6) with time zone, "
        "valid_from timestamp(6) with time zone, valid_to timestamp(6) with time zone, "
        "is_current boolean, _written_execution varchar)"
    )
    query(f"CREATE TABLE {SILVER} ({tracked}, _export_version bigint)")
    rows = (
        # z1 changed class on 10-02 at noon; z2 never changed; z3 left on 10-02.
        _version("z1", "low", "2026-10-01 00:00", "2026-10-02 12:00", current=False),
        _version("z1", "high", "2026-10-02 12:00", None, current=True),
        _version("z2", "low", "2026-10-01 00:00", None, current=True),
        _version("z3", "low", "2026-10-01 00:00", "2026-10-02 00:00", current=False),
        # z4's version starts after the watermark: pending, not current.
        _version("z4", "mid", "2026-10-05 00:00", None, current=False),
    )
    query(f"INSERT INTO {SCD2} VALUES {', '.join(rows)}")
    silver = ", ".join(
        f"('{zone}', '{risk}', {_profile(zone)}, 1)"
        for zone, risk in (("z1", "high"), ("z2", "low"), ("z4", "mid"))
    )
    query(f"INSERT INTO {SILVER} VALUES {silver}")
    for statement in mutations:
        query(statement)


def _counts(query: Query) -> list[int]:
    checks = table_checks(SPECS["zones"], WATERMARK)
    return [
        int(query(sql.replace("iceberg.silver.", f"iceberg.{SCHEMA}.")))
        for _expected, sql in checks
    ]


DEFECTS: dict[str, tuple[int, tuple[str, ...]]] = {
    "a version that ends before it starts": (
        INTERVAL,
        (
            f"INSERT INTO {SCD2} VALUES "
            + _version("z5", "low", "2026-10-02 00:00", "2026-10-01 00:00", False),
        ),
    ),
    "two rows of one key and start": (
        UNIQUE,
        (
            f"INSERT INTO {SCD2} VALUES "
            + _version("z3", "low", "2026-10-01 00:00", "2026-10-02 00:00", False),
        ),
    ),
    "two versions that overlap": (
        OVERLAP,
        (
            f"UPDATE {SCD2} SET valid_to = {_ts('2026-10-02 18:00')} "
            "WHERE zone_id = 'z1' AND fire_risk_class = 'low'",
        ),
    ),
    "a stale is_current": (
        FORMULA,
        (f"UPDATE {SCD2} SET is_current = true WHERE zone_id = 'z4'",),
    ),
    "two current versions of one key": (
        ONE_CURRENT,
        (f"UPDATE {SCD2} SET is_current = true WHERE zone_id = 'z1'",),
    ),
    "an open version with a stale value": (
        OPEN_NOT_SILVER,
        (f"UPDATE {SILVER} SET fire_risk_class = 'extreme' WHERE zone_id = 'z2'",),
    ),
    "an open key Silver lacks": (
        OPEN_NOT_SILVER,
        (f"UPDATE {SCD2} SET valid_to = NULL WHERE zone_id = 'z3'",),
    ),
    "a Silver key with no open version": (
        SILVER_NOT_OPEN,
        (f"INSERT INTO {SILVER} VALUES ('z9', 'low', {_profile('z9')}, 1)",),
    ),
}


def test_every_check_passes_on_the_correct_fixture(query: Query) -> None:
    _build(query, ())
    assert _counts(query) == [0] * 7


@pytest.mark.parametrize("defect", DEFECTS)
def test_each_check_finds_its_planted_defect(query: Query, defect: str) -> None:
    check, mutations = DEFECTS[defect]
    _build(query, mutations)
    counts = _counts(query)
    assert counts[check] > 0, (defect, counts)

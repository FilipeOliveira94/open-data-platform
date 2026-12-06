"""Debezium Connect on the shared Kafka broker (ODP-44).

Needs `make cdc-up` (PostgreSQL, Kafka, Debezium, the olist-synth connector).
The tests write scratch rows to ``olist_synth.sellers`` in ``POSTGRES_DB`` and
delete them again; the batch extract never sees them in a closed window.
"""

from __future__ import annotations

import json
import os
import subprocess
import time
import uuid
from collections.abc import Iterator
from datetime import UTC, datetime
from typing import Any

import psycopg
import pytest

# confluent-kafka is in the `sources` group:
# uv run --group sources pytest -m integration ...
confluent_kafka = pytest.importorskip("confluent_kafka")
Consumer = confluent_kafka.Consumer
TopicPartition = confluent_kafka.TopicPartition

pytestmark = pytest.mark.integration

WORKER = "odp-debezium"
STATUS_URL = "http://localhost:8083/connectors/olist-synth/status"
PREFIX = "odp.cdc.olist_synth"
TABLES = ("sellers", "customers", "orders", "order_items")
TIMEOUT_S = 90


def _env(name: str, default: str) -> str:
    return os.environ.get(name, "").strip() or default


def _admin() -> psycopg.Connection:
    return psycopg.connect(
        host=_env("POSTGRES_HOST", "localhost"),
        port=int(_env("POSTGRES_PORT", "5432")),
        user=_env("POSTGRES_USER", "odp"),
        password=_env("POSTGRES_PASSWORD", "odp"),
        dbname=_env("POSTGRES_DB", "odp"),
        autocommit=True,
        connect_timeout=5,
    )


def _consumer() -> Any:
    return Consumer(
        {
            "bootstrap.servers": f"localhost:{_env('ODP_KAFKA_HOST_PORT', '9094')}",
            "group.id": f"odp-44-test-{uuid.uuid4().hex}",
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
        }
    )


def _status() -> dict[str, Any]:
    out = subprocess.run(
        ["docker", "exec", WORKER, "curl", "-sf", STATUS_URL],
        capture_output=True,
        text=True,
        check=True,
    )
    return json.loads(out.stdout)


def _wait_running() -> None:
    deadline = time.monotonic() + TIMEOUT_S
    while time.monotonic() < deadline:
        try:
            status = _status()
        except (subprocess.CalledProcessError, json.JSONDecodeError):
            status = {}
        tasks = status.get("tasks", [])
        if (
            status.get("connector", {}).get("state") == "RUNNING"
            and tasks
            and all(task["state"] == "RUNNING" for task in tasks)
        ):
            return
        time.sleep(2)
    pytest.fail("connector olist-synth did not reach RUNNING")


def _end_offset(consumer: Any, table: str) -> int:
    _, high = consumer.get_watermark_offsets(
        TopicPartition(f"{PREFIX}.{table}", 0), timeout=10
    )
    return high


def _read(consumer: Any, table: str, start: int, stop: Any) -> list[tuple[Any, Any]]:
    """Read (key, value) pairs from ``start`` until ``stop(events)`` or the timeout."""
    consumer.assign([TopicPartition(f"{PREFIX}.{table}", 0, start)])
    events: list[tuple[Any, Any]] = []
    deadline = time.monotonic() + TIMEOUT_S
    while time.monotonic() < deadline and not stop(events):
        message = consumer.poll(1.0)
        if message is None or message.error():
            continue
        key = json.loads(message.key()) if message.key() else None
        value = json.loads(message.value()) if message.value() else None
        events.append((key, value))
    return events


def _for_key(events: list[tuple[Any, Any]], seller_id: str) -> list[tuple[Any, Any]]:
    return [(k, v) for k, v in events if k == {"seller_id": seller_id}]


@pytest.fixture(scope="module")
def consumer() -> Iterator[Any]:
    _wait_running()
    consumer = _consumer()
    yield consumer
    consumer.close()


@pytest.fixture
def seller_id() -> Iterator[str]:
    seller = f"odp44-{uuid.uuid4().hex}"
    yield seller
    with _admin() as conn:
        conn.execute("DELETE FROM olist_synth.sellers WHERE seller_id = %s", (seller,))


def _insert(conn: psycopg.Connection, seller: str, city: str) -> None:
    conn.execute(
        "INSERT INTO olist_synth.sellers VALUES (%s, %s, %s, %s, %s)",
        (seller, 1000, city, "SP", datetime.now(UTC)),
    )


def test_connector_runs_and_snapshot_covers_each_table(consumer: Any) -> None:
    status = _status()
    assert status["connector"]["state"] == "RUNNING"
    assert [task["state"] for task in status["tasks"]] == ["RUNNING"]
    checked = 0
    with _admin() as conn:
        for table in TABLES:
            rows = conn.execute(f"SELECT count(*) FROM olist_synth.{table}").fetchone()[
                0
            ]
            low, _ = consumer.get_watermark_offsets(
                TopicPartition(f"{PREFIX}.{table}", 0), timeout=10
            )
            if rows == 0 or low > 0:
                # Retention (72 h) may have removed the snapshot; run after cdc-up.
                continue
            events = _read(
                consumer, table, 0, lambda ev: any(v and v["op"] == "r" for _, v in ev)
            )
            assert any(v and v["op"] == "r" for _, v in events), table
            checked += 1
    if checked == 0:
        pytest.skip("no snapshot left in the topics; run after cdc-drop and cdc-up")


def test_insert_update_delete_reach_the_topic(consumer: Any, seller_id: str) -> None:
    start = _end_offset(consumer, "sellers")
    with _admin() as conn:
        _insert(conn, seller_id, "Campinas")
        conn.execute(
            "UPDATE olist_synth.sellers SET seller_city = %s WHERE seller_id = %s",
            ("Santos", seller_id),
        )
        conn.execute(
            "DELETE FROM olist_synth.sellers WHERE seller_id = %s", (seller_id,)
        )

    events = _for_key(
        _read(
            consumer, "sellers", start, lambda ev: sum(v is None for _, v in ev) >= 1
        ),
        seller_id,
    )
    ops = [v["op"] if v else "tombstone" for _, v in events]
    assert ops == ["c", "u", "d", "tombstone"]
    created, updated, deleted = events[0][1], events[1][1], events[2][1]
    assert created["after"]["seller_city"] == "Campinas"
    assert updated["after"]["seller_city"] == "Santos"
    assert deleted["after"] is None
    assert deleted["before"]["seller_id"] == seller_id
    assert all(v["source"]["schema"] == "olist_synth" for _, v in events[:3])


def _wait_confirmed(conn: psycopg.Connection, lsn: str) -> bool:
    """Wait until the slot confirms ``lsn``: Connect committed an offset past it."""
    deadline = time.monotonic() + 150
    while time.monotonic() < deadline:
        confirmed = conn.execute(
            "SELECT confirmed_flush_lsn >= %s::pg_lsn FROM pg_replication_slots"
            " WHERE slot_name = 'odp_cdc_olist_synth'",
            (lsn,),
        ).fetchone()[0]
        if confirmed:
            return True
        time.sleep(2)
    return False


def test_killed_worker_resumes_from_offsets_without_new_snapshot(
    consumer: Any, seller_id: str
) -> None:
    # A kill before the first offset commit after the snapshot re-runs the
    # snapshot (at least once). Wait for a commit so the test checks resume.
    with _admin() as conn:
        now = conn.execute("SELECT pg_current_wal_lsn()").fetchone()[0]
        assert _wait_confirmed(conn, now), "no offset commit before the kill"
    starts = {table: _end_offset(consumer, table) for table in TABLES}
    subprocess.run(["docker", "kill", WORKER], check=True, capture_output=True)
    with _admin() as conn:
        # Written while the worker is down: the slot keeps it.
        _insert(conn, seller_id, "Sorocaba")
    subprocess.run(["docker", "start", WORKER], check=True, capture_output=True)
    _wait_running()

    events = _read(
        consumer,
        "sellers",
        starts["sellers"],
        lambda ev: any(k == {"seller_id": seller_id} for k, _ in ev),
    )
    mine = _for_key(events, seller_id)
    assert [v["op"] for _, v in mine] == ["c"]
    assert not any(v and v["op"] == "r" for _, v in events)
    # A new snapshot would re-emit every row of every table.
    for table in TABLES[1:]:
        assert _end_offset(consumer, table) == starts[table], table


def test_slot_advances_while_another_database_writes(consumer: Any) -> None:
    """WAL is server-wide: without the heartbeat message the slot holds it."""
    scratch = f"odp44_wal_{uuid.uuid4().hex[:8]}"
    with _admin() as conn:
        conn.execute(f"CREATE DATABASE {scratch}")
    try:
        with _admin() as conn:
            start = conn.execute("SELECT pg_current_wal_lsn()").fetchone()[0]
        with psycopg.connect(
            host=_env("POSTGRES_HOST", "localhost"),
            port=int(_env("POSTGRES_PORT", "5432")),
            user=_env("POSTGRES_USER", "odp"),
            password=_env("POSTGRES_PASSWORD", "odp"),
            dbname=scratch,
            autocommit=True,
        ) as other:
            other.execute(
                "CREATE TABLE t AS SELECT g FROM generate_series(1, 500000) g"
            )
        with _admin() as conn:
            written = conn.execute("SELECT pg_current_wal_lsn()").fetchone()[0]
            assert (
                conn.execute(
                    "SELECT pg_wal_lsn_diff(%s, %s)", (written, start)
                ).fetchone()[0]
                > 0
            )
            assert _wait_confirmed(conn, written), (
                "slot did not confirm past WAL written in another database"
            )
    finally:
        with _admin() as conn:
            conn.execute(f"DROP DATABASE IF EXISTS {scratch}")

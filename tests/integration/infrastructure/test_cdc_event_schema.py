"""CDC event schema and consumer rules on the live topics (ODP-45).

Needs ``make cdc-up``. Run with ``uv run --group sources pytest -m integration``
and this file's path.

The tests write scratch rows to ``olist_synth`` and delete them.
``test_reseed_publishes_truncate_then_the_fixture`` runs the seed, which
truncates the four tables and reloads the fixture: run it only on a stack whose
source holds the fixture (any row added since the last seed is lost). Failures
name tables, ops and counts; key comparisons assert a boolean so pytest does
not print the keys.
"""

from __future__ import annotations

import json
import os
import subprocess
import time
import uuid
from collections.abc import Callable, Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import psycopg
import pytest

from open_data_platform.ingestion.olist_synth_cdc.cdc_events import (
    TABLES,
    ChangeEvent,
    apply_events,
    check_encoding,
    decode,
    load_table_contracts,
    topic,
)

confluent_kafka = pytest.importorskip("confluent_kafka")
Consumer = confluent_kafka.Consumer
TopicPartition = confluent_kafka.TopicPartition

pytestmark = pytest.mark.integration

ROOT = Path(__file__).resolve().parents[3]
STATUS_URL = "http://localhost:8083/connectors/olist-synth/status"
TIMEOUT_S = 90


def _env(name: str, default: str) -> str:
    return os.environ.get(name, "").strip() or default


def _connect(*, autocommit: bool = True) -> psycopg.Connection:
    return psycopg.connect(
        host=_env("POSTGRES_HOST", "localhost"),
        port=int(_env("POSTGRES_PORT", "5432")),
        user=_env("POSTGRES_USER", "odp"),
        password=_env("POSTGRES_PASSWORD", "odp"),
        dbname=_env("POSTGRES_DB", "odp"),
        autocommit=autocommit,
        connect_timeout=5,
    )


def _wait_running() -> None:
    deadline = time.monotonic() + TIMEOUT_S
    while time.monotonic() < deadline:
        out = subprocess.run(
            ["docker", "exec", "odp-debezium", "curl", "-sf", STATUS_URL],
            capture_output=True,
            text=True,
            check=False,
        )
        try:
            status = json.loads(out.stdout) if out.returncode == 0 else {}
        except json.JSONDecodeError:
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


@pytest.fixture(scope="module")
def consumer() -> Iterator[Any]:
    _wait_running()
    consumer = Consumer(
        {
            "bootstrap.servers": f"localhost:{_env('ODP_KAFKA_HOST_PORT', '9094')}",
            "group.id": f"odp-45-test-{uuid.uuid4().hex}",
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
        }
    )
    yield consumer
    consumer.close()


def _end(consumer: Any, table: str) -> int:
    return consumer.get_watermark_offsets(TopicPartition(topic(table), 0), timeout=10)[
        1
    ]


def _read(
    consumer: Any, table: str, start: int, done: Callable[[list[ChangeEvent]], bool]
) -> list[ChangeEvent]:
    consumer.assign([TopicPartition(topic(table), 0, start)])
    events: list[ChangeEvent] = []
    deadline = time.monotonic() + TIMEOUT_S
    while time.monotonic() < deadline and not done(events):
        message = consumer.poll(1.0)
        if message is None or message.error():
            continue
        events.append(decode(table, message.key(), message.value()))
    return events


@pytest.fixture
def tag() -> Iterator[str]:
    value = f"odp45-{uuid.uuid4().hex}"
    yield value
    with _connect() as conn:
        conn.execute(
            "DELETE FROM olist_synth.order_items WHERE order_id LIKE %s", (f"{value}%",)
        )
        conn.execute(
            "DELETE FROM olist_synth.sellers WHERE seller_id LIKE %s", (f"{value}%",)
        )


def _insert_seller(conn: psycopg.Connection, seller_id: str) -> None:
    conn.execute(
        "INSERT INTO olist_synth.sellers VALUES (%s, %s, %s, %s, %s)",
        (seller_id, 1000, "Demo City", "SP", datetime.now(UTC)),
    )


def test_order_item_columns_match_the_contract_encodings(
    consumer: Any, tag: str
) -> None:
    start = _end(consumer, "order_items")
    now = datetime.now(UTC)
    with _connect() as conn:
        conn.execute(
            "INSERT INTO olist_synth.order_items"
            " VALUES (%s, %s, %s, %s, %s, %s, %s, %s)",
            (
                tag,
                1,
                "demo-product",
                "demo-seller",
                now + timedelta(days=2),
                "12.34",
                "0.50",
                now,
            ),
        )
    events = [
        e
        for e in _read(
            consumer,
            "order_items",
            start,
            lambda ev: any(e.key == (tag, 1) for e in ev),
        )
        if e.key == (tag, 1)
    ]
    assert [e.op for e in events] == ["c"]
    assert check_encoding(events[0], load_table_contracts()) == []
    assert events[0].after is not None
    assert events[0].after["price"] == "12.34"
    assert events[0].after["freight_value"] == "0.50"


def test_interleaved_transactions_order_by_sequence_not_lsn(
    consumer: Any, tag: str
) -> None:
    first, second = f"{tag}-a", f"{tag}-b"
    with _connect() as conn:
        _insert_seller(conn, first)
        _insert_seller(conn, second)
    start = _end(consumer, "sellers")
    t1 = _connect(autocommit=False)
    t2 = _connect(autocommit=False)
    try:
        t1.execute(
            "UPDATE olist_synth.sellers SET seller_city = 'A2' WHERE seller_id = %s",
            (first,),
        )
        t2.execute(
            "UPDATE olist_synth.sellers SET seller_city = 'B2' WHERE seller_id = %s",
            (second,),
        )
        t2.commit()
        t1.commit()
    finally:
        t1.close()
        t2.close()

    mine = {(first,), (second,)}
    events = [
        e
        for e in _read(
            consumer, "sellers", start, lambda ev: sum(e.key in mine for e in ev) >= 2
        )
        if e.key in mine
    ]
    assert [e.op for e in events] == ["u", "u"]
    is_second_first = events[0].key == (second,) and events[1].key == (first,)
    assert is_second_first, "topic order is not commit order"
    positions = [e.position for e in events]
    assert positions[0] is not None and positions[1] is not None
    # The later commit holds the lower LSN, and the higher sequence position.
    assert positions[1][1] < positions[0][1]
    assert positions[1] > positions[0]
    rows = apply_events(events)["sellers"]
    assert rows[(first,)]["seller_city"] == "A2"
    assert rows[(second,)]["seller_city"] == "B2"


def _source_keys(conn: psycopg.Connection) -> dict[str, set[tuple[Any, ...]]]:
    contracts = load_table_contracts()
    keys: dict[str, set[tuple[Any, ...]]] = {}
    for table in TABLES:
        columns = ", ".join(contracts[table].primary_key)
        rows = conn.execute(f"SELECT {columns} FROM olist_synth.{table}").fetchall()  # noqa: S608
        keys[table] = {tuple(row) for row in rows}
    return keys


def test_reseed_publishes_truncate_then_the_fixture(consumer: Any, tag: str) -> None:
    starts = {table: _end(consumer, table) for table in TABLES}
    # Only the truncate removes this row: the consumer must drop it through "t".
    with _connect() as conn:
        _insert_seller(conn, f"{tag}-truncated")
    subprocess.run(
        [
            "docker",
            "compose",
            "--profile",
            "lakehouse",
            "run",
            "--rm",
            "-T",
            "--no-deps",
            "spark",
            "python",
            "-m",
            "open_data_platform.ingestion.olist_synth_cdc",
            "seed",
        ],
        cwd=ROOT,
        check=True,
        capture_output=True,
    )
    with _connect() as conn:
        source = _source_keys(conn)

    for table in TABLES:
        expected = len(source[table])

        def done(ev: list[ChangeEvent], n: int = expected) -> bool:
            ops = [e.op for e in ev]
            return "t" in ops and ops[ops.index("t") :].count("c") >= n

        events = _read(consumer, table, starts[table], done)
        ops = [e.op for e in events]
        assert ops.count("t") == 1, table
        after_t = events[ops.index("t") :]
        if table == "sellers":
            assert any(e.key == (f"{tag}-truncated",) for e in events[: ops.index("t")])
        assert [e.op for e in after_t] == ["t"] + ["c"] * expected, table
        # The consumer rules over the topic's whole retained history (snapshot,
        # earlier changes, the truncate, the reload) end at the source's keys.
        low, high = consumer.get_watermark_offsets(
            TopicPartition(topic(table), 0), timeout=10
        )
        history = _read(consumer, table, low, lambda ev, n=high - low: len(ev) >= n)
        assert len(history) == high - low, table
        rows = apply_events(history).get(table, {})
        same_keys = set(rows) == source[table]
        assert same_keys, f"{table}: consumer keys differ from the source"

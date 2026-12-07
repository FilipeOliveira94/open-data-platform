"""ODP-45: show inserts, updates and deletes of olist_synth landing in Kafka.

Needs ``make cdc-up``. Run with ``make cdc-demo``, which reads the
``POSTGRES_*`` settings from ``.env.example`` and ``.env``.

It commits one scratch order chain (seller, customer, order, order item) whose
keys carry a new UUID, updates the order and the item, deletes all four rows,
then reads each table topic from where it ended before the demo. For each
topic it checks:

- the demo key's ops are ``c u d tombstone`` (``c d tombstone`` for the
  tables the demo does not update);
- the columns and encodings match the table contract
  (``docs/architecture/cdc-event-schema.md``);
- the topic has one partition;
- the consumer rules leave no demo row, as the source has none.

It prints ops, column names and counts only, never a value or a key. It exits
1 when a check fails and deletes its rows even then. Do not run it while the
olist-synth extract DAGs run: a window that closes during the demo could
catch a scratch row.
"""

from __future__ import annotations

import os
import sys
import time
import uuid
from collections.abc import Mapping
from datetime import UTC, datetime, timedelta
from typing import Any

import psycopg
from confluent_kafka import Consumer, KafkaException, TopicPartition

from open_data_platform.ingestion.olist_synth_cdc import (
    OlistSynthCdcError,
    connect_from_env,
)
from open_data_platform.ingestion.olist_synth_cdc.cdc_events import (
    TABLES,
    TOMBSTONE,
    CdcEventError,
    ChangeEvent,
    apply_events,
    check_encoding,
    decode,
    load_table_contracts,
    summarize,
    topic,
)

TIMEOUT_S = 90
UPDATED = ("orders", "order_items")


def _keys(tag: str) -> dict[str, tuple[Any, ...]]:
    return {
        "sellers": (f"{tag}-seller",),
        "customers": (f"{tag}-customer",),
        "orders": (f"{tag}-order",),
        "order_items": (f"{tag}-order", 1),
    }


def _write(conn: psycopg.Connection, keys: Mapping[str, tuple[Any, ...]]) -> None:
    now = datetime.now(UTC)
    seller, customer, order = (
        keys["sellers"][0],
        keys["customers"][0],
        keys["orders"][0],
    )
    with conn.transaction():
        conn.execute(
            "INSERT INTO olist_synth.sellers VALUES (%s, %s, %s, %s, %s)",
            (seller, 1000, "Demo City", "SP", now),
        )
        conn.execute(
            "INSERT INTO olist_synth.customers VALUES (%s, %s, %s, %s, %s, %s)",
            (customer, f"{customer}-unique", 1000, "Demo City", "SP", now),
        )
        conn.execute(
            "INSERT INTO olist_synth.orders (order_id, customer_id, order_status,"
            " order_purchase_timestamp, order_estimated_delivery_date, updated_at)"
            " VALUES (%s, %s, %s, %s, %s, %s)",
            (order, customer, "created", now, now + timedelta(days=7), now),
        )
        conn.execute(
            "INSERT INTO olist_synth.order_items"
            " VALUES (%s, %s, %s, %s, %s, %s, %s, %s)",
            (
                order,
                1,
                "demo-product",
                seller,
                now + timedelta(days=2),
                "12.34",
                "3.10",
                now,
            ),
        )
    with conn.transaction():
        conn.execute(
            "UPDATE olist_synth.orders SET order_status = %s, order_approved_at = %s"
            " WHERE order_id = %s",
            ("approved", now, order),
        )
        conn.execute(
            "UPDATE olist_synth.order_items SET price = %s"
            " WHERE order_id = %s AND order_item_id = %s",
            ("11.99", order, 1),
        )


def _delete(conn: psycopg.Connection, keys: Mapping[str, tuple[Any, ...]]) -> None:
    order = keys["orders"][0]
    with conn.transaction():
        conn.execute(
            "DELETE FROM olist_synth.order_items WHERE order_id = %s", (order,)
        )
        conn.execute("DELETE FROM olist_synth.orders WHERE order_id = %s", (order,))
        conn.execute(
            "DELETE FROM olist_synth.customers WHERE customer_id = %s",
            (keys["customers"][0],),
        )
        conn.execute(
            "DELETE FROM olist_synth.sellers WHERE seller_id = %s",
            (keys["sellers"][0],),
        )


def _consumer() -> Any:
    port = os.environ.get("ODP_KAFKA_HOST_PORT", "").strip() or "9094"
    return Consumer(
        {
            "bootstrap.servers": f"localhost:{port}",
            "group.id": f"odp-45-demo-{uuid.uuid4().hex}",
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
        }
    )


def _partitions(consumer: Any, table: str) -> int:
    metadata = consumer.list_topics(topic(table), timeout=10)
    found = metadata.topics.get(topic(table))
    if found is None or found.error is not None:
        return 0
    return len(found.partitions)


def _read(
    consumer: Any, table: str, start: int, key: tuple[Any, ...]
) -> list[ChangeEvent]:
    """Events of ``key`` from ``start`` until its tombstone or the timeout."""
    consumer.assign([TopicPartition(topic(table), 0, start)])
    events: list[ChangeEvent] = []
    deadline = time.monotonic() + TIMEOUT_S
    while time.monotonic() < deadline:
        message = consumer.poll(1.0)
        if message is None or message.error():
            continue
        event = decode(table, message.key(), message.value())
        if event.key != key:
            continue
        events.append(event)
        if event.op == TOMBSTONE:
            break
    return events


def run() -> int:
    contracts = load_table_contracts()
    keys = _keys(f"odp45-demo-{uuid.uuid4().hex}")
    consumer = _consumer()
    problems: list[str] = []
    try:
        starts = {}
        for table in TABLES:
            partitions = _partitions(consumer, table)
            if partitions != 1:
                problems.append(f"{topic(table)}: {partitions} partitions, expected 1")
            starts[table] = consumer.get_watermark_offsets(
                TopicPartition(topic(table), 0), timeout=10
            )[1]
        conn = connect_from_env(os.environ)
        conn.autocommit = True
        try:
            try:
                _write(conn, keys)
            finally:
                _delete(conn, keys)
        finally:
            conn.close()

        seen: list[ChangeEvent] = []
        for table in TABLES:
            events = _read(consumer, table, starts[table], keys[table])
            seen.extend(events)
            print("\n".join(summarize(table, events)))
            expected = (
                ["c", "u", "d", TOMBSTONE]
                if table in UPDATED
                else ["c", "d", TOMBSTONE]
            )
            ops = [event.op for event in events]
            if ops != expected:
                problems.append(
                    f"{topic(table)}: ops {' '.join(ops) or '(none)'}, "
                    f"expected {' '.join(expected)}"
                )
            for event in events:
                problems.extend(check_encoding(event, contracts))
        rows = apply_events(seen)
        left = sum(len(table_rows) for table_rows in rows.values())
        print(
            f"events read: {len(seen)}; demo rows left after the consumer rules: {left}"
        )
        if left:
            problems.append(
                f"{left} demo rows left after the consumer rules, expected 0"
            )
    except (CdcEventError, OlistSynthCdcError, KafkaException) as exc:
        # These messages name tables, fields and settings, never values.
        problems.append(f"demo stopped: {type(exc).__name__}: {exc}")
    except psycopg.Error as exc:
        # A PostgreSQL error can quote a key or value; print its class only.
        problems.append(f"demo stopped: {type(exc).__name__} (SQLSTATE {exc.sqlstate})")
    finally:
        consumer.close()

    for problem in problems:
        print(f"FAIL {problem}", file=sys.stderr)
    print("cdc-demo: " + ("FAILED" if problems else "OK"))
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(run())

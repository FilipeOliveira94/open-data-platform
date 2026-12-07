"""The CDC consumer through Spark and Iceberg against the reference model (ODP-46).

Needs ``make cdc-up`` (Kafka) and the lakehouse services; no Debezium event
is used. The test writes ODP-45 fixture sequences to scratch topics
(``odp.test.cdc46.<run>.<table>``, one partition each) and runs the consumer
into a scratch namespace (``stream_t<run>``) with its own checkpoint. It then
checks:

- the tables equal :func:`apply_events` over the same records, with the
  micro-batches capped at 3 records, so sequences cross batch boundaries;
- replaying the last batch (its commit-log entry removed, as a crash between
  the sink writes and the commit leaves it) changes neither the tables nor the
  change log;
- a new rebuild keeps the change log of the previous one.

Run with ``uv run --group sources pytest -m integration`` and this file's
path. It drops the namespace, the checkpoint and the topics at the end. Rows
are synthetic fixtures; failures compare booleans and counts, never rows.
"""

from __future__ import annotations

import json
import subprocess
import uuid
from collections.abc import Iterator
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest

from open_data_platform.ingestion.olist_synth_cdc.cdc_events import (
    TABLES,
    apply_events,
    decode,
    load_table_contracts,
)

confluent_kafka = pytest.importorskip("confluent_kafka")
admin_module = pytest.importorskip("confluent_kafka.admin")

pytestmark = pytest.mark.integration

ROOT = Path(__file__).resolve().parents[3]
BOOTSTRAP = "localhost:9094"
WORK = "/opt/odp/work"
CONTRACTS = load_table_contracts()

Seq = tuple[int | None, int]


def _seller(seller_id: str, city: str = "Campinas") -> dict[str, Any]:
    return {
        "seller_id": seller_id,
        "seller_zip_code_prefix": 1000,
        "seller_city": city,
        "seller_state": "SP",
        "updated_at": "2026-12-06T10:00:00.123456Z",
    }


def _item(item_id: int, price: str = "12.34") -> dict[str, Any]:
    return {
        "order_id": "o1",
        "order_item_id": item_id,
        "product_id": "p1",
        "seller_id": "s1",
        "shipping_limit_date": "2026-12-08T00:00:00Z",
        "price": price,
        "freight_value": "3.10",
        "updated_at": "2026-12-06T10:00:00Z",
    }


def _record(
    table: str, op: str, seq: Seq, row: dict[str, Any] | None
) -> tuple[str, bytes | None, bytes | None]:
    pk = CONTRACTS[table].primary_key
    key = None if row is None else json.dumps({n: row[n] for n in pk}).encode()
    if op == "tombstone":
        return table, key, None
    commit, lsn = seq
    value = {
        "before": row if op == "d" else None,
        "after": row if op in {"r", "c", "u"} else None,
        "source": {
            "sequence": json.dumps([None if commit is None else str(commit), str(lsn)]),
            "ts_ms": 1_796_000_000_000,
        },
        "op": op,
    }
    return table, (None if op == "t" else key), json.dumps(value).encode()


def _fixture() -> list[tuple[str, bytes | None, bytes | None]]:
    """The ODP-45 rule cases on distinct keys, in topic order per table."""
    s = _seller
    return [
        # insert, update, delete
        _record("sellers", "c", (10, 10), s("s1")),
        _record("sellers", "u", (20, 20), s("s1", "Santos")),
        _record("sellers", "d", (30, 30), s("s1", "Santos")),
        _record("sellers", "tombstone", (0, 0), s("s1")),
        # re-sent suffix
        _record("sellers", "c", (11, 11), s("s2")),
        _record("sellers", "u", (21, 21), s("s2", "Bauru")),
        _record("sellers", "c", (11, 11), s("s2")),
        _record("sellers", "u", (21, 21), s("s2", "Bauru")),
        # re-sent insert after a delete, then a real re-insert of another key
        _record("sellers", "c", (12, 12), s("s3")),
        _record("sellers", "d", (32, 32), s("s3")),
        _record("sellers", "tombstone", (0, 0), s("s3")),
        _record("sellers", "c", (12, 12), s("s3")),
        _record("sellers", "c", (13, 13), s("s4")),
        _record("sellers", "d", (33, 33), s("s4")),
        _record("sellers", "c", (50, 50), s("s4", "Limeira")),
        # a snapshot row, then a streamed change with a lower LSN
        _record("sellers", "r", (None, 500), s("s5")),
        _record("sellers", "u", (90, 95), s("s5", "Franca")),
        # reseed: truncate, reload, and a re-send from before the truncate
        _record("order_items", "c", (10, 10), _item(1)),
        _record("order_items", "c", (11, 11), _item(2)),
        _record("order_items", "t", (100, 100), None),
        _record("order_items", "c", (100, 101), _item(2, "9.99")),
        _record("order_items", "c", (10, 10), _item(1)),
        # a truncate as the table's last record: the MERGE has no source row
        _record("orders", "c", (10, 10), _order("o1")),
        _record("orders", "c", (11, 11), _order("o2")),
        _record("orders", "t", (100, 102), None),
    ]


def _order(order_id: str) -> dict[str, Any]:
    return {
        "order_id": order_id,
        "customer_id": "c1",
        "order_status": "created",
        "order_purchase_timestamp": "2026-12-06T09:00:00Z",
        "order_approved_at": None,
        "order_delivered_carrier_date": None,
        "order_delivered_customer_date": None,
        "order_estimated_delivery_date": "2026-12-20T00:00:00Z",
        "updated_at": "2026-12-06T09:00:00Z",
    }


def _make(*args: str, namespace: str, prefix: str, checkpoint: str) -> str:
    options = [
        f"--namespace {namespace}",
        f"--topic-prefix {prefix}",
        f"--checkpoint {checkpoint}",
        "--max-offsets-per-trigger 3",
        *args,
    ]
    completed = subprocess.run(
        ["make", "cdc-stream", f"ARGS={' '.join(options)}"],
        cwd=ROOT,
        capture_output=True,
        text=True,
        timeout=900,
    )
    lines = [line for line in completed.stdout.splitlines() if "cdc_stream:" in line]
    assert completed.returncode == 0, lines[-5:]
    return "\n".join(lines)


def _spark_shell(command: str) -> str:
    completed = subprocess.run(
        [
            "docker",
            "compose",
            "--profile",
            "lakehouse",
            "run",
            "--rm",
            "--no-deps",
            "-T",
            "spark",
            "sh",
            "-c",
            command,
        ],
        cwd=ROOT,
        capture_output=True,
        text=True,
        timeout=300,
    )
    assert completed.returncode == 0, "spark shell command failed"
    return completed.stdout


def _export(run: dict[str, str]) -> tuple[dict[str, dict], dict[str, int]]:
    path = f"{WORK}/test-exports/{run['namespace']}.jsonl"
    _make(f"export --out {path}", **run)
    rows: dict[str, dict] = {}
    logs: dict[str, int] = {}
    for line in _spark_shell(f"cat {path} && rm -f {path}").splitlines():
        item = json.loads(line)
        if "log" in item:
            logs[item["log"]] = item["rows"]
            continue
        table, row = item["table"], item["row"]
        key = tuple(row[n] for n in CONTRACTS[table].primary_key)
        rows.setdefault(table, {})[key] = row
    return rows, logs


def _live(rows: dict[str, dict]) -> dict[str, dict]:
    out: dict[str, dict] = {}
    for table, by_key in rows.items():
        names = [f.name for f in CONTRACTS[table].fields]
        live = {
            key: _normal(table, {n: row[n] for n in names})
            for key, row in by_key.items()
            if not row["_cdc_deleted"]
        }
        if live:
            out[table] = live
    return out


def _normal(table: str, row: dict[str, Any]) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for item in CONTRACTS[table].fields:
        value = row[item.name]
        if value is not None and item.field_type == "decimal":
            value = Decimal(value)
        elif value is not None and item.field_type == "timestamp":
            parsed = datetime.fromisoformat(value)
            value = parsed if parsed.tzinfo else parsed.replace(tzinfo=UTC)
            value = value.astimezone(UTC)
        out[item.name] = value
    return out


def _expected(records) -> dict[str, dict]:
    events = [decode(table, key, value) for table, key, value in records]
    out: dict[str, dict] = {}
    for table, rows in apply_events(events).items():
        if rows:
            out[table] = {key: _normal(table, dict(row)) for key, row in rows.items()}
    return out


@pytest.fixture
def scratch() -> Iterator[dict[str, str]]:
    run = uuid.uuid4().hex[:8]
    prefix = f"odp.test.cdc46.{run}"
    admin = admin_module.AdminClient({"bootstrap.servers": BOOTSTRAP})
    topics = [f"{prefix}.{table}" for table in TABLES]
    for future in admin.create_topics(
        [
            admin_module.NewTopic(t, num_partitions=1, replication_factor=1)
            for t in topics
        ]
    ).values():
        future.result()
    settings = {
        "namespace": f"stream_t{run}",
        "prefix": prefix,
        "checkpoint": f"{WORK}/checkpoints/test_cdc46_{run}",
    }
    try:
        yield settings
    finally:
        _make("drop-scratch", **settings)
        for future in admin.delete_topics(topics).values():
            future.result()


def test_consumer_matches_the_reference_model_replays_and_keeps_the_log(
    scratch: dict[str, str],
) -> None:
    records = _fixture()
    _make("rebuild-start", **scratch)
    producer = confluent_kafka.Producer({"bootstrap.servers": BOOTSTRAP})
    for table, key, value in records:
        producer.produce(f"{scratch['prefix']}.{table}", key=key, value=value)
    assert producer.flush(30) == 0
    out = _make("rebuild-finish", **scratch)
    assert out.count("batch ") >= 3, "the records were not split into batches"

    rows, logs = _export(scratch)
    assert _live(rows) == _expected(records)
    (first_rebuild,) = logs
    assert logs[first_rebuild] == len(records)
    deleted = {k for k, row in rows["sellers"].items() if row["_cdc_deleted"]}
    assert deleted == {("s1",), ("s3",)}
    cleared = ("seller_city", "seller_state", "seller_zip_code_prefix")
    assert all(
        rows["sellers"][key][name] is None for key in deleted for name in cleared
    )

    # Replay the last batch: remove its commit-log entry, then drain again.
    checkpoint = scratch["checkpoint"]
    newest = max(
        int(name)
        for name in _spark_shell(f"ls {checkpoint}/commits").split()
        if name.isdigit()
    )
    _spark_shell(
        f"rm -f {checkpoint}/commits/{newest} {checkpoint}/commits/.{newest}.crc"
    )
    replay = _make("drain", **scratch)
    assert f"batch {newest}:" in replay, "the last batch was not replayed"
    again, again_logs = _export(scratch)
    assert again == rows
    assert again_logs == logs

    # A new rebuild drops the tables, never the change log.
    _make("rebuild-start", **scratch)
    _make("rebuild-finish", **scratch)
    _, after = _export(scratch)
    assert after.get(first_rebuild) == len(records)

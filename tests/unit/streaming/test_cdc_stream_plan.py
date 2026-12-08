"""olist_synth CDC consumer: the batch planner against the ODP-45 rules (ODP-46).

The in-memory sink below applies a plan the way the Spark job does: a guarded
``MERGE`` per table (insert when absent, replace on a higher position, delete
the keys outside the batch on a truncate), then the floors. Every sequence is
cut into batches of several sizes, and the sink must end equal to the ODP-45
reference model :func:`apply_events` on the same records.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any

import pytest

from open_data_platform.ingestion.olist_synth_cdc.cdc_events import (
    TABLES,
    apply_events,
    decode,
    load_table_contracts,
)
from open_data_platform.streaming.olist_synth_cdc import (
    COMMIT_LSN,
    DELETED,
    LSN,
    BatchPlan,
    CdcBatchError,
    KafkaRecord,
    plan_batch,
    state_columns,
    state_table,
    topic_tables,
)

CONTRACTS = load_table_contracts()
TOPICS = topic_tables()
PLANTED = "planted-odp46-value"
NOW = datetime(2026, 12, 7, 12, 0, tzinfo=UTC)
KAFKA_TS = datetime(2026, 12, 7, 11, 0, tzinfo=UTC)

Seq = tuple[int | None, int]


def _seller(seller_id: str = "s1", city: str = "Campinas") -> dict[str, Any]:
    return {
        "seller_id": seller_id,
        "seller_zip_code_prefix": 1000,
        "seller_city": city,
        "seller_state": "SP",
        "updated_at": "2026-12-06T10:00:00.123456Z",
    }


def _item(item_id: int = 1, price: str = "12.34") -> dict[str, Any]:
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


class Topic:
    """Records of one table topic with increasing offsets."""

    def __init__(self, table: str, partition: int = 0) -> None:
        self.table = table
        self.partition = partition
        self.offset = 0

    def _next(self, key: bytes | None, value: bytes | None) -> KafkaRecord:
        record = KafkaRecord(
            topic=f"odp.cdc.olist_synth.{self.table}",
            partition=self.partition,
            offset=self.offset,
            key=key,
            value=value,
            timestamp=KAFKA_TS,
        )
        self.offset += 1
        return record

    def event(
        self, op: str, seq: Seq, row: dict[str, Any] | None = None
    ) -> KafkaRecord:
        pk = CONTRACTS[self.table].primary_key
        key = None
        if op != "t":
            assert row is not None
            key = json.dumps({name: row[name] for name in pk}).encode()
        commit, lsn = seq
        value = {
            "before": row if op == "d" else None,
            "after": row if op in {"r", "c", "u"} else None,
            "source": {
                "schema": "olist_synth",
                "table": self.table,
                "lsn": lsn,
                "sequence": json.dumps(
                    [None if commit is None else str(commit), str(lsn)]
                ),
                "ts_ms": 1_796_000_000_000,
            },
            "op": op,
            "ts_ms": 1_796_000_000_001,
        }
        return self._next(key, json.dumps(value).encode())

    def tombstone(self, row: dict[str, Any]) -> KafkaRecord:
        pk = CONTRACTS[self.table].primary_key
        return self._next(json.dumps({name: row[name] for name in pk}).encode(), None)


# --- in-memory sink -------------------------------------------------------


class Sink:
    """Applies plans like ``apply_plan``: guarded MERGE per table, then floors."""

    def __init__(self) -> None:
        self.tables: dict[str, dict[tuple[Any, ...], dict[str, Any]]] = {}
        self.floors: dict[str, tuple[int, int]] = {}
        self.log: list[dict[str, Any]] = []

    def apply(self, plan: BatchPlan) -> None:
        self.log.extend(plan.log_rows)
        for table, table_plan in plan.tables.items():
            store = self.tables.setdefault(table, {})
            pk = CONTRACTS[table].primary_key
            batch_keys = set()
            for row in table_plan.rows:
                key = tuple(row[name] for name in pk)
                batch_keys.add(key)
                current = store.get(key)
                if current is None or (row[COMMIT_LSN], row[LSN]) > (
                    current[COMMIT_LSN],
                    current[LSN],
                ):
                    store[key] = row
            if table_plan.truncate is not None:
                for key in [k for k in store if k not in batch_keys]:
                    del store[key]
        for table, table_plan in plan.tables.items():
            if table_plan.truncate is not None:
                old = self.floors.get(table)
                if old is None or table_plan.truncate > old:
                    self.floors[table] = table_plan.truncate

    def live(self) -> dict[str, dict[tuple[Any, ...], dict[str, Any]]]:
        names = {table: [f.name for f in CONTRACTS[table].fields] for table in TABLES}
        return {
            table: {
                key: {name: row[name] for name in names[table]}
                for key, row in rows.items()
                if not row[DELETED]
            }
            for table, rows in self.tables.items()
            if any(not row[DELETED] for row in rows.values())
        }


def _expected(records: list[KafkaRecord]) -> dict[str, dict[tuple[Any, ...], Any]]:
    """apply_events on the decoded records, values typed like the sink's."""
    events = [
        decode(TOPICS[r.topic], r.key, r.value)
        for r in sorted(records, key=lambda r: (r.topic, r.offset))
    ]
    out: dict[str, dict[tuple[Any, ...], Any]] = {}
    for table, rows in apply_events(events).items():
        if rows:
            out[table] = {key: _typed_row(table, row) for key, row in rows.items()}
    return out


def _typed_row(table: str, row: dict[str, Any]) -> dict[str, Any]:
    typed: dict[str, Any] = {}
    for item in CONTRACTS[table].fields:
        value = row[item.name]
        if item.field_type == "decimal":
            value = Decimal(value)
        elif item.field_type == "timestamp" and value is not None:
            value = datetime.fromisoformat(value)
        typed[item.name] = value
    return typed


def _run(records: list[KafkaRecord], size: int, sink: Sink | None = None) -> Sink:
    sink = sink or Sink()
    for start in range(0, len(records), size):
        chunk = records[start : start + size]
        sink.apply(
            plan_batch(
                chunk,
                sink.floors,
                topics=TOPICS,
                rebuild_id="20261207t120000z_0123abcd",
                batch_id=start,
                applied_at=NOW,
            )
        )
    return sink


def _sequences() -> dict[str, list[KafkaRecord]]:
    sellers = Topic("sellers")
    a, a2 = _seller("s1"), _seller("s1", "Santos")
    b = _seller("s2", "Sorocaba")
    out: dict[str, list[KafkaRecord]] = {}
    out["insert_update_delete"] = [
        sellers.event("c", (10, 10), a),
        sellers.event("u", (20, 20), a2),
        sellers.event("d", (30, 30), a2),
        sellers.tombstone(a2),
    ]
    sellers = Topic("sellers")
    out["resent_suffix"] = [
        sellers.event("c", (10, 10), a),
        sellers.event("u", (20, 20), a2),
        sellers.event("c", (10, 10), a),
        sellers.event("u", (20, 20), a2),
    ]
    sellers = Topic("sellers")
    out["resent_insert_after_delete"] = [
        sellers.event("c", (10, 10), a),
        sellers.event("d", (30, 30), a),
        sellers.tombstone(a),
        sellers.event("c", (10, 10), a),
    ]
    sellers = Topic("sellers")
    out["reinsert_above_delete"] = [
        sellers.event("c", (10, 10), a),
        sellers.event("d", (30, 30), a),
        sellers.tombstone(a),
        sellers.event("c", (50, 50), a2),
    ]
    sellers = Topic("sellers")
    out["snapshot_then_lower_lsn_change"] = [
        sellers.event("r", (None, 500), a),
        sellers.event("u", (90, 95), a2),
    ]
    sellers = Topic("sellers")
    out["interleaved_commit_order"] = [
        sellers.event("u", (300, 250), b),
        sellers.event("u", (400, 200), a2),
        sellers.event("u", (300, 250), b),
    ]
    sellers, items = Topic("sellers"), Topic("order_items")
    out["reseed_with_truncate"] = [
        sellers.event("c", (10, 10), a),
        sellers.event("c", (11, 11), b),
        items.event("c", (12, 12), _item(1)),
        sellers.event("t", (100, 100)),
        items.event("t", (100, 101)),
        sellers.event("c", (100, 102), a2),
        items.event("c", (100, 103), _item(2, "9.99")),
        sellers.event("c", (10, 10), a),
        items.event("c", (12, 12), _item(1)),
    ]
    sellers = Topic("sellers")
    out["truncate_inside_one_batch"] = [
        sellers.event("c", (10, 10), a),
        sellers.event("u", (20, 20), b),
        sellers.event("t", (40, 40)),
        sellers.event("c", (50, 50), b),
        sellers.event("u", (60, 60), _seller("s2", "Bauru")),
    ]
    sellers = Topic("sellers")
    out["truncate_last_empties_the_table"] = [
        sellers.event("c", (10, 10), a),
        sellers.event("c", (11, 11), b),
        sellers.event("t", (40, 40)),
    ]
    return out


SEQUENCES = _sequences()


@pytest.mark.parametrize("name", sorted(SEQUENCES))
@pytest.mark.parametrize("size", [1, 2, 3, 100])
def test_batches_match_the_reference_model(name: str, size: int) -> None:
    records = SEQUENCES[name]
    assert _run(records, size).live() == _expected(records)


@pytest.mark.parametrize("name", sorted(SEQUENCES))
def test_replaying_every_batch_changes_nothing(name: str) -> None:
    records = SEQUENCES[name]
    sink = Sink()
    for start in range(0, len(records), 2):
        chunk = records[start : start + 2]
        for _ in range(2):  # Spark replays a batch that was not committed.
            sink.apply(
                plan_batch(
                    chunk,
                    sink.floors,
                    topics=TOPICS,
                    rebuild_id="20261207t120000z_0123abcd",
                    batch_id=start,
                    applied_at=NOW,
                )
            )
    assert sink.live() == _expected(records)


def test_a_delete_keeps_only_the_key_and_the_position() -> None:
    sellers = Topic("sellers")
    row = _seller("s1", PLANTED)
    plan = plan_batch(
        [sellers.event("c", (10, 10), row), sellers.event("d", (20, 20), row)],
        {},
        topics=TOPICS,
        rebuild_id="20261207t120000z_0123abcd",
        batch_id=0,
        applied_at=NOW,
    )
    (deleted,) = plan.tables["sellers"].rows
    assert deleted[DELETED] is True
    assert (deleted[COMMIT_LSN], deleted[LSN]) == (20, 20)
    assert deleted["seller_id"] == "s1"
    others = [f.name for f in CONTRACTS["sellers"].fields if f.name != "seller_id"]
    assert all(deleted[name] is None for name in others)
    assert PLANTED not in repr(deleted)


def test_a_truncate_in_the_batch_sets_the_floor_once() -> None:
    sellers = Topic("sellers")
    records = [sellers.event("t", (40, 40)), sellers.event("c", (50, 50), _seller())]
    first = plan_batch(
        records, {}, topics=TOPICS, rebuild_id="x", batch_id=0, applied_at=NOW
    )
    assert first.tables["sellers"].truncate == (40, 40)
    # The same truncate again (a re-send, or a batch replayed after the floor
    # was stored) is at the floor: it must not delete the rows loaded after it.
    again = plan_batch(
        records,
        {"sellers": (40, 40)},
        topics=TOPICS,
        rebuild_id="x",
        batch_id=1,
        applied_at=NOW,
    )
    assert again.tables["sellers"].truncate is None


def test_every_record_becomes_one_log_row() -> None:
    records = SEQUENCES["insert_update_delete"]
    plan = plan_batch(
        records, {}, topics=TOPICS, rebuild_id="x", batch_id=7, applied_at=NOW
    )
    assert [row["op"] for row in plan.log_rows] == ["c", "u", "d", "tombstone"]
    assert [row["kafka_offset"] for row in plan.log_rows] == [0, 1, 2, 3]
    assert {row["batch_id"] for row in plan.log_rows} == {7}
    assert plan.log_rows[2]["row_json"] is None
    assert json.loads(plan.log_rows[2]["key_json"]) == {"seller_id": "s1"}
    assert (plan.log_rows[3]["commit_lsn"], plan.log_rows[3]["lsn"]) == (None, None)


def test_values_are_typed_for_the_iceberg_columns() -> None:
    items = Topic("order_items")
    plan = plan_batch(
        [items.event("c", (1, 1), _item(1, "12.30"))],
        {},
        topics=TOPICS,
        rebuild_id="x",
        batch_id=0,
        applied_at=NOW,
    )
    (row,) = plan.tables["order_items"].rows
    assert row["price"] == Decimal("12.30")
    assert row["shipping_limit_date"] == datetime(2026, 12, 8, tzinfo=UTC)
    assert row["order_item_id"] == 1


# --- failures ---------------------------------------------------------------


def _fails(record: KafkaRecord) -> str:
    with pytest.raises(CdcBatchError) as caught:
        plan_batch(
            [record], {}, topics=TOPICS, rebuild_id="x", batch_id=0, applied_at=NOW
        )
    return str(caught.value)


def test_a_second_partition_fails_the_batch() -> None:
    message = _fails(Topic("sellers", partition=1).event("c", (1, 1), _seller(PLANTED)))
    assert message.startswith("odp.cdc.olist_synth.sellers partition 1 offset 0:")
    assert "one partition" in message
    assert PLANTED not in message


def test_an_undecodable_record_fails_with_its_location_and_no_value() -> None:
    topic = Topic("sellers")
    record = topic.event("c", (1, 1), _seller(PLANTED))
    broken = KafkaRecord(
        record.topic,
        0,
        5,
        record.key,
        b'{"op": "c", "planted": "' + PLANTED.encode(),
        KAFKA_TS,
    )
    message = _fails(broken)
    assert message.startswith("odp.cdc.olist_synth.sellers partition 0 offset 5:")
    assert PLANTED not in message


def test_a_key_of_the_wrong_type_fails_on_a_tombstone_too() -> None:
    record = KafkaRecord(
        "odp.cdc.olist_synth.order_items",
        0,
        4,
        json.dumps({"order_id": "o1", "order_item_id": PLANTED}).encode(),
        None,
        KAFKA_TS,
    )
    message = _fails(record)
    assert "order_items.order_item_id: key expected a JSON integer" in message
    assert PLANTED not in message


def test_a_wrong_encoding_fails_instead_of_being_skipped() -> None:
    # Debezium's pre-ODP-45 decimal form: base64 bytes, no scale.
    record = Topic("order_items").event("c", (1, 1), _item(1, "BNI="))
    message = _fails(record)
    assert "order_items.price" in message
    assert "BNI=" not in message


def test_an_unknown_topic_fails() -> None:
    record = KafkaRecord("other.topic", 0, 0, None, b"{}", KAFKA_TS)
    assert "not a subscribed table topic" in _fails(record)


# --- tables -----------------------------------------------------------------


def test_state_columns_keep_keys_not_null_and_add_the_cdc_columns() -> None:
    columns = {c.name: c for c in state_columns(CONTRACTS["order_items"])}
    assert not columns["order_id"].nullable and not columns["order_item_id"].nullable
    assert columns["price"].sql_type == "DECIMAL(12,2)" and columns["price"].nullable
    assert columns["product_id"].nullable  # a soft delete keeps only the key
    for name in ("_cdc_commit_lsn", "_cdc_lsn", "_cdc_op", "_cdc_deleted"):
        assert not columns[name].nullable


def test_table_and_topic_names() -> None:
    assert state_table("orders") == "olist_synth__orders"
    with pytest.raises(CdcBatchError):
        state_table("products")
    assert topic_tables("odp.test.cdc46") == {
        f"odp.test.cdc46.{table}": table for table in TABLES
    }
    with pytest.raises(CdcBatchError):
        topic_tables("odp cdc")

"""olist_synth change events (ODP-45): decoding, encodings, consumer rules."""

from __future__ import annotations

import json
from typing import Any

import pytest

from open_data_platform.ingestion.olist_synth_cdc.cdc_events import (
    TOMBSTONE,
    CdcEventError,
    ChangeEvent,
    apply_events,
    check_encoding,
    decode,
    load_table_contracts,
    position,
    summarize,
)

CONTRACTS = load_table_contracts()
PLANTED = "planted-odp45-value"


def _seller(seller_id: str = "s1", city: str = "Campinas") -> dict[str, Any]:
    return {
        "seller_id": seller_id,
        "seller_zip_code_prefix": 1000,
        "seller_city": city,
        "seller_state": "SP",
        "updated_at": "2026-12-06T10:00:00.123456Z",
    }


def _item(price: str = "12.34") -> dict[str, Any]:
    return {
        "order_id": "o1",
        "order_item_id": 1,
        "product_id": "p1",
        "seller_id": "s1",
        "shipping_limit_date": "2026-12-08T00:00:00Z",
        "price": price,
        "freight_value": "3.10",
        "updated_at": "2026-12-06T10:00:00Z",
    }


def _raw(
    op: str,
    seq: tuple[int | None, int],
    *,
    before: dict[str, Any] | None = None,
    after: dict[str, Any] | None = None,
    key: dict[str, Any] | None = None,
    table: str = "sellers",
) -> tuple[bytes | None, bytes]:
    commit, lsn = seq
    value = {
        "before": before,
        "after": after,
        "source": {
            "schema": "olist_synth",
            "table": table,
            "lsn": lsn,
            "sequence": json.dumps([None if commit is None else str(commit), str(lsn)]),
        },
        "op": op,
        "ts_ms": 1,
    }
    raw_key = None if key is None else json.dumps(key).encode()
    return raw_key, json.dumps(value).encode()


def _event(
    op: str,
    seq: tuple[int | None, int],
    seller_id: str = "s1",
    city: str = "Campinas",
) -> ChangeEvent:
    key = None if op == "t" else {"seller_id": seller_id}
    row = _seller(seller_id, city)
    before = row if op == "d" else None
    after = None if op in {"d", "t"} else row
    return decode("sellers", *_raw(op, seq, before=before, after=after, key=key))


def _tombstone(seller_id: str = "s1") -> ChangeEvent:
    return decode("sellers", json.dumps({"seller_id": seller_id}).encode(), None)


# --- decoding -------------------------------------------------------------


def test_decode_reads_op_key_and_position() -> None:
    event = _event("c", (100, 120))
    assert event.op == "c"
    assert event.key == ("s1",)
    assert event.position == (100, 120)
    assert event.after is not None and event.after["seller_city"] == "Campinas"


def test_decode_keeps_composite_key_in_contract_order() -> None:
    raw = _raw(
        "c",
        (1, 2),
        after=_item(),
        key={"order_item_id": 1, "order_id": "o1"},
        table="order_items",
    )
    assert decode("order_items", *raw).key == ("o1", 1)


def test_snapshot_position_sorts_before_any_streamed_change() -> None:
    snapshot = _event("r", (None, 500))
    streamed = _event("u", (90, 95))
    assert snapshot.position < streamed.position


def test_position_parses_sequence_strings() -> None:
    assert position({"sequence": '["10","12"]', "lsn": 12}) == (10, 12)
    assert position({"sequence": '[null,"7"]', "lsn": 7}) == (-1, 7)


@pytest.mark.parametrize(
    "source",
    [
        {"lsn": 1},
        {"sequence": "not json", "lsn": 1},
        {"sequence": '["1"]', "lsn": 1},
        {"sequence": '["x","1"]', "lsn": 1},
        {"sequence": "[null, null]", "lsn": 1},
    ],
)
def test_position_rejects_a_malformed_sequence(source: dict[str, Any]) -> None:
    with pytest.raises(CdcEventError, match="sequence"):
        position(source)


def test_tombstone_and_truncate_shapes() -> None:
    assert _tombstone().op == TOMBSTONE
    assert _tombstone().position is None
    truncate = _event("t", (300, 310))
    assert truncate.key is None
    assert truncate.position == (300, 310)


@pytest.mark.parametrize(
    ("key", "value", "match"),
    [
        (None, None, "tombstone without key"),
        (b'{"seller_id": "s1"}', b"[1]", "envelope"),
        (b'{"seller_id": "s1"}', b'{"op": "x", "source": {}}', "op"),
        (b"{}", _raw("c", (1, 2), after=_seller())[1], "key field seller_id"),
        (None, _raw("c", (1, 2), after=_seller())[1], "key"),
        (b'{"seller_id": "s1"}', _raw("c", (1, 2))[1], "after"),
        (b'{"seller_id": "s1"}', _raw("d", (1, 2))[1], "before"),
        (b'{"seller_id": "s1"}', _raw("t", (1, 2))[1], "truncate"),
        (b"not json", _raw("c", (1, 2), after=_seller())[1], "key is not JSON"),
    ],
)
def test_decode_rejects_malformed_events(
    key: bytes | None, value: bytes | None, match: str
) -> None:
    with pytest.raises(CdcEventError, match=match):
        decode("sellers", key, value)


def test_decode_rejects_an_unknown_table() -> None:
    with pytest.raises(CdcEventError, match="unknown table"):
        decode("payments", b"{}", None)


def test_errors_name_fields_never_values() -> None:
    key = json.dumps({"seller_id": PLANTED}).encode()
    with pytest.raises(CdcEventError) as caught:
        decode("sellers", key, _raw("c", (1, 2))[1])
    assert PLANTED not in str(caught.value)


# --- encodings ------------------------------------------------------------


def test_contract_encodings_pass() -> None:
    raw = _raw(
        "c",
        (1, 2),
        after=_item(),
        key={"order_id": "o1", "order_item_id": 1},
        table="order_items",
    )
    assert check_encoding(decode("order_items", *raw), CONTRACTS) == []
    assert check_encoding(_event("c", (1, 2)), CONTRACTS) == []


@pytest.mark.parametrize(
    ("field", "bad"),
    [
        ("price", "BNI="),  # decimal.handling.mode=precise: base64 bytes
        ("price", 12.34),
        ("price", "12.3"),
        ("order_item_id", "1"),
        ("order_item_id", True),
        ("shipping_limit_date", 1765152000000000),
        ("shipping_limit_date", "2026-12-08T00:00:00"),
        ("product_id", 7),
        ("updated_at", None),
    ],
)
def test_wrong_encoding_is_reported_by_field(field: str, bad: object) -> None:
    row = _item()
    row[field] = bad
    raw = _raw(
        "c",
        (1, 2),
        after=row,
        key={"order_id": "o1", "order_item_id": 1},
        table="order_items",
    )
    problems = check_encoding(decode("order_items", *raw), CONTRACTS)
    assert len(problems) == 1
    assert problems[0].startswith(f"order_items.{field}:")


def test_missing_and_extra_columns_are_reported() -> None:
    row = _seller()
    del row["seller_state"]
    row["extra"] = 1
    problems = check_encoding(
        decode("sellers", *_raw("c", (1, 2), after=row, key={"seller_id": "s1"})),
        CONTRACTS,
    )
    assert problems == [
        "sellers: missing columns seller_state",
        "sellers: unexpected columns extra",
    ]


def test_delete_before_needs_only_the_key() -> None:
    # REPLICA IDENTITY DEFAULT: only the key columns of `before` hold the old row.
    before = {name: "" for name in _seller()}
    before["seller_id"] = "s1"
    raw = _raw("d", (1, 2), before=before, key={"seller_id": "s1"})
    assert check_encoding(decode("sellers", *raw), CONTRACTS) == []
    before["seller_id"] = "other"
    raw = _raw("d", (1, 2), before=before, key={"seller_id": "s1"})
    assert check_encoding(decode("sellers", *raw), CONTRACTS) == [
        "sellers: before key differs from the record key"
    ]


def test_encoding_problems_never_carry_the_value() -> None:
    row = _item(price=PLANTED)
    raw = _raw(
        "c",
        (1, 2),
        after=row,
        key={"order_id": "o1", "order_item_id": 1},
        table="order_items",
    )
    problems = check_encoding(decode("order_items", *raw), CONTRACTS)
    assert problems
    assert all(PLANTED not in p for p in problems)


# --- consumer rules -------------------------------------------------------


def test_insert_update_delete_leave_no_row() -> None:
    events = [
        _event("c", (1, 10)),
        _event("u", (11, 12), city="Santos"),
        _event("d", (13, 14)),
        _tombstone(),
    ]
    assert apply_events(events) == {"sellers": {}}


def test_update_wins_over_insert() -> None:
    state = apply_events([_event("c", (1, 10)), _event("u", (11, 12), city="Santos")])
    assert state["sellers"][("s1",)]["seller_city"] == "Santos"


def test_resent_suffix_is_a_duplicate() -> None:
    first = [_event("c", (1, 10)), _event("u", (11, 12), city="Santos")]
    resent = [_event("c", (1, 10)), _event("u", (11, 12), city="Santos")]
    assert apply_events(first + resent) == apply_events(first)


def test_resent_insert_after_delete_does_not_resurrect() -> None:
    events = [_event("c", (1, 10)), _event("d", (11, 12)), _event("c", (1, 10))]
    assert apply_events(events) == {"sellers": {}}


def test_interleaved_transactions_order_by_sequence_not_lsn() -> None:
    # Seen live: T1 updated A at LSN 336 and committed after T2 (B at LSN 536).
    # The topic holds B then A; A's LSN is lower, its sequence is higher.
    events = [
        _event("c", (100, 110), seller_id="A"),
        _event("u", (216, 536), seller_id="B"),
        _event("u", (728, 336), seller_id="A", city="Santos"),
    ]
    events.insert(1, _event("c", (120, 130), seller_id="B"))
    state = apply_events(events)
    assert state["sellers"][("A",)]["seller_city"] == "Santos"


def test_streamed_change_after_snapshot_applies_even_with_lower_lsn() -> None:
    # A transaction that wrote before the snapshot LSN but committed after it.
    events = [_event("r", (None, 500)), _event("u", (520, 495), city="Santos")]
    assert apply_events(events)["sellers"][("s1",)]["seller_city"] == "Santos"


def test_truncate_clears_the_table() -> None:
    events = [
        _event("c", (1, 10), seller_id="A"),
        _event("c", (11, 12), seller_id="B"),
        _event("t", (13, 14)),
        _event("c", (13, 15), seller_id="B"),
    ]
    assert set(apply_events(events)["sellers"]) == {("B",)}


def test_resent_events_from_before_a_truncate_do_not_resurrect() -> None:
    before_t = [
        _event("c", (1, 10), seller_id="A"),
        _event("c", (11, 12), seller_id="B"),
    ]
    truncate = _event("t", (13, 14))
    resent = [*before_t, truncate]
    state = apply_events([*before_t, truncate, *resent])
    assert state == {"sellers": {}}


def test_truncate_only_touches_its_table() -> None:
    item = decode(
        "order_items",
        *_raw(
            "c",
            (1, 2),
            after=_item(),
            key={"order_id": "o1", "order_item_id": 1},
            table="order_items",
        ),
    )
    state = apply_events([item, _event("c", (3, 4)), _event("t", (5, 6))])
    assert state["sellers"] == {}
    assert set(state["order_items"]) == {("o1", 1)}


# --- demo summary ---------------------------------------------------------


def test_summary_lists_ops_and_fields_without_values() -> None:
    events = [
        _event("c", (1, 10), seller_id=PLANTED, city=PLANTED),
        _event("u", (11, 12), seller_id=PLANTED, city=PLANTED),
        _event("d", (13, 14), seller_id=PLANTED),
        _tombstone(PLANTED),
    ]
    lines = summarize("sellers", events)
    text = "\n".join(lines)
    assert PLANTED not in text
    assert "c u d tombstone" in text
    assert "seller_city" in text

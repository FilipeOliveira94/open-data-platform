"""Guarded MERGE builder (ODP-46)."""

from __future__ import annotations

import pytest

from open_data_platform.lakehouse.merge import (
    MergeError,
    guard_greater,
    render_guarded_merge_sql,
)


def _sql(**overrides: object) -> str:
    args: dict[str, object] = {
        "target": "stream.olist_synth__orders",
        "source_view": "cdc_batch_orders",
        "keys": ("order_id",),
        "guard": ("_cdc_commit_lsn", "_cdc_lsn"),
    }
    args.update(overrides)
    return render_guarded_merge_sql(**args)  # type: ignore[arg-type]


def test_merge_upserts_only_on_a_greater_guard() -> None:
    sql = _sql()
    assert sql.splitlines() == [
        "MERGE INTO stream.`olist_synth__orders` AS t",
        "USING `cdc_batch_orders` AS s",
        "ON t.`order_id` = s.`order_id`",
        "WHEN MATCHED AND ((s.`_cdc_commit_lsn` > t.`_cdc_commit_lsn`)"
        " OR (s.`_cdc_commit_lsn` = t.`_cdc_commit_lsn`"
        " AND s.`_cdc_lsn` > t.`_cdc_lsn`))"
        " THEN UPDATE SET *",
        "WHEN NOT MATCHED THEN INSERT *",
    ]


def test_delete_unmatched_adds_the_by_source_clause() -> None:
    assert _sql(delete_unmatched=True).endswith(
        "WHEN NOT MATCHED BY SOURCE THEN DELETE"
    )
    assert "BY SOURCE" not in _sql()


def test_composite_keys_match_on_every_column() -> None:
    sql = _sql(keys=("order_id", "order_item_id"))
    assert (
        "ON t.`order_id` = s.`order_id` AND t.`order_item_id` = s.`order_item_id`"
        in sql
    )


def test_single_column_guard_is_a_plain_comparison() -> None:
    assert guard_greater(("updated_at",)) == "s.`updated_at` > t.`updated_at`"


@pytest.mark.parametrize(
    ("overrides", "message"),
    [
        ({"target": "orders"}, "namespace.table"),
        ({"target": "stream.orders; DROP TABLE x"}, "namespace.table"),
        ({"source_view": "v`x"}, "source_view"),
        ({"keys": ()}, "keys"),
        ({"guard": ()}, "guard"),
        ({"keys": ("order id",)}, "key"),
        ({"guard": ("order_id",)}, "repeats key"),
        ({"guard": ("x' OR '1'='1",)}, "guard"),
    ],
)
def test_bad_names_are_rejected(overrides: dict[str, object], message: str) -> None:
    with pytest.raises(MergeError, match=message):
        _sql(**overrides)

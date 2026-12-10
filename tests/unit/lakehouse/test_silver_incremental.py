"""Incremental Silver merge (ODP-133). No Spark, Trino, MinIO, or Postgres.

The Spark integration test proves that the merged table equals a replace;
these tests pin the SQL, the choice between replace and merge, the registry
record, and the batch-scoped checks.
"""

from __future__ import annotations

import re
from dataclasses import replace
from pathlib import Path

import pytest

from open_data_platform.contracts.load import load_lakehouse_contracts
from open_data_platform.contracts.model import DataContract
from open_data_platform.lakehouse import medallion_build, refresh
from open_data_platform.lakehouse.medallion_build import MedallionBuildError
from open_data_platform.lakehouse.promotion_registry import (
    BRONZE,
    CHECK_FAILED,
    GOLD,
    GOLD_DATASET,
    SCOPE_BATCH,
    SCOPE_FULL,
    SILVER,
    AppliedObject,
    InMemoryPromotionRegistry,
    PromotedObject,
    RegistryError,
    SilverApply,
)
from open_data_platform.lakehouse.reconciliation import (
    silver_batch_checks,
    silver_snapshot_exists_sql,
    silver_snapshot_sql,
)
from open_data_platform.lakehouse.silver.cli import policy_for
from open_data_platform.lakehouse.silver.common import (
    DedupPolicy,
    SilverBatch,
    SilverError,
    TimestampStyle,
    merge_guard,
    render_silver_sql,
)
from open_data_platform.lakehouse.silver.incremental import (
    REASON_BOOTSTRAP,
    REASON_BRONZE_CHANGED,
    REASON_FULL_REBUILD,
    REASON_NEW_OBJECTS,
    REASON_POLICY,
    plan_silver_write,
)
from open_data_platform.lakehouse.write_mode import WriteMode

WAREHOUSE = "odp-warehouse"
ORDERS = ("olist_synth_cdc", "orders")
ITEMS = ("olist_synth_cdc", "order_items")
SCRIPT = "olist_synth_cdc__orders.sql"


def _key(day: int, execution: str, dataset: str = "orders") -> str:
    return (
        f"raw/olist_synth_cdc/{dataset}/dt=2026-12-{day:02d}/"
        f"execution_id={execution}/part-0.json"
    )


def _contract(identity: tuple[str, str] = ORDERS) -> DataContract:
    return next(
        item
        for item in load_lakehouse_contracts()
        if (item.source_id, item.dataset) == identity
    )


def _merge_sql(*keys: str, identity: tuple[str, str] = ORDERS) -> str:
    contract = _contract(identity)
    return render_silver_sql(
        contract,
        WAREHOUSE,
        policy_for(contract),
        run_label="r2",
        batch=SilverBatch(keys),
    )


# --- SQL -----------------------------------------------------------------


def test_the_cdc_tables_merge_and_a_rebuild_still_replaces() -> None:
    for dataset in ("customers", "orders", "order_items", "sellers"):
        contract = _contract(("olist_synth_cdc", dataset))
        policy = policy_for(contract)
        assert policy.write_mode is WriteMode.INCREMENTAL_MERGE
        sql = render_silver_sql(contract, WAREHOUSE, policy)
        assert "CREATE OR REPLACE TABLE silver." in sql
        assert "MERGE INTO silver." not in sql


def test_a_merge_reads_only_the_batch_partitions_and_objects() -> None:
    keys = (_key(2, "w2"), _key(3, "w3"))
    sql = _merge_sql(*keys)
    assert "CREATE OR REPLACE TABLE" not in sql
    assert "DROP TABLE" not in sql
    selection = (
        "    FROM bronze.`olist_synth_cdc__orders`\n"
        "    WHERE `dt` IN ('2026-12-02', '2026-12-03')\n"
        "      AND `raw_object_key` IN (\n"
        f"        '{keys[0]}',\n"
        f"        '{keys[1]}'\n"
        "      )\n;"
    )
    assert selection in sql
    # Bronze is read once, by the typed batch view, and only with that filter.
    assert sql.count("bronze.`olist_synth_cdc__orders`") == 1
    assert "MERGE INTO silver.`olist_synth_cdc__orders` AS t" in sql
    assert "USING `silver_batch_survivors` AS s" in sql
    assert "ON t.`order_id` = s.`order_id`" in sql
    assert "WHEN NOT MATCHED THEN INSERT *" in sql
    assert "BY SOURCE" not in sql
    # Quality counts are over the batch rows the merge read.
    assert "FROM `typed_olist_synth_cdc__orders`\n  ) totals" in sql


def test_the_merge_guard_is_the_replace_order() -> None:
    contract = _contract()
    policy = policy_for(contract)
    replace_sql = render_silver_sql(contract, WAREHOUSE, policy)
    order = re.search(r"ORDER BY (.+)\n", replace_sql)
    assert order is not None
    ranked = [
        part.strip().removesuffix(" DESC").removeprefix("CAST(").split("`")[1]
        for part in order.group(1).split(", ")
    ]
    guard = merge_guard(policy)
    assert (
        [column.name for column in guard]
        == ranked
        == [
            "updated_at",
            "_ingestion_ts",
            "execution_id",
            "raw_object_key",
            "record_index",
        ]
    )
    # NULLs sort last in Spark DESC, so they are lowest in the guard too.
    assert all(column.nulls_low for column in guard)
    assert [column.cast for column in guard] == [None, None, None, None, "BIGINT"]
    sql = _merge_sql(_key(2, "w2"))
    assert "s.`updated_at` IS NOT NULL AND t.`updated_at` IS NULL" in sql
    assert "CAST(s.`record_index` AS BIGINT) > CAST(t.`record_index` AS BIGINT)" in sql


def test_the_merge_ranks_the_batch_as_the_replace_ranks_every_row() -> None:
    contract = _contract()
    replace_sql = render_silver_sql(contract, WAREHOUSE, policy_for(contract))
    merge_sql = _merge_sql(_key(2, "w2"))

    def ranking(sql: str) -> str:
        start = sql.index("AS SELECT\n")
        return sql[start : sql.index("WHERE _silver_rn = 1;", start)]

    # Same typed columns, same partition, same order, same survivor filter.
    assert ranking(replace_sql) == ranking(merge_sql)
    assert "NOT `_quarantined`" in ranking(merge_sql)


def test_only_object_paths_and_dates_reach_the_batch_selection() -> None:
    # AGENTS.md section 8: rows reach the merge through Bronze, never as SQL.
    keys = (_key(2, "w2"), _key(2, "w2b"))
    sql = _merge_sql(*keys)
    start = sql.index("    WHERE `dt` IN")
    end = sql.index("      )\n;", start)
    literals = set(re.findall(r"'([^']*)'", sql[start:end]))
    assert literals == {*keys, "2026-12-02"}
    assert "VALUES" not in sql.upper().replace("_VALUES", "")


@pytest.mark.parametrize(
    ("key", "message"),
    [
        (_key(2, "w2").replace("part-0", "x'; DROP TABLE t; --"), "layout"),
        (_key(2, "w2", dataset="customers"), "not of olist_synth_cdc.orders"),
        ("raw/olist_synth_cdc/orders/dt=2026-13-40/execution_id=w/part.json", "date"),
        ("s3a://elsewhere/part.json", "layout"),
    ],
)
def test_a_batch_key_outside_the_dataset_layout_is_rejected(
    key: str, message: str
) -> None:
    with pytest.raises(SilverError, match=message):
        _merge_sql(key)


def test_an_empty_batch_renders_nothing() -> None:
    with pytest.raises(SilverError, match="names no Bronze object"):
        _merge_sql()


def test_a_batch_needs_the_merge_mode() -> None:
    contract = _contract()
    with pytest.raises(SilverError, match="batch needs write_mode incremental_merge"):
        render_silver_sql(
            contract,
            WAREHOUSE,
            replace(policy_for(contract), write_mode=WriteMode.FULL_OVERWRITE),
            batch=SilverBatch((_key(2, "w2"),)),
        )


def test_the_merge_needs_a_text_or_integer_primary_key() -> None:
    contract = _contract()
    keyed_on_time = DedupPolicy(
        partition_keys=("updated_at",),
        timestamp_style=TimestampStyle.ISO,
        write_mode=WriteMode.INCREMENTAL_MERGE,
    )
    with pytest.raises(SilverError, match="key 'updated_at' has type 'timestamp'"):
        render_silver_sql(contract, WAREHOUSE, keyed_on_time)
    payload = replace(keyed_on_time, partition_keys=None, partition_payload_fields=True)
    with pytest.raises(SilverError, match="needs a primary key"):
        render_silver_sql(contract, WAREHOUSE, payload)
    # order_items: text and integer key columns.
    assert "t.`order_item_id` = s.`order_item_id`" in _merge_sql(
        _key(2, "w2", dataset="order_items"), identity=ITEMS
    )


def test_table_properties_reach_the_replace() -> None:
    contract = _contract()
    policy = replace(
        policy_for(contract),
        table_properties=(
            ("write.merge.mode", "merge-on-read"),
            ("write.update.mode", "merge-on-read"),
        ),
    )
    sql = render_silver_sql(contract, WAREHOUSE, policy)
    assert (
        "TBLPROPERTIES ('format-version' = '2', "
        "'write.merge.mode' = 'merge-on-read', "
        "'write.update.mode' = 'merge-on-read')"
    ) in sql


@pytest.mark.parametrize(
    ("prop", "message"),
    [
        (("format-version", "1"), "format-version"),
        (("write.merge.mode' = 'x", "y"), "name is not plain"),
        (("write.merge.mode", "a'b"), "value is not plain"),
    ],
)
def test_a_table_property_must_be_plain(prop: tuple[str, str], message: str) -> None:
    contract = _contract()
    policy = replace(policy_for(contract), table_properties=(prop,))
    with pytest.raises(SilverError, match=message):
        render_silver_sql(contract, WAREHOUSE, policy)


# --- replace or merge ------------------------------------------------------


def _plan(
    promoted: dict[str, str],
    applied: dict[str, str],
    *,
    full_rebuild: bool = False,
    mode: WriteMode = WriteMode.INCREMENTAL_MERGE,
):
    return plan_silver_write(
        *ORDERS, mode, promoted=promoted, applied=applied, full_rebuild=full_rebuild
    )


def test_a_full_overwrite_dataset_records_nothing() -> None:
    write = _plan({_key(1, "w1"): "e1"}, {}, mode=WriteMode.FULL_OVERWRITE)
    assert (write.mode, write.reason, write.batch, write.apply) == (
        WriteMode.FULL_OVERWRITE,
        REASON_POLICY,
        None,
        None,
    )


@pytest.mark.parametrize(
    ("applied", "full_rebuild", "reason"),
    [
        ({}, False, REASON_BOOTSTRAP),
        ({"k1": "e1"}, True, REASON_FULL_REBUILD),
        # Bronze replaced an applied object with a new ETag.
        ({"k1": "old"}, False, REASON_BRONZE_CHANGED),
        # Bronze no longer holds an applied object.
        ({"k1": "e1", "gone": "e9"}, False, REASON_BRONZE_CHANGED),
    ],
)
def test_a_replace_records_every_promoted_object(
    applied: dict[str, str], full_rebuild: bool, reason: str
) -> None:
    keys = {"k1": _key(1, "w1"), "k2": _key(2, "w2"), "gone": _key(9, "w9")}
    promoted = {keys["k1"]: "e1", keys["k2"]: "e2"}
    write = _plan(
        promoted,
        {keys[name]: etag for name, etag in applied.items()},
        full_rebuild=full_rebuild,
    )
    assert write.mode is WriteMode.FULL_OVERWRITE
    assert write.reason == reason
    assert write.batch is None
    assert write.runs_spark
    assert write.apply == SilverApply(
        objects=(
            AppliedObject(keys["k1"], "e1", "2026-12-01", "w1"),
            AppliedObject(keys["k2"], "e2", "2026-12-02", "w2"),
        ),
        replace=True,
    )


def test_a_merge_takes_only_the_objects_not_applied() -> None:
    old, new = _key(1, "w1"), _key(2, "w2")
    write = _plan({old: "e1", new: "e2"}, {old: "e1"})
    assert write.mode is WriteMode.INCREMENTAL_MERGE
    assert write.reason == REASON_NEW_OBJECTS
    assert write.batch == SilverBatch((new,))
    assert write.apply == SilverApply(
        objects=(AppliedObject(new, "e2", "2026-12-02", "w2"),), replace=False
    )


def test_nothing_new_runs_no_spark() -> None:
    old = _key(1, "w1")
    write = _plan({old: "e1"}, {old: "e1"})
    assert write.mode is WriteMode.INCREMENTAL_MERGE
    assert not write.runs_spark
    assert write.apply == SilverApply(objects=(), replace=False)


def test_a_promoted_key_outside_the_layout_fails_the_plan() -> None:
    with pytest.raises(SilverError, match="layout"):
        _plan({"raw/olist_synth_cdc/orders/no-partition.json": "e"}, {})


# --- registry ----------------------------------------------------------------


def _apply(*objects: AppliedObject, replace_all: bool = False) -> SilverApply:
    return SilverApply(objects=objects, replace=replace_all)


def _obj(day: int, execution: str, etag: str = "e") -> AppliedObject:
    return AppliedObject(_key(day, execution), etag, f"2026-12-{day:02d}", execution)


def test_a_replace_resets_the_applied_set_and_a_merge_adds_to_it() -> None:
    registry = InMemoryPromotionRegistry()
    registry.complete(
        SILVER,
        ORDERS,
        None,
        run_label="a",
        mark_next=GOLD,
        silver_apply=_apply(_obj(1, "w1"), _obj(2, "w2"), replace_all=True),
    )
    registry.complete(
        SILVER,
        ORDERS,
        None,
        run_label="b",
        mark_next=GOLD,
        silver_apply=_apply(_obj(3, "w3")),
    )
    assert set(registry.applied(*ORDERS)) == {
        _key(1, "w1"),
        _key(2, "w2"),
        _key(3, "w3"),
    }
    registry.complete(
        SILVER,
        ORDERS,
        None,
        run_label="c",
        mark_next=GOLD,
        silver_apply=_apply(_obj(4, "w4"), replace_all=True),
    )
    assert registry.applied(*ORDERS) == {_key(4, "w4"): "e"}


def test_applied_objects_are_recorded_for_silver_only() -> None:
    registry = InMemoryPromotionRegistry()
    with pytest.raises(RegistryError, match="silver only"):
        registry.complete(
            GOLD,
            GOLD_DATASET,
            None,
            run_label="a",
            mark_next=None,
            silver_apply=_apply(_obj(1, "w1")),
        )


def _check(registry: InMemoryPromotionRegistry):
    return registry.open_checks(SILVER)[ORDERS]


def test_check_scope_follows_the_write_and_an_open_full_check_stays_full() -> None:
    registry = InMemoryPromotionRegistry()
    # A FULL_OVERWRITE dataset (no apply record) is checked in full.
    registry.complete(SILVER, ORDERS, None, run_label="a", mark_next=GOLD)
    assert _check(registry).scope == SCOPE_FULL
    registry.complete(
        SILVER,
        ORDERS,
        None,
        run_label="b",
        mark_next=GOLD,
        silver_apply=_apply(_obj(1, "w1")),
    )
    # The replace is not checked yet: the merge keeps the full check.
    assert _check(registry).scope == SCOPE_FULL
    check = _check(registry)
    registry.record_check(
        SILVER, ORDERS, check.marked_at, passed=True, run_label="c", snapshot_id=7
    )
    registry.complete(
        SILVER,
        ORDERS,
        None,
        run_label="d",
        mark_next=GOLD,
        silver_apply=_apply(_obj(2, "w2")),
    )
    assert _check(registry).scope == SCOPE_BATCH
    assert _check(registry).baseline_snapshot_id == 7
    registry.complete(
        SILVER,
        ORDERS,
        None,
        run_label="e",
        mark_next=GOLD,
        silver_apply=_apply(_obj(3, "w3"), replace_all=True),
    )
    assert _check(registry).scope == SCOPE_FULL
    # A mark keeps the baseline; only a passed check moves it.
    assert _check(registry).baseline_snapshot_id == 7


def test_a_failed_batch_check_keeps_its_objects_for_the_next_check() -> None:
    registry = InMemoryPromotionRegistry()
    registry.complete(
        SILVER,
        ORDERS,
        None,
        run_label="a",
        mark_next=GOLD,
        silver_apply=_apply(_obj(1, "w1"), replace_all=True),
    )
    first = _check(registry)
    assert registry.unchecked_applied(*ORDERS, first.marked_at) == (_key(1, "w1"),)
    registry.record_check(
        SILVER, ORDERS, first.marked_at, passed=True, run_label="c1", snapshot_id=10
    )
    assert registry.unchecked_applied(*ORDERS, first.marked_at) == ()

    registry.complete(
        SILVER,
        ORDERS,
        None,
        run_label="b",
        mark_next=GOLD,
        silver_apply=_apply(_obj(2, "w2")),
    )
    second = _check(registry)
    registry.record_check(
        SILVER, ORDERS, second.marked_at, passed=False, run_label="c2", snapshot_id=11
    )
    assert _check(registry).status == CHECK_FAILED
    assert _check(registry).baseline_snapshot_id == 10

    registry.complete(
        SILVER,
        ORDERS,
        None,
        run_label="d",
        mark_next=GOLD,
        silver_apply=_apply(_obj(3, "w3")),
    )
    third = _check(registry)
    assert third.scope == SCOPE_BATCH
    # The failed batch is checked again with the new one, from the old baseline.
    assert registry.unchecked_applied(*ORDERS, third.marked_at) == (
        _key(2, "w2"),
        _key(3, "w3"),
    )
    # A result for a mark that a later write replaced records nothing.
    registry.record_check(
        SILVER, ORDERS, second.marked_at, passed=True, run_label="late", snapshot_id=99
    )
    assert _check(registry).baseline_snapshot_id == 10
    assert len(registry.unchecked_applied(*ORDERS, third.marked_at)) == 2


# --- refresh_silver -----------------------------------------------------------


class _Spark:
    def __init__(self, fail: bool = False) -> None:
        self.sql: list[str] = []
        self.fail = fail

    def __call__(self, path: Path) -> None:
        if path.name != SCRIPT:
            msg = f"unexpected script {path.name}"
            raise AssertionError(msg)
        self.sql.append(path.read_text(encoding="utf-8"))
        if self.fail:
            msg = "spark failed"
            raise MedallionBuildError(msg)


def _promote(registry: InMemoryPromotionRegistry, *keys: str, etag: str = "e") -> None:
    registry.record_promotion(
        *ORDERS,
        tuple(PromotedObject(key, etag, 3) for key in keys),
        run_label="bronze",
        replace_dataset=False,
    )
    for dataset, check in registry.open_checks(BRONZE).items():
        registry.record_check(
            BRONZE, dataset, check.marked_at, passed=True, run_label="checks"
        )


def _silver(
    registry: InMemoryPromotionRegistry,
    work: Path,
    spark: _Spark,
    *,
    full_rebuild: bool = False,
) -> tuple[tuple[str, str], ...]:
    work.mkdir(parents=True, exist_ok=True)
    if full_rebuild:
        # A full rebuild writes every Silver table; only orders is in scope.
        return refresh.refresh_silver(
            registry=registry,
            run_label=work.name,
            work=work,
            warehouse_bucket=WAREHOUSE,
            run_spark=lambda path: spark(path) if path.name == SCRIPT else None,
            full_rebuild=True,
        )
    return refresh.refresh_silver(
        registry=registry,
        run_label=work.name,
        work=work,
        warehouse_bucket=WAREHOUSE,
        run_spark=spark,
    )


def test_bootstrap_then_merges_read_only_new_objects(tmp_path: Path) -> None:
    registry = InMemoryPromotionRegistry()
    spark = _Spark()
    _promote(registry, _key(1, "w1"))
    assert _silver(registry, tmp_path / "r1", spark) == (ORDERS,)
    assert "CREATE OR REPLACE TABLE silver.`olist_synth_cdc__orders`" in spark.sql[-1]
    assert registry.applied(*ORDERS) == {_key(1, "w1"): "e"}
    assert _check(registry).scope == SCOPE_FULL

    _promote(registry, _key(2, "w2"))
    assert _silver(registry, tmp_path / "r2", spark) == (ORDERS,)
    merge = spark.sql[-1]
    assert "MERGE INTO silver.`olist_synth_cdc__orders`" in merge
    assert _key(2, "w2") in merge
    assert _key(1, "w1") not in merge
    assert set(registry.applied(*ORDERS)) == {_key(1, "w1"), _key(2, "w2")}
    assert registry.pending(SILVER) == {}
    assert set(registry.pending(GOLD)) == {GOLD_DATASET}
    assert refresh.read_silver_datasets(tmp_path / "r2") == (ORDERS,)


def test_a_failed_merge_keeps_the_flag_and_the_batch(tmp_path: Path) -> None:
    registry = InMemoryPromotionRegistry()
    _promote(registry, _key(1, "w1"))
    _silver(registry, tmp_path / "r1", _Spark())
    _promote(registry, _key(2, "w2"))
    with pytest.raises(MedallionBuildError, match="spark failed"):
        _silver(registry, tmp_path / "r2", _Spark(fail=True))
    assert set(registry.pending(SILVER)) == {ORDERS}
    assert registry.applied(*ORDERS) == {_key(1, "w1"): "e"}

    retry = _Spark()
    _silver(registry, tmp_path / "r3", retry)
    assert _key(2, "w2") in retry.sql[-1]
    assert "MERGE INTO" in retry.sql[-1]
    assert registry.pending(SILVER) == {}


def test_a_lost_registry_write_merges_the_same_batch_again(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    registry = InMemoryPromotionRegistry()
    _promote(registry, _key(1, "w1"))
    _silver(registry, tmp_path / "r1", _Spark())
    _promote(registry, _key(2, "w2"))

    def lost(*_args: object, **_kwargs: object) -> None:
        msg = "promotion registry statement failed: OperationalError"
        raise RegistryError(msg)

    committed = _Spark()
    with monkeypatch.context() as patch:
        patch.setattr(registry, "complete", lost)
        with pytest.raises(RegistryError):
            _silver(registry, tmp_path / "r2", committed)
    assert "MERGE INTO" in committed.sql[-1]
    assert registry.applied(*ORDERS) == {_key(1, "w1"): "e"}

    # Spark committed but nothing was recorded: the retry merges the same
    # objects, which the guard turns into no change (integration test).
    retry = _Spark()
    _silver(registry, tmp_path / "r3", retry)
    batch = re.compile(r"`raw_object_key` IN \(\n(.*?)\n      \)", re.S)
    assert batch.findall(retry.sql[-1]) == batch.findall(committed.sql[-1])
    assert set(registry.applied(*ORDERS)) == {_key(1, "w1"), _key(2, "w2")}


def test_a_pending_dataset_with_nothing_new_runs_no_spark(tmp_path: Path) -> None:
    registry = InMemoryPromotionRegistry()
    _promote(registry, _key(1, "w1"))
    _silver(registry, tmp_path / "r1", _Spark())
    registry.complete(
        GOLD, GOLD_DATASET, refresh.gold_mark(registry), run_label="g", mark_next=None
    )
    # Bronze re-registered an object Silver applied (a retried Bronze run).
    _promote(registry, _key(1, "w1"))
    spark = _Spark()
    assert _silver(registry, tmp_path / "r2", spark) == ()
    assert spark.sql == []
    assert registry.pending(SILVER) == {}
    assert refresh.gold_mark(registry) is None
    assert list((tmp_path / "r2" / "silver-sql").glob("*.sql")) == []


def test_bronze_changes_under_silver_and_full_rebuild_replace(tmp_path: Path) -> None:
    registry = InMemoryPromotionRegistry()
    _promote(registry, _key(1, "w1"))
    _silver(registry, tmp_path / "r1", _Spark())
    # The same key with a new ETag: Bronze replaced the object's rows.
    _promote(registry, _key(1, "w1"), etag="e-new")
    spark = _Spark()
    _silver(registry, tmp_path / "r2", spark)
    assert "CREATE OR REPLACE TABLE" in spark.sql[-1]
    assert registry.applied(*ORDERS) == {_key(1, "w1"): "e-new"}

    _silver(registry, tmp_path / "r3", spark, full_rebuild=True)
    assert "CREATE OR REPLACE TABLE" in spark.sql[-1]
    assert registry.applied(*ORDERS) == {_key(1, "w1"): "e-new"}


# --- checks --------------------------------------------------------------------


def test_batch_checks_read_only_the_batch_and_two_silver_snapshots() -> None:
    contract = _contract(ITEMS)
    keys = (_key(2, "w2", "order_items"), _key(3, "w3", "order_items"))
    checks = silver_batch_checks(
        contract, policy_for(contract), keys, snapshot_id=42, baseline_snapshot_id=40
    )
    assert [expected for expected, _sql in checks] == ["ok", "ok", "ok"]
    relation, quality, excluded = (sql for _expected, sql in checks)
    in_batch = (
        "dt IN ('2026-12-02', '2026-12-03') AND raw_object_key IN "
        f"('{keys[0]}', '{keys[1]}')"
    )
    bronze = "iceberg.bronze.olist_synth_cdc__order_items"
    # Every Bronze read carries the batch filter.
    assert relation.count(bronze) == 1
    assert f"FROM {bronze} WHERE {in_batch} AND order_id IS NOT NULL" in relation
    assert "FOR VERSION AS OF 42" in relation
    assert "FOR VERSION AS OF 40" in relation
    assert "CAST(order_item_id AS varchar) AS order_item_id" in relation
    assert "UNION SELECT * FROM batch" in relation
    assert "quality_counts" in quality
    assert bronze not in quality
    assert (
        "FROM iceberg.silver.olist_synth_cdc__order_items FOR VERSION AS OF 42 "
        f"WHERE _quarantined AND {in_batch}"
    ) in excluded


def test_batch_checks_with_no_new_object_check_counts_only() -> None:
    contract = _contract()
    checks = silver_batch_checks(
        contract, policy_for(contract), (), snapshot_id=5, baseline_snapshot_id=4
    )
    assert len(checks) == 2
    assert "WHERE FALSE AND" in checks[0][1]


def test_snapshot_statements_name_the_metadata_tables() -> None:
    contract = _contract()
    assert '"olist_synth_cdc__orders$history"' in silver_snapshot_sql(contract)
    exists = silver_snapshot_exists_sql(contract, 40)
    assert '"olist_synth_cdc__orders$snapshots" WHERE snapshot_id = 40' in exists


class _Trino:
    """Answers the snapshot lookups; every check answers ``ok``."""

    def __init__(self, snapshot: str = "42", exists: str = "1") -> None:
        self.statements: list[str] = []
        self.snapshot = snapshot
        self.exists = exists

    def __call__(self, statement: str, _env: object) -> str:
        self.statements.append(statement)
        if "$history" in statement:
            return self.snapshot
        if "$snapshots" in statement:
            return self.exists
        return "ok"


def _batch_ready(registry: InMemoryPromotionRegistry) -> None:
    """A passed full check at snapshot 40, then a merge of w2."""
    registry.complete(
        SILVER,
        ORDERS,
        None,
        run_label="a",
        mark_next=GOLD,
        silver_apply=_apply(_obj(1, "w1"), replace_all=True),
    )
    registry.record_check(
        SILVER,
        ORDERS,
        _check(registry).marked_at,
        passed=True,
        run_label="c",
        snapshot_id=40,
    )
    registry.complete(
        SILVER,
        ORDERS,
        None,
        run_label="b",
        mark_next=GOLD,
        silver_apply=_apply(_obj(2, "w2")),
    )


def test_the_check_step_runs_a_batch_check_and_moves_the_baseline(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    registry = InMemoryPromotionRegistry()
    _batch_ready(registry)
    marked = _check(registry).marked_at
    trino = _Trino()
    monkeypatch.setattr(medallion_build, "trino_scalar", trino)
    assert medallion_build.run_step(
        "silver-checks", tmp_path, {}, lambda *_a: 0, registry=registry
    )
    checks = [s for s in trino.statements if "$" not in s]
    assert any("FOR VERSION AS OF 40" in s and _key(2, "w2") in s for s in checks)
    assert all(_key(1, "w1") not in s for s in checks)
    # No full Bronze scan: every Bronze read is scoped to the batch.
    assert all(
        "dt IN ('2026-12-02')" in s
        for s in checks
        if "iceberg.bronze.olist_synth_cdc__orders" in s
    )
    assert registry.open_checks(SILVER) == {}
    assert registry.unchecked_applied(*ORDERS, marked) == ()
    registry.complete(
        SILVER,
        ORDERS,
        None,
        run_label="d",
        mark_next=GOLD,
        silver_apply=_apply(_obj(3, "w3")),
    )
    assert _check(registry).baseline_snapshot_id == 42


@pytest.mark.parametrize(
    ("snapshot", "exists"),
    [
        ("42", "0"),  # the baseline snapshot expired
        ("", "1"),  # the table has no snapshot Trino can see
    ],
)
def test_the_check_step_falls_back_to_the_full_check(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, snapshot: str, exists: str
) -> None:
    registry = InMemoryPromotionRegistry()
    _batch_ready(registry)
    trino = _Trino(snapshot=snapshot, exists=exists)
    monkeypatch.setattr(medallion_build, "trino_scalar", trino)
    assert medallion_build.run_step(
        "silver-checks", tmp_path, {}, lambda *_a: 0, registry=registry
    )
    checks = [s for s in trino.statements if "$" not in s]
    assert all("FOR VERSION AS OF" not in s for s in checks)
    # The full relation check counts every Bronze key, as before ODP-133.
    assert any("FROM iceberg.bronze.olist_synth_cdc__orders WHERE" in s for s in checks)


def test_a_batch_check_without_a_baseline_is_a_full_check(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    registry = InMemoryPromotionRegistry()
    # A merge recorded before any check ever passed: no baseline.
    registry.complete(
        SILVER,
        ORDERS,
        None,
        run_label="b",
        mark_next=GOLD,
        silver_apply=_apply(_obj(2, "w2")),
    )
    assert _check(registry).scope == SCOPE_BATCH
    assert _check(registry).baseline_snapshot_id is None
    trino = _Trino()
    monkeypatch.setattr(medallion_build, "trino_scalar", trino)
    medallion_build.run_step(
        "silver-checks", tmp_path, {}, lambda *_a: 0, registry=registry
    )
    assert all("FOR VERSION AS OF" not in s for s in trino.statements)

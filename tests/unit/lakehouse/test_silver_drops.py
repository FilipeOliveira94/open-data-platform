"""Silver of the BioGuardia daily exports (ODP-149). No Spark, Trino or MinIO.

The Spark rule tests (tests/integration/lakehouse/test_bioguardia_silver_rules.py)
prove that the merged table equals a replace; these pin the plan, the SQL
shape, the checks and the refresh order.
"""

from __future__ import annotations

import re
from pathlib import Path

import pytest

from open_data_platform.contracts.load import load_contracts
from open_data_platform.contracts.model import DROP_SOURCES, DataContract
from open_data_platform.lakehouse import refresh
from open_data_platform.lakehouse.drop_checks import drop_batch_checks, full_key_check
from open_data_platform.lakehouse.merge import GuardColumn, _greater
from open_data_platform.lakehouse.promotion_registry import (
    BRONZE,
    SILVER,
    InMemoryPromotionRegistry,
    PromotedObject,
)
from open_data_platform.lakehouse.silver.cli import (
    SOURCE_MODULES,
    policy_for,
    selected_entries,
)
from open_data_platform.lakehouse.silver.common import (
    SilverBatch,
    SilverError,
    TimestampStyle,
    render_silver_sql,
    timestamp_sql,
)
from open_data_platform.lakehouse.silver.drop_plan import (
    REASON_UP_TO_DATE,
    in_force,
    latest_in_force,
    objects_in_force,
    plan_drop_write,
    whole_drops,
)
from open_data_platform.lakehouse.silver.drops import (
    DELETES_DATASET,
    MANIFEST_DATASET,
    MERGE_ON_READ,
    export_version,
    object_execution,
)
from open_data_platform.lakehouse.silver.incremental import (
    REASON_BOOTSTRAP,
    REASON_BRONZE_CHANGED,
    REASON_FULL_REBUILD,
    REASON_NEW_OBJECTS,
)
from open_data_platform.lakehouse.write_mode import WriteMode

WAREHOUSE = "odp-warehouse"
OPS = "bioguardia_ops"
# A value that a row could hold; it must never reach SQL text (AGENTS.md §8).
PLANTED = "PLANTED-7f3a9c"


def _contract(dataset: str, source: str = OPS) -> DataContract:
    return next(
        c for c in load_contracts() if (c.source_id, c.dataset) == (source, dataset)
    )


def _key(dataset: str, day: int, version: int = 1, source: str = OPS) -> str:
    dt = f"2026-10-{day:02d}"
    return (
        f"raw/{source}/{dataset}/dt={dt}/execution_id={dt}-v{version}/{dataset}.csv.gz"
    )


def _manifest(*executions: tuple[int, int], source: str = OPS) -> dict[str, str]:
    return {
        _key(MANIFEST_DATASET, day, version, source).replace(".csv.gz", ".json"): "m"
        for day, version in executions
    }


def _render(dataset: str, batch: SilverBatch) -> str:
    contract = _contract(dataset)
    return render_silver_sql(
        contract, WAREHOUSE, policy_for(contract), run_label="r1", batch=batch
    )


# --- contracts and policies ---------------------------------------------------


def test_every_drop_contract_has_a_silver_policy() -> None:
    drops = {(c.source_id, c.dataset) for c in load_contracts()} & {
        (s, d) for s in DROP_SOURCES for d in SOURCE_MODULES.get(s, {})
    }
    assert len(drops) == 25
    events: dict[str, str | None] = {}
    tombstoned: set[str] = set()
    for contract in _drop_contracts():
        policy = policy_for(contract)
        rules = policy.drop
        assert rules is not None, contract.dataset
        assert policy.write_mode == WriteMode.INCREMENTAL_MERGE
        assert tuple(policy.table_properties) == MERGE_ON_READ
        assert policy.timestamp_style == TimestampStyle.OFFSET_REQUIRED
        assert (rules.event_column is None) == (contract.update_pattern == "snapshot")
        events[contract.dataset] = rules.event_column
        if rules.tombstones:
            tombstoned.add(contract.dataset)
    assert events["fine_payments"] == "paid_on"  # Filipe, 2026-12-10 (Q4)
    assert tombstoned == {"patrols", "incidents", "citizen_reports"}


def test_deleted_records_is_written_before_the_change_tables() -> None:
    order = [
        (c.source_id, c.dataset)
        for c, _p in selected_entries(source_id=None, datasets=(), all_sources=True)
    ]
    deletes = order.index((OPS, DELETES_DATASET))
    for dataset in ("patrols", "incidents", "citizen_reports"):
        assert deletes < order.index((OPS, dataset))


def test_offset_required_timestamps_reject_text_without_an_offset() -> None:
    sql = timestamp_sql("`x`", TimestampStyle.OFFSET_REQUIRED)
    assert sql == "TRY_TO_TIMESTAMP(`x`, \"yyyy-MM-dd'T'HH:mm:ss[.SSSSSS]XXX\")"


def test_guard_column_ascending_prefers_the_lower_value() -> None:
    assert _greater(GuardColumn("dt"), "s", "t") == "s.`dt` > t.`dt`"
    assert _greater(GuardColumn("dt", ascending=True), "s", "t") == "s.`dt` < t.`dt`"


# --- execution ids, whole drops, versions in force ----------------------------


def test_execution_of_a_key_and_its_version() -> None:
    contract = _contract("incidents")
    assert object_execution(contract, _key("incidents", 15, 2)) == (
        "2026-10-15",
        "2026-10-15-v2",
    )
    assert export_version("2026-10-15-v12") == 12
    with pytest.raises(SilverError):
        object_execution(contract, _key("patrols", 15))
    with pytest.raises(SilverError):
        export_version("run-001")


def test_version_2_supersedes_version_1_of_the_same_date_only() -> None:
    whole = whole_drops(OPS, _manifest((14, 1), (15, 1), (15, 2)))
    assert whole == {"2026-10-14-v1", "2026-10-15-v1", "2026-10-15-v2"}
    assert in_force(whole) == {"2026-10-14-v1", "2026-10-15-v2"}


# --- plan_drop_write ----------------------------------------------------------


def test_an_object_waits_for_its_whole_drop() -> None:
    contract = _contract("incidents")
    promoted = {_key("incidents", 14): "a", _key("incidents", 15): "b"}
    write = plan_drop_write(
        contract,
        promoted=promoted,
        applied={},
        manifest=_manifest((14, 1)),
        full_rebuild=False,
    )
    assert write.reason == REASON_BOOTSTRAP
    assert write.batch.object_keys == (_key("incidents", 14),)
    assert write.batch.replace
    assert write.apply is not None
    assert [o.raw_object_key for o in write.apply.objects] == [_key("incidents", 14)]

    later = plan_drop_write(
        contract,
        promoted=promoted,
        applied={_key("incidents", 14): "a"},
        manifest=_manifest((14, 1), (15, 1)),
        full_rebuild=False,
    )
    assert later.reason == REASON_NEW_OBJECTS
    assert later.mode == WriteMode.INCREMENTAL_MERGE
    assert later.batch.object_keys == (_key("incidents", 15),)
    assert not later.batch.replace


def test_nothing_new_is_idle_and_records_nothing() -> None:
    contract = _contract("incidents")
    key = _key("incidents", 14)
    write = plan_drop_write(
        contract,
        promoted={key: "a"},
        applied={key: "a"},
        manifest=_manifest((14, 1)),
        full_rebuild=False,
    )
    assert write.reason == REASON_UP_TO_DATE
    assert write.batch.object_keys == ()
    assert write.apply is None
    assert not write.runs_spark


def test_a_late_version_2_supersedes_and_records_both() -> None:
    contract = _contract("incidents")
    v1, v2, other = (
        _key("incidents", 15),
        _key("incidents", 15, 2),
        _key("incidents", 14),
    )
    write = plan_drop_write(
        contract,
        promoted={v1: "a", v2: "b", other: "c"},
        applied={v1: "a", other: "c"},
        manifest=_manifest((14, 1), (15, 1), (15, 2)),
        full_rebuild=False,
    )
    assert write.batch.object_keys == (v2,)
    assert write.batch.superseded_keys == (v1,)
    assert write.batch.in_force_executions == ("2026-10-14-v1", "2026-10-15-v2")
    assert write.apply is not None
    assert [o.raw_object_key for o in write.apply.objects] == [v2]
    assert write.runs_spark


def test_a_late_version_1_after_its_version_2_adds_no_row() -> None:
    contract = _contract("acoustic_detections")
    v1, v2 = _key("acoustic_detections", 15), _key("acoustic_detections", 15, 2)
    write = plan_drop_write(
        contract,
        promoted={v1: "a", v2: "b"},
        applied={v2: "b"},
        manifest=_manifest((15, 1), (15, 2)),
        full_rebuild=False,
    )
    assert write.batch.object_keys == ()
    assert write.batch.superseded_keys == ()
    assert write.apply is not None
    assert [o.raw_object_key for o in write.apply.objects] == [v1]
    assert not write.runs_spark


def test_append_superseding_batch_names_the_executions_in_force() -> None:
    # The dropped keys re-rank over every execution in force (review, ODP-149).
    contract = _contract("acoustic_detections")
    v1, v2 = _key("acoustic_detections", 15), _key("acoustic_detections", 15, 2)
    other = _key("acoustic_detections", 16)
    write = plan_drop_write(
        contract,
        promoted={v1: "a", v2: "b", other: "c"},
        applied={v1: "a", other: "c"},
        manifest=_manifest((15, 1), (15, 2), (16, 1)),
        full_rebuild=False,
    )
    assert write.batch.superseded_keys == (v1,)
    assert write.batch.in_force_executions == ("2026-10-15-v2", "2026-10-16-v1")


def test_a_version_3_supersedes_both_earlier_versions() -> None:
    contract = _contract("acoustic_detections")
    v1, v2, v3 = (_key("acoustic_detections", 15, v) for v in (1, 2, 3))
    write = plan_drop_write(
        contract,
        promoted={v1: "a", v2: "b", v3: "c"},
        applied={v1: "a", v2: "b"},
        manifest=_manifest((15, 1), (15, 2), (15, 3)),
        full_rebuild=False,
    )
    assert write.batch.object_keys == (v3,)
    assert write.batch.superseded_keys == (v1, v2)
    sql = _render("acoustic_detections", write.batch)
    # One drop row per key and day, whatever the number of superseded versions.
    assert "SELECT DISTINCT t.`detection_id`, t.`_event_day`" in sql
    assert "AND t.`execution_id` = s.`execution_id` THEN DELETE" not in sql


def test_a_superseding_batch_must_name_its_executions_in_force() -> None:
    v1, v2 = _key("acoustic_detections", 15), _key("acoustic_detections", 15, 2)
    with pytest.raises(SilverError, match="every execution in force"):
        _render("acoustic_detections", SilverBatch((v2,), superseded_keys=(v1,)))


def test_a_snapshot_follows_export_date_and_version_not_landing_order() -> None:
    contract = _contract("devices")
    d16, d15 = _key("devices", 16), _key("devices", 15)
    # 10-16 landed and applied first; 10-15 lands late and changes nothing.
    write = plan_drop_write(
        contract,
        promoted={d16: "a", d15: "b"},
        applied={d16: "a"},
        manifest=_manifest((15, 1), (16, 1)),
        full_rebuild=False,
    )
    assert write.batch.object_keys == ()
    assert write.apply is not None
    assert [o.raw_object_key for o in write.apply.objects] == [d15]

    v2 = _key("devices", 16, 2)
    write = plan_drop_write(
        contract,
        promoted={d16: "a", d15: "b", v2: "c"},
        applied={d16: "a", d15: "b"},
        manifest=_manifest((15, 1), (16, 1), (16, 2)),
        full_rebuild=False,
    )
    assert write.batch.object_keys == (v2,)
    assert write.batch.previous_key == d16
    assert (
        latest_in_force(contract, (d16, d15, v2), _manifest((15, 1), (16, 1), (16, 2)))
        == v2
    )


@pytest.mark.parametrize(
    ("full_rebuild", "applied_etag", "reason"),
    [(True, "a", REASON_FULL_REBUILD), (False, "changed", REASON_BRONZE_CHANGED)],
)
def test_rebuild_replaces_from_every_object_in_force(
    full_rebuild: bool, applied_etag: str, reason: str
) -> None:
    contract = _contract("incidents")
    keys = {
        _key("incidents", 14): "a",
        _key("incidents", 15): "a",
        _key("incidents", 15, 2): "a",
    }
    write = plan_drop_write(
        contract,
        promoted=keys,
        applied={_key("incidents", 14): applied_etag},
        manifest=_manifest((14, 1), (15, 1), (15, 2)),
        full_rebuild=full_rebuild,
    )
    assert write.reason == reason
    assert write.mode == WriteMode.FULL_OVERWRITE
    assert write.batch.replace
    assert write.batch.object_keys == (_key("incidents", 14), _key("incidents", 15, 2))
    assert write.apply is not None and write.apply.replace
    assert {o.raw_object_key for o in write.apply.objects} == set(keys)


def test_snapshot_rebuild_reads_the_latest_execution_only() -> None:
    contract = _contract("devices")
    keys = {_key("devices", 14): "a", _key("devices", 15): "a"}
    write = plan_drop_write(
        contract,
        promoted=keys,
        applied={},
        manifest=_manifest((14, 1), (15, 1)),
        full_rebuild=False,
    )
    assert write.batch.object_keys == (_key("devices", 15),)


def test_objects_in_force_drop_superseded_and_unfinished() -> None:
    contract = _contract("incidents")
    keys = (_key("incidents", 14), _key("incidents", 15), _key("incidents", 15, 2))
    manifest = _manifest((14, 1), (15, 1), (15, 2))
    assert objects_in_force(contract, keys, manifest) == (
        _key("incidents", 14),
        _key("incidents", 15, 2),
    )
    assert objects_in_force(contract, keys, _manifest((15, 1))) == (
        _key("incidents", 15),
    )


# --- SQL ----------------------------------------------------------------------


def _batches(dataset: str, source: str = OPS) -> list[SilverBatch]:
    contract = _contract(dataset, source)

    def key(day: int, version: int = 1) -> str:
        return _key(dataset, day, version, source)

    batches = [SilverBatch((key(15),), replace=True)]
    if contract.update_pattern == "snapshot":
        batches.append(SilverBatch((key(16),), previous_key=key(15)))
    else:
        batches.append(SilverBatch((key(16),)))
        batches.append(
            SilverBatch(
                (key(15, 2),),
                superseded_keys=(key(15),),
                in_force_executions=("2026-10-14-v1", "2026-10-15-v2"),
            )
        )
    return batches


def _drop_contracts() -> list[DataContract]:
    return [c for c in load_contracts() if c.source_id in DROP_SOURCES]


def test_drop_sql_carries_names_and_paths_never_row_values() -> None:
    # Row values stay in Bronze; the SQL holds names, paths and dates only.
    for contract in _drop_contracts():
        for batch in _batches(contract.dataset, contract.source_id):
            sql = render_silver_sql(
                contract, WAREHOUSE, policy_for(contract), run_label="r1", batch=batch
            )
            # MERGE inserts ``VALUES (s.col, ...)``: source columns, no literal.
            assert not re.search(r"\bVALUES\s*\((?!s\.)", sql, re.IGNORECASE)
            assert PLANTED not in sql
            # Every string literal is a path, date, name, pattern or message.
            code = re.sub(r"--[^\n]*", "", re.sub(r'"[^"\n]*"', "", sql))
            allowed = re.compile(
                r"^(raw/|s3a://|\^|yyyy-MM-dd|[-+]\d\d:\d\d$|20\d\d-\d\d-\d\d|"
                r"-v\(|[0-9]+$|[a-z_][a-z0-9_.,-]*$|[^\n]* [^\n]*$)"
            )
            for literal in re.findall(r"'([^'\n]*)'", code):
                assert allowed.match(literal), (contract.dataset, literal)


def test_a_drop_table_needs_a_batch() -> None:
    contract = _contract("incidents")
    with pytest.raises(SilverError, match="explicit batch"):
        render_silver_sql(contract, WAREHOUSE, policy_for(contract))


def test_replace_creates_a_merge_on_read_table() -> None:
    sql = _render("acoustic_detections", _batches("acoustic_detections")[0])
    assert "CREATE OR REPLACE TABLE silver.`bioguardia_ops__acoustic_detections`" in sql
    assert "PARTITIONED BY (`_event_day`)" in sql
    for name, value in MERGE_ON_READ:
        assert f"'{name}' = '{value}'" in sql
    assert "MERGE INTO silver." not in sql


def test_snapshot_merge_deletes_keys_the_latest_execution_lacks() -> None:
    sql = _render("devices", _batches("devices")[1])
    assert "MERGE INTO silver.`bioguardia_ops__devices`" in sql
    assert "WHEN NOT MATCHED BY SOURCE THEN DELETE" in sql
    assert _key("devices", 15) in sql  # the volume guard reads the previous one
    assert "_event_day" not in sql


def test_change_merge_guards_by_survivor_order_and_writes_days_first() -> None:
    sql = _render("incidents", _batches("incidents")[2])
    days = sql.index("MERGE INTO silver_audit.`changed_days`")
    table = sql.index("MERGE INTO silver.`bioguardia_ops__incidents`")
    assert days < table
    assert "ORDER BY `updated_at` DESC NULLS LAST, `dt` DESC NULLS LAST" in sql
    assert "s.`_silver_op` = 'tombstone'" in sql
    assert "s.`_silver_op` = 'drop' THEN DELETE" in sql
    assert "s.`_silver_op` = 'revert' THEN UPDATE SET" in sql
    assert "silver.`bioguardia_ops__deleted_records`" in sql
    # The revert reads only the executions still in force.
    assert "'2026-10-14-v1'" in sql and "'2026-10-15-v2'" in sql
    assert "WHEN NOT MATCHED BY SOURCE" not in sql


def test_change_merge_without_tombstones_reads_no_deletes_table() -> None:
    sql = _render("planting_lots", _batches("planting_lots")[1])
    assert "deleted_records" not in sql
    assert "'drop'" not in sql


def test_append_merge_matches_on_key_and_event_day() -> None:
    sql = _render("acoustic_detections", _batches("acoustic_detections")[2])
    assert "t.`_event_day` <=> s.`_event_day`" in sql
    assert "ORDER BY `dt` ASC NULLS LAST, `_export_version` DESC NULLS LAST" in sql
    assert "from_utc_timestamp(" in sql and "'-03:00'" in sql
    assert "WHEN NOT MATCHED BY SOURCE" not in sql
    # Superseding: the keys of superseded rows re-rank over the executions
    # in force, so a later date's copy of a key version 2 dropped comes in.
    assert "WHERE `execution_id` IN ('2026-10-15-v1')" in sql
    assert "AND `execution_id` IN ('2026-10-14-v1', '2026-10-15-v2')" in sql
    assert "s.`_silver_op` = 'revert' THEN UPDATE SET" in sql
    assert "s.`_silver_op` = 'drop' THEN DELETE" in sql


def test_tombstone_revert_compares_the_deleted_at_too() -> None:
    sql = _render("incidents", _batches("incidents")[2])
    assert sql.count("SELECT `record_id`, `deleted_at` FROM") == 2


def test_date_event_column_needs_no_timezone() -> None:
    contract = _contract("fine_payments", "bioguardia_finance")
    batch = SilverBatch(
        (_key("fine_payments", 16, source="bioguardia_finance"),),
    )
    sql = render_silver_sql(
        contract, WAREHOUSE, policy_for(contract), run_label="r1", batch=batch
    )
    assert "`paid_on`" in sql
    assert "from_utc_timestamp(" not in sql


# --- checks -------------------------------------------------------------------


def test_append_check_reads_the_batch_days_only() -> None:
    contract = _contract("acoustic_detections")
    keys = (_key("acoustic_detections", 15, 2), _key("acoustic_detections", 16))
    checks = drop_batch_checks(contract, policy_for(contract), keys)
    assert [expected for expected, _sql in checks] == ["ok", "ok"]
    sql = checks[0][1]
    assert "dt IN ('2026-10-15', '2026-10-16')" in sql
    assert f"'{keys[0]}'" in sql and f"'{keys[1]}'" in sql
    assert "at_timezone(" in sql and "'-03:00'" in sql
    assert "\n" not in sql


def test_change_check_counts_tombstones_and_older_rows() -> None:
    contract = _contract("incidents")
    checks = drop_batch_checks(contract, policy_for(contract), (_key("incidents", 15),))
    sql = checks[0][1]
    assert "iceberg.silver.bioguardia_ops__deleted_records" in sql
    assert "table_name = 'incidents'" in sql
    for name in ("duplicated", "missing", "older", "undeleted"):
        assert f"AS {name}" in sql
    plain = _contract("planting_lots")
    sql = drop_batch_checks(plain, policy_for(plain), (_key("planting_lots", 15),))[0][
        1
    ]
    assert "deleted_records" not in sql


def test_snapshot_check_reads_its_latest_execution() -> None:
    contract = _contract("devices")
    latest = _key("devices", 16)
    checks = drop_batch_checks(contract, policy_for(contract), (), latest_key=latest)
    assert len(checks) == 3
    assert f"'{latest}'" in checks[0][1]
    # Every row is the latest execution's row (a stale payload would not be).
    assert "WHERE execution_id NOT IN ('2026-10-16-v1')" in checks[1][1]
    assert len(drop_batch_checks(contract, policy_for(contract), ())) == 1


def test_no_silver_row_may_come_from_an_execution_out_of_force() -> None:
    contract = _contract("acoustic_detections")
    checks = drop_batch_checks(
        contract,
        policy_for(contract),
        (),
        in_force=("2026-10-15-v2", "2026-10-14-v1"),
    )
    assert len(checks) == 2
    assert "rows_out_of_force" in checks[0][1]
    assert "NOT IN ('2026-10-14-v1', '2026-10-15-v2')" in checks[0][1]


def test_check_identifiers_are_quoted_for_reserved_words() -> None:
    # export_manifest's key is ``table``, a reserved word in Trino.
    contract = _contract(MANIFEST_DATASET)
    key = _key(MANIFEST_DATASET, 15).replace(".csv.gz", ".json")
    sql = drop_batch_checks(contract, policy_for(contract), (key,))[0][1]
    assert 'SELECT DISTINCT "export_date", "table"' in sql
    assert '"table" IS NOT NULL' in sql


def test_empty_batch_checks_the_quality_counts_only() -> None:
    contract = _contract("incidents")
    checks = drop_batch_checks(contract, policy_for(contract), ())
    assert len(checks) == 1
    assert "quality_counts" in checks[0][1]


def test_full_key_check_counts_rows_and_keys() -> None:
    contract = _contract("acoustic_detections")
    sql = full_key_check(contract, policy_for(contract))
    assert "iceberg.silver.bioguardia_ops__acoustic_detections" in sql
    assert "silver_rows = silver_keys" in sql


# --- refresh_silver -----------------------------------------------------------


class _Spark:
    def __init__(self) -> None:
        self.scripts: dict[str, str] = {}

    def __call__(self, path: Path) -> None:
        self.scripts[path.name] = path.read_text(encoding="utf-8")


def _promote(
    registry: InMemoryPromotionRegistry, dataset: str, *keys: str, etag: str = "e"
) -> None:
    registry.record_promotion(
        OPS,
        dataset,
        tuple(PromotedObject(key, etag, 1) for key in keys),
        run_label="bronze",
        replace_dataset=False,
    )
    for identity, check in registry.open_checks(BRONZE).items():
        registry.record_check(
            BRONZE, identity, check.marked_at, passed=True, run_label="checks"
        )


def _manifest_key(day: int) -> str:
    return next(iter(_manifest((day, 1))))


def _refresh(registry: InMemoryPromotionRegistry, work: Path, spark: _Spark):
    work.mkdir(parents=True, exist_ok=True)
    return refresh.refresh_silver(
        registry=registry,
        run_label=work.name,
        work=work,
        warehouse_bucket=WAREHOUSE,
        run_spark=spark,
    )


def test_refresh_waits_for_the_manifest_then_applies_without_a_flag(
    tmp_path: Path,
) -> None:
    registry = InMemoryPromotionRegistry()
    _promote(registry, "incidents", _key("incidents", 14))
    _promote(registry, DELETES_DATASET, _key(DELETES_DATASET, 14))
    spark = _Spark()
    written = _refresh(registry, tmp_path / "r1", spark)
    # No manifest yet: nothing is whole, nothing is applied.
    assert (OPS, "incidents") not in written
    assert registry.applied(OPS, "incidents") == {}

    _promote(registry, MANIFEST_DATASET, _manifest_key(14))
    spark = _Spark()
    written = _refresh(registry, tmp_path / "r2", spark)
    assert (OPS, "incidents") in written
    assert (OPS, DELETES_DATASET) in written
    assert set(registry.applied(OPS, "incidents")) == {_key("incidents", 14)}
    assert (OPS, "incidents") not in registry.pending(SILVER)
    # deleted_records ran before incidents.
    names = list(spark.scripts)
    assert names.index(f"{OPS}__{DELETES_DATASET}.sql") < names.index(
        f"{OPS}__incidents.sql"
    )

    spark = _Spark()
    written = _refresh(registry, tmp_path / "r3", spark)
    assert (OPS, "incidents") not in written
    assert f"{OPS}__incidents.sql" not in spark.scripts

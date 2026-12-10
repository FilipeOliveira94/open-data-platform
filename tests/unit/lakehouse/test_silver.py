"""Silver SQL generation and source policies. No Spark, Trino, or MinIO."""

from __future__ import annotations

import re

import pytest

from open_data_platform.contracts.load import load_lakehouse_contracts
from open_data_platform.contracts.model import ContractField
from open_data_platform.lakehouse.silver.cli import (
    SOURCE_MODULES,
    live_checks,
    main,
    policy_for,
    selected_entries,
)
from open_data_platform.lakehouse.silver.common import (
    DedupPolicy,
    SilverError,
    TimestampStyle,
    column_type,
    decimal_pattern,
    decimal_sql,
    iceberg_type,
    json_path_timestamp,
    render_silver_sql,
    resolve_output_columns,
    silver_table_name,
    timestamp_sql,
)
from open_data_platform.lakehouse.write_mode import WriteMode


def _by_identity() -> dict[tuple[str, str], object]:
    return {(item.source_id, item.dataset): item for item in load_lakehouse_contracts()}


def test_every_shipped_contract_has_a_silver_policy() -> None:
    for contract in load_lakehouse_contracts():
        policy = policy_for(contract)
        assert isinstance(policy, DedupPolicy)


def test_source_modules_cover_registered_sources() -> None:
    sources = {item.source_id for item in load_lakehouse_contracts()}
    assert set(SOURCE_MODULES) == sources


def test_order_reviews_uses_composite_primary_key() -> None:
    contract = _by_identity()[("olist_brazilian_ecommerce", "order_reviews")]
    assert contract.primary_key == ("review_id", "order_id")
    assert contract.contract_version == 4
    sql = render_silver_sql(
        contract,
        "odp-warehouse",
        policy_for(contract),
    )
    assert "PARTITION BY `review_id`, `order_id`" in sql
    assert "TRY_TO_TIMESTAMP(`review_answer_timestamp`" in sql


def test_geolocation_partitions_payload_fields() -> None:
    contract = _by_identity()[("olist_brazilian_ecommerce", "geolocation")]
    sql = render_silver_sql(
        contract,
        "odp-warehouse",
        policy_for(contract),
    )
    assert "PARTITION BY `geolocation_zip_code_prefix`" in sql
    assert "`geolocation_lat`" in sql
    assert "TRY_CAST(`geolocation_lat` AS DOUBLE)" in sql


def test_postgres_orders_by_updated_at() -> None:
    contract = _by_identity()[("olist_synth_cdc", "orders")]
    sql = render_silver_sql(
        contract,
        "odp-warehouse",
        policy_for(contract),
    )
    assert "ORDER BY `updated_at` DESC" in sql
    assert "TRY_TO_TIMESTAMP(`updated_at`)" in sql


def test_clickstream_is_append_only_and_keeps_the_first_ingested_event() -> None:
    contract = _by_identity()[("demo_storefront", "clickstream")]
    sql = render_silver_sql(
        contract,
        "odp-warehouse",
        policy_for(contract),
    )
    assert contract.update_pattern == "append_only"
    assert "PARTITION BY `event_id`" in sql
    # Events are immutable: a repeated event_id keeps the first ingested row.
    assert "ORDER BY `_ingestion_ts` ASC" in sql
    # Every complete batch, not only the latest one.
    assert "WHERE `_execution_completed_ts` IS NOT NULL" in sql
    assert "LEFT SEMI JOIN" not in sql
    # event_time is kept as a typed column, never replaced by ingestion time.
    assert "CAST(`event_time` AS TIMESTAMP) AS `event_time`" in sql
    assert "CAST(`product_id` AS STRING) AS `product_id`" in sql


@pytest.mark.parametrize(
    "identity",
    [
        ("dummyjson_products", "products"),
        ("ibge_localidades", "municipios"),
        ("olist_brazilian_ecommerce", "orders"),
        ("olist_marketing_funnel", "closed_deals"),
    ],
)
def test_snapshot_sources_read_only_the_latest_complete_execution(
    identity: tuple[str, str],
) -> None:
    contract = _by_identity()[identity]
    sql = render_silver_sql(contract, "odp-warehouse", policy_for(contract))
    assert contract.update_pattern in {"snapshot", "full_refresh"}
    bronze = f"bronze.`{identity[0]}__{identity[1]}`"
    # Survivors come from one execution: a record absent from it leaves Silver.
    selection = (
        f"    FROM {bronze} b\n"
        "    LEFT SEMI JOIN (\n"
        "      SELECT `dt`, `execution_id`\n"
        f"      FROM {bronze}\n"
        "      WHERE `_execution_completed_ts` IS NOT NULL\n"
    )
    assert selection in sql
    assert "      LIMIT 1\n" in sql
    assert "ON b.`dt` = latest.`dt` AND b.`execution_id` = latest.`execution_id`" in sql
    # The latest complete execution wins by marker time, then by identity.
    assert "`dt` DESC, `execution_id` DESC\n      LIMIT 1" in sql


@pytest.mark.parametrize(
    "identity",
    [
        ("dummyjson_products", "products"),
        ("demo_storefront", "clickstream"),
    ],
)
def test_no_complete_execution_fails_before_the_replace(
    identity: tuple[str, str],
) -> None:
    contract = _by_identity()[identity]
    sql = render_silver_sql(contract, "odp-warehouse", policy_for(contract))
    guard = sql.index("SELECT assert_true(")
    replace = sql.index("CREATE OR REPLACE TABLE")
    # spark-sql -f stops at the failed guard; the previous snapshot stays.
    assert guard < replace
    assert f"'no complete execution in Bronze for {identity[0]}.{identity[1]}'" in sql


def test_incremental_window_unions_every_window_and_ignores_markers() -> None:
    contract = _by_identity()[("olist_synth_cdc", "orders")]
    sql = render_silver_sql(contract, "odp-warehouse", policy_for(contract))
    assert contract.update_pattern == "incremental_window"
    assert "    FROM bronze.`olist_synth_cdc__orders`\n;" in sql
    assert "assert_true" not in sql
    assert "LEFT SEMI JOIN" not in sql
    assert "ORDER BY `updated_at` DESC" in sql


def test_silver_sql_carries_no_row_values() -> None:
    # Statement builders put names in SQL, never values (AGENTS.md §8).
    # Drop tables have their own planted-value test (test_silver_drops).
    for contract in load_lakehouse_contracts():
        policy = policy_for(contract)
        if policy.drop is not None:
            continue
        sql = render_silver_sql(contract, "odp-warehouse", policy)
        assert "VALUES" not in sql.upper().replace("_VALUES", "")


def test_unknown_update_pattern_is_rejected() -> None:
    from dataclasses import replace

    contract = _by_identity()[("dummyjson_products", "products")]
    with pytest.raises(SilverError, match="unsupported update_pattern"):
        render_silver_sql(
            replace(contract, update_pattern="merge_everything"),
            "odp-warehouse",
            policy_for(contract),
        )


def test_dummyjson_expands_nested_json_columns() -> None:
    contract = _by_identity()[("dummyjson_products", "products")]
    policy = policy_for(contract)
    names = [col.name for col in resolve_output_columns(contract, policy)]
    assert "dimensions" not in names
    assert "meta" not in names
    assert "dimensions_width" in names
    assert "meta_created_at" in names
    assert "meta_barcode" in names
    assert names.count("tags") == 1
    assert names.count("reviews") == 1
    assert names.count("images") == 1
    sql = render_silver_sql(contract, "odp-warehouse", policy)
    assert "get_json_object(`dimensions`, '$.width')" in sql
    assert "from_json(`tags`, 'ARRAY<STRING>')" in sql
    assert "dimensions_width" in sql
    assert "ARRAY<STRUCT<" in sql
    assert "CREATE OR REPLACE TABLE silver." in sql
    assert "DROP TABLE" not in sql
    assert "write_mode=full_overwrite" in sql
    # Timestamp parsing for nested meta uses the shared helper.
    assert json_path_timestamp("`meta`", "$.createdAt") in sql


def test_timestamp_sql_helpers_are_reusable() -> None:
    iso = timestamp_sql("`event_time`", TimestampStyle.ISO)
    assert "TRY_TO_TIMESTAMP(`event_time`)" in iso
    olist = timestamp_sql("`shipping_limit_date`", TimestampStyle.OLIST_CSV)
    assert "yyyy-MM-dd HH:mm:ss" in olist


def test_incremental_merge_rejects_a_pattern_other_than_incremental_window() -> None:
    contract = _by_identity()[("demo_storefront", "clickstream")]
    with pytest.raises(SilverError, match="needs update_pattern incremental_window"):
        render_silver_sql(
            contract,
            "odp-warehouse",
            DedupPolicy(
                timestamp_style=TimestampStyle.ISO,
                write_mode=WriteMode.INCREMENTAL_MERGE,
            ),
        )


def test_category_sql_dedups_on_category_name() -> None:
    contract = _by_identity()[
        ("olist_brazilian_ecommerce", "product_category_name_translation")
    ]
    sql = render_silver_sql(
        contract,
        "odp-warehouse",
        policy_for(contract),
    )
    assert silver_table_name(contract.source_id, contract.dataset) in sql
    assert "PARTITION BY `product_category_name`" in sql
    assert "CAST(`record_index` AS BIGINT) DESC" in sql
    location = (
        "LOCATION 's3a://odp-warehouse/silver/"
        "olist_brazilian_ecommerce/product_category_name_translation'"
    )
    assert location in sql


def test_boolean_cast_for_closed_deals() -> None:
    contract = _by_identity()[("olist_marketing_funnel", "closed_deals")]
    sql = render_silver_sql(
        contract,
        "odp-warehouse",
        policy_for(contract),
    )
    assert "WHEN lower(`has_company`) IN ('true') THEN true" in sql
    assert (
        "CASE WHEN `declared_monthly_revenue` RLIKE"
        " '^-?(0|[1-9][0-9]{0,9})([.][0-9]{1,2})?$'"
        " THEN TRY_CAST(`declared_monthly_revenue` AS DECIMAL(12,2)) END"
    ) in sql


def test_iceberg_type_map() -> None:
    assert iceberg_type("integer") == "BIGINT"
    assert iceberg_type("number") == "DOUBLE"
    assert iceberg_type("json") == "STRING"
    with pytest.raises(SilverError):
        iceberg_type("uuid")


def test_selected_entries_require_source_for_dataset() -> None:
    with pytest.raises(SilverError, match="--dataset requires --source"):
        selected_entries(source_id=None, datasets=["orders"], all_sources=False)


def test_cli_prints_live_checks(capsys: pytest.CaptureFixture[str]) -> None:
    assert main(["--print-live-checks"]) == 0
    out = capsys.readouterr().out
    lines = [line for line in out.splitlines() if line.strip()]
    assert len(lines) == len(live_checks())
    assert "iceberg.silver." in lines[0]
    assert "dimensions_width" in out or "cardinality(tags)" in out


def test_cli_writes_all_sources(tmp_path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("ODP_WAREHOUSE_BUCKET", "odp-warehouse")
    out = tmp_path / "silver-sql"
    assert main(["--all", "--sql-out", str(out)]) == 0
    names = sorted(path.name for path in out.glob("*.sql"))
    assert "dummyjson_products__products.sql" in names
    assert "olist_brazilian_ecommerce__orders.sql" in names
    # Drop tables (ODP-149) are written by medallion_build silver only.
    assert len(names) == sum(
        1
        for policies in SOURCE_MODULES.values()
        for policy in policies.values()
        if policy.drop is None
    )
    assert not any(name.startswith("bioguardia_") for name in names)


def test_cli_writes_one_source(tmp_path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("ODP_WAREHOUSE_BUCKET", "odp-warehouse")
    out = tmp_path / "silver-sql"
    assert (
        main(
            [
                "--source",
                "demo_storefront",
                "--sql-out",
                str(out),
            ]
        )
        == 0
    )
    assert list(out.glob("*.sql")) == [out / "demo_storefront__clickstream.sql"]


def test_empty_pk_without_payload_partition_fails() -> None:
    contract = _by_identity()[("olist_brazilian_ecommerce", "geolocation")]
    with pytest.raises(SilverError, match="partition_payload_fields"):
        render_silver_sql(
            contract,
            "odp-warehouse",
            DedupPolicy(
                partition_keys=(),
                partition_payload_fields=False,
                timestamp_style=TimestampStyle.OLIST_CSV,
            ),
        )


def _decimal_field(precision: int = 12, scale: int = 2) -> ContractField:
    return ContractField(
        name="amount",
        field_type="decimal",
        nullable=False,
        classification="public",
        description="amount",
        precision=precision,
        scale=scale,
    )


def test_a_decimal_field_maps_to_its_precision_and_scale() -> None:
    assert column_type(_decimal_field()) == "DECIMAL(12,2)"
    assert column_type(_decimal_field(38, 0)) == "DECIMAL(38,0)"
    with pytest.raises(SilverError):
        iceberg_type("decimal")


@pytest.mark.parametrize(
    ("text", "fits"),
    [
        ("1234567890.12", True),
        ("58.90", True),
        ("10.5", True),
        ("0.05", True),
        ("-0.00", True),
        ("100", True),
        ("9.999", False),
        ("12345678901.00", False),
        ("1E+2", False),
        ("058.90", False),
        (".5", False),
        ("5.", False),
        ("", False),
        (" 1.00", False),
    ],
)
def test_the_decimal_guard_accepts_only_text_that_fits_as_written(
    text: str,
    fits: bool,
) -> None:
    # Spark RLIKE is a regex search; Python re.search reads this pattern the same way.
    assert (re.search(decimal_pattern(12, 2), text) is not None) is fits


def test_decimal_patterns_for_other_scales() -> None:
    assert re.search(decimal_pattern(12, 0), "120") is not None
    assert re.search(decimal_pattern(12, 0), "120.5") is None
    assert re.search(decimal_pattern(13, 3), "1.250") is not None
    assert re.search(decimal_pattern(2, 2), "0.05") is not None
    assert re.search(decimal_pattern(2, 2), "1.05") is None


def test_the_decimal_cast_is_null_instead_of_rounded() -> None:
    assert decimal_sql("`price`", 12, 2) == (
        "CASE WHEN `price` RLIKE '^-?(0|[1-9][0-9]{0,9})([.][0-9]{1,2})?$' "
        "THEN TRY_CAST(`price` AS DECIMAL(12,2)) END"
    )


def test_money_columns_are_decimal_in_silver() -> None:
    money = {
        ("olist_brazilian_ecommerce", "order_items"): ("price", "freight_value"),
        ("olist_brazilian_ecommerce", "order_payments"): ("payment_value",),
        ("olist_synth_cdc", "order_items"): ("price", "freight_value"),
        ("dummyjson_products", "products"): ("price",),
        ("olist_marketing_funnel", "closed_deals"): ("declared_monthly_revenue",),
    }
    contracts = {
        (item.source_id, item.dataset): item for item in load_lakehouse_contracts()
    }
    for identity, names in money.items():
        contract = contracts[identity]
        columns = {
            column.name: column
            for column in resolve_output_columns(contract, policy_for(contract))
        }
        sql = render_silver_sql(contract, "odp-warehouse", policy_for(contract))
        for name in names:
            assert columns[name].iceberg_type == "DECIMAL(12,2)", (identity, name)
            assert f"CAST(`{name}` AS DECIMAL(12,2)) AS `{name}`" in sql
            assert f"TRY_CAST(`{name}` AS DOUBLE)" not in sql

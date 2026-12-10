"""Structural tests for planned-source data contracts."""

from __future__ import annotations

from pathlib import Path

import pytest
import yaml

from open_data_platform.contracts.load import contract_from_mapping, load_contracts
from open_data_platform.contracts.model import ContractError
from open_data_platform.simulators.bioguardia.catalog import all_tables

EXPECTED_DATASETS = {
    ("olist_brazilian_ecommerce", "customers"),
    ("olist_brazilian_ecommerce", "geolocation"),
    ("olist_brazilian_ecommerce", "order_items"),
    ("olist_brazilian_ecommerce", "order_payments"),
    ("olist_brazilian_ecommerce", "order_reviews"),
    ("olist_brazilian_ecommerce", "orders"),
    ("olist_brazilian_ecommerce", "products"),
    ("olist_brazilian_ecommerce", "sellers"),
    ("olist_brazilian_ecommerce", "product_category_name_translation"),
    ("olist_marketing_funnel", "qualified_leads"),
    ("olist_marketing_funnel", "closed_deals"),
    ("dummyjson_products", "products"),
    ("olist_synth_cdc", "sellers"),
    ("olist_synth_cdc", "customers"),
    ("olist_synth_cdc", "orders"),
    ("olist_synth_cdc", "order_items"),
    ("ibge_localidades", "municipios"),
    ("demo_storefront", "clickstream"),
    *((spec.source, spec.name) for spec in all_tables()),
    ("bioguardia_ops", "export_manifest"),
    ("bioguardia_finance", "export_manifest"),
}


def _by_identity() -> dict[tuple[str, str], object]:
    loaded = load_contracts()
    return {(item.source_id, item.dataset): item for item in loaded}


def test_shipped_contracts_cover_planned_sources() -> None:
    loaded = load_contracts()
    identities = {(item.source_id, item.dataset) for item in loaded}
    assert identities == EXPECTED_DATASETS


def test_shipped_contracts_declare_governance_and_invalid_policy() -> None:
    for contract in load_contracts():
        assert contract.owner == "platform"
        assert contract.on_invalid == SILVER_POLICY[contract.source_id]


# Silver drops a quarantined fact or event and keeps a quarantined reference
# or historical record with a flag (P3-07).
SILVER_POLICY = {
    "olist_synth_cdc": "quarantine_exclude",
    "demo_storefront": "quarantine_exclude",
    "olist_brazilian_ecommerce": "quarantine_flag",
    "olist_marketing_funnel": "quarantine_flag",
    "dummyjson_products": "quarantine_flag",
    "ibge_localidades": "quarantine_flag",
    "bioguardia_ops": "quarantine_flag",
    "bioguardia_finance": "quarantine_flag",
}
MIN_ROW_RATIO = {
    "olist_brazilian_ecommerce": 1.0,
    "olist_marketing_funnel": 1.0,
    "dummyjson_products": 0.9,
    "ibge_localidades": 0.99,
    "bioguardia_ops": 0.95,
}


def test_guarded_patterns_declare_the_shipped_volume_guard() -> None:
    for contract in load_contracts():
        guarded = contract.update_pattern in {"snapshot", "full_refresh"}
        expected = MIN_ROW_RATIO.get(contract.source_id) if guarded else None
        assert contract.min_row_ratio == expected
        assert (contract.min_row_ratio is not None) is guarded


def test_classification_is_the_strictest_field() -> None:
    orders = _by_identity()[("olist_brazilian_ecommerce", "orders")]
    classes = {field.classification for field in orders.fields}
    assert classes == {"internal", "pii"}
    assert orders.classification == "pii"


def test_olist_products_keep_published_column_spelling() -> None:
    products = _by_identity()[("olist_brazilian_ecommerce", "products")]
    names = [field.name for field in products.fields]
    assert "product_name_lenght" in names
    assert "product_description_lenght" in names


def test_geolocation_has_no_primary_key() -> None:
    geolocation = _by_identity()[("olist_brazilian_ecommerce", "geolocation")]
    assert geolocation.primary_key == ()
    assert geolocation.classification == "pii"


def test_order_reviews_primary_key_is_review_and_order() -> None:
    reviews = _by_identity()[("olist_brazilian_ecommerce", "order_reviews")]
    assert reviews.primary_key == ("review_id", "order_id")
    assert reviews.contract_version == 4
    assert reviews.grain == "One row per review submission for one order."


def test_dummyjson_page_envelope_is_not_an_olist_key() -> None:
    products = _by_identity()[("dummyjson_products", "products")]
    assert products.record_locator == "products"
    assert products.source_family == "product_analysis"
    assert [field.name for field in products.envelope_fields] == [
        "products",
        "total",
        "skip",
        "limit",
    ]
    assert products.classification == "public"


def test_postgres_v1_is_windowed_and_has_updated_at() -> None:
    contracts = _by_identity()
    for dataset in ("sellers", "customers", "orders", "order_items"):
        contract = contracts[("olist_synth_cdc", dataset)]
        assert contract.update_pattern == "incremental_window"
        assert contract.payload_format == "json"
        updated_at = next(
            field for field in contract.fields if field.name == "updated_at"
        )
        assert updated_at.nullable is False
        assert updated_at.field_type == "timestamp"


def test_demo_storefront_clickstream_is_jsonl_without_a_join_key() -> None:
    clickstream = _by_identity()[("demo_storefront", "clickstream")]
    assert clickstream.payload_format == "jsonl"
    assert clickstream.provenance_system == "generator"
    assert clickstream.source_family == "product_analysis"
    assert clickstream.update_pattern == "append_only"
    assert clickstream.primary_key == ("event_id",)
    names = [field.name for field in clickstream.fields]
    assert names == [
        "event_id",
        "event_time",
        "event_type",
        "session_id",
        "user_id",
        "product_id",
    ]
    product_id = clickstream.fields[-1]
    assert product_id.nullable is True
    assert clickstream.classification == "public"


def test_ibge_municipios_include_region_attributes() -> None:
    municipios = _by_identity()[("ibge_localidades", "municipios")]
    by_name = {field.name: field for field in municipios.fields}
    assert municipios.primary_key == ("municipio-id",)
    assert by_name["microrregiao-id"].nullable is True
    assert "UF-sigla" in by_name
    assert "regiao-nome" in by_name
    assert municipios.update_pattern == "full_refresh"


def _minimal_mapping() -> dict[str, object]:
    return {
        "contract_version": 1,
        "source_id": "dummyjson_products",
        "dataset": "products",
        "description": "Example contract for structural tests.",
        "payload_format": "json",
        "grain": "One product.",
        "primary_key": ["id"],
        "update_pattern": "full_refresh",
        "on_invalid": "quarantine_flag",
        "on_structural_error": "fail_batch",
        "volume_guard": {"min_row_ratio": 0.9},
        "governance": {"source_family": "product_analysis", "owner": "platform"},
        "provenance": {"system": "dummyjson"},
        "fields": [
            {
                "name": "id",
                "type": "integer",
                "nullable": False,
                "classification": "public",
                "description": "Identifier.",
            }
        ],
        "changelog": [{"version": 1, "note": "Initial."}],
    }


def test_contract_from_mapping_accepts_minimal_document() -> None:
    contract = contract_from_mapping(_minimal_mapping(), origin="test")
    assert contract.dataset == "products"
    assert contract.classification == "public"


@pytest.mark.parametrize(
    ("mutate", "expected"),
    [
        ("drop_nullable", "missing keys: nullable"),
        ("drop_policy", "on_invalid must be one of"),
        ("unknown_key", "unknown contract keys: retention_days"),
        ("bad_primary_key", "primary_key field 'missing' is not in fields"),
        ("duplicate_field", "duplicate field name 'id'"),
        ("structural_error_not_fail", "on_structural_error must be one of"),
        ("envelope_without_locator", "envelope_fields requires record_locator"),
        ("missing_source_family", "missing governance keys: source_family"),
        ("legacy_quarantine", "on_invalid must be one of"),
        ("guard_missing", "update_pattern full_refresh requires volume_guard"),
        ("guard_zero", r"min_row_ratio must be in \(0, 1\]"),
        ("guard_above_one", r"min_row_ratio must be in \(0, 1\]"),
        ("guard_text", "min_row_ratio must be a number"),
        ("guard_unknown_key", "unknown volume_guard keys: max_rows"),
        ("guard_on_window", "volume_guard applies only to snapshot and full_refresh"),
    ],
)
def test_contract_from_mapping_rejects_structural_errors(
    mutate: str,
    expected: str,
) -> None:
    data = _minimal_mapping()
    if mutate == "drop_nullable":
        del data["fields"][0]["nullable"]  # type: ignore[index]
    elif mutate == "drop_policy":
        data["on_invalid"] = "drop"
    elif mutate == "unknown_key":
        data["retention_days"] = 30
    elif mutate == "bad_primary_key":
        data["primary_key"] = ["missing"]
    elif mutate == "duplicate_field":
        data["fields"] = [data["fields"][0], dict(data["fields"][0])]  # type: ignore[index]
    elif mutate == "structural_error_not_fail":
        data["on_structural_error"] = "quarantine"
    elif mutate == "envelope_without_locator":
        data["envelope_fields"] = data["fields"]
    elif mutate == "missing_source_family":
        del data["governance"]["source_family"]  # type: ignore[index]
    elif mutate == "legacy_quarantine":
        data["on_invalid"] = "quarantine"
    elif mutate == "guard_missing":
        del data["volume_guard"]
    elif mutate == "guard_zero":
        data["volume_guard"] = {"min_row_ratio": 0}
    elif mutate == "guard_above_one":
        data["volume_guard"] = {"min_row_ratio": 1.5}
    elif mutate == "guard_text":
        data["volume_guard"] = {"min_row_ratio": "0.9"}
    elif mutate == "guard_unknown_key":
        data["volume_guard"] = {"min_row_ratio": 0.9, "max_rows": 10}
    elif mutate == "guard_on_window":
        data["update_pattern"] = "incremental_window"
    with pytest.raises(ContractError, match=expected):
        contract_from_mapping(data, origin="test")


def _with_field(**field: object) -> dict[str, object]:
    data = _minimal_mapping()
    data["fields"].append(  # type: ignore[union-attr]
        {
            "name": "price",
            "nullable": False,
            "classification": "public",
            "description": "Amount.",
            **field,
        }
    )
    return data


def test_a_decimal_field_carries_its_precision_and_scale() -> None:
    contract = contract_from_mapping(
        _with_field(type="decimal", precision=12, scale=2), origin="test"
    )
    price = contract.fields[1]
    assert (price.field_type, price.precision, price.scale) == ("decimal", 12, 2)
    assert (contract.fields[0].precision, contract.fields[0].scale) == (None, None)


@pytest.mark.parametrize(
    ("field", "expected"),
    [
        ({"type": "decimal", "precision": 12}, "a decimal field needs scale"),
        ({"type": "decimal"}, "a decimal field needs precision, scale"),
        ({"type": "number", "precision": 12, "scale": 2}, "only valid on a decimal"),
        ({"type": "decimal", "precision": 0, "scale": 0}, "precision must be"),
        ({"type": "decimal", "precision": 39, "scale": 2}, "precision must be"),
        ({"type": "decimal", "precision": True, "scale": 0}, "precision must be"),
        ({"type": "decimal", "precision": 12, "scale": 13}, "scale must be"),
        ({"type": "decimal", "precision": 12, "scale": -1}, "scale must be"),
        ({"type": "decimal", "precision": 12, "scale": "2"}, "scale must be"),
    ],
)
def test_decimal_precision_and_scale_are_checked(
    field: dict[str, object],
    expected: str,
) -> None:
    with pytest.raises(ContractError, match=expected):
        contract_from_mapping(_with_field(**field), origin="test")


def test_a_field_added_by_a_later_schema_version_is_filtered_by_version() -> None:
    contract = contract_from_mapping(
        _with_field(type="string", nullable=True, since_schema_version=2),
        origin="test",
    )
    assert contract.fields[1].since_schema_version == 2
    assert contract.fields[0].since_schema_version is None
    assert contract.schema_versions == (1, 2)
    assert [f.name for f in contract.for_schema_version(1).fields] == ["id"]
    assert [f.name for f in contract.for_schema_version(2).fields] == ["id", "price"]
    assert contract.for_schema_version(2).contract_version == contract.contract_version
    for unknown in (0, 3):
        with pytest.raises(ContractError, match=f"schema version {unknown}"):
            contract.for_schema_version(unknown)


def test_a_contract_without_the_attribute_accepts_schema_version_1_only() -> None:
    contract = contract_from_mapping(_minimal_mapping(), origin="test")
    assert contract.schema_versions == (1,)
    assert contract.for_schema_version(1) == contract


@pytest.mark.parametrize(
    ("field", "expected"),
    [
        ({"nullable": False, "since_schema_version": 2}, "requires nullable: true"),
        ({"nullable": True, "since_schema_version": 0}, "since_schema_version must"),
        ({"nullable": True, "since_schema_version": -1}, "since_schema_version must"),
        ({"nullable": True, "since_schema_version": "2"}, "since_schema_version must"),
        ({"nullable": True, "since_schema_version": True}, "since_schema_version must"),
    ],
)
def test_since_schema_version_is_checked(
    field: dict[str, object],
    expected: str,
) -> None:
    with pytest.raises(ContractError, match=expected):
        contract_from_mapping(_with_field(type="string", **field), origin="test")


def test_since_schema_version_is_rejected_on_a_primary_key_field() -> None:
    data = _with_field(type="string", nullable=True, since_schema_version=2)
    data["primary_key"] = ["id", "price"]
    with pytest.raises(ContractError, match="primary_key field 'price'"):
        contract_from_mapping(data, origin="test")


def test_since_schema_version_is_rejected_on_an_envelope_field() -> None:
    data = _minimal_mapping()
    data["record_locator"] = "products"
    data["envelope_fields"] = [
        {
            "name": "total",
            "type": "integer",
            "nullable": True,
            "classification": "public",
            "description": "Count.",
            "since_schema_version": 2,
        }
    ]
    with pytest.raises(ContractError, match="unknown field keys"):
        contract_from_mapping(data, origin="test")


def test_money_fields_are_exact_decimals() -> None:
    contracts = {(item.source_id, item.dataset): item for item in load_contracts()}
    money = {
        ("olist_brazilian_ecommerce", "order_items"): ("price", "freight_value"),
        ("olist_brazilian_ecommerce", "order_payments"): ("payment_value",),
        ("olist_synth_cdc", "order_items"): ("price", "freight_value"),
        ("dummyjson_products", "products"): ("price",),
        ("olist_marketing_funnel", "closed_deals"): ("declared_monthly_revenue",),
    }
    for identity, names in money.items():
        contract = contracts[identity]
        for name in names:
            field = next(item for item in contract.fields if item.name == name)
            assert (field.field_type, field.precision, field.scale) == (
                "decimal",
                12,
                2,
            ), (identity, name)


def test_load_contract_file_requires_matching_directory(tmp_path: Path) -> None:
    payload = _minimal_mapping()
    target = tmp_path / "wrong_source" / "products.yaml"
    target.parent.mkdir()
    target.write_text(yaml.safe_dump(payload), encoding="utf-8")
    from open_data_platform.contracts.load import load_contract_file

    with pytest.raises(ContractError, match="parent directory"):
        load_contract_file(target)


def test_load_contracts_rejects_unexpected_files(tmp_path: Path) -> None:
    (tmp_path / "notes.txt").write_text("not a contract", encoding="utf-8")
    with pytest.raises(ContractError, match="unexpected file"):
        load_contracts(tmp_path)

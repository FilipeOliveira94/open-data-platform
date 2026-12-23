"""The BioGuardia Gold boundary test (ODP-103); later Gold issues extend it.

It runs on every model under ``dbt/models/bioguardia_*/`` with no change to
this file: a new model is found by its folder. The live half is the dbt test
``gold_boundary`` plus ``column_types`` with ``exact: true`` on each model.
"""

from __future__ import annotations

from pathlib import Path

import pytest
import yaml

from open_data_platform.contracts.load import load_contracts
from open_data_platform.lakehouse.gold_boundary import (
    Boundary,
    BoundaryError,
    ModelColumns,
    bioguardia_models,
    bioguardia_pii_fields,
    boundary_from_vars,
    declared_models,
    load_boundary,
    missing_pii_fields,
    model_columns,
    model_problems,
    violations,
)

ROOT = Path(__file__).resolve().parents[3]
DBT = ROOT / "dbt"
MODELS = DBT / "models"


@pytest.fixture(scope="module")
def boundary() -> Boundary:
    return load_boundary(DBT)


# --- the repository -------------------------------------------------------


def test_boundary_names_every_bioguardia_contract_pii_field(boundary: Boundary) -> None:
    pii = bioguardia_pii_fields(load_contracts())
    # The contracts mark 21 fields pii (ODP-94); an empty set would pass anything.
    assert len(pii) >= 15
    assert missing_pii_fields(pii, boundary) == []


def test_every_bioguardia_gold_model_is_inside_the_boundary(boundary: Boundary) -> None:
    models = bioguardia_models(MODELS)
    assert models, "no model under dbt/models/bioguardia_*"
    assert model_problems(models, declared_models(MODELS), boundary) == []


def test_every_declared_bioguardia_model_has_a_sql_file() -> None:
    assert set(declared_models(MODELS)) <= set(bioguardia_models(MODELS))


def test_a_repeated_zone_code_fails_the_gold_build() -> None:
    # zone_code is the only zone dimension of the semantic layer (ODP-200). A
    # plain name has no severity, filter or store_failures that weakens it.
    path = MODELS / "bioguardia_shared" / "schema.yml"
    models = yaml.safe_load(path.read_text(encoding="utf-8"))["models"]
    zones = next(m for m in models if m["name"] == "dim_bioguardia_zones")
    tests = {c["name"]: c["data_tests"] for c in zones["columns"]}
    assert tests["zone_code"] == ["not_null", "unique"]


# --- positive controls ----------------------------------------------------


@pytest.mark.parametrize(
    "column",
    [
        "cpf",
        "full_name",
        "offender_name",
        "payer_document",
        "lat",
        "centroid_lat",
        "reporter_lon",
        "latitude",
        "leader_staff_id",
        "staff_id",
        "reporter_citizen_id",
        "patrol_id",
        "seq",
        "notes",
        "description",
        "is_human",
        "media_uri",
        "detections",
        "EMAIL",
    ],
)
def test_forbidden_columns_are_caught(boundary: Boundary, column: str) -> None:
    assert violations([column], boundary) == [column]


@pytest.mark.parametrize(
    "column",
    [
        "zone_id",
        "species_id",
        "incident_id",
        "alert_id",
        "notice_id",
        "scientific_name",
        "common_name_pt",
        "reserve_name",
        "week_start",
        "hour_start",
        "detection_count",
        "shannon_index",
        "reserve_municipality_code",
    ],
)
def test_aggregate_and_event_columns_pass(boundary: Boundary, column: str) -> None:
    assert violations([column], boundary) == []


def test_a_pii_field_the_var_omits_is_reported() -> None:
    narrow = Boundary(names=frozenset({"cpf"}), patterns=())
    assert missing_pii_fields(["cpf", "birth_date", "notes"], narrow) == [
        "birth_date",
        "notes",
    ]


def _entry(
    *, exact: bool = True, boundary_test: bool = True, columns: tuple[str, ...]
) -> dict:
    tests: list[object] = [
        {
            "column_types": {
                "arguments": {
                    "expected": {c: "varchar" for c in columns},
                    **({"exact": True} if exact else {}),
                }
            }
        }
    ]
    if boundary_test:
        tests.append("gold_boundary")
    return {"name": "mart_probe", "data_tests": tests}


def test_a_model_inside_the_boundary_has_no_problem(boundary: Boundary) -> None:
    declared = {"mart_probe": model_columns(_entry(columns=("zone_id", "week_start")))}
    assert model_problems(["mart_probe"], declared, boundary) == []


def test_a_model_declaring_a_forbidden_column_fails(boundary: Boundary) -> None:
    declared = {
        "mart_probe": model_columns(_entry(columns=("zone_id", "leader_staff_id")))
    }
    assert model_problems(["mart_probe"], declared, boundary) == [
        "mart_probe: forbidden column leader_staff_id"
    ]


def test_a_model_without_exact_columns_or_boundary_test_fails(
    boundary: Boundary,
) -> None:
    declared = {
        "mart_probe": model_columns(
            _entry(exact=False, boundary_test=False, columns=("zone_id",))
        )
    }
    assert model_problems(["mart_probe"], declared, boundary) == [
        "mart_probe: column_types test without exact: true",
        "mart_probe: no gold_boundary test",
    ]


def test_a_key_column_without_the_value_test_fails(boundary: Boundary) -> None:
    entry = _entry(columns=("finding_id", "business_key"))
    declared = {"mart_probe": model_columns(entry)}
    assert model_problems(["mart_probe"], declared, boundary) == [
        "mart_probe: key column business_key without gold_boundary_keys"
    ]
    entry["columns"] = [{"name": "business_key", "data_tests": ["gold_boundary_keys"]}]
    declared = {"mart_probe": model_columns(entry)}
    assert model_problems(["mart_probe"], declared, boundary) == []


def test_a_model_without_schema_entry_or_columns_fails(boundary: Boundary) -> None:
    declared = {"mart_bare": ModelColumns("mart_bare", (), False, True)}
    assert model_problems(["mart_bare", "mart_missing"], declared, boundary) == [
        "mart_bare: no column_types test with expected columns",
        "mart_missing: no schema.yml entry",
    ]


def test_models_are_discovered_by_folder(tmp_path: Path) -> None:
    for folder, name in (
        ("bioguardia_operations", "mart_new"),
        ("marketplace_operations", "mart_other"),
    ):
        (tmp_path / folder).mkdir()
        (tmp_path / folder / f"{name}.sql").write_text("select 1", encoding="utf-8")
    (tmp_path / "bioguardia_operations" / "schema.yml").write_text(
        yaml.safe_dump({"version": 2, "models": [_entry(columns=("zone_id",))]}),
        encoding="utf-8",
    )
    assert set(bioguardia_models(tmp_path)) == {"mart_new"}
    assert set(declared_models(tmp_path)) == {"mart_probe"}


@pytest.mark.parametrize(
    "variables",
    [
        {},
        {"bioguardia_gold_boundary": {"names": [], "patterns": []}},
        {"bioguardia_gold_boundary": {"names": ["cpf"], "patterns": ["("]}},
    ],
)
def test_a_malformed_boundary_var_is_refused(variables: dict) -> None:
    with pytest.raises(BoundaryError):
        boundary_from_vars(variables)

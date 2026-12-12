"""The BioGuardia Gold boundary (ODP-103): columns Gold never selects.

``docs/BIOGUARDIA.md``: Gold holds aggregates only and never selects direct
identifiers, free text, reporter coordinates, individual tracks, exact
sensitive-species coordinates, camera-trap images with people or
``human_voice`` detections. The forbidden column names and patterns live in
one place, the dbt var ``bioguardia_gold_boundary`` in ``dbt/dbt_project.yml``:

- the live dbt test ``gold_boundary`` reads it and checks the columns each
  BioGuardia Gold table really has (``information_schema``);
- this module reads it for the CI test, which checks the columns each model
  declares, and that the var names every ``classification: pii`` field of the
  BioGuardia contracts. ODP-140 reuses :func:`violations` for semantic models.

Row-level rules (``human_voice`` and ``is_human`` rows) are not column names;
the dbt unit tests of the models that read those tables plant such rows.
"""

from __future__ import annotations

import re
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml

BOUNDARY_VAR = "bioguardia_gold_boundary"
# Every folder ``dbt/models/<prefix>*`` holds BioGuardia Gold models, and each
# one builds into the Iceberg schema of the same name (ODP-141 grants these).
MODEL_DIR_PREFIX = "bioguardia_"
BIOGUARDIA_SOURCES = frozenset({"bioguardia_ops", "bioguardia_finance"})
# The generic tests every BioGuardia Gold model carries.
EXACT_COLUMNS_TEST = "column_types"
BOUNDARY_TEST = "gold_boundary"
# A key column holds a source key as JSON (the staged quarantine
# ``business_key``); its values must name no forbidden field either. The live
# test ``gold_boundary_keys`` fails on a value with a forbidden JSON key.
KEY_COLUMNS = frozenset({"business_key"})
KEY_TEST = "gold_boundary_keys"


class BoundaryError(ValueError):
    """The boundary var is missing or malformed."""


@dataclass(frozen=True, slots=True)
class Boundary:
    """Forbidden column names (exact, lower case) and regex patterns."""

    names: frozenset[str]
    patterns: tuple[str, ...]

    def forbids(self, column: str) -> bool:
        name = column.lower()
        return name in self.names or any(re.search(p, name) for p in self.patterns)


def boundary_from_vars(variables: Mapping[str, Any]) -> Boundary:
    """The boundary from the ``vars`` mapping of ``dbt_project.yml``."""
    raw = variables.get(BOUNDARY_VAR)
    if not isinstance(raw, Mapping):
        msg = f"dbt var {BOUNDARY_VAR} is missing"
        raise BoundaryError(msg)
    names = raw.get("names")
    patterns = raw.get("patterns")
    if not isinstance(names, list) or not names or not isinstance(patterns, list):
        msg = f"dbt var {BOUNDARY_VAR} needs a non-empty names list and a patterns list"
        raise BoundaryError(msg)
    for pattern in patterns:
        try:
            re.compile(str(pattern))
        except re.error as exc:
            msg = f"dbt var {BOUNDARY_VAR}: pattern {pattern!r} does not compile"
            raise BoundaryError(msg) from exc
    return Boundary(
        names=frozenset(str(n).lower() for n in names),
        patterns=tuple(str(p) for p in patterns),
    )


def load_boundary(dbt_dir: Path) -> Boundary:
    """The boundary declared in ``<dbt_dir>/dbt_project.yml``."""
    project = yaml.safe_load((dbt_dir / "dbt_project.yml").read_text(encoding="utf-8"))
    return boundary_from_vars(project.get("vars") or {})


def violations(columns: Iterable[str], boundary: Boundary) -> list[str]:
    """The columns the boundary forbids, in input order."""
    return [column for column in columns if boundary.forbids(column)]


def missing_pii_fields(pii_fields: Iterable[str], boundary: Boundary) -> list[str]:
    """Contract ``pii`` field names the boundary would let through, sorted."""
    return sorted({f for f in pii_fields if not boundary.forbids(f)})


def bioguardia_pii_fields(contracts: Iterable[Any]) -> frozenset[str]:
    """Names of every ``classification: pii`` field of the BioGuardia contracts."""
    return frozenset(
        field.name
        for contract in contracts
        if contract.source_id in BIOGUARDIA_SOURCES
        for field in contract.fields
        if field.classification == "pii"
    )


@dataclass(frozen=True, slots=True)
class ModelColumns:
    """One BioGuardia Gold model as its ``schema.yml`` declares it."""

    name: str
    declared: tuple[str, ...]
    exact: bool
    boundary_tested: bool
    keys_tested: frozenset[str] = frozenset()


def _test_name(test: object) -> str | None:
    if isinstance(test, str):
        return test
    if isinstance(test, Mapping) and len(test) == 1:
        return str(next(iter(test)))
    return None


def _test_arguments(test: object) -> Mapping[str, Any]:
    if not isinstance(test, Mapping) or len(test) != 1:
        return {}
    body = next(iter(test.values())) or {}
    if not isinstance(body, Mapping):
        return {}
    arguments = body.get("arguments", body)
    return arguments if isinstance(arguments, Mapping) else {}


def model_columns(entry: Mapping[str, Any]) -> ModelColumns:
    """Read one model entry of a ``schema.yml``."""
    tests = list(entry.get("data_tests") or ())
    declared: tuple[str, ...] = ()
    exact = False
    for test in tests:
        if _test_name(test) == EXACT_COLUMNS_TEST:
            arguments = _test_arguments(test)
            declared = tuple(str(c) for c in (arguments.get("expected") or {}))
            exact = arguments.get("exact") is True
    boundary_tested = any(_test_name(t) == BOUNDARY_TEST for t in tests)
    keys_tested = frozenset(
        str(column.get("name"))
        for column in entry.get("columns") or ()
        if isinstance(column, Mapping)
        and any(_test_name(t) == KEY_TEST for t in column.get("data_tests") or ())
    )
    return ModelColumns(
        str(entry.get("name")), declared, exact, boundary_tested, keys_tested
    )


def bioguardia_models(models_dir: Path) -> dict[str, Path]:
    """Every model SQL file under ``models_dir/bioguardia_*/``, by name."""
    return {
        path.stem: path
        for folder in sorted(models_dir.glob(f"{MODEL_DIR_PREFIX}*"))
        if folder.is_dir()
        for path in sorted(folder.rglob("*.sql"))
    }


def declared_models(models_dir: Path) -> dict[str, ModelColumns]:
    """Model entries of every ``schema.yml`` under ``models_dir/bioguardia_*/``."""
    found: dict[str, ModelColumns] = {}
    for folder in sorted(models_dir.glob(f"{MODEL_DIR_PREFIX}*")):
        for path in sorted(folder.rglob("*.yml")):
            document = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
            for entry in document.get("models") or ():
                model = model_columns(entry)
                found[model.name] = model
    return found


def model_problems(
    names: Iterable[str],
    declared: Mapping[str, ModelColumns],
    boundary: Boundary,
) -> list[str]:
    """Every boundary problem of the named models, one line each, sorted.

    A model must declare its columns in a ``column_types`` test with
    ``exact: true`` (so the live test fails on an undeclared column), carry the
    ``gold_boundary`` test, declare no forbidden column, and carry the
    ``gold_boundary_keys`` test on each key column (``business_key``).
    """
    problems: list[str] = []
    for name in sorted(names):
        model = declared.get(name)
        if model is None:
            problems.append(f"{name}: no schema.yml entry")
            continue
        if not model.declared:
            problems.append(
                f"{name}: no {EXACT_COLUMNS_TEST} test with expected columns"
            )
        elif not model.exact:
            problems.append(f"{name}: {EXACT_COLUMNS_TEST} test without exact: true")
        if not model.boundary_tested:
            problems.append(f"{name}: no {BOUNDARY_TEST} test")
        problems.extend(
            f"{name}: key column {column} without {KEY_TEST}"
            for column in sorted(KEY_COLUMNS.intersection(model.declared))
            if column not in model.keys_tested
        )
        problems.extend(
            f"{name}: forbidden column {column}"
            for column in violations(model.declared, boundary)
        )
    return problems

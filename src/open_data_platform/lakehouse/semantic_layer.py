"""Static checks of the BioGuardia semantic layer (ODP-140).

The dbt ``semantic_models`` and ``metrics`` of BioGuardia Gold live in a
``semantic.yml`` next to the marts they describe (``dbt/models/bioguardia_*/``).
``governed-metrics-mcp`` reads them from the published ``semantic_manifest.json``
(ODP-139), so a metric is a published number and a dimension is a column the
reader can group by. This module reads those files without dbt and lists every
problem:

- every column a semantic model or metric touches (entity, dimension and
  measure ``expr`` or name, metric filters) is a declared column of its model
  and is not forbidden by the Gold boundary (:mod:`gold_boundary`);
- an ``expr`` or filter is read fail-closed: each identifier must be a declared
  column or a known SQL word, so a column hidden in an expression is not missed;
- each metric has a description and ``config.meta.grain``; each semantic model
  has a description; references between measures, metrics, dimensions and
  entities resolve;
- every BioGuardia Gold mart outside the excluded folders has a semantic model.

The live half (values against the marts) is
``tests/integration/lakehouse/test_bioguardia_metrics_live.py``.
"""

from __future__ import annotations

import re
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import yaml

from open_data_platform.lakehouse.gold_boundary import (
    MODEL_DIR_PREFIX,
    Boundary,
    ModelColumns,
    violations,
)

SEMANTIC_FILE = "semantic.yml"
# Metric types whose every column reference this module reads.
CHECKED_METRIC_TYPES = frozenset({"simple", "ratio"})
MART_PREFIX = "mart_bioguardia_"
# Control tables, not metric marts: ODP-101 adds its own semantic models if
# its marts need any.
EXCLUDED_DIRS = frozenset({"bioguardia_reconciliation"})
# The record of loaded days that readers use, written last in a Gold build, and
# the calendar it copies, which the marts read while the build runs (ODP-201).
LOADED_DAYS = "mart_bioguardia_export_days"
LOADED_DAYS_CALENDAR = "gold_bioguardia_export_days"
# Words an ``expr`` or a filter may hold besides column names. Anything else
# is an identifier and must be a declared column of the model.
SQL_WORDS = frozenset(
    {
        "and",
        "as",
        "bigint",
        "case",
        "cast",
        "decimal",
        "double",
        "else",
        "end",
        "false",
        "in",
        "integer",
        "is",
        "not",
        "null",
        "or",
        "then",
        "true",
        "when",
    }
)
_REF = re.compile(r"^\s*ref\(\s*['\"]([A-Za-z0-9_]+)['\"]\s*\)\s*$")
_STRING = re.compile(r"'(?:[^']|'')*'")
_IDENTIFIER = re.compile(r"\b[A-Za-z_][A-Za-z0-9_]*\b")
_JINJA = re.compile(r"\{\{(.*?)\}\}", re.DOTALL)
_JINJA_COMMENT = re.compile(r"\{#.*?#\}", re.DOTALL)
_JINJA_BLOCK = re.compile(r"\{\{.*?\}\}|\{%.*?%\}", re.DOTALL)
_JINJA_REF = re.compile(r"\bref\(\s*['\"]([A-Za-z0-9_]+)['\"]\s*\)")
_JINJA_CALL = re.compile(
    r"^\s*(Dimension|TimeDimension|Entity)\(\s*'([A-Za-z0-9_]+)'"
    r"(?:\s*,\s*'[a-z]+'\s*)?\s*\)\s*$"
)


class SemanticLayerError(ValueError):
    """A ``semantic.yml`` that cannot be read at all."""


@dataclass(frozen=True, slots=True)
class SemanticModel:
    """One ``semantic_models`` entry, with the columns each part reads."""

    name: str
    model: str
    description: str
    primary_entity: str | None
    entities: Mapping[str, str]  # entity name -> type
    dimensions: Mapping[str, str]  # dimension name -> type
    time_granularity: Mapping[str, str]  # time dimension name -> granularity
    measures: frozenset[str]
    agg_time_dimension: str | None
    # (where, expression) pairs: every expression the model selects.
    expressions: tuple[tuple[str, str], ...]
    problems: tuple[str, ...] = ()

    def entity_names(self) -> frozenset[str]:
        names = set(self.entities)
        if self.primary_entity:
            names.add(self.primary_entity)
        return frozenset(names)

    def primary_entities(self) -> frozenset[str]:
        names = {
            n for n, t in self.entities.items() if t in {"primary", "unique", "natural"}
        }
        if self.primary_entity:
            names.add(self.primary_entity)
        return frozenset(names)


@dataclass(frozen=True, slots=True)
class Metric:
    """One ``metrics`` entry."""

    name: str
    type: str
    description: str
    grain: str
    measures: tuple[str, ...]
    metrics: tuple[str, ...]
    filters: tuple[str, ...]


@dataclass(slots=True)
class SemanticLayer:
    """Every semantic model and metric under the BioGuardia Gold folders."""

    semantic_models: dict[str, SemanticModel] = field(default_factory=dict)
    metrics: dict[str, Metric] = field(default_factory=dict)
    problems: list[str] = field(default_factory=list)


def _text(value: object) -> str:
    return value.strip() if isinstance(value, str) else ""


def _expression(entry: Mapping[str, Any]) -> str:
    expr = entry.get("expr")
    if expr is None:
        return str(entry.get("name") or "")
    return str(expr)


def identifiers(expression: str) -> list[str]:
    """Identifiers of an ``expr`` or a filter that are not SQL words.

    String literals and numbers are dropped; what is left must name columns.
    """
    bare = _STRING.sub(" ", expression)
    return [
        word.lower()
        for word in _IDENTIFIER.findall(bare)
        if word.lower() not in SQL_WORDS
    ]


def filter_references(text: str) -> tuple[list[tuple[str, str]], list[str]]:
    """``(kind, reference)`` pairs of a metric filter, plus its problems.

    ``{{ Dimension('zone__reserve_id') }}`` gives ``("Dimension",
    "zone__reserve_id")``. Outside the Jinja calls only SQL words, literals and
    numbers may appear.
    """
    references: list[tuple[str, str]] = []
    problems: list[str] = []
    for body in _JINJA.findall(text):
        match = _JINJA_CALL.match(body)
        if match is None:
            problems.append(f"unreadable filter call {{{{{body.strip()}}}}}")
            continue
        references.append((match.group(1), match.group(2)))
    outside = identifiers(_JINJA.sub(" ", text))
    problems.extend(f"filter word {word} outside a Dimension call" for word in outside)
    return references, problems


def _semantic_model(entry: Mapping[str, Any]) -> SemanticModel:
    name = str(entry.get("name") or "")
    problems: list[str] = []
    match = _REF.match(str(entry.get("model") or ""))
    model = match.group(1) if match else ""
    if not model:
        problems.append(f"semantic model {name}: model is not a ref('...')")
    expressions: list[tuple[str, str]] = []
    entities: dict[str, str] = {}
    for item in entry.get("entities") or ():
        entities[str(item.get("name"))] = str(item.get("type"))
        expressions.append((f"entity {item.get('name')}", _expression(item)))
    dimensions: dict[str, str] = {}
    grains: dict[str, str] = {}
    for item in entry.get("dimensions") or ():
        dim = str(item.get("name"))
        dimensions[dim] = str(item.get("type"))
        expressions.append((f"dimension {dim}", _expression(item)))
        if item.get("type") == "time":
            grain = (item.get("type_params") or {}).get("time_granularity")
            if not grain:
                problems.append(
                    f"semantic model {name}: time dimension {dim} "
                    "without time_granularity"
                )
            else:
                grains[dim] = str(grain)
    measures: set[str] = set()
    defaults = entry.get("defaults") or {}
    agg_time = defaults.get("agg_time_dimension")
    for item in entry.get("measures") or ():
        measure = str(item.get("name"))
        measures.add(measure)
        expressions.append((f"measure {measure}", _expression(item)))
        own_time = item.get("agg_time_dimension") or agg_time
        if own_time not in grains:
            problems.append(
                f"semantic model {name}: measure {measure} has no time dimension"
            )
        non_additive = item.get("non_additive_dimension")
        if non_additive:
            if non_additive.get("name") not in grains:
                problems.append(
                    f"semantic model {name}: measure {measure} non_additive_dimension "
                    "is not a time dimension"
                )
            for group in non_additive.get("window_groupings") or ():
                if group not in entities:
                    problems.append(
                        f"semantic model {name}: measure {measure} window grouping "
                        f"{group} is not an entity"
                    )
    if agg_time is not None and agg_time not in grains:
        problems.append(
            f"semantic model {name}: agg_time_dimension {agg_time} "
            "is not a time dimension"
        )
    return SemanticModel(
        name=name,
        model=model,
        description=_text(entry.get("description")),
        primary_entity=entry.get("primary_entity"),
        entities=entities,
        dimensions=dimensions,
        time_granularity=grains,
        measures=frozenset(measures),
        agg_time_dimension=agg_time,
        expressions=tuple(expressions),
        problems=tuple(problems),
    )


def _input_names(value: object) -> tuple[str, list[str]]:
    """A measure or metric input: a name, or a mapping with name and filter."""
    if isinstance(value, Mapping):
        filters = [str(value["filter"])] if value.get("filter") else []
        return str(value.get("name") or ""), filters
    return str(value or ""), []


def _metric(entry: Mapping[str, Any]) -> Metric:
    params = entry.get("type_params") or {}
    measures: list[str] = []
    metrics: list[str] = []
    filters: list[str] = [str(entry["filter"])] if entry.get("filter") else []
    if "measure" in params:
        name, extra = _input_names(params["measure"])
        measures.append(name)
        filters.extend(extra)
    for key in ("numerator", "denominator"):
        if key in params:
            name, extra = _input_names(params[key])
            metrics.append(name)
            filters.extend(extra)
    for item in params.get("metrics") or ():
        name, extra = _input_names(item)
        metrics.append(name)
        filters.extend(extra)
    meta = ((entry.get("config") or {}).get("meta")) or {}
    return Metric(
        name=str(entry.get("name") or ""),
        type=str(entry.get("type") or ""),
        description=_text(entry.get("description")),
        grain=_text(meta.get("grain")),
        measures=tuple(measures),
        metrics=tuple(metrics),
        filters=tuple(filters),
    )


def parse_documents(documents: Iterable[Mapping[str, Any]]) -> SemanticLayer:
    """The semantic layer of already-loaded ``semantic.yml`` documents."""
    layer = SemanticLayer()
    for document in documents:
        for entry in document.get("semantic_models") or ():
            model = _semantic_model(entry)
            if model.name in layer.semantic_models:
                layer.problems.append(f"semantic model {model.name} defined twice")
            layer.semantic_models[model.name] = model
        for entry in document.get("metrics") or ():
            metric = _metric(entry)
            if metric.name in layer.metrics:
                layer.problems.append(f"metric {metric.name} defined twice")
            layer.metrics[metric.name] = metric
    return layer


def semantic_files(models_dir: Path) -> list[Path]:
    """Every ``semantic.yml`` under ``models_dir/bioguardia_*/``."""
    return [
        path
        for folder in sorted(models_dir.glob(f"{MODEL_DIR_PREFIX}*"))
        if folder.is_dir()
        for path in sorted(folder.rglob(SEMANTIC_FILE))
    ]


def load_layer(models_dir: Path) -> SemanticLayer:
    """The semantic layer declared under ``models_dir``."""
    documents = []
    for path in semantic_files(models_dir):
        document = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
        if not isinstance(document, Mapping):
            msg = f"{path.name} in {path.parent.name} is not a mapping"
            raise SemanticLayerError(msg)
        documents.append(document)
    return parse_documents(documents)


def metric_marts(models_dir: Path) -> set[str]:
    """``mart_bioguardia_*`` models that must have a semantic model."""
    return {
        path.stem
        for folder in sorted(models_dir.glob(f"{MODEL_DIR_PREFIX}*"))
        if folder.is_dir() and folder.name not in EXCLUDED_DIRS
        for path in folder.rglob(f"{MART_PREFIX}*.sql")
    }


def _resolve_dimension(
    reference: str, layer: SemanticLayer
) -> tuple[SemanticModel, str] | None:
    """The semantic model and dimension that ``entity__dimension`` names."""
    entity, _, dimension = reference.rpartition("__")
    if not entity:
        return None
    for model in layer.semantic_models.values():
        if entity in model.primary_entities() and dimension in model.dimensions:
            return model, dimension
    return None


def _model_problems(
    model: SemanticModel,
    declared: Mapping[str, ModelColumns],
    boundary: Boundary,
) -> list[str]:
    problems = list(model.problems)
    where = f"semantic model {model.name}"
    if not model.description:
        problems.append(f"{where}: no description")
    columns = declared.get(model.model)
    if columns is None:
        problems.append(
            f"{where}: {model.model or 'its model'} is not a BioGuardia Gold model"
        )
        return problems
    known = {c.lower() for c in columns.declared}
    for part, expression in model.expressions:
        words = identifiers(expression)
        if not words and not expression.strip():
            problems.append(f"{where}: {part} has no expression")
        problems.extend(
            f"{where}: {part} uses forbidden column {word}"
            for word in violations(words, boundary)
        )
        problems.extend(
            f"{where}: {part} uses {word}, not a declared column of {model.model}"
            for word in words
            if word not in known and not boundary.forbids(word)
        )
    return problems


def _metric_problems(
    metric: Metric, layer: SemanticLayer, boundary: Boundary
) -> list[str]:
    where = f"metric {metric.name}"
    problems: list[str] = []
    if metric.type not in CHECKED_METRIC_TYPES:
        # A derived, cumulative or conversion metric carries an expr, a window
        # or an offset this module does not read yet: refuse it, do not skip.
        problems.append(f"{where}: type {metric.type or 'missing'} is not checked here")
    if not metric.description:
        problems.append(f"{where}: no description")
    if not metric.grain:
        problems.append(f"{where}: no config.meta.grain")
    measures = {m for model in layer.semantic_models.values() for m in model.measures}
    problems.extend(
        f"{where}: measure {name} is not defined"
        for name in metric.measures
        if name not in measures
    )
    problems.extend(
        f"{where}: input metric {name} is not defined"
        for name in metric.metrics
        if name not in layer.metrics
    )
    if not metric.measures and not metric.metrics:
        problems.append(f"{where}: no measure or input metric")
    for text in metric.filters:
        references, filter_problems = filter_references(text)
        problems.extend(f"{where}: {p}" for p in filter_problems)
        for kind, reference in references:
            if kind == "Entity":
                problems.append(
                    f"{where}: filter on entity {reference}; filter on a dimension"
                )
                continue
            found = _resolve_dimension(reference, layer)
            if found is None:
                problems.append(
                    f"{where}: filter dimension {reference} does not resolve"
                )
                continue
            model, dimension = found
            expression = dict(model.expressions).get(
                f"dimension {dimension}", dimension
            )
            problems.extend(
                f"{where}: filter uses forbidden column {word}"
                for word in violations(identifiers(expression), boundary)
            )
    return problems


def model_refs(sql: str) -> set[str]:
    """Models a dbt model depends on: every ``ref('...')`` in a Jinja block.

    dbt renders Jinja inside a ``--`` line (that is how ``-- depends_on:``
    works) but not inside a ``{# #}`` comment.
    """
    blocks = _JINJA_BLOCK.findall(_JINJA_COMMENT.sub(" ", sql))
    return {name for block in blocks for name in _JINJA_REF.findall(block)}


def loaded_days_problems(layer: SemanticLayer, refs: Iterable[str]) -> list[str]:
    """Problems of the loaded-days record's dependencies, one line each (ODP-201).

    ``refs`` are the models :data:`LOADED_DAYS` depends on. dbt writes the
    record after them and skips it when one fails, so they must be exactly the
    models behind the semantic models (a dimension's attributes are part of an
    answer too) and the calendar the record copies.
    """
    refs = set(refs)
    behind = {model.model for model in layer.semantic_models.values()} - {LOADED_DAYS}
    problems = [
        f"{model}: behind a metric, but {LOADED_DAYS} does not wait for it"
        for model in behind - refs
    ]
    problems.extend(
        f"{model}: {LOADED_DAYS} waits for it, but no metric reads it"
        for model in refs - behind - {LOADED_DAYS_CALENDAR}
    )
    if LOADED_DAYS_CALENDAR not in refs:
        problems.append(f"{LOADED_DAYS} does not read {LOADED_DAYS_CALENDAR}")
    return sorted(problems)


def layer_problems(
    layer: SemanticLayer,
    declared: Mapping[str, ModelColumns],
    boundary: Boundary,
    marts: Iterable[str],
) -> list[str]:
    """Every problem of the semantic layer, one line each, sorted."""
    problems = list(layer.problems)
    for model in layer.semantic_models.values():
        problems.extend(_model_problems(model, declared, boundary))
    for metric in layer.metrics.values():
        problems.extend(_metric_problems(metric, layer, boundary))
    covered = {model.model for model in layer.semantic_models.values()}
    problems.extend(
        f"{mart}: no semantic model" for mart in sorted(set(marts) - covered)
    )
    return sorted(problems)

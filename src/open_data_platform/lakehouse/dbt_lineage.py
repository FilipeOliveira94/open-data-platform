"""The tables a dbt call read and wrote, from the files it left (ODP-57).

The official dbt integration says how each model ended and names its tables. It
is given a copy of dbt's files with ids, names, states and times only, so SQL,
descriptions, tags, settings and error texts have no way in.

Two things differ from what it would say alone. An ephemeral model is no table in
Trino, so its reader has the tables behind it as inputs. A failed model keeps the
table it was to write.
"""

from __future__ import annotations

import json
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any

from open_data_platform.lakehouse.child_failure import dbt_error
from open_data_platform.lineage import Dataset, say

# Bookkeeping of the Silver writes: in no event (Filipe, 2026-12-28).
_AUDIT = "silver_audit"
_FAILED = frozenset({"error", "fail", "runtime error", "partial success"})


@dataclass(frozen=True, slots=True)
class ModelRun:
    """One model that dbt ran. ``error_type`` is empty when it was built."""

    schema: str
    name: str
    began: datetime
    ended: datetime
    inputs: tuple[Dataset, ...]
    outputs: tuple[Dataset, ...]
    error_type: str = ""


@dataclass(frozen=True, slots=True)
class DbtTables:
    """What one dbt call did. ``tested`` are the tables of its failed tests."""

    models: tuple[ModelRun, ...] = ()
    tested: tuple[Dataset, ...] = ()


def read_dbt(target: Path, host: str, port: str) -> DbtTables:
    """From ``target``; nothing when dbt ended before it wrote its results."""
    try:
        text = (target / "run_results.json").read_text(encoding="utf-8")
    except FileNotFoundError:
        return DbtTables()
    results = {str(item["unique_id"]): item for item in json.loads(text)["results"]}
    loaded = json.loads((target / "manifest.json").read_text(encoding="utf-8"))
    project = _Project(loaded)
    tested = [
        table
        for node, item in results.items()
        # A unit test reads made-up rows, not the table of its model.
        if node.startswith("test.") and item["status"] in _FAILED
        for table in project.parents(node)
    ]
    namespace = f"trino://{host}:{port}"
    return DbtTables(
        _models(project, results, host, port),
        tuple(Dataset(namespace, project.name(node)) for node in _once(tested)),
    )


def _once(items: Iterable[str]) -> list[str]:
    return list(dict.fromkeys(items))


class _Project:
    """The names of dbt's manifest, and which table reads which."""

    def __init__(self, manifest: Mapping[str, Any]) -> None:
        self.version = manifest["metadata"]["dbt_schema_version"]
        self._parents = manifest["parent_map"]
        nodes = manifest["nodes"].items()
        self._ephemeral = {
            node
            for node, item in nodes
            if item.get("config", {}).get("materialized") == "ephemeral"
        }
        self.models = {
            node: _named(node, item, item["alias"])
            for node, item in nodes
            if node.startswith("model.") and node not in self._ephemeral
        }
        self.sources = {
            node: _named(node, item, item.get("identifier") or item["name"])
            for node, item in manifest["sources"].items()
        }
        self._tables = self.models | self.sources

    def parents(self, node: str) -> list[str]:
        """The tables ``node`` reads, through any ephemeral model."""
        found: list[str] = []
        waiting = list(self._parents.get(node, ()))
        while waiting:
            parent = waiting.pop(0)
            if parent in self._ephemeral:
                waiting += self._parents.get(parent, ())
            elif self._tables[parent]["schema"] != _AUDIT:
                found.append(parent)
        return _once(found)

    def name(self, node: str) -> str:
        item = self._tables[node]
        return f"{item['database']}.{item['schema']}.{item['alias']}"


def _named(node: str, item: Mapping[str, Any], table: str) -> dict[str, Any]:
    """All that the integration gets to see of a model or source."""
    where = {"database": item["database"], "schema": item["schema"]}
    return {**where, "unique_id": node, "name": table, "alias": table, "columns": {}}


def _models(
    project: _Project, results: Mapping[str, Mapping[str, Any]], host: str, port: str
) -> tuple[ModelRun, ...]:
    from openlineage.common.provider.dbt.processor import DbtArtifactProcessor

    ran = {
        node: item
        for node, item in results.items()
        if node in project.models and item["status"] != "skipped"
    }

    class Files(DbtArtifactProcessor):
        def get_dbt_metadata(self) -> tuple[dict, dict, dict, None]:
            manifest = {
                "metadata": {"dbt_schema_version": project.version},
                "nodes": project.models,
                "sources": project.sources,
                "parent_map": {node: project.parents(node) for node in ran},
            }
            states = [
                {
                    "unique_id": node,
                    "status": "error" if item["status"] in _FAILED else item["status"],
                    "timing": [
                        {
                            key: part[key]
                            for key in ("name", "started_at", "completed_at")
                        }
                        for part in item.get("timing") or ()
                    ],
                }
                for node, item in ran.items()
            ]
            run = {"metadata": {}, "args": {"which": "run"}, "results": states}
            return manifest, run, {"type": "trino", "host": host, "port": port}, None

        def dbt_run_run_facet(self) -> dict:
            return {}

    # ``skip_errors``: a status that it does not know loses that model only.
    events = Files(producer="", job_namespace="", skip_errors=True).parse()
    starts = {event.run.runId: event for event in events.starts}
    found = []
    for end in (*events.completes, *events.fails):
        # Only the START of a failed model has its output.
        start = starts[end.run.runId]
        item = ran[start.job.facets["dbt_node"].unique_id]
        failed = item["status"] in _FAILED
        [output] = start.outputs
        _, schema, name = output.name.split(".")
        found.append(
            ModelRun(
                schema,
                name,
                datetime.fromisoformat(start.eventTime),
                datetime.fromisoformat(end.eventTime),
                tuple(Dataset(i.namespace, i.name) for i in start.inputs),
                (Dataset(output.namespace, output.name),),
                dbt_error(str(item.get("message") or ""))[0] if failed else "",
            )
        )
    if missing := len(ran) - len(found):
        say(f"{missing} of {len(ran)} dbt models have no events: unknown status")
    return tuple(found)

"""Render the dbt macros without dbt, for tests of the SQL they build.

Every macro of ``dbt/macros`` is its own template, so each call between macros
goes through a wrapper that gives ``return`` dbt's meaning: it ends the macro
and hands back the value itself. A test sets what dbt would supply (``var``,
``this``, ``run_query`` and so on) in ``Dbt(...)``.
"""

from __future__ import annotations

import datetime
import re
from collections.abc import Callable
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

# jinja2 ships with the airflow group (dbt renders the same macros on Trino).
jinja2 = pytest.importorskip("jinja2", reason="uv group 'airflow' is not installed")

MACROS = Path(__file__).resolve().parents[3] / "dbt" / "macros"
_MACRO = re.compile(r"\{%-? macro (\w+)\(.*?\{%-? endmacro -?%\}", re.DOTALL)
_COMMENT = re.compile(r"\{#.*?#\}", re.DOTALL)


class CompilerError(Exception):
    """``exceptions.raise_compiler_error``."""


class _Return(Exception):
    def __init__(self, value: object) -> None:
        super().__init__()
        self.value = value


class Relation:
    def __init__(self, schema: str, identifier: str) -> None:
        self.database, self.schema, self.identifier = "iceberg", schema, identifier

    def __str__(self) -> str:
        return f'"{self.database}"."{self.schema}"."{self.identifier}"'


def _return(value: object) -> None:
    raise _Return(value)


def _raise(message: str) -> None:
    raise CompilerError(message)


class Dbt:
    """The macros with a fake dbt around them; ``queries`` keeps each query."""

    def __init__(
        self,
        *,
        answer: Callable[[str], list[tuple]] = lambda _query: [],
        incremental: bool = True,
        dbt_vars: dict[str, object] | None = None,
        **context: Any,
    ) -> None:
        self.queries: list[str] = []
        self.logs: list[str] = []
        given = dbt_vars or {}

        def run_query(query: object) -> SimpleNamespace:
            self.queries.append(str(query))
            return SimpleNamespace(rows=answer(str(query)))

        def log(message: object, info: bool = False) -> str:
            del info
            self.logs.append(str(message))
            return ""

        self._env = jinja2.Environment(
            undefined=jinja2.StrictUndefined, extensions=["jinja2.ext.do"]
        )
        self._env.globals.update(
            {
                "execute": True,
                "return": _return,
                "config": lambda **_config: "",
                "modules": SimpleNamespace(re=re, datetime=datetime),
                "exceptions": SimpleNamespace(raise_compiler_error=_raise),
                "adapter": SimpleNamespace(quote=lambda name: f'"{name}"'),
                "var": lambda name, default=None: given.get(name, default),
                "source": lambda source, table: Relation(
                    "silver" if source.startswith("silver") else source, table
                ),
                "ref": lambda model: Relation("gold", model),
                "is_incremental": lambda: incremental,
                "run_query": run_query,
                "log": log,
                "this": Relation("gold", "mart"),
                "graph": SimpleNamespace(nodes={}),
            }
        )
        for path in sorted(MACROS.glob("*.sql")):
            for found in _MACRO.finditer(
                _COMMENT.sub("", path.read_text(encoding="utf-8"))
            ):
                self._env.globals[found[1]] = self._wrap(found[1], found[0])
        self._env.globals.update(context)

    def _wrap(self, name: str, text: str) -> Callable[..., object]:
        # dbt's own prefix: Jinja exports no name that starts with an underscore.
        exported = f"dbt_macro__{name}"
        template = self._env.from_string(text.replace(name, exported, 1))

        def call(*args: object, **kwargs: object) -> object:
            try:
                return getattr(template.make_module(), exported)(*args, **kwargs)
            except _Return as returned:
                return returned.value

        return call

    def compile(self, sql: str) -> str:
        """A model file or a singular test, rendered with these macros."""
        return self._env.from_string(sql).render()

    def __getattr__(self, name: str) -> Any:
        return self._env.globals[name]


def node(name: str = "mart", **meta: object) -> dict[str, Any]:
    """A model as dbt gives it to macros (``model``, ``graph.nodes``)."""
    return {
        "resource_type": "model",
        "name": name,
        "database": "iceberg",
        "schema": "gold",
        "alias": name,
        "config": {"meta": meta},
    }

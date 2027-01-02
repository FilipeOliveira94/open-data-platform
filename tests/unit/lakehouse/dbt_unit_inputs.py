"""Compile every dbt unit test without Trino and report the ones dbt rejects (ODP-249).

Run by ``test_dbt_unit_test_inputs.py`` in its own process, because dbt keeps
global state. It uses dbt's own unit-test manifest and compiler, so a missing
``ref`` or ``source`` fails here as it does in ``dbt test``: ephemeral models,
``this`` and macro overrides (``is_incremental`` included) follow dbt's rules.

Arguments: the project directory, a working directory, the result file, then
any number of ``<unit test>:<input>`` pairs. Each pair is compiled once more
with that input removed.
"""

from __future__ import annotations

import json
import sys
from copy import deepcopy
from pathlib import Path

from dbt.adapters.factory import get_adapter
from dbt.cli.main import dbtRunner
from dbt.compilation import Compiler
from dbt.config.runtime import RuntimeConfig
from dbt.flags import get_flags
from dbt.parser.unit_tests import UnitTestManifestLoader


def main(project: str, work: str, result_file: str, *planted: str) -> None:
    parsed = dbtRunner().invoke(
        ["--quiet", "parse", "--project-dir", project, "--profiles-dir", project]
        + ["--target-path", f"{work}/target", "--log-path", f"{work}/logs"]
    )
    if not parsed.success:
        raise SystemExit(f"dbt parse failed: {parsed.exception}")
    manifest = parsed.result
    config = RuntimeConfig.from_args(get_flags())
    get_adapter(config)
    compiler = Compiler(config)

    def error_of(unique_id: str, definition: object) -> str | None:
        loader = UnitTestManifestLoader(manifest, config, {unique_id})
        try:
            loader.parse_unit_test_case(definition)
            unit_manifest = loader.unit_test_manifest
            # The tested model only: the fixtures need the columns of real tables.
            compiler._compile_code(unit_manifest.nodes[unique_id], unit_manifest)
        except Exception as error:  # reported to the caller, by test name
            return " ".join(str(error).split())
        return None

    # dbt asks for unique test names per model only, so the key has both.
    by_name = {
        f"{test.model}.{test.name}": (uid, test)
        for uid, test in manifest.unit_tests.items()
    }
    errors = {name: error_of(uid, test) for name, (uid, test) in by_name.items()}

    planted_errors = {}
    for pair in planted:
        name, removed = pair.split(":", 1)
        uid, test = by_name[name]
        definition = deepcopy(test)
        definition.given = [
            given for given in definition.given if given.input != removed
        ]
        if len(definition.given) == len(test.given):
            raise SystemExit(f"{name} has no input {removed}")
        planted_errors[pair] = error_of(uid, definition)

    Path(result_file).write_text(
        json.dumps(
            {
                "compiled": sorted(errors),
                "errors": {name: error for name, error in errors.items() if error},
                "planted": planted_errors,
            }
        ),
        encoding="utf-8",
    )


if __name__ == "__main__":
    main(*sys.argv[1:])

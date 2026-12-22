"""Run a medallion step with ``--full-rebuild`` on the BioGuardia tables only.

``--full-rebuild`` fails on a source without raw data, so that it never empties
a table. The live check stack holds the BioGuardia drops alone, so this wrapper
gives the ``bronze`` and ``silver`` steps the BioGuardia contracts and runs them
otherwise unchanged. It is read from stdin in the runtime image:

    docker compose ... run --rm -T spark python - <step> --run-label <label> \
        --full-rebuild < scripts/odp_158_bioguardia_rebuild.py
"""

from __future__ import annotations

import sys

from open_data_platform.contracts import load
from open_data_platform.contracts.model import DataContract
from open_data_platform.lakehouse import medallion_build
from open_data_platform.lakehouse.bronze_drops import DROP_SOURCES
from open_data_platform.lakehouse.silver import cli

_contracts = load.load_bronze_contracts
_entries = cli.selected_entries


def bioguardia_contracts() -> tuple[DataContract, ...]:
    return tuple(c for c in _contracts() if c.source_id in DROP_SOURCES)


def bioguardia_entries(**selection: object) -> tuple[tuple, ...]:
    return tuple(e for e in _entries(**selection) if e[0].source_id in DROP_SOURCES)


load.load_bronze_contracts = bioguardia_contracts
cli.selected_entries = bioguardia_entries

sys.exit(medallion_build.main(sys.argv[1:]))

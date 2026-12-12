"""ODP-149 live evidence: Trino statements for the BioGuardia Silver tables.

Prints one tab-separated line per statement: ``kind``, ``table``, SQL.

- ``reference``: the Silver row count the rules give, computed in Trino from
  Bronze alone (executions in force from the ``export_manifest``), next to
  the Silver row count. Independent of the Spark scripts: it shares only
  the contract keys and the rule definitions.
  - append: distinct present keys over the executions in force;
  - snapshot: distinct present keys of the latest execution in force;
  - change: distinct present keys over the executions in force, less those
    whose newest ``updated_at`` is at or before the key's tombstone in force
    (its first date's row), for the tables with tombstones.
- ``keys``: rows and distinct keys of a whole append table (they must match).
- ``fingerprint``: row count and an order-free checksum of every column, to
  compare a table before and after a rebuild.

Every statement returns names and counts or a checksum, never a row value.

    uv run python scripts/odp_149_reference.py
"""

from __future__ import annotations

from open_data_platform.contracts.load import load_contracts
from open_data_platform.contracts.model import DROP_SOURCES
from open_data_platform.lakehouse.bronze import bronze_table_name
from open_data_platform.lakehouse.silver.cli import policy_for
from open_data_platform.lakehouse.silver.common import (
    partition_key_names,
    silver_table_name,
)
from open_data_platform.lakehouse.silver.drops import (
    APPEND,
    CHANGE,
    DELETES_DATASET,
    MANIFEST_DATASET,
    SNAPSHOT,
    UPDATED_AT,
    drop_output_columns,
)

OFFSET = r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d{1,6})?(Z|[+-]\d{2}:\d{2})$"


def _q(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _table(namespace: str, name: str) -> str:
    return f"iceberg.{namespace}.{_q(name)}"


def _in_force(source_id: str) -> str:
    manifest = _table("bronze", bronze_table_name(source_id, MANIFEST_DATASET))
    return (
        "SELECT execution_id FROM (SELECT execution_id, max(v) OVER "
        "(PARTITION BY d) AS top, v FROM (SELECT DISTINCT execution_id, "
        "substr(execution_id, 1, 10) AS d, "
        "CAST(regexp_extract(execution_id, '-v(\\d+)$', 1) AS integer) AS v "
        f"FROM {manifest})) WHERE v = top"
    )


def _instant(column: str) -> str:
    return (
        f"CASE WHEN regexp_like({column}, '{OFFSET}') "
        f"THEN try(from_iso8601_timestamp({column})) END"
    )


def statements() -> list[tuple[str, str, str]]:
    out: list[tuple[str, str, str]] = []
    for contract in load_contracts():
        if contract.source_id not in DROP_SOURCES:
            continue
        policy = policy_for(contract)
        keys = [_q(k) for k in partition_key_names(contract, policy)]
        key_list = ", ".join(keys)
        present = " AND ".join(f"{k} IS NOT NULL" for k in keys)
        name = silver_table_name(contract.source_id, contract.dataset)
        silver = _table("silver", name)
        bronze = _table(
            "bronze", bronze_table_name(contract.source_id, contract.dataset)
        )
        force = _in_force(contract.source_id)
        scoped = f"FROM {bronze} WHERE execution_id IN ({force}) AND {present}"
        pattern = contract.update_pattern
        if pattern == APPEND:
            expected = f"SELECT count(*) FROM (SELECT DISTINCT {key_list} {scoped})"
            out.append(
                (
                    "keys",
                    name,
                    f"SELECT count(*), count(DISTINCT ROW({key_list})) FROM {silver}",
                )
            )
        elif pattern == SNAPSHOT:
            latest = f"SELECT max(execution_id) FROM ({force})"
            expected = (
                f"SELECT count(*) FROM (SELECT DISTINCT {key_list} FROM {bronze} "
                f"WHERE execution_id = ({latest}) AND {present})"
            )
        elif pattern == CHANGE:
            survivors = (
                f"SELECT {key_list}, max({_instant(_q(UPDATED_AT))}) AS u "
                f"{scoped} GROUP BY {key_list}"
            )
            if policy.drop is not None and policy.drop.tombstones:
                deletes = _table(
                    "bronze", bronze_table_name(contract.source_id, DELETES_DATASET)
                )
                # deleted_records is an append table: its first date's row
                # of a key is the tombstone in force.
                tombs = (
                    "SELECT record_id AS k, "
                    f"min_by({_instant(_q('deleted_at'))}, dt) AS d FROM {deletes} "
                    f"WHERE execution_id IN ({force}) "
                    f"AND table_name = '{contract.dataset}' "
                    "AND record_id IS NOT NULL GROUP BY record_id"
                )
                expected = (
                    f"SELECT count(*) FROM ({survivors}) s LEFT JOIN ({tombs}) t "
                    f"ON s.{keys[0]} = t.k WHERE t.k IS NULL OR t.d IS NULL "
                    "OR (s.u IS NOT NULL AND s.u > t.d)"
                )
            else:
                expected = f"SELECT count(*) FROM ({survivors})"
        else:
            msg = f"{name}: unexpected pattern {pattern}"
            raise SystemExit(msg)
        out.append(
            (
                "reference",
                name,
                f"SELECT '{name}', ({expected}), (SELECT count(*) FROM {silver})",
            )
        )
        columns = ", ".join(_q(c.name) for c in drop_output_columns(contract, policy))
        out.append(
            (
                "fingerprint",
                name,
                f"SELECT '{name}', count(*), "
                f"to_hex(checksum(ROW({columns}))) FROM {silver}",
            )
        )
    return out


def main() -> None:
    for kind, name, sql in statements():
        print(f"{kind}\t{name}\t{sql}")


if __name__ == "__main__":
    main()

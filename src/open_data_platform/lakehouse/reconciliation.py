"""Live count checks derived from a run, not from a pinned snapshot.

Bronze checks compare Trino to the row total that the promotion registry
holds for each dataset a refresh wrote (ADR-0024): every registered object's
rows, so the Bronze table equals the sum of what was promoted into it.
Silver checks compare Trino Silver to distinct Bronze keys (or distinct
payload rows) using the same partition list as the Spark writer.
Shape checks compare a column rule to the Silver table itself.

The expected side of every check is ``ok`` or the raw-derived count. Snapshot
sizes such as DummyJSON 194 are not stored here.
"""

from __future__ import annotations

import re
from collections.abc import Mapping, Sequence

from open_data_platform.contracts.model import QUARANTINE_EXCLUDE, DataContract
from open_data_platform.lakehouse.bronze import QUARANTINE_COLUMN, bronze_table_name
from open_data_platform.lakehouse.silver.common import (
    AUDIT_SCHEMA,
    AUDIT_TABLE,
    QUARANTINED_COLUMN,
    DedupPolicy,
    batch_partitions,
    partition_key_names,
    quality_metrics,
    silver_table_name,
)

_SIMPLE_IDENT = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_COUNT_NAME = re.compile(r"^[a-z0-9][a-z0-9_-]*\.[a-z0-9][a-z0-9_-]*$")

CATALOG = "iceberg"


class ReconciliationError(ValueError):
    """A count file or a live check comparison is not usable."""


def format_counts(counts: Sequence[tuple[str, int]]) -> str:
    """Serialize ``source.dataset`` counts as ``name<TAB>count`` lines."""
    lines: list[str] = []
    for name, count in counts:
        _require_count_name(name)
        _require_count(count)
        lines.append(f"{name}\t{count}\n")
    return "".join(lines)


def parse_counts(text: str) -> dict[str, int]:
    """Parse a count file written by :func:`format_counts`."""
    parsed: dict[str, int] = {}
    for line_no, line in enumerate(text.splitlines(), start=1):
        if line.strip() == "":
            continue
        parts = line.split("\t")
        if len(parts) != 2:
            msg = f"line {line_no}: expected name and count"
            raise ReconciliationError(msg)
        name, raw = parts
        _require_count_name(name)
        if not raw.isdecimal():
            msg = f"line {line_no}: count must be a non-negative integer"
            raise ReconciliationError(msg)
        if name in parsed:
            msg = f"line {line_no}: duplicate count for {name}"
            raise ReconciliationError(msg)
        parsed[name] = int(raw)
    return parsed


def require_expected(expected: str, actual: str, *, check: str) -> None:
    """Fail with the check name and both sides when a live value drifts."""
    if actual != expected:
        msg = f"{check}: expected {expected} got {actual}"
        raise ReconciliationError(msg)


def bronze_count_checks(
    counts: Mapping[str, int],
    contracts: Sequence[DataContract],
) -> tuple[tuple[str, str], ...]:
    """Trino ``COUNT(*)`` checks for the datasets a refresh wrote.

    The expected side is the registry row total of each dataset. A refresh
    that wrote no table has an empty count file and no checks.
    """
    expected_names = {
        f"{contract.source_id}.{contract.dataset}": contract for contract in contracts
    }
    extra = sorted(set(counts) - set(expected_names))
    if extra:
        msg = f"count file names unknown datasets: {extra}"
        raise ReconciliationError(msg)
    checks: list[tuple[str, str]] = []
    for name in sorted(counts):
        contract = expected_names[name]
        table = _qualified(
            "bronze",
            bronze_table_name(contract.source_id, contract.dataset),
        )
        sql = f"SELECT COUNT(*) AS row_count FROM {table}"
        checks.append((str(counts[name]), _one_line(sql)))
    return tuple(checks)


def silver_live_checks(
    entries: Sequence[tuple[DataContract, DedupPolicy]],
) -> tuple[tuple[str, str], ...]:
    """Relational Silver checks plus shape rules. Expected value is ``ok``.

    A drop table (ODP-149) is not a function of all its Bronze rows, since
    superseded executions and tombstones leave Silver; without the registry
    its full check is one row per key (``drop_checks.full_key_check``).
    """
    from open_data_platform.lakehouse.drop_checks import full_key_check

    relational = tuple(
        (
            "ok",
            full_key_check(contract, policy)
            if policy.drop is not None
            else silver_relation_sql(contract, policy),
        )
        for contract, policy in entries
    )
    quality = tuple(
        check
        for contract, policy in entries
        for check in silver_quality_checks(contract, policy)
    )
    rebuilt = {(contract.source_id, contract.dataset) for contract, _p in entries}
    return relational + quality + shape_checks(rebuilt)


def silver_quality_checks(
    contract: DataContract, policy: DedupPolicy
) -> tuple[tuple[str, str], ...]:
    """P3-07 checks: counts recorded by the latest write, and exclusion held.

    The latest run that wrote quality counts for the dataset recorded every
    metric ``quality_metrics`` names. A ``quarantine_exclude`` table holds no
    row with ``_quarantined = true``.
    """
    label = f"{contract.source_id}.{contract.dataset}"
    audit = _qualified(AUDIT_SCHEMA, AUDIT_TABLE)
    expected = len(quality_metrics(contract, policy))
    scope = f"source_id = '{contract.source_id}' AND dataset = '{contract.dataset}'"
    recorded = (
        "SELECT CASE "
        f"WHEN recorded = {expected} THEN 'ok' "
        f"ELSE 'mismatch {label} quality_counts=' || CAST(recorded AS varchar) "
        f"|| ' expected={expected}' END "
        f"FROM (SELECT COUNT(*) AS recorded FROM {audit} WHERE {scope} "
        "AND run_label = ("
        f"SELECT max_by(run_label, recorded_at) FROM {audit} WHERE {scope}))"
    )
    checks = [("ok", _one_line(recorded))]
    if contract.on_invalid == QUARANTINE_EXCLUDE:
        silver = _qualified(
            "silver", silver_table_name(contract.source_id, contract.dataset)
        )
        excluded = (
            "SELECT CASE WHEN kept = 0 THEN 'ok' "
            f"ELSE 'mismatch {label} quarantined_in_silver=' "
            "|| CAST(kept AS varchar) END "
            f"FROM (SELECT COUNT(*) AS kept FROM {silver} "
            f"WHERE {trino_ident(QUARANTINED_COLUMN)})"
        )
        checks.append(("ok", _one_line(excluded)))
    return tuple(checks)


def silver_relation_sql(contract: DataContract, policy: DedupPolicy) -> str:
    """One Trino statement: ``ok``, or both counts when Silver drifts from Bronze."""
    keys = partition_key_names(contract, policy)
    quoted_keys = ", ".join(trino_ident(name) for name in keys)
    present = " AND ".join(f"{trino_ident(name)} IS NOT NULL" for name in keys)
    if contract.on_invalid == QUARANTINE_EXCLUDE:
        # Silver drops a quarantined row before it picks a survivor (P3-07).
        present += f" AND {trino_ident(QUARANTINE_COLUMN)} IS NULL"
    bronze = _qualified(
        "bronze",
        bronze_table_name(contract.source_id, contract.dataset),
    )
    silver = _qualified(
        "silver",
        silver_table_name(contract.source_id, contract.dataset),
    )
    label = f"{contract.source_id}.{contract.dataset}"
    sql = (
        "SELECT CASE "
        "WHEN silver_count = bronze_groups THEN 'ok' "
        "ELSE 'mismatch "
        f"{label} silver=' || CAST(silver_count AS varchar) "
        "|| ' bronze=' || CAST(bronze_groups AS varchar) "
        "END "
        "FROM ("
        f"SELECT (SELECT COUNT(*) FROM {silver}) AS silver_count, "
        "(SELECT COUNT(*) FROM ("
        f"SELECT 1 FROM {_bronze_scope(contract.update_pattern, bronze)} "
        f"WHERE {present} GROUP BY {quoted_keys}"
        ")) AS bronze_groups)"
    )
    return _one_line(sql)


def silver_snapshot_sql(contract: DataContract) -> str:
    """Trino: the current snapshot id of a Silver table, as text."""
    history = _qualified(
        "silver",
        trino_ident(
            f"{silver_table_name(contract.source_id, contract.dataset)}$history"
        ),
    )
    return _one_line(
        f"SELECT CAST(snapshot_id AS varchar) FROM {history} "
        "WHERE is_current_ancestor ORDER BY made_current_at DESC LIMIT 1"
    )


def silver_snapshot_exists_sql(contract: DataContract, snapshot_id: int) -> str:
    """Trino: ``1`` when the Silver table still has ``snapshot_id``, else ``0``."""
    snapshots = _qualified(
        "silver",
        trino_ident(
            f"{silver_table_name(contract.source_id, contract.dataset)}$snapshots"
        ),
    )
    return _one_line(
        f"SELECT CAST(COUNT(*) AS varchar) FROM {snapshots} "
        f"WHERE snapshot_id = {_snapshot(snapshot_id)}"
    )


def silver_batch_checks(
    contract: DataContract,
    policy: DedupPolicy,
    object_keys: Sequence[str],
    *,
    snapshot_id: int,
    baseline_snapshot_id: int,
) -> tuple[tuple[str, str], ...]:
    """Silver checks of merged batches (ODP-133). Expected value is ``ok``.

    ``object_keys`` are the Bronze objects merged since the check that read
    ``baseline_snapshot_id`` passed. Each check reads Silver at
    ``snapshot_id``, the Silver baseline, and those objects' Bronze rows in
    their ``dt`` partitions; never the rest of Bronze history:

    - keys: Silver has one row per key; its keys are the baseline's keys
      plus the batch's present keys; and each batch key is in Silver once.
      A lost row, a duplicate key or a batch key that never arrived fails.
    - the latest run's quality counts (as for a full check);
    - ``quarantine_exclude``: no Silver row of a batch object is quarantined.

    A Silver key is compared as text with the Bronze text, as the full check
    counts distinct Bronze text.
    """
    label = f"{contract.source_id}.{contract.dataset}"
    keys = partition_key_names(contract, policy)
    names = [trino_ident(name) for name in keys]
    as_text = ", ".join(f"CAST({name} AS varchar) AS {name}" for name in names)
    present = " AND ".join(f"{name} IS NOT NULL" for name in names)
    if contract.on_invalid == QUARANTINE_EXCLUDE:
        present += f" AND {trino_ident(QUARANTINE_COLUMN)} IS NULL"
    bronze = _qualified(
        "bronze", bronze_table_name(contract.source_id, contract.dataset)
    )
    silver = _qualified(
        "silver", silver_table_name(contract.source_id, contract.dataset)
    )
    now = f"{silver} FOR VERSION AS OF {_snapshot(snapshot_id)}"
    base = f"{silver} FOR VERSION AS OF {_snapshot(baseline_snapshot_id)}"
    in_batch = "FALSE"
    if object_keys:
        dates, objects = batch_partitions(contract, object_keys)
        in_batch = (
            f"dt IN ({', '.join(_text(value) for value in dates)}) "
            f"AND raw_object_key IN ({', '.join(_text(key) for key in objects)})"
        )
    join = " AND ".join(f"n.{name} = b.{name}" for name in names)
    key_list = ", ".join(names)
    relation = (
        f"WITH batch AS (SELECT DISTINCT {key_list} FROM {bronze} "
        f"WHERE {in_batch} AND {present}), "
        f"now_keys AS (SELECT {as_text} FROM {now}), "
        f"base_keys AS (SELECT {as_text} FROM {base}) "
        "SELECT CASE WHEN silver_rows = silver_keys "
        "AND silver_keys = expected_keys AND batch_found = batch_keys THEN 'ok' "
        f"ELSE 'mismatch {label} silver_rows=' || CAST(silver_rows AS varchar) "
        "|| ' silver_keys=' || CAST(silver_keys AS varchar) "
        "|| ' expected_keys=' || CAST(expected_keys AS varchar) "
        "|| ' batch_keys=' || CAST(batch_keys AS varchar) "
        "|| ' batch_found=' || CAST(batch_found AS varchar) END "
        "FROM (SELECT "
        "(SELECT COUNT(*) FROM now_keys) AS silver_rows, "
        "(SELECT COUNT(*) FROM (SELECT DISTINCT * FROM now_keys)) AS silver_keys, "
        "(SELECT COUNT(*) FROM (SELECT * FROM base_keys UNION SELECT * FROM batch))"
        " AS expected_keys, "
        "(SELECT COUNT(*) FROM batch) AS batch_keys, "
        f"(SELECT COUNT(*) FROM now_keys n JOIN batch b ON {join}) AS batch_found)"
    )
    checks = [("ok", _one_line(relation)), silver_quality_checks(contract, policy)[0]]
    if contract.on_invalid == QUARANTINE_EXCLUDE and object_keys:
        excluded = (
            "SELECT CASE WHEN kept = 0 THEN 'ok' "
            f"ELSE 'mismatch {label} quarantined_in_silver=' "
            "|| CAST(kept AS varchar) END "
            f"FROM (SELECT COUNT(*) AS kept FROM {now} "
            f"WHERE {trino_ident(QUARANTINED_COLUMN)} AND {in_batch})"
        )
        checks.append(("ok", _one_line(excluded)))
    return tuple(checks)


def _snapshot(snapshot_id: int) -> str:
    if isinstance(snapshot_id, bool) or not isinstance(snapshot_id, int):
        msg = f"snapshot id must be an integer: {snapshot_id!r}"
        raise ReconciliationError(msg)
    return str(snapshot_id)


def _text(value: str) -> str:
    if "'" in value or "\\" in value:
        msg = "a value with a quote or a backslash cannot be a SQL literal"
        raise ReconciliationError(msg)
    return f"'{value}'"


def _bronze_scope(update_pattern: str, bronze: str) -> str:
    """The Bronze rows the Silver writer reads, for the same update pattern.

    Mirrors ``silver.common._bronze_selection``: the latest complete execution
    for ``snapshot`` and ``full_refresh``, every complete execution for
    ``append_only``, and every row for ``incremental_window``.
    """
    completed = '"_execution_completed_ts"'
    if update_pattern == "incremental_window":
        return bronze
    if update_pattern == "append_only":
        return f"(SELECT * FROM {bronze} WHERE {completed} IS NOT NULL) scoped"
    if update_pattern in {"snapshot", "full_refresh"}:
        return (
            f"{bronze} b JOIN ("
            f'SELECT "dt", "execution_id" FROM {bronze} '
            f"WHERE {completed} IS NOT NULL "
            f"ORDER BY from_iso8601_timestamp({completed}) DESC, "
            '"dt" DESC, "execution_id" DESC LIMIT 1'
            ') latest ON b."dt" = latest."dt" '
            'AND b."execution_id" = latest."execution_id"'
        )
    msg = f"unsupported update_pattern: {update_pattern!r}"
    raise ReconciliationError(msg)


def shape_checks(
    datasets: set[tuple[str, str]] | None = None,
) -> tuple[tuple[str, str], ...]:
    """Column rules whose expected count is the Silver table, not a snapshot size.

    ``datasets`` keeps only the rules of those Silver tables; ``None`` keeps all.
    """
    products = _qualified("silver", "dummyjson_products__products")
    clickstream = _qualified("silver", "demo_storefront__clickstream")
    expanded = (
        "SELECT CASE "
        "WHEN total = expanded THEN 'ok' "
        "ELSE 'mismatch dummyjson_products.products expanded=' "
        "|| CAST(expanded AS varchar) || ' total=' || CAST(total AS varchar) "
        "END FROM ("
        f"SELECT (SELECT COUNT(*) FROM {products}) AS total, "
        f"(SELECT COUNT(*) FROM {products} WHERE dimensions_width IS NOT NULL "
        "AND meta_barcode IS NOT NULL AND cardinality(tags) >= 1) AS expanded)"
    )
    product_on_cart = (
        "SELECT CASE "
        "WHEN missing = 0 THEN 'ok' "
        "ELSE 'mismatch demo_storefront.clickstream "
        "cart_or_purchase_without_product=' || CAST(missing AS varchar) "
        "END FROM ("
        f"SELECT COUNT(*) AS missing FROM {clickstream} "
        "WHERE event_type IN ('add_to_cart', 'purchase') AND product_id IS NULL)"
    )
    rules = (
        (("dummyjson_products", "products"), ("ok", _one_line(expanded))),
        (("demo_storefront", "clickstream"), ("ok", _one_line(product_on_cart))),
    )
    return tuple(
        check for owner, check in rules if datasets is None or owner in datasets
    )


def trino_ident(name: str) -> str:
    """Quote a Trino identifier when it is not a simple name."""
    if _SIMPLE_IDENT.fullmatch(name):
        return name
    escaped = name.replace('"', '""')
    return f'"{escaped}"'


def _qualified(namespace: str, table: str) -> str:
    return f"{CATALOG}.{namespace}.{table}"


def _one_line(sql: str) -> str:
    return " ".join(sql.split())


def _require_count_name(name: str) -> None:
    if _COUNT_NAME.fullmatch(name) is None:
        msg = f"count name must be source.dataset: {name!r}"
        raise ReconciliationError(msg)


def _require_count(count: int) -> None:
    if isinstance(count, bool) or not isinstance(count, int) or count < 0:
        msg = f"count must be a non-negative integer: {count!r}"
        raise ReconciliationError(msg)

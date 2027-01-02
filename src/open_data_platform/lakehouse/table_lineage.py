"""What the ``medallion_build`` steps tell ``open_data_platform.lineage``
(ODP-241, ODP-57).

A step names a table before it works on it, so a failure or a SIGTERM at any
moment can say what the step read and was to write. The names come from the
promotion plan and the contract, from the tables that Spark measured
(``spark_metrics``), from the plans of ``silver-scd2`` and ``stage-quarantine``,
and from the files of dbt (``dbt_lineage``). Statements, settings and error texts
are never passed on.
"""

from __future__ import annotations

from collections.abc import Collection, Iterable, Mapping
from dataclasses import dataclass, replace
from datetime import datetime
from pathlib import Path
from typing import TYPE_CHECKING

from open_data_platform.lakehouse.bronze import bronze_table_name
from open_data_platform.lakehouse.dbt_lineage import read_dbt
from open_data_platform.lakehouse.silver.common import silver_table_name
from open_data_platform.lakehouse.spark_metrics import SparkMetrics
from open_data_platform.lineage import Dataset, StepLineage, never_raises, utc_now
from open_data_platform.step_failure import current_dataset, describe

if TYPE_CHECKING:
    from open_data_platform.lakehouse.bronze import DatasetPromotion


@dataclass(frozen=True, slots=True)
class _Work:
    """One table that the step is writing. ``target`` is empty for no table."""

    source_id: str
    dataset: str
    began: datetime
    inputs: tuple[Dataset, ...]
    target: str = ""


class TableLineage:
    """The events of one ``medallion_build`` step. No method raises."""

    def __init__(
        self, env: Mapping[str, str], *, step: str, run_id: str, layer: str
    ) -> None:
        self._env, self._name = env, step
        self._step = StepLineage(env, step=step, run_id=run_id, layer=layer)
        self._raw = f"s3://{env.get('ODP_RAW_BUCKET', '')}"
        self._host = env.get("ODP_TRINO_HOST", "trino")
        self._port = env.get("ODP_TRINO_PORT", "8443")
        self._trino = f"trino://{self._host}:{self._port}"
        self._began = utc_now()
        # The tables in work: one, or all that one Spark job writes.
        self._work: tuple[_Work, ...] = ()
        # What a failure is about when no table is in work.
        self._reads: tuple[Dataset, ...] = ()
        self._writes: tuple[Dataset, ...] = ()

    @never_raises
    def start(self) -> None:
        self._step.start()

    @never_raises
    def promoting(self, entry: DatasetPromotion) -> None:
        """Bronze: the deliveries, and the sidecars whose reasons it adds."""
        self._work = ()
        keys = (*(item.raw_object_key for item in entry.objects), *entry.sidecars)
        table = bronze_table_name(entry.source_id, entry.dataset)
        target = f"bronze.{table}" if entry.script is not None else ""
        self._begin(entry.source_id, entry.dataset, self._deliveries(keys), target)

    @never_raises
    def building(self, source_id: str, dataset: str) -> None:
        """Silver: from the Bronze table of the same dataset."""
        self._work = ()
        inputs = (self._table(f"bronze.{bronze_table_name(source_id, dataset)}"),)
        target = f"silver.{silver_table_name(source_id, dataset)}"
        self._begin(source_id, dataset, inputs, target)

    @never_raises
    def versioning(self, source_id: str, tables: Mapping[str, str]) -> None:
        """``silver-scd2``: one job writes each Type 2 table (the keys) from the
        Bronze table of a dataset."""
        self._work = ()
        for table, dataset in tables.items():
            inputs = (self._table(f"bronze.{bronze_table_name(source_id, dataset)}"),)
            target = f"silver.{silver_table_name(source_id, table)}"
            self._begin(source_id, table, inputs, target)

    @never_raises
    def staging(self, schema: str, table: str, sidecars: Collection[str] = ()) -> None:
        """``stage-quarantine``: from the sidecars, once it has listed them."""
        self._work = ()
        self._begin(schema, table, self._deliveries(sidecars), f"{schema}.{table}")

    @never_raises
    def dbt_ended(self, target: Path) -> None:
        """Every model that dbt ran, and what its failures are about."""
        dbt = read_dbt(target, self._host, self._port)
        for model in dbt.models:
            self._step.dataset(
                model.schema,
                model.name,
                began=model.began,
                ended=model.ended,
                inputs=model.inputs,
                outputs=model.outputs,
                error_type=model.error_type,
            )
        failed = [model for model in dbt.models if model.error_type]
        self._reads = _merged([*(model.inputs for model in failed), dbt.tested])
        self._writes = _merged(model.outputs for model in failed)

    def _begin(
        self, source_id: str, dataset: str, inputs: tuple[Dataset, ...], target: str
    ) -> None:
        work = _Work(source_id, dataset, utc_now(), inputs, target)
        self._work = (*self._work, work)

    @never_raises
    def measured(self, metrics: SparkMetrics) -> None:
        """Add the other Bronze and Silver tables that the Spark script scanned.

        Not the audit tables, which every Silver script reads and writes.
        """
        if not self._work:
            return
        [work] = self._work
        scanned = [
            self._table(table)
            for table, io in sorted(metrics.tables.items())
            if io.scans
            and table != work.target
            and table.startswith(("bronze.", "silver."))
        ]
        self._work = (replace(work, inputs=_merged([work.inputs, scanned])),)

    @never_raises
    def recorded(self) -> None:
        """What was in work is written and registered: only now ``COMPLETE``."""
        done, self._work = self._work, ()
        for work in done:
            self._dataset(work)

    @never_raises
    def reads(self, layers: Mapping[str, Iterable[tuple[str, str]]]) -> None:
        """By layer, the tables that a check, or a step blocked by one, is about."""
        self._reads = tuple(
            self._table(f"{layer}.{source_id}__{dataset}")
            for layer, datasets in layers.items()
            for source_id, dataset in sorted(datasets)
        )

    @never_raises
    def ended(self, *, wrote: bool) -> None:
        self._step.end(skipped=not wrote)

    @never_raises
    def failed(self, exc: BaseException) -> None:
        metrics = getattr(exc, "metrics", None)
        if isinstance(metrics, SparkMetrics):
            self.measured(metrics)
        failure = describe(exc, self._env)
        self._fail(failure.error_type, failure.source_id, failure.dataset)

    @never_raises
    def stopped(self) -> None:
        """By SIGTERM, in the signal's handler."""
        self._fail("terminated", *current_dataset())

    def _fail(self, error_type: str, source_id: str, dataset: str) -> None:
        """The run of each table in work, and the step's."""
        if not self._work and self._name == "bronze" and dataset:
            self._unplanned(source_id, dataset)
        inputs, outputs = self._reads, self._writes
        if self._work:
            inputs = _merged(work.inputs for work in self._work)
            outputs = _merged(self._outputs(work) for work in self._work)
        for work in self._work:
            self._dataset(work, error_type)
        self._step.end(inputs=inputs, outputs=outputs, error_type=error_type)

    @never_raises
    def _unplanned(self, source_id: str, dataset: str) -> None:
        """Bronze failed before it had a plan: the deliveries are not known."""
        inputs = (Dataset(self._raw, f"raw/{source_id}/{dataset}"),)
        target = f"bronze.{bronze_table_name(source_id, dataset)}"
        self._work = (_Work(source_id, dataset, self._began, inputs, target),)

    def _dataset(self, work: _Work, error_type: str = "") -> None:
        self._step.dataset(
            work.source_id,
            work.dataset,
            began=work.began,
            inputs=work.inputs,
            outputs=self._outputs(work),
            error_type=error_type,
        )

    def _outputs(self, work: _Work) -> tuple[Dataset, ...]:
        return (self._table(work.target),) if work.target else ()

    def _table(self, table: str) -> Dataset:
        """The name in Trino, which the dbt integration writes too."""
        return Dataset(self._trino, f"iceberg.{table}")

    def _deliveries(self, keys: Collection[str]) -> tuple[Dataset, ...]:
        """``<zone>/<source>/<dataset>/dt=…/execution_id=…/<object>`` as the
        landing names them: one dataset per zone, with its deliveries."""
        found: dict[str, set[str]] = {}
        for key in keys:
            zone, source_id, dataset, day, execution, _ = key.split("/", 5)
            name = f"{zone}/{source_id}/{dataset}"
            found.setdefault(name, set()).add(f"{day}/{execution}")
        return tuple(
            Dataset(self._raw, name, tuple(sorted(parts)))
            for name, parts in sorted(found.items(), reverse=True)
        )


def _merged(sides: Iterable[Iterable[Dataset]]) -> tuple[Dataset, ...]:
    """Each dataset once, in the order it was first named."""
    return tuple(dict.fromkeys(item for side in sides for item in side))

"""What the Bronze and Silver steps tell ``open_data_platform.lineage`` (ODP-241).

A step names a table before it works on it, so a failure or a SIGTERM at any
moment can say what the step read and was to write. The names come from the
promotion plan and the contract, and from the tables that Spark measured
(``spark_metrics``). Statements, settings and error texts are never passed on.
"""

from __future__ import annotations

from collections.abc import Collection, Iterable, Mapping
from dataclasses import dataclass, replace
from datetime import datetime
from typing import TYPE_CHECKING

from open_data_platform.lakehouse.bronze import bronze_table_name
from open_data_platform.lakehouse.silver.common import silver_table_name
from open_data_platform.lakehouse.spark_metrics import SparkMetrics
from open_data_platform.lineage import Dataset, StepLineage, never_raises, utc_now
from open_data_platform.step_failure import current_dataset, describe

if TYPE_CHECKING:
    from open_data_platform.lakehouse.bronze import DatasetPromotion

# The other steps have no events yet: ODP-57.
STEPS_WITH_EVENTS = frozenset(
    {
        "ensure-catalog",
        "bronze",
        "bronze-checks",
        "silver",
        "silver-checks",
        "prune-work",
        "storage",
    }
)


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
        host = env.get("ODP_TRINO_HOST", "trino")
        self._trino = f"trino://{host}:{env.get('ODP_TRINO_PORT', '8443')}"
        self._began = utc_now()
        self._work: _Work | None = None
        # What a step that writes no table reads.
        self._reads: tuple[Dataset, ...] = ()

    @never_raises
    def start(self) -> None:
        self._step.start()

    @never_raises
    def promoting(self, entry: DatasetPromotion) -> None:
        """Bronze: the deliveries, and the sidecars whose reasons it adds."""
        self._work = None
        keys = (*(item.raw_object_key for item in entry.objects), *entry.sidecars)
        table = bronze_table_name(entry.source_id, entry.dataset)
        self._work = _Work(
            entry.source_id,
            entry.dataset,
            utc_now(),
            self._deliveries(keys),
            f"bronze.{table}" if entry.script is not None else "",
        )

    @never_raises
    def building(self, source_id: str, dataset: str) -> None:
        """Silver: from the Bronze table of the same dataset."""
        self._work = None
        self._work = _Work(
            source_id,
            dataset,
            utc_now(),
            (self._table(f"bronze.{bronze_table_name(source_id, dataset)}"),),
            f"silver.{silver_table_name(source_id, dataset)}",
        )

    @never_raises
    def measured(self, metrics: SparkMetrics) -> None:
        """Add the other Bronze and Silver tables that the Spark script scanned.

        Not the audit tables, which every Silver script reads and writes.
        """
        if self._work is None:
            return
        scanned = [
            self._table(table)
            for table, io in sorted(metrics.tables.items())
            if io.scans
            and table != self._work.target
            and table.startswith(("bronze.", "silver."))
        ]
        inputs = dict.fromkeys((*self._work.inputs, *scanned))
        self._work = replace(self._work, inputs=tuple(inputs))

    @never_raises
    def recorded(self) -> None:
        """The table is written and registered: only now is it ``COMPLETE``."""
        work, self._work = self._work, None
        if work is not None:
            self._dataset(work)

    @never_raises
    def reads(self, layer: str, datasets: Iterable[tuple[str, str]]) -> None:
        """The tables that a check, or a step blocked by one, is about."""
        self._reads = tuple(
            self._table(f"{layer}.{source_id}__{dataset}")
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
        """The run of the table in work, if there is one, and the step's."""
        if self._work is None and self._name == "bronze" and dataset:
            self._staging(source_id, dataset)
        inputs, outputs = self._reads, ()
        if (work := self._work) is not None:
            inputs, outputs = work.inputs, self._outputs(work)
            self._dataset(work, error_type)
        self._step.end(inputs=inputs, outputs=outputs, error_type=error_type)

    @never_raises
    def _staging(self, source_id: str, dataset: str) -> None:
        """Bronze failed before it had a plan: the deliveries are not known."""
        self._work = _Work(
            source_id,
            dataset,
            self._began,
            (Dataset(self._raw, f"raw/{source_id}/{dataset}"),),
            f"bronze.{bronze_table_name(source_id, dataset)}",
        )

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

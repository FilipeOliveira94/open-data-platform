"""What the BioGuardia landing tells ``open_data_platform.lineage`` (ODP-235).

The landing calls this class as it goes, so a failure or a SIGTERM at any
moment can name the files it read and the raw datasets it was to write.

Exceptions are told apart by their attributes, not by class: under ``python -m``
the classes of ``landing`` belong to ``__main__``, and an import from here would
load a second copy of them.
"""

from __future__ import annotations

import os
import signal
from collections.abc import Mapping, Sequence
from datetime import date
from typing import TYPE_CHECKING, Any

from open_data_platform.ingestion import bioguardia
from open_data_platform.lineage import (
    Dataset,
    StepLineage,
    never_raises,
    say,
    utc_now,
)
from open_data_platform.step_failure import describe

if TYPE_CHECKING:
    from open_data_platform.contracts.model import DataContract
    from open_data_platform.ingestion.bioguardia.landing import Drop, VerifiedTable

Names = tuple[Sequence[Dataset], Sequence[Dataset]]


class LandingLineage:
    """The events of ``wait-for-drop`` or ``land-drop``. No method raises."""

    def __init__(
        self, env: Mapping[str, str], *, step: str, source_id: str, run_id: str
    ) -> None:
        self._env, self._source_id = env, source_id
        self._step = StepLineage(
            env, step=step, run_id=run_id, layer="raw", source_id=source_id
        )
        self._landing = f"s3://{env.get('ODP_LANDING_BUCKET', '')}"
        self._raw = f"s3://{env.get('ODP_RAW_BUCKET', '')}"
        # The drop being looked for. ``_in_work`` once its manifest is accepted,
        # until it has landed.
        self._began = utc_now()
        self._date, self._version = date.min, 1
        self._tables: Sequence[str] = ()
        self._contracts: Mapping[str, DataContract] = {}
        self._in_work = False
        self._on_sigterm: Any = None

    @never_raises
    def start(self) -> None:
        """The start of ``land-drop``. Until its end, SIGTERM writes the ``FAIL``.

        The handler raises nothing: no ``except`` or ``finally`` of the landing
        runs that did not run before. The Airflow wrapper writes the failure line.
        """
        self._step.start()
        self._on_sigterm = signal.signal(signal.SIGTERM, self._stop)

    @never_raises
    def looking_for(
        self, export_date: date, version: int, contracts: Mapping[str, DataContract]
    ) -> None:
        self._in_work, self._began = False, utc_now()
        self._date, self._version, self._contracts = export_date, version, contracts
        self._tables = sorted(bioguardia.expected_tables(contracts, export_date))

    @never_raises
    def drop_started(self, drop: Drop) -> None:
        self._version = drop.version
        self._tables = [entry.table for entry in drop.tables]
        self._in_work, self._began = True, utc_now()

    @never_raises
    def drop_landed(self, verified: Sequence[VerifiedTable]) -> None:
        """After the coverage: until then the drop counts as not landed."""
        self._in_work = False
        for item in verified:
            table = item.entry.table
            outputs = [self._output(table)]
            if item.sidecar:
                outputs.append(self._output(table, "quarantine"))
            self._dataset(table, [self._file(table)], outputs)
        manifest = bioguardia.DROP_DATASET
        self._dataset(manifest, [self._file(manifest)], [self._output(manifest)])

    @never_raises
    def drop_rejected(self, exc: BaseException) -> None:
        """The run of the dataset at fault: a table, or the manifest."""
        dataset = getattr(exc, "dataset", "") or bioguardia.DROP_DATASET
        self._dataset(dataset, *self._names(exc), self._error_type(exc))
        self._in_work = False

    @never_raises
    def ended(self, exc: BaseException | None = None) -> None:
        """The end of ``land-drop``, which may not have started."""
        if self._on_sigterm is not None:
            signal.signal(signal.SIGTERM, self._on_sigterm)
        if exc is None:
            self._step.end()
            return
        inputs, outputs = self._names(exc)
        if hasattr(exc, "dataset"):
            self.drop_rejected(exc)
        self._step.end(inputs=inputs, outputs=outputs, error_type=self._error_type(exc))

    @never_raises
    def gave_up(self, exc: BaseException) -> None:
        """The end of ``wait-for-drop``. ``land-drop`` never sees a drop it rejects."""
        inputs, outputs = self._names(exc)
        outputs = outputs if hasattr(exc, "dataset") else ()
        self._step.end(inputs=inputs, outputs=outputs, error_type=self._error_type(exc))

    def _stop(self, _signum: int, _frame: object) -> None:
        signal.signal(signal.SIGTERM, signal.SIG_IGN)
        self._stopped()
        signal.signal(signal.SIGTERM, signal.SIG_DFL)
        os.kill(os.getpid(), signal.SIGTERM)
        os._exit(128 + signal.SIGTERM)  # PID 1 ignores a default SIGTERM

    @never_raises
    def _stopped(self) -> None:
        inputs, outputs = self._names()
        self._step.end(inputs=inputs, outputs=outputs, error_type="terminated")

    # -- names ----------------------------------------------------------------

    def _dataset(
        self,
        dataset: str,
        inputs: Sequence[Dataset],
        outputs: Sequence[Dataset],
        error_type: str = "",
    ) -> None:
        self._step.dataset(
            self._source_id,
            dataset,
            began=self._began,
            inputs=inputs,
            outputs=outputs,
            error_type=error_type,
        )

    def _error_type(self, exc: BaseException) -> str:
        return describe(exc, self._env).error_type

    def _names(self, exc: BaseException | None = None) -> Names:
        """What a ``FAIL`` names. An error here must not cost the event itself."""
        try:
            if table := getattr(exc, "dataset", ""):
                return [self._file(table)], [self._output(table)]
            if getattr(exc, "about_the_drop", False):
                return [self._file(bioguardia.DROP_DATASET)], self._all()[1]
            return self._all() if self._in_work else ((), ())
        except Exception as error:  # noqa: BLE001
            say(f"the FAIL event has no names: {type(error).__name__}")
            return (), ()

    def _all(self) -> Names:
        tables = (*self._tables, bioguardia.DROP_DATASET)
        return [self._file(t) for t in tables], [self._output(t) for t in tables]

    def _file(self, table: str) -> Dataset:
        # The only file name that a manifest may give (``landing``).
        name = "_manifest.json"
        if table != bioguardia.DROP_DATASET:
            name = f"{table}.{self._contracts[table].payload_format}.gz"
        folder = f"export_date={self._date}/export_version={self._version}"
        return Dataset(self._landing, f"{self._source_id}/{folder}/{name}")

    def _output(self, table: str, zone: str = "raw") -> Dataset:
        part = f"dt={self._date}/execution_id={self._date}-v{self._version}"
        return Dataset(self._raw, f"{zone}/{self._source_id}/{table}", (part,))

"""OpenLineage events of a step, as JSON objects in MinIO (ODP-235).

What a reader can rely on: ``docs/architecture/lineage.md``.

Every event is built here, by the official client's classes, from names, times
and ids. There is no field for SQL, settings, environment variables or error
text, and a name with an unusual character, a secret, a CPF or an e-mail stops
its event.

Lineage never fails a step. A thread uploads the events and stops after the
first upload that fails; the step waits for it only at its end, for at most
``WAIT_SECONDS``. Events that were not written are counted in the task log.
"""

from __future__ import annotations

import os
import queue
import re
import signal
import threading
from collections.abc import Callable, Mapping, Sequence
from contextlib import suppress
from dataclasses import dataclass
from datetime import UTC, datetime
from functools import cache, wraps
from typing import Any
from uuid import NAMESPACE_URL, uuid5

from botocore.exceptions import ClientError

from open_data_platform.object_storage import (
    ensure_bucket,
    keep_days_rule,
    side_client,
)
from open_data_platform.step_failure import Mask, describe

BUCKET = "ODP_LINEAGE_BUCKET"
PREFIX = "runs/"
WAIT_SECONDS = 5.0
JOB_NAMESPACE = "odp"
REPOSITORY = "https://github.com/FilipeOliveira94/open-data-platform"
RUN_FACET_SCHEMA = f"{REPOSITORY}/blob/main/docs/architecture/lineage.md"

_NAME = re.compile(r"[A-Za-z0-9_.:/=~+-]*")
_UNSAFE_IN_KEY = re.compile(r"[^A-Za-z0-9._-]+")


@dataclass(frozen=True, slots=True)
class Dataset:
    """``parts`` are the deliveries of a raw dataset that were read or written."""

    namespace: str
    name: str
    parts: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class _Job:
    """The step itself, or one dataset of it."""

    source_id: str = ""
    dataset: str = ""
    # One step can land a dataset twice, from the drops of two days.
    began: str = ""


class _RefusedError(Exception):
    """A text that must not be in an event."""


def say(text: str) -> None:
    # Not ``print``: a signal may have interrupted a write to stderr.
    with suppress(OSError):
        os.write(2, f"lineage: {text}\n".encode())


def never_raises(method: Callable[..., None]) -> Callable[..., None]:
    """For the methods a step calls: an error in lineage is not the step's."""

    @wraps(method)
    def guarded(*args: Any, **kwargs: Any) -> None:
        try:
            method(*args, **kwargs)
        except Exception as exc:  # noqa: BLE001
            say(f"events missing after {method.__name__}: {type(exc).__name__}")

    return guarded


def utc_now() -> datetime:
    return datetime.now(UTC)


def _stamp(moment: datetime) -> str:
    moment = moment.astimezone(UTC)
    return moment.isoformat(timespec="milliseconds").replace("+00:00", "Z")


class StepLineage:
    """The events of one attempt of a step. No method raises on its main thread."""

    def __init__(
        self,
        env: Mapping[str, str],
        *,
        step: str,
        run_id: str,
        layer: str = "",
        source_id: str = "",
        connect: Callable[[Mapping[str, str]], Any] = side_client,
    ) -> None:
        self._env, self._connect = env, connect
        self._step, self._run_id, self._layer = step, run_id, layer
        self._whole = _Job(source_id)
        self._dag_id = env.get("AIRFLOW_CTX_DAG_ID") or "make"
        self._bucket = env.get(BUCKET) or "odp-lineage"
        self._began = utc_now()
        self._mask = Mask(env)
        # SimpleQueue: its ``put`` may interrupt itself, from a signal handler.
        self._waiting: queue.SimpleQueue[tuple[str, bytes] | None] = queue.SimpleQueue()
        self._thread: threading.Thread | None = None
        self._made = self._sent = 0
        self._started = self._ended = self._skipped = False
        # Why events are missing; from the thread, why it stopped.
        self._reasons: list[str] = []
        self._stopped = self._no_rule = ""

    def start(self) -> None:
        self._started = True
        self._emit("START", self._whole, self._began)

    def dataset(
        self,
        source_id: str,
        dataset: str,
        *,
        began: datetime,
        ended: datetime | None = None,
        inputs: Sequence[Dataset] = (),
        outputs: Sequence[Dataset] = (),
        error_type: str = "",
    ) -> None:
        """Both events of one dataset of the step, once it has ended."""
        job, when = _Job(source_id, dataset, str(began)), ended or utc_now()
        self._emit("START", job, began)
        self._emit(_kind(error_type), job, when, error_type, inputs, outputs)

    def end(
        self,
        *,
        inputs: Sequence[Dataset] = (),
        outputs: Sequence[Dataset] = (),
        error_type: str = "",
        skipped: bool = False,
    ) -> None:
        """The last event of the step, then the wait for the uploads."""
        if self._ended:
            return
        # The step has ended: from here a stop must not change how, or leave
        # events lost and not counted.
        previous = signal.signal(signal.SIGTERM, signal.SIG_IGN)
        self._ended, self._skipped = True, skipped
        if not self._started:
            self.start()
        self._emit(
            _kind(error_type), self._whole, utc_now(), error_type, inputs, outputs
        )
        if self._thread is not None:
            self._waiting.put(None)
            self._thread.join(WAIT_SECONDS)
        if self._no_rule:
            say(f"the 30-day rule is not set: {self._no_rule}")
        if missing := self._made - self._sent:
            reasons = [*self._reasons, *filter(None, (self._stopped,))] or [
                f"not uploaded {WAIT_SECONDS:.0f} seconds after the step"
            ]
            say(
                f"{missing} of {self._made} events not written: "
                f"{'; '.join(dict.fromkeys(reasons))}"
            )
        signal.signal(signal.SIGTERM, previous or signal.SIG_DFL)

    # -- one event ------------------------------------------------------------

    def _emit(
        self,
        kind: str,
        job: _Job,
        when: datetime,
        error_type: str = "",
        inputs: Sequence[Dataset] = (),
        outputs: Sequence[Dataset] = (),
    ) -> None:
        self._made += 1
        try:
            self._open()
            body = self._event(kind, job, when, error_type, inputs, outputs)
            self._waiting.put((self._key(kind, job), body))
        except _RefusedError as exc:
            self._reasons.append(str(exc))
        except Exception as exc:  # noqa: BLE001
            self._reasons.append(type(exc).__name__)

    def _key(self, kind: str, job: _Job) -> str:
        run = _UNSAFE_IN_KEY.sub("_", self._run_id)
        attempt = f"{self._dag_id}/{run}/{self._step}/{_stamp(self._began)}"
        return f"{PREFIX}{attempt}/{self._made:04d}-{kind}-{self._name(job)}.json"

    def _name(self, job: _Job) -> str:
        return ".".join(
            filter(None, (self._step, job.dataset and job.source_id, job.dataset))
        )

    def _checked(self, text: str) -> str:
        if not _NAME.fullmatch(text):
            msg = "a name has a character that is not allowed"
            raise _RefusedError(msg)
        if self._mask(text) != text:
            msg = "a name looks like a secret or personal data"
            raise _RefusedError(msg)
        return text

    def _uuid(self, job: _Job) -> str:
        step = (self._dag_id, self._run_id, _stamp(self._began))
        return str(uuid5(NAMESPACE_URL, "|".join((*step, self._name(job), job.began))))

    def _event(
        self,
        kind: str,
        job: _Job,
        when: datetime,
        error_type: str,
        inputs: Sequence[Dataset],
        outputs: Sequence[Dataset],
    ) -> bytes:
        from openlineage.client import event_v2 as ol
        from openlineage.client.generated import base_subset_dataset as subset
        from openlineage.client.generated import parent_run
        from openlineage.client.serde import Serde

        def named(item: Dataset, kind: type, facet: Callable[[Any], Any]) -> Any:
            names = [self._checked(text) for text in (item.namespace, item.name)]
            parts = [self._checked(part) for part in item.parts]
            where = subset.LocationSubsetCondition(parts)
            return kind(*names, {"subset": facet(where)} if parts else {})

        done = "skipped" if self._skipped else "ran"
        fields = {
            "run_id": self._run_id,
            "dag_id": self._dag_id,
            "step": self._step,
            "layer": self._layer,
            "source_id": job.source_id,
            "dataset": job.dataset,
            "status": {"COMPLETE": done, "FAIL": "failed"}.get(kind, ""),
            "error_type": error_type,
        }
        facets: dict[str, Any] = {
            "odp_run": _run_facet()(**{k: self._checked(v) for k, v in fields.items()})
        }
        if job.dataset:
            facets["parent"] = parent_run.ParentRunFacet(
                parent_run.Run(self._uuid(self._whole)),
                parent_run.Job(JOB_NAMESPACE, f"{self._dag_id}.{self._step}"),
            )
        reads, writes = (
            subset.InputSubsetInputDatasetFacet,
            subset.OutputSubsetOutputDatasetFacet,
        )
        event = ol.RunEvent(
            eventType=ol.RunState[kind],
            eventTime=_stamp(when),
            run=ol.Run(self._uuid(job), facets),
            job=ol.Job(JOB_NAMESPACE, f"{self._dag_id}.{self._name(job)}"),
            inputs=[named(item, ol.InputDataset, reads) for item in inputs],
            outputs=[named(item, ol.OutputDataset, writes) for item in outputs],
            producer=REPOSITORY,
        )
        return Serde.to_json(event).encode()

    # -- the upload -----------------------------------------------------------

    def _open(self) -> None:
        """Once, on the step's own thread: boto3 cannot build two clients at once."""
        if self._thread is None:
            client = self._connect(self._env)
            self._thread = threading.Thread(
                target=self._upload, args=(client,), daemon=True
            )
            self._thread.start()

    def _upload(self, client: Any) -> None:
        ready = False
        while (item := self._waiting.get()) is not None:
            if self._stopped:
                continue
            key, body = item
            try:
                if not ready:
                    self._prepare(client)
                    ready = True
                client.put_object(
                    Bucket=self._bucket,
                    Key=key,
                    Body=body,
                    ContentType="application/json",
                )
                self._sent += 1
            except Exception as exc:  # noqa: BLE001
                self._stopped = describe(exc, self._env).error_type

    def _prepare(self, client: Any) -> None:
        try:
            ensure_bucket(client, self._bucket)
        except ClientError as exc:
            # Another step has just created it.
            if exc.response.get("Error", {}).get("Code") != "BucketAlreadyOwnedByYou":
                raise
        try:
            client.put_bucket_lifecycle_configuration(
                Bucket=self._bucket, LifecycleConfiguration=keep_days_rule(PREFIX)
            )
        except Exception as exc:  # noqa: BLE001
            self._no_rule = describe(exc, self._env).error_type


def _kind(error_type: str) -> str:
    return "FAIL" if error_type else "COMPLETE"


@cache
def _run_facet() -> Callable[..., Any]:
    """The platform's own ids, which join an event to logs and ``step_runs``."""
    import attr
    from openlineage.client.generated.base import RunFacet, set_producer

    set_producer(REPOSITORY)  # of every facet

    @attr.define(kw_only=True)
    class OdpRunFacet(RunFacet):
        run_id: str
        dag_id: str
        step: str
        layer: str
        source_id: str
        dataset: str
        status: str
        error_type: str

        @staticmethod
        def _get_schema() -> str:
            return RUN_FACET_SCHEMA

    return OdpRunFacet

"""Which quarantine sidecars are staged in Gold (ODP-148).

One table in ``lakehouse_state``, next to the promotion registry:

- ``quarantine_stagings``: one row per sidecar whose findings are in
  ``gold_staging.quarantine_findings``, keyed by ``quarantine_object_key``,
  with the ETag that was read, the ``silver_action`` the findings carry, and
  the number of findings it gave.

``stage-quarantine`` reads a sidecar only when its key is absent, its ETag
differs, or its contract's ``silver_action`` changed; a registered key that
is no longer listed has its findings deleted. The registry is written only
after Spark has committed the findings table. A crash between the commit and
the registry write leaves the sidecars unregistered; the next run stages them
again and the ``MERGE`` (keyed by object key and line) gives the same table.

Every statement is parameterized. Object keys and ETags are values, never
SQL text. No row values are stored.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Protocol

from open_data_platform.lakehouse.promotion_registry import SCHEMA, state_transaction

TABLE = "quarantine_stagings"

DDL = (
    f"CREATE SCHEMA IF NOT EXISTS {SCHEMA}",
    f"""CREATE TABLE IF NOT EXISTS {SCHEMA}.{TABLE} (
        quarantine_object_key text PRIMARY KEY,
        etag text NOT NULL,
        source_id text NOT NULL,
        dataset text NOT NULL,
        silver_action text NOT NULL,
        finding_count bigint NOT NULL CHECK (finding_count >= 0),
        run_label text NOT NULL,
        staged_at timestamptz NOT NULL
    )""",
)


@dataclass(frozen=True, slots=True)
class StagedSidecar:
    """One sidecar whose findings are in the Gold staging table."""

    key: str
    etag: str
    source_id: str
    dataset: str
    silver_action: str
    finding_count: int


class QuarantineState(Protocol):
    """What ``stage-quarantine`` needs from the staging registry."""

    def staged(self) -> dict[str, StagedSidecar]:
        """Return every registered sidecar by key."""
        ...

    def record(
        self,
        staged: Sequence[StagedSidecar],
        removed: Sequence[str],
        *,
        run_label: str,
        replace_all: bool,
    ) -> None:
        """Upsert ``staged`` and delete ``removed`` in one transaction.

        ``replace_all`` first deletes every row (a full restage).
        """
        ...


class PostgresQuarantineState:
    """The registry in the catalog database. One transaction per call."""

    def __init__(self, env: Mapping[str, str]) -> None:
        self._env = dict(env)
        with state_transaction(self._env, "quarantine staging registry") as conn:
            for statement in DDL:
                conn.execute(statement)

    def staged(self) -> dict[str, StagedSidecar]:
        with state_transaction(self._env, "quarantine staging registry") as conn:
            rows = conn.execute(
                "SELECT quarantine_object_key, etag, source_id, dataset, "
                f"silver_action, finding_count FROM {SCHEMA}.{TABLE}"
            ).fetchall()
        return {
            str(key): StagedSidecar(
                key=str(key),
                etag=str(etag),
                source_id=str(source),
                dataset=str(dataset),
                silver_action=str(action),
                finding_count=int(count),
            )
            for key, etag, source, dataset, action, count in rows
        }

    def record(
        self,
        staged: Sequence[StagedSidecar],
        removed: Sequence[str],
        *,
        run_label: str,
        replace_all: bool,
    ) -> None:
        now = datetime.now(UTC)
        with (
            state_transaction(self._env, "quarantine staging registry") as conn,
            conn.cursor() as cursor,
        ):
            if replace_all:
                cursor.execute(f"DELETE FROM {SCHEMA}.{TABLE}")
            if removed:
                cursor.executemany(
                    f"DELETE FROM {SCHEMA}.{TABLE} WHERE quarantine_object_key = %s",
                    [(key,) for key in removed],
                )
            if staged:
                cursor.executemany(
                    f"INSERT INTO {SCHEMA}.{TABLE} (quarantine_object_key, etag, "
                    "source_id, dataset, silver_action, finding_count, run_label, "
                    "staged_at) VALUES (%s, %s, %s, %s, %s, %s, %s, %s) "
                    "ON CONFLICT (quarantine_object_key) DO UPDATE SET "
                    "etag = EXCLUDED.etag, source_id = EXCLUDED.source_id, "
                    "dataset = EXCLUDED.dataset, "
                    "silver_action = EXCLUDED.silver_action, "
                    "finding_count = EXCLUDED.finding_count, "
                    "run_label = EXCLUDED.run_label, staged_at = EXCLUDED.staged_at",
                    [
                        (
                            item.key,
                            item.etag,
                            item.source_id,
                            item.dataset,
                            item.silver_action,
                            item.finding_count,
                            run_label,
                            now,
                        )
                        for item in staged
                    ],
                )


class InMemoryQuarantineState:
    """Same contract as :class:`PostgresQuarantineState`, in memory."""

    def __init__(self, rows: Sequence[StagedSidecar] = ()) -> None:
        self.rows: dict[str, tuple[StagedSidecar, str]] = {
            item.key: (item, "seed") for item in rows
        }
        self.record_calls = 0

    def staged(self) -> dict[str, StagedSidecar]:
        return {key: item for key, (item, _run) in self.rows.items()}

    def record(
        self,
        staged: Sequence[StagedSidecar],
        removed: Sequence[str],
        *,
        run_label: str,
        replace_all: bool,
    ) -> None:
        self.record_calls += 1
        if replace_all:
            self.rows.clear()
        for key in removed:
            self.rows.pop(key, None)
        for item in staged:
            self.rows[item.key] = (item, run_label)

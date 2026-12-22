"""Telemetry Silver and hourly aggregates (ODP-99).

Scheduled on ``bronze_bioguardia_telemetry``, which the hourly landing
report (``telemetry_bronze_hourly``) emits after an hour in which the stream
was fresh. Two tasks, ``open_data_platform.streaming.telemetry_silver``:

- ``telemetry_silver`` (``run``): reads the Bronze rows added since the last
  run's snapshots, plus the hours that late data or a devices Type 2 change
  touches, and replaces those hours in ``silver.bioguardia_telemetry__*``.
  With nothing new it starts no Spark and ends skipped. It holds the
  ``lakehouse_gold`` pool, so it never runs beside a ``transform_lakehouse``
  Spark step.
- ``telemetry_silver_checks`` (``check``): Trino checks of the hours every
  unchecked run wrote. It runs after a skipped ``telemetry_silver`` too, so
  a failed check is retried on the next Asset event; it ends skipped when
  no run waits. It emits ``silver_bioguardia_telemetry`` when they pass.

Asset events that arrive while a run is active queue one more run, which
reads everything landed since and usually finds nothing. Several queued
events make one run.
"""

from __future__ import annotations

from datetime import UTC, datetime

from airflow.sdk import DAG
from ingest_common import (
    BRONZE_TELEMETRY_ASSET,
    DEFAULT_ARGS,
    LAKEHOUSE_GOLD_POOL,
    SILVER_TELEMETRY_ASSET,
    SKIP_EXIT_CODE,
    TELEMETRY_SILVER,
    python_task,
)

DAG_ID = "telemetry_silver_hourly"

with DAG(
    dag_id=DAG_ID,
    start_date=datetime(2026, 12, 1, tzinfo=UTC),
    schedule=[BRONZE_TELEMETRY_ASSET],
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,
    default_args=DEFAULT_ARGS,
    doc_md=__doc__,
):
    silver = python_task(
        "telemetry_silver",
        ["-m", TELEMETRY_SILVER, "run", "--run-label", "{{ run_id }}"],
        pool=LAKEHOUSE_GOLD_POOL,
        skip_exit_code=SKIP_EXIT_CODE,
    )
    checks = python_task(
        "telemetry_silver_checks",
        ["-m", TELEMETRY_SILVER, "check"],
        skip_exit_code=SKIP_EXIT_CODE,
        trigger_rule="none_failed",
        retries=0,
        outlets=[SILVER_TELEMETRY_ASSET],
    )
    silver >> checks

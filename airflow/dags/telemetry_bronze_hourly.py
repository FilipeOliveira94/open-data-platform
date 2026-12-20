"""Hourly landing report of the BioGuardia telemetry stream to Bronze (ODP-98).

The stream itself runs outside Airflow (Compose service ``telemetry-bronze``)
and keeps landing while Airflow is down. This DAG only reports on it, with
``open_data_platform.streaming.telemetry_landing``:

- consumer lag per topic and partition (broker latest offset minus the
  committed end offset, from the stream's progress files);
- freshness (age of each query's last progress and of the last Bronze
  commit of readings and health);
- rows and data files written per hour and table (Iceberg snapshot
  summaries), stored in ``lakehouse_state.telemetry_landing`` for R2.

The run's hour is its data interval ``[H-1, H)`` in UTC. ``catchup`` is
false: a run reports every hour since the last stored one (at most 72), all
derived from snapshot history, so hours missed while Airflow was down are
filled by the next run without a run per hour. When the stream is stale the
task fails without retries and emits no Asset; otherwise it emits
``bronze_bioguardia_telemetry``, which the hourly Silver work (ODP-99) is
scheduled on.
"""

from __future__ import annotations

from datetime import UTC, datetime

from airflow.sdk import DAG, CronDataIntervalTimetable
from ingest_common import (
    BRONZE_TELEMETRY_ASSET,
    DEFAULT_ARGS,
    STREAM_STALE_EXIT_CODE,
    TELEMETRY_LANDING,
    python_task,
)

DAG_ID = "telemetry_bronze_hourly"
# A manual run has no data interval in Airflow 3 (the variable is undefined,
# and templates render strictly): it reports up to its trigger time, like the
# scheduled run due in that hour.
INTERVAL_END = (
    "{{ (data_interval_end if data_interval_end is defined and data_interval_end"
    " else dag_run.run_after).isoformat() }}"
)

with DAG(
    dag_id=DAG_ID,
    start_date=datetime(2026, 12, 1, tzinfo=UTC),
    schedule=CronDataIntervalTimetable("0 * * * *", timezone="UTC"),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,
    default_args=DEFAULT_ARGS,
    doc_md=__doc__,
):
    python_task(
        "landing_report",
        ["-m", TELEMETRY_LANDING, "report", "--interval-end", INTERVAL_END],
        outlets=[BRONZE_TELEMETRY_ASSET],
        fail_exit_code=STREAM_STALE_EXIT_CODE,
    )

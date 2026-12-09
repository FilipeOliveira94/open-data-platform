"""Land each daily BioGuardia finance export in raw (ODP-94).

The same flow as ``ingest_bioguardia_ops``: one run per export date at
midnight ``-03:00``, a sensor that waits for the drop's ``_SUCCESS`` and its
release (06:00 local the next day) and gives up 12 hours later, then
``land_drop``, which verifies every file before it writes anything. A missed
date is caught up; runs go one at a time.
"""

from __future__ import annotations

from datetime import UTC, datetime

from airflow.sdk import DAG, CronDataIntervalTimetable
from ingest_common import DEFAULT_ARGS, bioguardia_landing_tasks

DAG_ID = "ingest_bioguardia_finance"
SOURCE_ID = "bioguardia_finance"
# 2026-11-26 00:00-03:00, the first export date (docs/BIOGUARDIA.md).
START_DATE = datetime(2026, 11, 26, 3, tzinfo=UTC)

with DAG(
    dag_id=DAG_ID,
    start_date=START_DATE,
    schedule=CronDataIntervalTimetable("0 0 * * *", timezone="America/Sao_Paulo"),
    catchup=True,
    max_active_runs=1,
    is_paused_upon_creation=True,
    default_args=DEFAULT_ARGS,
    doc_md=__doc__,
):
    bioguardia_landing_tasks(SOURCE_ID)

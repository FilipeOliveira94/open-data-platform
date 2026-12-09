"""Land each daily BioGuardia operations export in raw (ODP-94).

Schedule: midnight in the agency's time zone (``-03:00``), so the data
interval is exactly one export date. ``wait_for_drop`` waits for the drop's
``_SUCCESS`` and its release (02:00 local the next day; a drop written in
advance is ignored until then) and gives up 12 hours after the expected
release, leaving the date as a gap in the coverage ledger (ADR-0025).
``land_drop`` verifies every file against the manifest before it writes
anything, lands the drop as execution ``<date>-v<version>``, and also lands a
released version 2 of the previous seven dates. A missed date is caught up;
runs go one at a time. The work is
``open_data_platform.ingestion.bioguardia.landing``; this file only wires it.
"""

from __future__ import annotations

from datetime import UTC, datetime

from airflow.sdk import DAG, CronDataIntervalTimetable
from ingest_common import DEFAULT_ARGS, bioguardia_landing_tasks

DAG_ID = "ingest_bioguardia_ops"
SOURCE_ID = "bioguardia_ops"
# 2026-11-26 00:00-03:00, the first export date (docs/BIOGUARDIA.md). The
# coverage ledger counts gaps from the same window (a unit test checks).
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

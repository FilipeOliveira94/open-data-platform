"""Hourly refresh of the BioGuardia watershed marts (ODP-205).

Scheduled on ``silver_bioguardia_telemetry``, which ``telemetry_silver_hourly``
emits only after its checks pass, so river levels, flood alerts and the drought
index do not wait for the daily ops drop. One task,
``medallion_build gold-watershed``:

- it builds ``mart_bioguardia_river_gauge_hours`` and
  ``mart_bioguardia_soil_drought`` with their tests, and writes no other
  table. The pending Gold marks, the published dbt artifacts, the findings and
  the record of loaded days belong to ``transform_lakehouse``;
- it ends skipped while a Bronze or Silver check is open, while telemetry
  Silver is unchecked or missing, and before the first Gold build;
- the marts compare the fingerprints of their input files, so a run with
  nothing new commits nothing, and a missed, failed or killed run is caught up
  by the next one or by ``dbt_build``.

It holds the one slot of the ``lakehouse_gold`` pool, so it never runs beside a
``transform_lakehouse`` write, a telemetry Silver write or a reconciliation. A
long daily refresh delays it. Events that arrive while a run is active make one
follow-up run.
"""

from __future__ import annotations

from datetime import UTC, datetime

from airflow.sdk import DAG, AssetTriggeredTimetable
from ingest_common import (
    DEFAULT_ARGS,
    LAKEHOUSE_GOLD_POOL,
    SILVER_TELEMETRY_ASSET,
    SKIP_EXIT_CODE,
    python_task,
)

with DAG(
    dag_id="watershed_gold_hourly",
    start_date=datetime(2026, 12, 1, tzinfo=UTC),
    schedule=AssetTriggeredTimetable(SILVER_TELEMETRY_ASSET, batch_asset_events=True),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,
    default_args=DEFAULT_ARGS,
    doc_md=__doc__,
):
    python_task(
        "gold_watershed",
        [
            "-m",
            "open_data_platform.lakehouse.medallion_build",
            "gold-watershed",
            "--run-label",
            "{{ run_id }}",
            "--skip-exit-code",
            str(SKIP_EXIT_CODE),
        ],
        pool=LAKEHOUSE_GOLD_POOL,
        skip_exit_code=SKIP_EXIT_CODE,
    )

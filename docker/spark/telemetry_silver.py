"""ODP-99: ``spark-submit`` entry point of telemetry Silver and aggregates.

The job lives in ``open_data_platform.streaming.telemetry_silver_spark``;
``python -m open_data_platform.streaming.telemetry_silver run`` writes its
plan and runs it through ``run_spark_kafka.sh``.
"""

from __future__ import annotations

import sys

from open_data_platform.streaming.telemetry_silver_spark import main

if __name__ == "__main__":
    sys.exit(main())

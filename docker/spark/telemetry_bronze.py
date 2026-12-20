"""ODP-98: ``spark-submit`` entry point of the telemetry stream to Bronze.

The job lives in ``open_data_platform.streaming.telemetry_bronze_spark``; the
Compose service ``telemetry-bronze`` and ``make telemetry-bronze ARGS=…`` run
it through ``run_spark_kafka.sh``.
"""

from __future__ import annotations

import sys

from open_data_platform.streaming.telemetry_bronze_spark import main

if __name__ == "__main__":
    sys.exit(main())

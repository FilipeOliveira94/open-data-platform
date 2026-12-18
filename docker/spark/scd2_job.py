"""ODP-174: ``spark-submit`` entry point of the SCD Type 2 writer.

The job lives in ``open_data_platform.lakehouse.silver.scd2_spark``;
``medallion_build silver-scd2`` (``make live-scd2``) writes its plan file and
runs it through ``run_spark_kafka.sh``.
"""

from __future__ import annotations

import sys

from open_data_platform.lakehouse.silver.scd2_spark import main

if __name__ == "__main__":
    sys.exit(main())

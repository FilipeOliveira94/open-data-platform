"""ODP-46: ``spark-submit`` entry point of the olist_synth CDC consumer.

The job lives in ``open_data_platform.streaming.olist_synth_cdc_spark``;
``make cdc-stream ARGS=…`` runs it through ``run_spark_kafka.sh``.
"""

from __future__ import annotations

import sys

from open_data_platform.streaming.olist_synth_cdc_spark import main

if __name__ == "__main__":
    sys.exit(main())

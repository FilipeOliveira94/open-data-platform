"""Entry point of the ``telemetry-bronze`` container (ODP-219).

Runs the Spark job (``run_spark_kafka.sh telemetry_bronze.py``) with the given
mode, and ends a failure with one ``event=step_failed`` line
(``docs/architecture/failure-log.md``). The job cannot write it: it may have
been killed, or not have started, and Spark logs after the job's own code ends.

The cause is what the job left in its cause file. When that is missing or says
only that Spark failed, it is a listed word in Spark's error stream.

A stop of the container (``docker stop``) is not a failure and writes no line.
"""

from __future__ import annotations

import json
import os
import sys
import tempfile
from collections.abc import Sequence
from datetime import UTC, datetime
from pathlib import Path

from open_data_platform.lakehouse.child_failure import (
    SparkScan,
    run_process,
    silence_children,
    spark_cause,
)
from open_data_platform.step_failure import Failure, report, write_line
from open_data_platform.streaming.telemetry_bronze import CAUSE_FILE, SOURCE_ID

STEP = "telemetry-bronze"
LAYER = "bronze"
# The service runs for days: an error Spark logged longer ago did not end it.
MEMORY_SECONDS = 120.0
_VAGUE = {"", "spark_error", "unexpected"}


def failure_of(status: int, left: dict[str, str], run_id: str) -> Failure:
    """The line's fields: what the job ``left``, else Spark's error stream."""
    error_type, message = left.get("error_type", ""), left.get("message", "")
    if error_type in _VAGUE:
        found, detail = spark_cause(status)
        if not error_type or found != "spark_error":
            error_type = found
        text = message or f"the Spark job ended with status {int(status)}"
        message = ": ".join(filter(None, (text, detail)))
    return Failure(
        error_type=error_type,
        message=message,
        run_id=run_id,
        step=STEP,
        layer=LAYER,
        source_id=SOURCE_ID,
        dataset=left.get("dataset", ""),
    )


def main(argv: Sequence[str] | None = None) -> int:
    args = list(sys.argv[1:] if argv is None else argv)
    run_id = f"{datetime.now(UTC):%Y-%m-%dT%H:%M:%SZ}"
    job = Path(os.environ.get("ODP_SPARK_DIR", "/opt/odp/spark")) / "run_spark_kafka.sh"
    try:
        with tempfile.TemporaryDirectory(prefix="odp-telemetry-bronze-") as folder:
            cause = Path(folder) / "cause.json"
            status = run_process(
                ["bash", str(job), "telemetry_bronze.py", *args],
                {**os.environ, CAUSE_FILE: str(cause)},
                SparkScan(memory=MEMORY_SECONDS),
            )
            left = json.loads(cause.read_text("utf-8")) if cause.is_file() else {}
    except (Exception, KeyboardInterrupt) as exc:  # noqa: BLE001
        silence_children()
        report(exc, step=STEP, layer=LAYER, source_id=SOURCE_ID, run_id=run_id)
        return 1
    if status == 0:
        return 0
    silence_children()
    write_line(failure_of(status, left, run_id))
    return status if status > 0 else 1


if __name__ == "__main__":
    sys.exit(main())

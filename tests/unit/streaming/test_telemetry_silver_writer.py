"""The telemetry Silver writer asks Iceberg for sorted writes (ODP-207).

Spark is not in the unit environment, so the frame is a stand-in; the Spark
test (``tests/integration/lakehouse/test_telemetry_silver_spark.py``) checks
the plans that Spark runs.
"""

from __future__ import annotations

import sys
from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from open_data_platform.streaming import telemetry_silver_rules as r
from open_data_platform.streaming import telemetry_silver_spark as job

HOUR = datetime(2026, 12, 20, 5, tzinfo=UTC)


@pytest.mark.parametrize("dataset", r.COLUMNS)
def test_an_overwrite_turns_fanout_off_on_tables_without_the_property(
    monkeypatch: pytest.MonkeyPatch, dataset: str
) -> None:
    """A table created before ODP-207 has no ``write.spark.fanout.enabled``:
    only the write option keeps its writes at one open file per task."""
    monkeypatch.setitem(sys.modules, "pyspark", MagicMock())
    monkeypatch.setitem(sys.modules, "pyspark.sql", MagicMock())
    frame = MagicMock()
    monkeypatch.setattr(job, "_typed", lambda _frame, _dataset: frame)
    plan = SimpleNamespace(full_rebuild=False, silver_namespace="silver")

    job.Writer(MagicMock(), plan, lambda _message: None).hours(dataset, frame, [HOUR])

    frame.writeTo.assert_called_once_with(r.qualified(dataset))
    writer = frame.writeTo.return_value
    writer.option.assert_called_once_with("fanout-enabled", "false")
    writer.option.return_value.overwrite.assert_called_once()
    writer.overwrite.assert_not_called()

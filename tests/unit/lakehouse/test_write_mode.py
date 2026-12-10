"""Write-mode defaults and the modes each layer implements (ADR-0024, ODP-133)."""

from __future__ import annotations

import pytest

from open_data_platform.lakehouse.write_mode import (
    BRONZE_WRITE_MODE,
    BRONZE_WRITE_MODES,
    REBUILD_WRITE_MODE,
    SILVER_WRITE_MODE,
    SILVER_WRITE_MODES,
    WriteMode,
    WriteModeError,
    require_mode,
)


def test_layer_defaults() -> None:
    assert BRONZE_WRITE_MODE is WriteMode.INCREMENTAL_APPEND
    assert SILVER_WRITE_MODE is WriteMode.FULL_OVERWRITE
    assert REBUILD_WRITE_MODE is WriteMode.FULL_OVERWRITE


def test_each_layer_implements_its_modes_and_no_placeholder_is_left() -> None:
    assert {mode.value for mode in WriteMode} == {
        "full_overwrite",
        "incremental_append",
        "incremental_merge",
    }
    assert BRONZE_WRITE_MODES == {
        WriteMode.FULL_OVERWRITE,
        WriteMode.INCREMENTAL_APPEND,
    }
    assert SILVER_WRITE_MODES == {
        WriteMode.FULL_OVERWRITE,
        WriteMode.INCREMENTAL_MERGE,
    }


def test_a_mode_outside_the_layer_fails_loudly() -> None:
    require_mode(WriteMode.INCREMENTAL_MERGE, SILVER_WRITE_MODES, context="a.b")
    with pytest.raises(WriteModeError, match=r"a\.b: write_mode 'incremental_merge'"):
        require_mode(WriteMode.INCREMENTAL_MERGE, BRONZE_WRITE_MODES, context="a.b")
    with pytest.raises(WriteModeError, match="incremental_append"):
        require_mode(WriteMode.INCREMENTAL_APPEND, SILVER_WRITE_MODES, context="a.b")

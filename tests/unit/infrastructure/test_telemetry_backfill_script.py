"""scripts/telemetry_backfill.sh and its topic settings, against a fake docker."""

from __future__ import annotations

import os
import subprocess
from pathlib import Path

import pytest
import yaml

from open_data_platform.streaming.telemetry_silver_rules import (
    LastRun,
    Snapshots,
    decide,
)

ROOT = Path(__file__).resolve().parents[3]
SCRIPT = ROOT / "scripts" / "telemetry_backfill.sh"
TOPICS = ROOT / "docker" / "kafka" / "create-topics.sh"

# Logs what Compose was asked for with the two topic settings, and exits with
# FAKE_STATUS when the call contains FAKE_MATCH.
_FAKE_DOCKER = """#!/usr/bin/env bash
args="$*"
args="${args#compose --profile streaming --profile lakehouse --profile telemetry }"
case "$args" in
  "ps "*) printf '%s\\n' kafka ${FAKE_RUNNING:-}; exit "${FAKE_PS:-0}" ;;
  *get-offsets*) echo "topic:0:${FAKE_END:-5}"; exit "${FAKE_OFFSETS:-0}" ;;
  *information_schema*) echo bioguardia_telemetry__readings; exit 0 ;;
  *"count(*)"*) echo "${FAKE_ROWS:-0}"; exit 0 ;;
esac
case "$args" in
  *"telemetry_silver run"*) echo "${FAKE_SILVER:-run: new Bronze snapshots}" ;;
esac
settings="$ODP_KAFKA_RETENTION_HOURS $ODP_KAFKA_SEGMENT_HOURS"
echo "$settings ${ODP_BIOGUARDIA_SEED:-unset} $args" >> "$FAKE_LOG"
[[ -z "${FAKE_MATCH:-}" || "$args" != *"$FAKE_MATCH"* ]] || exit "$FAKE_STATUS"
"""


def _run(
    tmp_path: Path, *args: str, **extra: str
) -> tuple[subprocess.CompletedProcess[str], list[str]]:
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    docker = bin_dir / "docker"
    docker.write_text(_FAKE_DOCKER, encoding="utf-8")
    docker.chmod(0o755)
    log = tmp_path / "docker.log"
    env = {k: v for k, v in os.environ.items() if not k.startswith("ODP_")}
    env |= {"PATH": f"{bin_dir}:{env['PATH']}", "FAKE_LOG": str(log), **extra}
    result = subprocess.run(
        ["bash", str(SCRIPT), *args],
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    calls = log.read_text(encoding="utf-8").splitlines() if log.exists() else []
    return result, calls


def _steps(calls: list[str]) -> list[str]:
    """The run calls, shortened to what differs."""
    out = []
    for call in calls:
        words = call.split()[3:]
        if words[0] != "run" or words[-1] == "kafka-init":
            continue
        out.append(" ".join(w for w in words[3:] if "end.txt" not in w and w != "-v"))
    return out


def test_pieces_run_in_order_and_silver_is_labelled_by_the_last_day(
    tmp_path: Path,
) -> None:
    result, calls = _run(
        tmp_path, "2026-10-29", "2026-11-06", "history", ODP_BIOGUARDIA_SEED="7"
    )
    assert result.returncode == 0, result.stderr
    silver = "spark python -m open_data_platform.streaming.telemetry_silver"
    assert _steps(calls) == [
        "bioguardia-telemetry telemetry backfill --start 2026-10-29 --end 2026-11-04",
        "telemetry-bronze drain",
        "telemetry-bronze check --broker-end --from-start",
        f"{silver} run --run-label history-20261104",
        f"{silver} check",
        "bioguardia-telemetry telemetry backfill --start 2026-11-05 --end 2026-11-06",
        "telemetry-bronze drain",
        "telemetry-bronze check --broker-end --from-start",
        f"{silver} run --run-label history-20261106",
        f"{silver} check",
    ]
    # Compose may run kafka-init at any call, so each one carries the settings,
    # and the caller's seed wins over .env.example.
    for call in calls:
        retention, segment, seed, *_ = call.split()
        assert int(retention) > 30 * 24
        assert (segment, seed) == ("168", "7")
    assert "done: 2026-10-29 to 2026-11-06" in result.stdout


def test_nothing_new_in_silver_is_not_a_failure(tmp_path: Path) -> None:
    result, calls = _run(
        tmp_path,
        "2026-10-29",
        "2026-10-30",
        FAKE_MATCH="telemetry_silver",
        FAKE_STATUS="99",
        FAKE_SILVER=f"{_decision(open_check=False)}; bronze readings 1",
    )
    assert result.returncode == 0, result.stderr
    assert len(_steps(calls)) == 5


def _decision(*, open_check: bool) -> str:
    """What telemetry Silver says when it exits 99."""
    now = Snapshots(readings=1, health=1, alerts=1, devices=1)
    last = None if open_check else LastRun("run", now, None)
    found = decide(last, now, devices_check_open=open_check)
    return f"{found.action}: {found.reason}"


def test_silver_waiting_for_the_devices_check_is_a_failure(tmp_path: Path) -> None:
    waiting = _decision(open_check=True)
    assert waiting.startswith("wait:")
    result, calls = _run(
        tmp_path,
        "2026-10-29",
        "2026-10-30",
        FAKE_MATCH="telemetry_silver run",
        FAKE_STATUS="99",
        FAKE_SILVER=waiting,
    )
    assert result.returncode == 1
    assert "FAIL 2026-10-30 silver: exit 1" in result.stderr
    assert len(_steps(calls)) == 4


@pytest.mark.parametrize(("end", "rows", "ok"), [(0, 0, 1), (0, 9, 0), (5, 9, 1)])
def test_empty_topics_need_an_empty_bronze(
    tmp_path: Path, end: int, rows: int, ok: int
) -> None:
    result, calls = _run(
        tmp_path, "2026-10-29", "2026-10-30", FAKE_END=str(end), FAKE_ROWS=str(rows)
    )
    assert (result.returncode == 0) == bool(ok)
    assert bool(_steps(calls)) == bool(ok)  # refused before anything is sent
    if not ok:
        assert "use fresh volumes" in result.stderr
        assert "To resume" not in result.stderr  # the same call would fail again


def test_unread_broker_offsets_are_a_failure(tmp_path: Path) -> None:
    result, calls = _run(tmp_path, "2026-10-29", "2026-10-30", FAKE_OFFSETS="1")
    assert result.returncode == 1
    assert _steps(calls) == []


@pytest.mark.parametrize(
    ("match", "status", "stage", "steps"),
    [
        ("telemetry backfill", "1", "publish", 1),
        ("drain", "99", "drain", 2),
        ("bronze check", "1", "check", 3),
        ("telemetry_silver run", "1", "silver", 4),
        ("telemetry_silver check", "1", "silver-check", 5),
    ],
)
def test_the_first_failure_stops_the_run_and_names_the_stage(
    tmp_path: Path, match: str, status: str, stage: str, steps: int
) -> None:
    result, calls = _run(
        tmp_path, "2026-10-29", "2026-11-06", FAKE_MATCH=match, FAKE_STATUS=status
    )
    assert result.returncode == 1
    assert f"FAIL 2026-11-04 {stage}: exit {status}. To resume" in result.stderr
    assert len(_steps(calls)) == steps


@pytest.mark.parametrize("service", ["bioguardia-telemetry", "telemetry-bronze"])
def test_a_running_live_service_is_refused(tmp_path: Path, service: str) -> None:
    result, calls = _run(tmp_path, "2026-10-29", "2026-10-30", FAKE_RUNNING=service)
    assert result.returncode == 1
    assert f"stop {service} first" in result.stderr
    assert calls == []


def test_services_that_cannot_be_listed_are_a_failure(tmp_path: Path) -> None:
    result, calls = _run(tmp_path, "2026-10-29", "2026-10-30", FAKE_PS="1")
    assert result.returncode == 1
    assert calls == []


@pytest.mark.parametrize(
    ("args", "piece", "message"),
    [
        (("2026-10-30", "2026-10-29"), "7", "is before"),
        (("2026-10-29", "2999-01-01"), "7", "is not over yet"),
        (("2026-10-29", "tomorrow"), "7", "not a date"),
        (("2026-02-30", "2026-10-29"), "7", "not a date"),
        (("2026-10-29", "2026-10-30"), "8", "must be 1 to 7"),
        (("2026-10-29",), "7", "usage"),
    ],
)
def test_bad_arguments_start_nothing(
    tmp_path: Path, args: tuple[str, ...], piece: str, message: str
) -> None:
    result, calls = _run(tmp_path, *args, ODP_BACKFILL_PIECE_DAYS=piece)
    assert result.returncode != 0
    assert message in result.stderr
    assert calls == []


@pytest.mark.parametrize(
    ("hours", "segment_ms"), [(None, 3_600_000), ("168", 604_800_000)]
)
def test_topics_keep_one_hour_segments_unless_told_otherwise(
    tmp_path: Path, hours: str | None, segment_ms: int
) -> None:
    for tool in ("kafka-topics.sh", "kafka-configs.sh"):
        fake = tmp_path / tool
        fake.write_text('#!/usr/bin/env bash\necho "$@"\n', encoding="utf-8")
        fake.chmod(0o755)
    script = TOPICS.read_text(encoding="utf-8")
    assert "bin=/opt/kafka/bin\n" in script
    env = {"PATH": os.environ["PATH"], "RETENTION_HOURS": "72"}
    if hours:
        env["SEGMENT_HOURS"] = hours
    result = subprocess.run(
        ["bash", "-c", script.replace("bin=/opt/kafka/bin", f"bin={tmp_path}")],
        env=env,
        capture_output=True,
        text=True,
        check=True,
    )
    readings = [
        line
        for line in result.stdout.splitlines()
        if "bioguardia.telemetry.readings.v1" in line and "describe" not in line
    ]
    assert len(readings) == 2  # create, then alter for a topic that exists
    for line in readings:
        assert f"segment.ms={segment_ms}" in line
        assert "retention.ms=259200000" in line


def test_the_segment_setting_defaults_to_one_hour() -> None:
    compose = yaml.safe_load((ROOT / "docker-compose.yml").read_text(encoding="utf-8"))
    environment = compose["services"]["kafka-init"]["environment"]
    assert environment["SEGMENT_HOURS"] == "${ODP_KAFKA_SEGMENT_HOURS:-1}"
    example = (ROOT / ".env.example").read_text(encoding="utf-8").splitlines()
    assert "ODP_KAFKA_SEGMENT_HOURS=1" in example


def test_make_target_leaves_seed_and_scale_to_the_caller() -> None:
    makefile = (ROOT / "Makefile").read_text(encoding="utf-8")
    recipe = makefile.split("\ntelemetry-backfill:", 1)[1].split("\n\n", 1)[0]
    assert "scripts/telemetry_backfill.sh" in recipe
    assert ".env" not in recipe
    assert ".env.example" not in SCRIPT.read_text(encoding="utf-8")

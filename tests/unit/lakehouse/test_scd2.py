"""SCD Type 2 rules of the BioGuardia dimensions (ODP-173, part of ODP-96).

Pure Python: no Spark, Trino or MinIO. Each acceptance case of ODP-96 has a
test here; the property tests check that the incremental path, applied one
execution at a time, in chunks or from nothing, equals the declarative
oracle. All values are synthetic.
"""

from __future__ import annotations

import random
from datetime import date, datetime, timedelta
from decimal import Decimal

import pytest

from open_data_platform.contracts.load import load_contracts
from open_data_platform.lakehouse.silver.scd2 import (
    LOCAL,
    SPECS,
    UPDATED_AT,
    Execution,
    Scd2Error,
    Scd2Spec,
    Step,
    Version,
    apply_history,
    apply_key,
    apply_snapshot,
    as_of,
    as_of_join_sql,
    derive_versions,
    plan_executions,
    without_lineage,
)

DEVICES = SPECS["devices"]
STAFF = SPECS["staff"]
ZONES = SPECS["zones"]
RESERVES = SPECS["reserves"]


def at(day: str, hour: int = 0, minute: int = 0) -> datetime:
    return datetime.combine(
        date.fromisoformat(day), datetime.min.time(), LOCAL
    ).replace(hour=hour, minute=minute)


def steps(*ids: str) -> list[Step]:
    """Consecutive steps, as the planner gives them from an empty table."""
    return list(plan_executions(ids).steps)


def device(**changes: object) -> dict[str, object]:
    row: dict[str, object] = {
        "device_id": "SMK-000001",
        "calibration_offset": Decimal("0.5000"),
        "calibration_gain": Decimal("1.0000"),
        "calibrated_at": at("2026-09-10", 10),
        "status": "active",
        "status_changed_at": at("2026-09-01", 8),
        "decommissioned_on": None,
        "zone_id": "ZON-000001",
        "reserve_id": "RSV-0001",
        "lat": Decimal("-23.000000"),
        "lon": Decimal("-45.000000"),
        "device_type": "smoke_heat",
        "model": "M1",
        "installed_on": date(2026, 1, 5),
        "firmware_version": "1.0",
        "power_source": None,
        UPDATED_AT: at("2026-09-10", 11),
    }
    row.update(changes)
    return row


def staff(**changes: object) -> dict[str, object]:
    row: dict[str, object] = {
        "staff_id": "STF-0000001",
        "assigned_reserve_id": "RSV-0001",
        "team_code": "T1",
        "assignment_effective_from": date(2026, 9, 1),
        "role": "ranger",
        "status": "active",
        UPDATED_AT: at("2026-09-01", 9),
    }
    row.update(changes)
    return row


def run(spec: Scd2Spec, *snapshots: tuple[str, list[dict[str, object]]]):
    """Apply snapshots in order from an empty table; key to versions."""
    plan = steps(*(execution for execution, _rows in snapshots))
    history = [
        (step, {row[spec.key]: row for row in rows})
        for step, (_e, rows) in zip(plan, snapshots, strict=True)
    ]
    result = apply_history(spec, history)
    assert without_lineage(result) == without_lineage(derive_versions(spec, history))
    return result


def spans(versions: list[Version]) -> list[tuple[datetime, datetime | None, bool]]:
    return [(v.valid_from, v.valid_to, v.is_current) for v in versions]


def column(spec: Scd2Spec, version: Version, name: str) -> object:
    return version.values[spec.tracked.index(name)]


# -- specs against the contracts --------------------------------------------


def _contract(dataset: str):
    return next(
        c
        for c in load_contracts()
        if (c.source_id, c.dataset) == ("bioguardia_ops", dataset)
    )


@pytest.mark.parametrize("dataset", sorted(SPECS))
def test_spec_reads_only_contract_columns(dataset: str) -> None:
    spec = SPECS[dataset]
    contract = _contract(dataset)
    fields = {f.name: f for f in contract.fields}
    assert contract.update_pattern == "snapshot"
    assert contract.primary_key == (spec.key,)
    assert set(spec.read_columns) <= set(fields)
    assert len(set(spec.read_columns)) == len(spec.read_columns)
    assert UPDATED_AT not in spec.tracked
    assert spec.table_name == f"bioguardia_ops__{dataset}_scd2"


@pytest.mark.parametrize("dataset", ["devices", "species", "reserves", "zones"])
def test_spec_covers_every_column(dataset: str) -> None:
    """No contract column is left out of the history without a reason."""
    spec = SPECS[dataset]
    fields = {f.name for f in _contract(dataset).fields}
    assert set(spec.read_columns) == fields


def test_staff_reads_only_non_identifying_columns() -> None:
    fields = {f.name: f for f in _contract("staff").fields}
    assert set(STAFF.tracked) == {
        "assigned_reserve_id",
        "team_code",
        "assignment_effective_from",
        "role",
        "status",
    }
    assert all(fields[c].classification != "pii" for c in STAFF.read_columns)
    pii = {name for name, f in fields.items() if f.classification == "pii"}
    assert pii and not pii & set(STAFF.read_columns)


# -- the planner ------------------------------------------------------------


def test_plan_empty_catalog() -> None:
    assert plan_executions([]).steps == ()
    plan = plan_executions([], applied=["2026-10-01-v1"], written="2026-10-02-v1")
    assert plan.steps == () and plan.behind == ()
    assert plan.watermark == Execution.parse("2026-10-02-v1")


def test_plan_nothing_past_the_watermark() -> None:
    plan = plan_executions(["2026-10-01-v1"], applied=["2026-10-01-v1"])
    assert plan.steps == () and plan.behind == ()


def test_plan_orders_by_date_and_chains_windows() -> None:
    plan = plan_executions(["2026-10-03-v1", "2026-10-01-v1", "2026-10-02-v2"])
    assert [s.execution.id for s in plan.steps] == [
        "2026-10-01-v1",
        "2026-10-02-v2",
        "2026-10-03-v1",
    ]
    assert plan.steps[0].window_start is None
    assert plan.steps[1].window_start == at("2026-10-02")
    assert plan.steps[2].window_start == at("2026-10-03")
    assert plan.steps[2].execution.end == at("2026-10-04")


def test_plan_late_older_execution_is_behind() -> None:
    plan = plan_executions(
        ["2026-10-01-v2", "2026-10-02-v1", "2026-10-03-v1"],
        applied=["2026-10-01-v1", "2026-10-02-v1"],
    )
    assert [s.execution.id for s in plan.steps] == ["2026-10-03-v1"]
    assert plan.steps[0].window_start == at("2026-10-03")
    assert [e.id for e in plan.behind] == ["2026-10-01-v2"]


def test_plan_version_2_shares_the_window_of_its_date() -> None:
    plan = plan_executions(
        ["2026-10-02-v2"], applied=["2026-10-01-v1", "2026-10-02-v1"]
    )
    [step] = plan.steps
    assert step.execution.id == "2026-10-02-v2"
    assert step.window_start == at("2026-10-02")  # the end of 10-01
    [first] = plan_executions(["2026-10-01-v2"], applied=["2026-10-01-v1"]).steps
    assert first.window_start is None  # a restated first date


def test_plan_retry_after_commit_without_audit_skips_older() -> None:
    """The table wrote 10-03 but the audit only has 10-01."""
    plan = plan_executions(
        ["2026-10-02-v1", "2026-10-03-v1", "2026-10-04-v1"],
        applied=["2026-10-01-v1"],
        written="2026-10-03-v1",
    )
    assert [s.execution.id for s in plan.steps] == ["2026-10-04-v1"]
    assert plan.steps[0].window_start == at("2026-10-04")
    assert [e.id for e in plan.behind] == ["2026-10-02-v1"]


@pytest.mark.parametrize(
    "bad",
    [
        "2026-10-01",
        "2026-10-01-v0",
        "x-v1",
        "2026-10-01-v1'",
        "2026-10-01-v1\n",
        "2026-13-01-v1",
        "２０２６-10-01-v1",  # full-width digits
    ],
)
def test_execution_id_is_checked_without_echo(bad: str) -> None:
    with pytest.raises(Scd2Error) as caught:
        Execution.parse(bad)
    assert bad not in str(caught.value)


# -- the cases of ODP-96 ----------------------------------------------------


def test_first_execution_opens_at_latest_dated_effective_time() -> None:
    result = run(DEVICES, ("2026-10-01-v1", [device()]))
    [only] = result["SMK-000001"]
    assert only.valid_from == at("2026-09-10", 10)  # calibrated_at > status time
    assert only.valid_to is None and only.is_current
    assert only.written_execution == "2026-10-01-v1"


def test_first_execution_without_dated_time_uses_updated_at() -> None:
    row = {c: None for c in RESERVES.read_columns}
    row.update(
        reserve_id="RSV-0001", reserve_name="R", **{UPDATED_AT: at("2026-08-01", 3)}
    )
    result = run(RESERVES, ("2026-10-01-v1", [row]))
    assert result["RSV-0001"][0].valid_from == at("2026-08-01", 3)


def test_new_key_later_opens_inside_its_window() -> None:
    new = device(
        device_id="SMK-000002",
        calibrated_at=at("2026-10-02", 9),
        status_changed_at=at("2026-10-02", 9),
        **{UPDATED_AT: at("2026-10-02", 9)},
    )
    old_dates = device(
        device_id="SMK-000003",
        calibrated_at=at("2026-09-01"),
        status_changed_at=at("2026-09-01"),
    )
    result = run(
        DEVICES,
        ("2026-10-01-v1", [device()]),
        ("2026-10-02-v1", [device(), new, old_dates]),
    )
    assert result["SMK-000002"][0].valid_from == at("2026-10-02", 9)
    assert result["SMK-000003"][0].valid_from == at("2026-10-02")  # window start


def test_late_calibration_with_a_relocation_in_between() -> None:
    """The late calibration shortens the old one; the move keeps its zone."""
    moved = {"zone_id": "ZON-000002", UPDATED_AT: at("2026-10-02", 12)}
    late = {
        "calibration_gain": Decimal("1.2000"),
        "calibration_offset": Decimal("0.1000"),
        "calibrated_at": at("2026-10-01", 8),
        UPDATED_AT: at("2026-10-03", 9),
    }
    result = run(
        DEVICES,
        ("2026-10-01-v1", [device()]),
        ("2026-10-02-v1", [device(**moved)]),
        ("2026-10-03-v1", [device(**{**moved, **late})]),
    )
    versions = result["SMK-000001"]
    assert spans(versions) == [
        (at("2026-09-10", 10), at("2026-10-01", 8), False),
        (at("2026-10-01", 8), at("2026-10-02", 12), False),
        (at("2026-10-02", 12), None, True),
    ]
    zones = [column(DEVICES, v, "zone_id") for v in versions]
    gains = [column(DEVICES, v, "calibration_gain") for v in versions]
    assert zones == ["ZON-000001", "ZON-000001", "ZON-000002"]
    assert gains == [Decimal("1.0000"), Decimal("1.2000"), Decimal("1.2000")]
    assert [v.updated_at for v in versions] == [
        at("2026-09-10", 11),
        at("2026-10-03", 9),
        at("2026-10-03", 9),
    ]
    assert [v.written_execution for v in versions] == ["2026-10-03-v1"] * 3


def test_as_of_calibrated_value_differs_from_the_current_row() -> None:
    late = {
        "calibration_gain": Decimal("1.2000"),
        "calibration_offset": Decimal("0.1000"),
        "calibrated_at": at("2026-10-01", 8),
        UPDATED_AT: at("2026-10-03", 9),
    }
    result = run(
        DEVICES,
        ("2026-10-01-v1", [device()]),
        ("2026-10-03-v1", [device(**late)]),
    )
    versions = result["SMK-000001"]
    reading_time, raw = at("2026-10-01", 6), Decimal("10")

    def calibrated(version: Version) -> object:
        gain = column(DEVICES, version, "calibration_gain")
        offset = column(DEVICES, version, "calibration_offset")
        return raw * gain + offset  # type: ignore[operator]

    valid = as_of(versions, reading_time)
    current = next(v for v in versions if v.is_current)
    assert valid is not None and valid is not current
    assert calibrated(valid) == Decimal("10.5")
    assert calibrated(current) == Decimal("12.1")
    assert as_of(versions, at("2026-09-01")) is None  # before the first version


def test_future_move_turns_current_on_a_run_without_change() -> None:
    move = {
        "assigned_reserve_id": "RSV-0002",
        "team_code": "T9",
        "assignment_effective_from": date(2026, 10, 10),
        UPDATED_AT: at("2026-10-03", 15),
    }
    plan = steps(*[f"2026-10-{d:02d}-v1" for d in range(1, 11)])
    rows = [staff()] * 2 + [staff(**move)] * 8
    state: dict[str, list[Version]] = {}
    seen = []
    for step, row in zip(plan, rows, strict=True):
        changed = apply_snapshot(STAFF, state, {"STF-0000001": row}, step)
        state.update(changed)
        seen.append(sorted(changed))
    versions = state["STF-0000001"]
    assert spans(versions) == [
        (at("2026-09-01"), at("2026-10-10"), False),
        (at("2026-10-10"), None, True),
    ]
    assert column(STAFF, versions[1], "assigned_reserve_id") == "RSV-0002"
    # Stored on 10-03, untouched until the 10-09 run, whose window reaches 10-10.
    assert seen[3:8] == [[]] * 5
    assert seen[8] == ["STF-0000001"]
    assert versions[1].written_execution == "2026-10-09-v1"
    history = [(s, {"STF-0000001": r}) for s, r in zip(plan, rows, strict=True)]
    assert without_lineage(state) == without_lineage(derive_versions(STAFF, history))


def test_future_move_is_pending_before_its_date() -> None:
    move = {
        "assigned_reserve_id": "RSV-0002",
        "assignment_effective_from": date(2026, 10, 10),
        UPDATED_AT: at("2026-10-03", 15),
    }
    result = run(
        STAFF, ("2026-10-01-v1", [staff()]), ("2026-10-03-v1", [staff(**move)])
    )
    assert spans(result["STF-0000001"]) == [
        (at("2026-09-01"), at("2026-10-10"), True),
        (at("2026-10-10"), None, False),
    ]


def test_first_execution_with_a_future_move_has_only_the_pending_version() -> None:
    row = staff(assignment_effective_from=date(2026, 10, 10))
    result = run(STAFF, ("2026-10-01-v1", [row]))
    assert spans(result["STF-0000001"]) == [(at("2026-10-10"), None, False)]


def test_cancelled_future_move_merges_back() -> None:
    """HR withdraws the move: one version again, written by the withdrawal."""
    move = {
        "assigned_reserve_id": "RSV-0002",
        "assignment_effective_from": date(2026, 10, 10),
        UPDATED_AT: at("2026-10-03", 15),
    }
    result = run(
        STAFF,
        ("2026-10-01-v1", [staff()]),
        ("2026-10-03-v1", [staff(**move)]),
        ("2026-10-05-v1", [staff(**{UPDATED_AT: at("2026-10-05", 10)})]),
    )
    [only] = result["STF-0000001"]
    assert (only.valid_from, only.valid_to, only.is_current) == (
        at("2026-09-01"),
        None,
        True,
    )
    assert only.updated_at == at("2026-10-05", 10)
    assert only.written_execution == "2026-10-05-v1"


def test_absent_row_closes_and_removes_pending() -> None:
    move = {
        "assigned_reserve_id": "RSV-0002",
        "assignment_effective_from": date(2026, 10, 10),
        UPDATED_AT: at("2026-10-03", 15),
    }
    result = run(
        STAFF,
        ("2026-10-01-v1", [staff()]),
        ("2026-10-03-v1", [staff(**move)]),
        ("2026-10-05-v1", []),
    )
    [closed] = result["STF-0000001"]
    assert (closed.valid_from, closed.valid_to, closed.is_current) == (
        at("2026-09-01"),
        at("2026-10-04"),  # the window start: the end of 10-03
        False,
    )
    assert closed.written_execution == "2026-10-05-v1"


def test_absent_key_stays_closed_and_unwritten() -> None:
    result = run(
        DEVICES,
        ("2026-10-01-v1", [device()]),
        ("2026-10-02-v1", []),
        ("2026-10-03-v1", []),
    )
    [closed] = result["SMK-000001"]
    assert closed.valid_to == at("2026-10-02")
    assert closed.written_execution == "2026-10-02-v1"


def test_repeated_snapshot_and_version_2_add_nothing() -> None:
    first = run(DEVICES, ("2026-10-01-v1", [device()]))
    [step] = plan_executions(["2026-10-01-v2"], applied=["2026-10-01-v1"]).steps
    again = apply_snapshot(DEVICES, first, {"SMK-000001": device()}, step)
    assert all(again[key] == first[key] for key in again)
    [step2] = plan_executions(["2026-10-02-v1"], applied=["2026-10-01-v1"]).steps
    assert apply_snapshot(DEVICES, first, {"SMK-000001": device()}, step2) == {}


def test_version_2_dropping_a_key_then_its_return_is_a_new_life() -> None:
    """Review finding: no zero-length gap may join the two lives."""
    t2 = {
        "team_code": "T2",
        "assignment_effective_from": date(2026, 9, 15),
        UPDATED_AT: at("2026-10-02", 9),
    }
    t3 = {
        "team_code": "T3",
        "assignment_effective_from": date(2026, 9, 20),
        UPDATED_AT: at("2026-10-03", 9),
    }
    result = run(
        STAFF,
        ("2026-09-30-v1", [staff()]),
        ("2026-10-01-v1", [staff()]),
        ("2026-10-01-v2", []),
        ("2026-10-02-v1", [staff(**t2)]),
        ("2026-10-03-v1", [staff(**t3)]),
    )
    versions = result["STF-0000001"]
    assert spans(versions) == [
        (at("2026-09-01"), at("2026-10-01"), False),  # closed at the end of 09-30
        (at("2026-10-02"), None, True),
    ]
    assert column(STAFF, versions[1], "team_code") == "T3"
    # The first date restated without the key: it never existed.
    result = run(
        STAFF,
        ("2026-10-01-v1", [staff()]),
        ("2026-10-01-v2", []),
        ("2026-10-02-v1", [staff(**t2)]),
        ("2026-10-03-v1", [staff(**t3)]),
    )
    assert spans(result["STF-0000001"]) == [(at("2026-10-02"), None, True)]


def test_version_3_restoring_a_dropped_key_resumes_its_life() -> None:
    moved = {"team_code": "T2", UPDATED_AT: at("2026-10-02", 9)}
    result = run(
        STAFF,
        ("2026-10-01-v1", [staff()]),
        ("2026-10-02-v1", [staff(**moved)]),
        ("2026-10-02-v2", []),
        ("2026-10-02-v3", [staff(**moved)]),
    )
    # Back at its close (zero-length gap): one life, no second first sight.
    # The team is dated by the unchanged 09-01 assignment, so T2 holds
    # from the life's start.
    versions = result["STF-0000001"]
    assert spans(versions) == [(at("2026-09-01"), None, True)]
    assert column(STAFF, versions[0], "team_code") == "T2"


def test_reapplying_the_same_execution_is_idempotent() -> None:
    late = {"calibrated_at": at("2026-10-01", 8), "calibration_gain": Decimal("2")}
    plan = steps("2026-10-01-v1", "2026-10-03-v1")
    state = apply_history(
        DEVICES,
        [
            (plan[0], {"SMK-000001": device()}),
            (plan[1], {"SMK-000001": device(**late)}),
        ],
    )
    versions = apply_key(
        DEVICES, "SMK-000001", state["SMK-000001"], device(**late), plan[1]
    )
    assert versions == state["SMK-000001"]


def test_untracked_columns_add_no_version() -> None:
    """Staff contacts are never read; zones' monthly date only dates the class."""
    noisy = staff(email="someone@mail.example", **{UPDATED_AT: at("2026-10-02", 10)})
    result = run(STAFF, ("2026-10-01-v1", [staff()]), ("2026-10-02-v1", [noisy]))
    assert len(result["STF-0000001"]) == 1
    zone = {c: None for c in ZONES.read_columns}
    zone.update(
        zone_id="ZON-000001",
        fire_risk_class="low",
        risk_assessed_on=date(2026, 10, 1),
        **{UPDATED_AT: at("2026-08-01", 4)},
    )
    same_class = {**zone, "risk_assessed_on": date(2026, 11, 1)}
    new_class = {
        **zone,
        "fire_risk_class": "high",
        "risk_assessed_on": date(2026, 11, 1),
    }
    result = run(
        ZONES,
        ("2026-10-01-v1", [zone]),
        ("2026-11-01-v1", [same_class]),
        ("2026-11-02-v1", [same_class]),
    )
    assert len(result["ZON-000001"]) == 1
    result = run(ZONES, ("2026-10-31-v1", [zone]), ("2026-11-01-v1", [new_class]))
    assert spans(result["ZON-000001"])[1] == (at("2026-11-01"), None, True)


def test_corrected_class_on_its_own_date_merges_back() -> None:
    """A risk class corrected back, dated the same 1st: one version again."""
    zone = {c: None for c in ZONES.read_columns}
    zone.update(
        zone_id="ZON-000001",
        fire_risk_class="low",
        risk_assessed_on=date(2026, 10, 1),
        **{UPDATED_AT: at("2026-10-01", 4)},
    )
    high = {**zone, "fire_risk_class": "high", "risk_assessed_on": date(2026, 11, 1)}
    corrected = {
        **zone,
        "risk_assessed_on": date(2026, 11, 1),
        UPDATED_AT: at("2026-11-02", 9),
    }
    result = run(
        ZONES,
        ("2026-10-31-v1", [zone]),
        ("2026-11-01-v1", [high]),
        ("2026-11-02-v1", [corrected]),
    )
    [only] = result["ZON-000001"]
    assert (only.valid_from, only.valid_to) == (at("2026-10-01"), None)
    assert only.updated_at == at("2026-11-02", 9)


def test_two_changes_in_one_day_keep_the_end_of_day_state() -> None:
    """Maintenance that starts and ends inside 10-02 never shows."""
    back = device(
        status_changed_at=at("2026-10-02", 18), **{UPDATED_AT: at("2026-10-02", 18)}
    )
    result = run(DEVICES, ("2026-10-01-v1", [device()]), ("2026-10-02-v1", [back]))
    versions = result["SMK-000001"]
    assert [column(DEVICES, v, "status") for v in versions] == ["active", "active"]
    assert versions[1].valid_from == at("2026-10-02", 18)


def test_undated_change_takes_updated_at_or_the_window_start() -> None:
    firmware = device(firmware_version="2.0")  # updated_at does not move
    result = run(DEVICES, ("2026-10-01-v1", [device()]), ("2026-10-02-v1", [firmware]))
    assert result["SMK-000001"][1].valid_from == at("2026-10-02")
    moved = device(zone_id="ZON-000002", **{UPDATED_AT: at("2026-10-02", 7)})
    result = run(DEVICES, ("2026-10-01-v1", [device()]), ("2026-10-02-v1", [moved]))
    assert result["SMK-000001"][1].valid_from == at("2026-10-02", 7)
    # The window is (start, end]: an updated_at at its very end is inside.
    edge = device(zone_id="ZON-000002", **{UPDATED_AT: at("2026-10-03")})
    result = run(DEVICES, ("2026-10-01-v1", [device()]), ("2026-10-02-v1", [edge]))
    assert result["SMK-000001"][1].valid_from == at("2026-10-03")
    assert result["SMK-000001"][1].is_current


def test_missing_day_widens_the_window() -> None:
    """10-12 never landed: changes of 10-12 and 10-13 meet in one window."""
    moved = device(zone_id="ZON-000002", **{UPDATED_AT: at("2026-10-12", 7)})
    both = {**moved, "firmware_version": "2.0", "model": "M2"}
    result = run(DEVICES, ("2026-10-11-v1", [device()]), ("2026-10-13-v1", [both]))
    versions = result["SMK-000001"]
    assert spans(versions)[1][0] == at("2026-10-12", 7)
    assert column(DEVICES, versions[1], "model") == "M2"


def test_change_before_the_first_version_is_clamped() -> None:
    early = device(calibrated_at=at("2026-08-01"), calibration_gain=Decimal("3"))
    result = run(DEVICES, ("2026-10-01-v1", [device()]), ("2026-10-02-v1", [early]))
    [only] = result["SMK-000001"]
    assert only.valid_from == at("2026-09-10", 10)
    assert column(DEVICES, only, "calibration_gain") == Decimal("3")


def test_reserve_manager_vacancy_is_an_undated_change() -> None:
    row = {c: None for c in RESERVES.read_columns}
    row.update(
        reserve_id="RSV-0001",
        manager_staff_id="STF-0000009",
        manager_assigned_on=date(2026, 5, 1),
        **{UPDATED_AT: at("2026-05-01", 9)},
    )
    vacant = {**row, "manager_staff_id": None, "manager_assigned_on": None}
    result = run(RESERVES, ("2026-10-01-v1", [row]), ("2026-10-02-v1", [vacant]))
    assert spans(result["RSV-0001"]) == [
        (at("2026-05-01"), at("2026-10-02"), False),
        (at("2026-10-02"), None, True),
    ]


def test_power_source_fills_every_version_then_versions_changes() -> None:
    moved = device(zone_id="ZON-000002", **{UPDATED_AT: at("2026-10-02", 7)})
    powered = {**moved, "power_source": "solar"}
    switched = {**powered, "power_source": "grid", UPDATED_AT: at("2026-10-04", 7)}
    result = run(
        DEVICES,
        ("2026-10-01-v1", [device()]),
        ("2026-10-02-v1", [moved]),
        ("2026-10-03-v1", [powered]),
    )
    assert [column(DEVICES, v, "power_source") for v in result["SMK-000001"]] == [
        "solar",
        "solar",
    ]
    result = run(
        DEVICES,
        ("2026-10-01-v1", [device()]),
        ("2026-10-02-v1", [moved]),
        ("2026-10-03-v1", [powered]),
        ("2026-10-04-v1", [switched]),
    )
    versions = result["SMK-000001"]
    assert len(versions) == 3 and versions[2].valid_from == at("2026-10-04", 7)
    assert column(DEVICES, versions[2], "power_source") == "grid"


def test_power_source_recorded_empty_is_versioned() -> None:
    """Review findings: solar, then empty, then grid keeps both the solar
    history and the recorded empty day."""
    solar = device(power_source="solar")
    lost = device(power_source=None, **{UPDATED_AT: at("2026-10-02", 7)})
    grid = device(power_source="grid", **{UPDATED_AT: at("2026-10-03", 7)})
    result = run(
        DEVICES,
        ("2026-10-01-v1", [solar]),
        ("2026-10-02-v1", [lost]),
        ("2026-10-03-v1", [grid]),
    )
    versions = result["SMK-000001"]
    assert spans(versions) == [
        (at("2026-09-10", 10), at("2026-10-02", 7), False),
        (at("2026-10-02", 7), at("2026-10-03", 7), False),
        (at("2026-10-03", 7), None, True),
    ]
    assert [column(DEVICES, v, "power_source") for v in versions] == [
        "solar",
        None,
        "grid",
    ]
    assert (
        column(DEVICES, as_of(versions, at("2026-10-02", 12)), "power_source") is None
    )


def test_backfill_stamps_every_version_it_fills() -> None:
    """Empty through a move, then solar: both versions get it and the stamp."""
    moved = device(zone_id="ZON-000002", **{UPDATED_AT: at("2026-10-02", 7)})
    solar = {**moved, "power_source": "solar", UPDATED_AT: at("2026-10-03", 7)}
    result = run(
        DEVICES,
        ("2026-10-01-v1", [device()]),
        ("2026-10-02-v1", [moved]),
        ("2026-10-03-v1", [solar]),
    )
    versions = result["SMK-000001"]
    assert spans(versions)[1][0] == at("2026-10-02", 7)
    assert [column(DEVICES, v, "power_source") for v in versions] == ["solar"] * 2
    # updated_at is the last row that set any of the version's values.
    assert [v.updated_at for v in versions] == [at("2026-10-03", 7)] * 2


def test_snapshot_row_missing_a_read_column_is_an_error() -> None:
    row = device()
    del row["firmware_version"]
    with pytest.raises(Scd2Error, match="lacks column firmware_version"):
        run(DEVICES, ("2026-10-01-v1", [row]))


def test_unchanged_versions_keep_their_written_execution() -> None:
    moved = device(zone_id="ZON-000002", **{UPDATED_AT: at("2026-10-02", 7)})
    again = {**moved, "zone_id": "ZON-000003", UPDATED_AT: at("2026-10-03", 7)}
    result = run(
        DEVICES,
        ("2026-10-01-v1", [device()]),
        ("2026-10-02-v1", [moved]),
        ("2026-10-03-v1", [again]),
    )
    assert [v.written_execution for v in result["SMK-000001"]] == [
        "2026-10-02-v1",
        "2026-10-03-v1",
        "2026-10-03-v1",
    ]


def test_naive_business_time_is_rejected_without_echo() -> None:
    naive = datetime(2026, 9, 10, 10, 0)  # noqa: DTZ001
    [step] = steps("2026-10-01-v1")
    with pytest.raises(Scd2Error) as caught:
        apply_key(DEVICES, "SMK-000001", (), device(calibrated_at=naive), step)
    assert "2026" not in str(caught.value) and "SMK" not in str(caught.value)


def test_overlapping_input_versions_are_rejected() -> None:
    [step] = steps("2026-10-01-v1")
    values = DEVICES.values(device())
    broken = [
        Version(
            "SMK-000001", values, None, at("2026-09-01"), at("2026-09-10"), False, ""
        ),
        Version("SMK-000001", values, None, at("2026-09-05"), None, True, ""),
    ]
    with pytest.raises(Scd2Error, match="overlap"):
        apply_key(DEVICES, "SMK-000001", broken, device(), step)


# -- as-of join SQL ---------------------------------------------------------


def test_as_of_join_sql_renders_identifiers_only() -> None:
    sql = as_of_join_sql(
        fact="r", at="event_time", dim="d", keys=[("device_id", "device_id")]
    )
    assert sql == (
        "d.device_id = r.device_id AND r.event_time >= d.valid_from"
        " AND (d.valid_to IS NULL OR r.event_time < d.valid_to)"
    )


@pytest.mark.parametrize(
    "bad",
    ["SMK-000001", "'x' OR 1=1", "Device", "a.b", "", "event_time\n"],
)
def test_as_of_join_sql_refuses_anything_but_an_identifier(bad: str) -> None:
    with pytest.raises(Scd2Error) as caught:
        as_of_join_sql(fact="r", at=bad, dim="d", keys=[("device_id", "device_id")])
    assert bad.strip() not in str(caught.value) or bad == ""
    with pytest.raises(Scd2Error):
        as_of_join_sql(fact="r", at="event_time", dim="d", keys=[])


# -- property tests: incremental equals the oracle --------------------------


def _random_history(seed: int, spec: Scd2Spec) -> list[tuple[Step, dict[str, dict]]]:
    """Snapshots with deletes, returns, reverts, missing days, and versions 2
    and 3 that repeat, change or drop rows of their date."""
    rng = random.Random(seed)
    keys = [f"K{i}" for i in range(5)]
    ids: list[str] = []
    day = date(2026, 10, 1)
    for _ in range(rng.randint(3, 9)):
        ids.append(f"{day.isoformat()}-v1")
        for version in (2, 3):
            if rng.random() < 0.2:
                ids.append(f"{day.isoformat()}-v{version}")
        day += timedelta(days=rng.choice([1, 1, 1, 2]))
    plan = plan_executions(ids).steps
    state: dict[str, dict[str, object]] = {}
    past: dict[str, list[dict[str, object]]] = {}
    history = []
    for step in plan:
        restated = step.execution.version > 1
        if restated and rng.random() < 0.4:
            history.append((step, {k: dict(v) for k, v in state.items()}))
            continue
        export_day = step.execution.export_date
        for key in keys:
            if rng.random() < (0.08 if restated else 0.15):
                state.pop(key, None)
                continue
            if restated and key not in state and rng.random() < 0.5:
                continue
            row = dict(state.get(key) or _fresh(spec, key, rng, export_day))
            if past.get(key) and rng.random() < 0.15:
                # Revert a group to an earlier row: cancelled moves, A-B-A.
                earlier = rng.choice(past[key])
                group = rng.choice(spec.groups)
                row.update({c: earlier[c] for c in group.columns})
            for column in spec.tracked:
                if rng.random() < 0.2:
                    row[column] = _value(column, rng, export_day)
            row[UPDATED_AT] = at(export_day.isoformat()) + timedelta(
                hours=rng.randint(-60, 23)
            )
            state[key] = row
            past.setdefault(key, []).append(dict(row))
        history.append((step, {k: dict(v) for k, v in state.items()}))
    return history


def _fresh(
    spec: Scd2Spec, key: str, rng: random.Random, day: date
) -> dict[str, object]:
    row: dict[str, object] = {c: _value(c, rng, day) for c in spec.read_columns}
    row[spec.key] = key
    return row


def _value(column: str, rng: random.Random, day: date) -> object:
    if column == "power_source":
        return rng.choice([None, None, "solar", "grid"])
    effective = {c for spec in SPECS.values() for c in spec.effective_columns}
    if column in effective and rng.random() < 0.1:
        return None
    if column.endswith("_at"):
        return at(day.isoformat()) + timedelta(hours=rng.randint(-150, 30))
    if column.endswith(("_on", "_from")):
        return day + timedelta(days=rng.randint(-8, 12))
    return rng.choice(["a", "b", "c"])


SEEDS = range(300)
ALL_SPECS = sorted(SPECS)


@pytest.mark.parametrize("dataset", ALL_SPECS)
def test_incremental_equals_the_oracle(dataset: str) -> None:
    spec = SPECS[dataset]
    for seed in SEEDS:
        history = _random_history(seed, spec)
        incremental = apply_history(spec, history)
        expected = without_lineage(derive_versions(spec, history))
        assert without_lineage(incremental) == expected, seed
        # Batches equal one at a time, write lineage (updated_at) included.
        cut = len(history) // 2
        batched = apply_history(spec, history[cut:], apply_history(spec, history[:cut]))
        assert without_lineage(batched, updated_at=True) == without_lineage(
            incremental, updated_at=True
        ), seed


@pytest.mark.parametrize("dataset", ALL_SPECS)
def test_narrowed_keys_equal_applying_every_key(dataset: str) -> None:
    """``affected_keys`` misses no key whose versions or flags change."""
    spec = SPECS[dataset]
    for seed in SEEDS:
        history = _random_history(seed, spec)
        every: dict[str, list[Version]] = {}
        narrowed: dict[str, list[Version]] = {}
        for step, rows in history:
            for key in set(every) | set(rows):
                every[key] = apply_key(
                    spec, key, every.get(key, ()), rows.get(key), step
                )
            narrowed.update(apply_snapshot(spec, narrowed, rows, step))
        # Every column, ``written_execution`` included.
        assert {k: v for k, v in narrowed.items() if v} == {
            k: v for k, v in every.items() if v
        }, seed


@pytest.mark.parametrize("dataset", ALL_SPECS)
def test_reapplying_the_last_step_changes_nothing(dataset: str) -> None:
    spec = SPECS[dataset]
    for seed in SEEDS:
        history = _random_history(seed, spec)
        state = apply_history(spec, history)
        step, rows = history[-1]
        again = apply_snapshot(spec, state, rows, step)
        assert all(again[key] == state.get(key, []) for key in again), seed


@pytest.mark.parametrize("dataset", ALL_SPECS)
def test_versions_never_overlap_and_one_is_current(dataset: str) -> None:
    spec = SPECS[dataset]
    for seed in SEEDS:
        history = _random_history(seed, spec)
        end = history[-1][0].execution.end
        for versions in apply_history(spec, history).values():
            for left, right in zip(versions, versions[1:], strict=False):
                assert left.valid_to is not None and left.valid_to <= right.valid_from
            assert sum(v.is_current for v in versions) <= 1
            for v in versions:
                assert v.is_current == (
                    v.valid_from <= end and (v.valid_to is None or end < v.valid_to)
                )

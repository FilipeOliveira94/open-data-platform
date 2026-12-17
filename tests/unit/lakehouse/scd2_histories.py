"""Random snapshot histories for the SCD Type 2 property tests (ODP-173, ODP-174).

Shared by ``test_scd2.py`` (the rules against the oracle) and
``test_scd2_writer.py`` (the writer's driver keys against applying every
key). ``SHAPES`` names every input shape the planner and ``apply_snapshot``
accept; ``shapes`` says which ones a history holds, so a test can assert the
generator still reaches all of them (lesson L302). All values are synthetic.
"""

from __future__ import annotations

import random
from collections.abc import Mapping, Sequence
from datetime import date, datetime, timedelta

from open_data_platform.lakehouse.silver.scd2 import (
    LOCAL,
    SPECS,
    UPDATED_AT,
    Scd2Spec,
    Step,
    plan_executions,
)

History = list[tuple[Step, dict[str, dict[str, object]]]]


def at(day: str, hour: int = 0, minute: int = 0) -> datetime:
    return datetime.combine(
        date.fromisoformat(day), datetime.min.time(), LOCAL
    ).replace(hour=hour, minute=minute)


def random_history(seed: int, spec: Scd2Spec) -> History:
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


SHAPES = frozenset(
    {
        "first sight",
        "change",
        "late change",
        "future change",
        "delete",
        "return",
        "version 2 drops a key",
        "version 3 restores a key",
        "version 2 repeats",
        "missing day",
        "backfill",
    }
)


def shapes(
    spec: Scd2Spec, history: Sequence[tuple[Step, Mapping[str, Mapping]]]
) -> set[str]:
    """The input shapes ``history`` holds (see ``SHAPES``)."""
    found: set[str] = set()
    seen: set[str] = set()
    previous: Mapping[str, Mapping] = {}
    previous_step: Step | None = None
    for step, rows in history:
        version = step.execution.version
        if (
            previous_step is not None
            and (step.execution.export_date - previous_step.execution.export_date).days
            > 1
        ):
            found.add("missing day")
        if version > 1 and dict(rows) == dict(previous):
            found.add("version 2 repeats")
        if set(previous) - set(rows):
            found.add("version 2 drops a key" if version > 1 else "delete")
        for key, row in rows.items():
            if key not in previous:
                if version == 3:
                    found.add("version 3 restores a key")
                found.add("return" if key in seen else "first sight")
                continue
            before = previous[key]
            for group in spec.groups:
                if all(before[c] == row[c] for c in group.columns):
                    continue
                found.add("change")
                if group.backfill_null and all(
                    before[c] is None for c in group.columns
                ):
                    found.add("backfill")
                if group.effective is None or row.get(group.effective) is None:
                    continue
                moment = row[group.effective]
                when = (
                    moment if isinstance(moment, datetime) else at(moment.isoformat())
                )
                if step.window_start is not None and when < step.window_start:
                    found.add("late change")
                if when > step.execution.end:
                    found.add("future change")
        seen |= set(rows)
        previous, previous_step = rows, step
    return found

"""SCD Type 2 rules for the BioGuardia snapshot dimensions (ODP-173, ODP-96).

Five ``bioguardia_ops`` tables arrive as daily full snapshots: ``devices``,
``staff``, ``species``, ``reserves`` and ``zones``. Their history is built by
comparing each snapshot execution with the versions already known. This
module holds the rules only, in plain Python: the table specs, the planner
that picks the executions to apply, the versioning of one execution, the
declarative oracle the versioning must equal, and the as-of lookup. The
Spark writer (ODP-174) moves rows in and out; it does not decide versions.

A version holds the tracked columns of a key, the source ``updated_at``,
``valid_from`` (inclusive), ``valid_to`` (exclusive; ``None`` is open),
``is_current`` and ``written_execution``, the last execution that wrote it.
``updated_at`` is write lineage too: the source ``updated_at`` of the last
row that set any of the version's values, the newer one when two versions
merge, kept by the leading piece when a later change splits it.

Rules (``docs/architecture/silver-layer.md#scd-type-2-odp-96``):

- **Groups.** Tracked columns are grouped by the business time that dates
  them. A group whose values differ from the key's last version is a change.
  Its effective time is the group's effective column (a date means 00:00 at
  ``-03:00``). An undated group, or a dated one whose column is empty, takes
  ``updated_at`` when it falls inside the window, else the window start. The
  window runs from the end of the latest applied export date before this
  one to the end of this one, so a version 2 shares its date's window.
- **Apply.** A change sets its group's columns on every version from its
  effective time onward: it splits the version that holds that time and
  merges neighbours that end up equal. A late change therefore opens its
  version at its effective time and shortens the previous one, and a change
  of another group in between keeps its own columns. A time before the
  key's first version is clamped to that version's start.
- **Future.** A change dated after the window is a pending version.
  ``is_current`` is ``valid_from <= end < valid_to`` for the end of the
  latest applied export date, so the pending version turns current on the
  run whose window reaches it. :func:`affected_keys` names every key a run
  must rewrite, including keys with a version starting or ending inside the
  window.
- **Delete.** A key the snapshot lacks has its open version closed at the
  window start; versions that start later (pending ones) are removed. With
  no window start (a version 2 of the first date), the key never was: all
  its versions are removed. A key back exactly where its life closed (a
  version 3 restoring what a version 2 dropped) resumes that life.
- **First sight.** A new key opens one version at the latest of the window
  start and its dated effective times; in the first execution ever there is
  no window start (Filipe, 2026-12-17).
- **No version.** A repeated snapshot, a version 2 equal to the version it
  supersedes or a change to an untracked column adds nothing. An execution
  at or behind the watermark is not applied (:func:`plan_executions`).
- **Backfill.** A group marked ``backfill_null`` (``devices.power_source``,
  added by schema version 2) getting its first value in a key's life is set
  on every version of that life, so it adds no version. Once the life held
  a value, every change is versioned, a recorded empty included.
- Two changes inside one window keep only the end-of-window state.

The functions never print or raise with a row value (AGENTS.md section 8):
messages name the dataset, the column or the rule.
"""

from __future__ import annotations

import re
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta, timezone

SOURCE_ID = "bioguardia_ops"
UPDATED_AT = "updated_at"
LOCAL = timezone(timedelta(hours=-3))
"""The agency's business offset; a date means 00:00 here."""

Row = Mapping[str, object]


class Scd2Error(ValueError):
    """A spec, an execution id or a version list breaks a rule."""


@dataclass(frozen=True, slots=True)
class Group:
    """Tracked columns that change together, and the column that dates them."""

    name: str
    columns: tuple[str, ...]
    effective: str | None = None
    backfill_null: bool = False


@dataclass(frozen=True, slots=True)
class Scd2Spec:
    """One Type 2 dimension over one snapshot table."""

    dataset: str
    key: str
    groups: tuple[Group, ...]

    @property
    def tracked(self) -> tuple[str, ...]:
        return tuple(col for group in self.groups for col in group.columns)

    @property
    def effective_columns(self) -> tuple[str, ...]:
        return tuple(g.effective for g in self.groups if g.effective is not None)

    @property
    def read_columns(self) -> tuple[str, ...]:
        """Every snapshot column the rules read: nothing else enters."""
        extra = [c for c in self.effective_columns if c not in self.tracked]
        return (self.key, *self.tracked, *extra, UPDATED_AT)

    @property
    def table_name(self) -> str:
        return f"{SOURCE_ID}__{self.dataset}_scd2"

    def values(self, row: Row) -> tuple[object, ...]:
        """The tracked values of a snapshot row that has every read column.

        A missing column would read as empty and version a change that never
        happened, so it is an error; NULL is a value.
        """
        for col in self.read_columns:
            if col not in row:
                msg = f"{self.dataset}: snapshot row lacks column {col}"
                raise Scd2Error(msg)
        return tuple(row[col] for col in self.tracked)


SPECS: dict[str, Scd2Spec] = {
    spec.dataset: spec
    for spec in (
        Scd2Spec(
            "devices",
            "device_id",
            (
                Group(
                    "calibration",
                    ("calibration_offset", "calibration_gain", "calibrated_at"),
                    effective="calibrated_at",
                ),
                Group(
                    "status",
                    ("status", "status_changed_at", "decommissioned_on"),
                    effective="status_changed_at",
                ),
                Group("placement", ("zone_id", "reserve_id", "lat", "lon")),
                Group(
                    "registry",
                    ("device_type", "model", "installed_on", "firmware_version"),
                ),
                Group("power", ("power_source",), backfill_null=True),
            ),
        ),
        Scd2Spec(
            "staff",
            "staff_id",
            (
                Group(
                    "assignment",
                    ("assigned_reserve_id", "team_code", "assignment_effective_from"),
                    effective="assignment_effective_from",
                ),
                Group("role", ("role",)),
                Group("status", ("status",)),
            ),
        ),
        Scd2Spec(
            "species",
            "species_id",
            (
                Group(
                    "assessment",
                    ("conservation_status", "assessed_on"),
                    effective="assessed_on",
                ),
                Group(
                    "reference",
                    (
                        "scientific_name",
                        "common_name_pt",
                        "family",
                        "taxon_group",
                        "endemic",
                        "sensitive_location",
                        "native_tree",
                        "wood_density_g_cm3",
                    ),
                ),
            ),
        ),
        Scd2Spec(
            "reserves",
            "reserve_id",
            (
                Group(
                    "manager",
                    ("manager_staff_id", "manager_assigned_on"),
                    effective="manager_assigned_on",
                ),
                Group(
                    "area", ("area_ha", "area_revised_on"), effective="area_revised_on"
                ),
                Group(
                    "profile",
                    (
                        "reserve_name",
                        "category",
                        "uf",
                        "municipality_code",
                        "municipality_name",
                        "centroid_lat",
                        "centroid_lon",
                        "established_on",
                        "protection_tier",
                        "management_plan_status",
                    ),
                ),
            ),
        ),
        Scd2Spec(
            "zones",
            "zone_id",
            (
                # risk_assessed_on moves on every 1st; it dates the class only.
                Group("risk", ("fire_risk_class",), effective="risk_assessed_on"),
                Group(
                    "profile",
                    (
                        "reserve_id",
                        "zone_code",
                        "zone_type",
                        "centroid_lat",
                        "centroid_lon",
                        "area_ha",
                        "elevation_m",
                    ),
                ),
            ),
        ),
    )
}


# -- executions and the plan ------------------------------------------------

_EXECUTION = re.compile(r"([0-9]{4}-[0-9]{2}-[0-9]{2})-v([1-9][0-9]{0,5})")


@dataclass(frozen=True, order=True, slots=True)
class Execution:
    """A drop execution ``<date>-v<N>``, ordered by export date then version."""

    export_date: date
    version: int

    @classmethod
    def parse(cls, execution_id: str) -> Execution:
        msg = "execution id must be <YYYY-MM-DD>-v<N>"
        match = _EXECUTION.fullmatch(execution_id)
        if match is None:
            raise Scd2Error(msg)
        try:
            export_date = date.fromisoformat(match.group(1))
        except ValueError:
            raise Scd2Error(msg) from None
        return cls(export_date, int(match.group(2)))

    @property
    def id(self) -> str:
        return f"{self.export_date.isoformat()}-v{self.version}"

    @property
    def end(self) -> datetime:
        """The snapshot's as-of instant: the end of the export date, local."""
        return datetime.combine(self.export_date + timedelta(days=1), time(), LOCAL)


@dataclass(frozen=True, slots=True)
class Step:
    """One execution to apply and the start of its window."""

    execution: Execution
    window_start: datetime | None


@dataclass(frozen=True, slots=True)
class Plan:
    """The executions a run applies, in order, and those behind the watermark."""

    steps: tuple[Step, ...]
    behind: tuple[Execution, ...]
    watermark: Execution | None


def plan_executions(
    in_force: Iterable[str],
    *,
    applied: Iterable[str] = (),
    written: str | None = None,
) -> Plan:
    """Choose the executions to apply after the watermark.

    ``in_force`` are the whole executions no higher version supersedes,
    ``applied`` those the audit recorded, ``written`` the table's greatest
    ``written_execution``. The watermark is the greatest of the last two, so
    a retry after a committed write whose audit row was lost re-applies
    nothing older. An execution in force at or behind the watermark that
    the audit lacks is returned in ``behind``: a late older execution, or one
    of a committed batch; neither changes the table.

    A step's window starts at the end of the latest export date before its
    own among the executions applied: a version 2 restates its date, so it
    shares the window of the version it supersedes.
    """
    force = sorted({Execution.parse(e) for e in in_force})
    done = {Execution.parse(e) for e in applied}
    if written is not None:
        done.add(Execution.parse(written))
    watermark = max(done, default=None)
    steps: list[Step] = []
    behind: list[Execution] = []
    dates = {e.export_date for e in done}
    for execution in force:
        if watermark is not None and execution <= watermark:
            if execution not in done:
                behind.append(execution)
            continue
        earlier = [d for d in dates if d < execution.export_date]
        start = Execution(max(earlier), 1).end if earlier else None
        steps.append(Step(execution, start))
        dates.add(execution.export_date)
    return Plan(tuple(steps), tuple(behind), watermark)


# -- versions ---------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class Version:
    """One row of a Type 2 table; ``values`` follow ``Scd2Spec.tracked``."""

    key: str
    values: tuple[object, ...]
    updated_at: datetime | None
    valid_from: datetime
    valid_to: datetime | None
    is_current: bool
    written_execution: str


@dataclass(slots=True)
class _Segment:
    values: list[object]
    updated_at: datetime | None
    valid_from: datetime
    valid_to: datetime | None
    touched: bool = False


def instant(value: object) -> datetime:
    """A business time as an aware instant; a date is 00:00 at ``-03:00``."""
    if isinstance(value, datetime):
        if value.tzinfo is None:
            msg = "a business timestamp must carry its offset"
            raise Scd2Error(msg)
        return value
    if isinstance(value, date):
        return datetime.combine(value, time(), LOCAL)
    msg = "a business time must be a date or a timestamp"
    raise Scd2Error(msg)


def first_sight_start(
    spec: Scd2Spec, row: Row, window_start: datetime | None
) -> datetime:
    """Where a new key's first version starts (rule "First sight")."""
    times = [instant(row[c]) for c in spec.effective_columns if row.get(c) is not None]
    if window_start is not None:
        times.append(window_start)
    if times:
        return max(times)
    return _updated_at(row)


def is_backfill(group: Group, life: Iterable[Sequence[object]]) -> bool:
    """A ``backfill_null`` group the key's life never held a value for.

    ``life`` is the group's values on each version of the key's current
    life. Getting a value then fills every version and adds none (schema
    version 2 adding ``power_source``). Once the life held a value, a later
    empty is recorded, and leaving it is a change.
    """
    return group.backfill_null and all(
        value is None for values in life for value in values
    )


def change_time(group: Group, row: Row, step: Step) -> datetime:
    """The effective time of a group change (rule "Change")."""
    if group.effective is not None and row.get(group.effective) is not None:
        return instant(row[group.effective])
    start, end = step.window_start, step.execution.end
    updated = row.get(UPDATED_AT)
    if isinstance(updated, datetime):
        updated = instant(updated)
        if (start is None or start < updated) and updated <= end:
            return updated
    if start is not None:
        return start
    return _updated_at(row)


def _updated_at(row: Row) -> datetime:
    value = row.get(UPDATED_AT)
    if not isinstance(value, datetime):
        msg = f"{UPDATED_AT} is required to date the change"
        raise Scd2Error(msg)
    return instant(value)


def _group_slices(spec: Scd2Spec) -> list[tuple[Group, slice]]:
    out = []
    index = 0
    for group in spec.groups:
        out.append((group, slice(index, index + len(group.columns))))
        index += len(group.columns)
    return out


def _current(
    segment_from: datetime, segment_to: datetime | None, end: datetime
) -> bool:
    return segment_from <= end and (segment_to is None or end < segment_to)


def _check_versions(spec: Scd2Spec, key: str, versions: Sequence[Version]) -> None:
    for version in versions:
        if version.key != key or len(version.values) != len(spec.tracked):
            msg = f"{spec.dataset}: a version does not match its key or spec"
            raise Scd2Error(msg)
    for earlier, later in zip(versions, versions[1:], strict=False):
        if earlier.valid_to is None or earlier.valid_to > later.valid_from:
            msg = f"{spec.dataset}: versions of one key overlap"
            raise Scd2Error(msg)
    for version in versions:
        if version.valid_to is not None and version.valid_to <= version.valid_from:
            msg = f"{spec.dataset}: a version ends before it starts"
            raise Scd2Error(msg)


def _existence_start(segments: Sequence[_Segment]) -> int:
    """Index of the first segment of the key's latest contiguous run.

    A key that comes back exactly where it was closed (a version 3 restoring
    a key its version 2 dropped) resumes its life: the absence had no length.
    """
    index = len(segments) - 1
    while index > 0 and segments[index - 1].valid_to == segments[index].valid_from:
        index -= 1
    return index


def apply_key(
    spec: Scd2Spec,
    key: str,
    versions: Sequence[Version],
    row: Row | None,
    step: Step,
) -> list[Version]:
    """Apply one execution to one key: its new list of versions.

    ``row`` is the key's snapshot row, or ``None`` when the snapshot lacks
    the key. Versions that come out unchanged keep their
    ``written_execution``; every other one carries this execution's id.
    """
    old = sorted(versions, key=lambda v: v.valid_from)
    _check_versions(spec, key, old)
    segments = [
        _Segment(list(v.values), v.updated_at, v.valid_from, v.valid_to) for v in old
    ]
    start = step.window_start
    last = segments[-1] if segments else None
    is_open = last is not None and last.valid_to is None
    if row is None:
        if is_open:
            _close(segments, start)
    elif last is None or not is_open:
        begin = first_sight_start(spec, row, start)
        if last is not None and last.valid_to is not None and begin < last.valid_to:
            begin = last.valid_to
        segments.append(
            _Segment(list(spec.values(row)), _optional_instant(row), begin, None, True)
        )
        _merge(segments)
    else:
        life = _existence_start(segments)
        first = segments[life].valid_from
        new = spec.values(row)
        updated = _optional_instant(row)
        for group, cols in _group_slices(spec):
            old_values = tuple(last.values[cols])
            if old_values == tuple(new[cols]):
                continue
            if is_backfill(group, (s.values[cols] for s in segments[life:])):
                _fill(segments[life:], cols, new, updated)
                continue
            at = max(change_time(group, row, step), first)
            _set_from(segments, at, cols, new, updated)
        _merge(segments)
    return _versions(spec, key, segments, old, step)


def _optional_instant(row: Row) -> datetime | None:
    value = row.get(UPDATED_AT)
    return instant(value) if isinstance(value, datetime) else None


def _close(segments: list[_Segment], at: datetime | None) -> None:
    """Close the open life at ``at``; with no window start, nothing remains.

    ``None`` is a version 2 of the first date dropping a key its version 1
    held: the restated snapshot never had it.
    """
    if at is None:
        segments.clear()
        return
    keep = [s for s in segments if s.valid_from < at]
    for segment in keep:
        if segment.valid_to is None or segment.valid_to > at:
            segment.valid_to = at
    segments[:] = keep


def _set_from(
    segments: list[_Segment],
    at: datetime,
    cols: slice,
    new: Sequence[object],
    updated_at: datetime | None,
) -> None:
    """Set a group's columns on every segment from ``at`` on, splitting one."""
    for index, segment in enumerate(segments):
        if segment.valid_from < at and (
            segment.valid_to is None or at < segment.valid_to
        ):
            tail = _Segment(
                list(segment.values), segment.updated_at, at, segment.valid_to
            )
            segment.valid_to = at
            segments.insert(index + 1, tail)
            break
    for segment in segments:
        if segment.valid_from >= at:
            segment.values[cols] = list(new[cols])
            segment.updated_at = updated_at
            segment.touched = True


def _fill(
    segments: Sequence[_Segment],
    cols: slice,
    new: Sequence[object],
    updated_at: datetime | None,
) -> None:
    """Rule "Backfill": set the group on every version of a life without it."""
    for segment in segments:
        segment.values[cols] = list(new[cols])
        segment.updated_at = updated_at
        segment.touched = True


def _merge(segments: list[_Segment]) -> None:
    """Join neighbours with equal values; the later-written ``updated_at`` wins."""
    merged: list[_Segment] = []
    for segment in segments:
        prev = merged[-1] if merged else None
        if (
            prev is not None
            and prev.valid_to == segment.valid_from
            and prev.values == segment.values
        ):
            prev.valid_to = segment.valid_to
            if segment.touched:
                prev.updated_at = segment.updated_at
                prev.touched = True
            continue
        merged.append(segment)
    segments[:] = merged


def _versions(
    spec: Scd2Spec,
    key: str,
    segments: Sequence[_Segment],
    old: Sequence[Version],
    step: Step,
) -> list[Version]:
    before = {v.valid_from: v for v in old}
    end = step.execution.end
    out = []
    for segment in segments:
        candidate = Version(
            key,
            tuple(segment.values),
            segment.updated_at,
            segment.valid_from,
            segment.valid_to,
            _current(segment.valid_from, segment.valid_to, end),
            step.execution.id,
        )
        previous = before.get(segment.valid_from)
        if previous is not None and _same(previous, candidate):
            candidate = previous
        out.append(candidate)
    _check_versions(spec, key, out)
    return out


def _same(left: Version, right: Version) -> bool:
    return (
        left.values == right.values
        and left.updated_at == right.updated_at
        and left.valid_to == right.valid_to
        and left.is_current == right.is_current
    )


def affected_keys(
    spec: Scd2Spec,
    versions: Mapping[str, Sequence[Version]],
    rows: Mapping[str, Row],
    step: Step,
) -> frozenset[str]:
    """The keys a run must rewrite for one execution.

    New, deleted and changed keys, and every key with a version that starts
    or ends inside the window, whose ``is_current`` may flip. The Spark
    writer narrows its driver input with the same rule.
    """
    start, end = step.window_start, step.execution.end
    out = set()
    for key in set(versions) | set(rows):
        known = sorted(versions.get(key, ()), key=lambda v: v.valid_from)
        last = known[-1] if known else None
        is_open = last is not None and last.valid_to is None
        row = rows.get(key)
        if (row is None) == is_open:
            out.add(key)
        elif row is not None and last is not None and last.values != spec.values(row):
            out.add(key)
        elif any(
            _in_window(v.valid_from, start, end) or _in_window(v.valid_to, start, end)
            for v in known
        ):
            out.add(key)
    return frozenset(out)


def _in_window(moment: datetime | None, start: datetime | None, end: datetime) -> bool:
    return moment is not None and (start is None or start < moment) and moment <= end


def apply_snapshot(
    spec: Scd2Spec,
    versions: Mapping[str, Sequence[Version]],
    rows: Mapping[str, Row],
    step: Step,
) -> dict[str, list[Version]]:
    """Apply one execution to the :func:`affected_keys` of a table.

    ``rows`` is the whole snapshot of the execution (key to row), or at
    least the rows of every key in ``versions``. Returns the new version
    lists of the affected keys only; other keys are unchanged.
    """
    return {
        key: apply_key(spec, key, versions.get(key, ()), rows.get(key), step)
        for key in sorted(affected_keys(spec, versions, rows, step))
    }


def apply_history(
    spec: Scd2Spec,
    snapshots: Sequence[tuple[Step, Mapping[str, Row]]],
    versions: Mapping[str, Sequence[Version]] | None = None,
) -> dict[str, list[Version]]:
    """Apply executions in order; from nothing, this is a full rebuild."""
    state = {key: list(vs) for key, vs in (versions or {}).items()}
    for step, rows in snapshots:
        state.update(apply_snapshot(spec, state, rows, step))
    return {key: vs for key, vs in state.items() if vs}


# -- the declarative oracle -------------------------------------------------


_ALL = -1
"""Event group of a first sight or a resumed life: it sets every group."""


@dataclass(frozen=True, slots=True)
class _Event:
    rank: int
    group: int
    values: tuple[object, ...]
    at: datetime | None  # None: a backfill, which has no time
    fill: bool = False


@dataclass(slots=True)
class _Life:
    events: list[_Event]
    close: datetime | None = None

    @property
    def begin(self) -> datetime:
        at = self.events[0].at
        if at is None:
            msg = "a life starts with a dated first sight"
            raise Scd2Error(msg)
        return at

    @property
    def empty(self) -> bool:
        return self.close is not None and self.close <= self.begin

    def clamp(self, event: _Event) -> datetime:
        return self.begin if event.at is None else max(event.at, self.begin)


def derive_versions(
    spec: Scd2Spec, snapshots: Sequence[tuple[Step, Mapping[str, Row]]]
) -> dict[str, list[Version]]:
    """The versions the rules define, computed without the incremental path.

    For each key and group, the value at time ``s`` is the value of the
    last-entered change dated at or before ``s``; a group still empty there
    takes the first backfill entered after that change. Versions are the
    maximal intervals with a constant tuple inside the key's lives. A life
    ends where the key leaves a snapshot (at the window start; with none,
    the life never was), and a key back exactly there resumes it.
    ``updated_at`` and ``written_execution`` are write lineage, which depends
    on the order of writes and merges; they are left empty: compare with
    :func:`without_lineage`.
    """
    if not snapshots:
        return {}
    end = snapshots[-1][0].execution.end
    keys = sorted({key for _step, rows in snapshots for key in rows})
    slices = _group_slices(spec)
    out: dict[str, list[Version]] = {}
    for key in keys:
        lives: list[_Life] = []
        life: _Life | None = None
        previous: tuple[object, ...] | None = None
        for rank, (step, rows) in enumerate(snapshots):
            row = rows.get(key)
            if row is None:
                if life is not None:
                    start = step.window_start
                    life.close = life.begin if start is None else start
                    lives.append(life)
                    life, previous = None, None
                continue
            values = spec.values(row)
            if life is None:
                begin = first_sight_start(spec, row, step.window_start)
                kept = [x for x in lives if not x.empty]
                if kept and kept[-1].close is not None and begin <= kept[-1].close:
                    # Back where it left: resume, without what the close cut.
                    life = kept[-1]
                    lives.remove(life)
                    begin = life.close
                    life.events = [e for e in life.events if life.clamp(e) < begin]
                    life.close = None
                    life.events.append(_Event(rank, _ALL, values, begin))
                else:
                    life = _Life([_Event(rank, _ALL, values, begin)])
            elif previous is not None:
                for index, (group, cols) in enumerate(slices):
                    if previous[cols] == values[cols]:
                        continue
                    held = (v.values[cols] for v in _derive_life(spec, key, life, end))
                    if group.backfill_null and is_backfill(group, held):
                        event = _Event(rank, index, values, None, fill=True)
                    else:
                        event = _Event(
                            rank, index, values, change_time(group, row, step)
                        )
                    life.events.append(event)
            previous = values
        if life is not None:
            lives.append(life)
        versions = []
        for each in lives:
            versions.extend(_derive_life(spec, key, each, end))
        if versions:
            out[key] = versions
    return out


def _derive_life(spec: Scd2Spec, key: str, life: _Life, end: datetime) -> list[Version]:
    if life.empty:
        return []
    close = life.close
    slices = _group_slices(spec)
    bounds = sorted(
        {life.begin}
        | {
            life.clamp(e)
            for e in life.events
            if not e.fill and (close is None or life.clamp(e) < close)
        }
    )
    pieces: list[tuple[datetime, tuple[object, ...]]] = []
    for moment in bounds:
        values: list[object] = []
        for index, (_group, cols) in enumerate(slices):
            chosen = life.events[0]
            for event in life.events:
                if (
                    event.group in (index, _ALL)
                    and not event.fill
                    and life.clamp(event) <= moment
                    and event.rank > chosen.rank
                ):
                    chosen = event
            if all(value is None for value in chosen.values[cols]):
                fills = [
                    e
                    for e in life.events
                    if e.fill and e.group == index and e.rank > chosen.rank
                ]
                if fills:
                    chosen = min(fills, key=lambda e: e.rank)
            values.extend(chosen.values[cols])
        if not pieces or pieces[-1][1] != tuple(values):
            pieces.append((moment, tuple(values)))
    out = []
    for index, (start, values_) in enumerate(pieces):
        valid_to = pieces[index + 1][0] if index + 1 < len(pieces) else close
        current = _current(start, valid_to, end)
        out.append(Version(key, values_, None, start, valid_to, current, ""))
    return out


def without_lineage(
    versions: Mapping[str, Sequence[Version]], *, updated_at: bool = False
) -> dict[str, list[tuple[object, ...]]]:
    """Versions as comparable tuples, without ``written_execution``.

    ``updated_at`` is kept only when asked: it is write lineage, equal
    across incremental runs (one at a time, batches, a rebuild) but not
    defined by the oracle.
    """
    return {
        key: [
            (v.values, v.updated_at if updated_at else None)
            + (v.valid_from, v.valid_to, v.is_current)
            for v in sorted(vs, key=lambda v: v.valid_from)
        ]
        for key, vs in versions.items()
        if vs
    }


# -- as-of ------------------------------------------------------------------


def as_of(versions: Iterable[Version], at: datetime) -> Version | None:
    """The version valid at ``at``, or ``None`` when none is."""
    for version in versions:
        if version.valid_from <= at and (
            version.valid_to is None or at < version.valid_to
        ):
            return version
    return None


_IDENT = re.compile(r"[a-z_][a-z0-9_]{0,62}")


def as_of_join_sql(
    *, fact: str, at: str, dim: str, keys: Sequence[tuple[str, str]]
) -> str:
    """Join predicate of a fact row to the dimension version valid at ``at``.

    ``fact`` and ``dim`` are table aliases, ``at`` the fact's timestamp
    column, ``keys`` pairs of (fact column, dimension column). Identifiers
    only, unquoted lower-case, so Spark and Trino read the same text; no
    value is ever rendered.
    """
    names = [fact, at, dim, *(name for pair in keys for name in pair)]
    if not keys or any(_IDENT.fullmatch(name) is None for name in names):
        msg = "as-of join takes lower-case identifiers and at least one key"
        raise Scd2Error(msg)
    joins = [f"{dim}.{d} = {fact}.{f}" for f, d in keys]
    return " AND ".join(
        [
            *joins,
            f"{fact}.{at} >= {dim}.valid_from",
            f"({dim}.valid_to IS NULL OR {fact}.{at} < {dim}.valid_to)",
        ]
    )

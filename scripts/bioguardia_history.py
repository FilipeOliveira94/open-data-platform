"""The BioGuardia Gold history (ODP-187): load it once, then only serve it.

    make bioguardia-history STEP=load|up|stop|status|verify

One batch history, landing to Gold, at one seed and scale, in its own Compose
project with its volumes under ``~/odp-data/bioguardia-history``. The script
runs from any checkout: it names the project, the Compose files and the
settings itself and ignores the checkout's ``.env``.

load    On empty volumes: fixes the end date (the last Sunday whose drops are
        released), generates the drops, then lands and refreshes one chunk
        of whole weeks at a time. In the last chunk the telemetry backfill
        (ODP-199) runs before ``dbt-build``, which is the published build;
        nothing builds after it. ``verify`` follows, and when it passes the
        history is sealed and ``load`` refuses to run again. A stopped load
        resumes at the step it was in.
up      Starts PostgreSQL, MinIO and Trino on the history.
stop    Stops them. No step removes a volume.
status  What is loaded, the gaps, the published build, disk use.
verify  Read-only checks of the loaded history.

It refuses another seed or scale (settings or a manifest already in the
landing bucket), volumes on the disk of ``/``, and volumes with data it did
not write. Output is names, dates, counts and durations, never row values.
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import subprocess
import sys
import time
from collections.abc import Callable, Mapping, Sequence
from concurrent.futures import ProcessPoolExecutor
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import TYPE_CHECKING, Any

from open_data_platform.ingestion.bioguardia import FINANCE_SOURCE, OPS_SOURCE, landing

if TYPE_CHECKING:
    from botocore.client import BaseClient

REPO = Path(__file__).resolve().parents[1]
PROJECT = "odp-bioguardia-history"
COMPOSE_FILES = ("docker-compose.yml", "docker-compose.bioguardia-history.yml")

SEED = 7
SCALE = 0.1
FIRST = date(2026, 11, 1)
# The end date is not a constant: ``load`` takes the last released Sunday and
# fixes it in state.json. It is never before EARLIEST_END, nor after the last
# date REJECTED and REDELIVERED were derived for.
EARLIEST_END = date(2026, 12, 20)
PLANNED_TO = date(2027, 1, 31)
SOURCES = (OPS_SOURCE, FINANCE_SOURCE)
# The generator's settings, spelled as its environment variables.
IDENTITY = {
    "ODP_BIOGUARDIA_SEED": "7",
    "ODP_BIOGUARDIA_SCALE": "0.1",
    "ODP_BIOGUARDIA_DEFECTS": "default",
    "ODP_BIOGUARDIA_SCHEMA_V2_FROM": "2026-12-15",
    "ODP_TELEMETRY_RATE_SCALE": "1",
    "ODP_TELEMETRY_BUFFER_HOURS": "12",
}
# Drops with a planted file defect and no version 2: rejected at landing, so
# their dates stay gaps. A unit test derives this list from the generator, up
# to PLANNED_TO; only the dates up to the history's end apply to it.
REJECTED = {
    (FINANCE_SOURCE, date(2026, 11, 2)): "truncated fine_payments",
    (OPS_SOURCE, date(2026, 11, 12)): "truncated deforestation_alerts",
    (OPS_SOURCE, date(2026, 11, 23)): "truncated deforestation_alerts",
    (OPS_SOURCE, date(2026, 11, 25)): "truncated incidents",
    (OPS_SOURCE, date(2026, 12, 20)): (
        "truncated deleted_records, missing deforestation_alerts"
    ),
    (OPS_SOURCE, date(2026, 12, 22)): "truncated planting_lots",
    (OPS_SOURCE, date(2027, 1, 9)): "truncated staff",
    (FINANCE_SOURCE, date(2027, 1, 11)): "missing fine_payments",
    (OPS_SOURCE, date(2027, 1, 15)): "missing reserves",
    (OPS_SOURCE, date(2027, 1, 19)): "missing fire_hotspots",
}
REDELIVERED = frozenset({(OPS_SOURCE, date(2026, 12, 15))})

REFRESH = (
    "ensure-catalog",
    "bronze",
    "bronze-checks",
    "silver",
    "silver-scd2",
    "silver-checks",
    "stage-quarantine",
    "dbt-build",
)
# What each blocker of ODP-187 adds. A history loaded without one of them would
# need a rebuild, so ``load`` starts only on a checkout that has them all.
BLOCKERS = {
    "ODP-142": (
        "dbt/models/bioguardia_reconciliation/mart_bioguardia_stream_completeness.sql"
    ),
    "ODP-199": "scripts/telemetry_backfill.sh",
    "ODP-203": "scripts/odp_203_alerts_check.sh",
    "ODP-204": "dbt/models/bioguardia_watershed",
    "ODP-102": "dbt/models/bioguardia_wildfire",
}
# The day column of each mart of ODP-204 and ODP-102. ``load`` refuses a mart of
# these schemas that is not here, because ``verify`` could then not tell a mart
# that holds only some days of the range.
# None: the mart has one row per event, so a day without one is no fault.
MART_DAY_SCHEMAS = ("bioguardia_watershed", "bioguardia_wildfire")
MART_DAYS: dict[str, str | None] = {
    "bioguardia_watershed.mart_bioguardia_river_gauge_hours": "event_day",
    "bioguardia_watershed.mart_bioguardia_soil_drought": "event_day",
    "bioguardia_wildfire.mart_bioguardia_fire_detection": None,
    "bioguardia_wildfire.mart_bioguardia_zone_fire_risk": "event_day",
}
TELEMETRY_LABEL = "bioguardia-history-telemetry"
STREAMS = ("readings", "health", "alerts")
# R2 reasons that the generator plants, or that show a planted device. A
# backfill has no gateway stop, so ``gateway_skipped`` is not one of them.
R2_PLANTED = frozenset(
    {
        "device_dropped",
        "device_outage",
        "clock_skew",
        "reading_burst",
        "duplicate_events",
    }
)
LAND_WORKERS = 4
GB = 1024**3
# ODP-199 measured 0.31 GB a day kept, so about 21 GB for 66 days, and 9.8 GB
# taken for a while by one piece of 7 days.
MIN_FREE_PIECE = 15 * GB
MIN_FREE_TELEMETRY = 35 * GB
MIN_FREE_HISTORY = MIN_FREE_TELEMETRY + 20 * GB
# Containers still write their own layers to Docker's data root on `/`, which
# other projects share.
MIN_FREE_ROOT = 10 * GB


class HistoryError(RuntimeError):
    """The step cannot run. Names settings, dates and counts, never values."""


# --- Plan ----------------------------------------------------------------------


def days(first: date, last: date) -> list[date]:
    return [first + timedelta(days=n) for n in range((last - first).days + 1)]


def versions(source: str, day: date) -> tuple[int, ...]:
    return (1, 2) if (source, day) in REDELIVERED else (1,)


def planned_drops(end: date) -> list[tuple[str, date, int]]:
    """Every drop the generator writes up to ``end``, rejected ones included."""
    return [
        (source, day, version)
        for day in days(FIRST, end)
        for source in SOURCES
        for version in versions(source, day)
    ]


def last_released_sunday(now: datetime) -> date:
    """The end date of a history whose load starts at ``now``."""
    from open_data_platform.simulators.bioguardia.drop import release_at

    end = now.date()
    end -= timedelta(days=end.isoweekday() % 7)
    while any(release_at(*drop) > now.timestamp() for drop in planned_drops(end)):
        end -= timedelta(days=7)
    if end < EARLIEST_END:
        msg = f"the drops of {EARLIEST_END} are not all released yet"
        raise HistoryError(msg)
    if end > PLANNED_TO:
        msg = f"{end}: planted rejections are listed to {PLANNED_TO}; extend REJECTED"
        raise HistoryError(msg)
    return end


def rejected_to(end: date) -> dict[tuple[str, date], str]:
    """The planned gaps of a history that ends on ``end``, by date."""
    found = [(key, why) for key, why in REJECTED.items() if key[1] <= end]
    return dict(sorted(found, key=lambda item: item[0][1]))


def chunks(end: date) -> list[tuple[date, date]]:
    """The range in runs that end on a Sunday, so each week builds once.

    The first chunk also holds Sunday 1 November.
    """
    out = [(FIRST, FIRST + timedelta(days=7))]
    while out[-1][1] < end:
        start = out[-1][1] + timedelta(days=1)
        out.append((start, start + timedelta(days=6)))
    return out


def planned_executions(end: date) -> list[str]:
    """``<source> <execution id>`` of every drop that lands, sorted."""
    return sorted(
        f"{source} {landing.execution_id_of(day, version)}"
        for source, day, version in planned_drops(end)
        if (source, day) not in REJECTED
    )


def planned_record(end: date) -> list[str]:
    """What the record of loaded days shows (ODP-201), sorted.

    ``<source> <date> <landed or gap>``, up to each source's last landed date.
    """
    out = []
    for source in SOURCES:
        landed = [d for d in days(FIRST, end) if (source, d) not in REJECTED]
        for day in days(FIRST, landed[-1]):
            state = "gap" if (source, day) in REJECTED else "landed"
            out.append(f"{source} {day} {state}")
    return sorted(out)


def telemetry_range(end: date) -> tuple[date, date]:
    """The UTC days to backfill: one more on each side of the history.

    R2 compares a day when the stream started before it and reached 15:00 UTC
    of the next one.
    """
    return FIRST - timedelta(days=1), end + timedelta(days=1)


def missing_blockers(repo: Path = REPO) -> list[str]:
    return [issue for issue, path in BLOCKERS.items() if not (repo / path).exists()]


def gold_models(repo: Path = REPO) -> list[str]:
    """``<schema>.<table>`` of every BioGuardia model in this checkout."""
    found = (repo / "dbt" / "models").glob("bioguardia_*/*.sql")
    return sorted(f"{path.parent.name}.{path.stem}" for path in found)


def marts_without_a_day_check(models: Sequence[str]) -> list[str]:
    return [
        model
        for model in models
        if model.startswith(tuple(f"{schema}.mart_" for schema in MART_DAY_SCHEMAS))
        and model not in MART_DAYS
    ]


def run_label(last: date) -> str:
    return f"bioguardia-history-{last:%Y%m%d}"


# --- Settings and state --------------------------------------------------------


def history_root(environ: Mapping[str, str]) -> Path:
    return Path(environ["HOME"]) / "odp-data" / "bioguardia-history"


def example_settings(path: Path) -> dict[str, str]:
    """The ``KEY=VALUE`` lines of ``.env.example``."""
    out = {}
    for line in path.read_text(encoding="utf-8").splitlines():
        name, equals, value = line.partition("=")
        if equals and not line.lstrip().startswith("#"):
            out[name.strip()] = value.strip()
    return out


def settings(environ: Mapping[str, str], repo: Path = REPO) -> dict[str, str]:
    """The environment of every command: this history's, not the checkout's.

    ``.env.example`` is the base, so the credentials and ports that created
    the volumes come back in any checkout. A shell variable that asks for
    another seed or scale is refused, not overridden in silence. Only the Spark
    memory follows the shell: it changes no data, and telemetry Silver can need
    more (ODP-199).
    """
    for name, pinned in IDENTITY.items():
        if environ.get(name, pinned) != pinned:
            msg = f"{name} must be {pinned} for this history; unset it"
            raise HistoryError(msg)
    root = history_root(environ)
    memory = "ODP_SPARK_DRIVER_MEMORY"
    return {
        **environ,
        **example_settings(repo / ".env.example"),
        **({memory: environ[memory]} if environ.get(memory) else {}),
        **IDENTITY,
        "COMPOSE_PROJECT_NAME": PROJECT,
        "COMPOSE_FILE": ":".join(COMPOSE_FILES),
        "COMPOSE_PATH_SEPARATOR": ":",
        "COMPOSE_ENV_FILES": ".env.example",
        "COMPOSE_PROFILES": "",
        "ODP_HISTORY_ROOT": str(root),
        "ODP_BIOGUARDIA_WORK_DIR": str(root / "scratch"),
        # An exported 0 would skip the planted R3 check and still pass.
        "ODP_101_R3_PLANTED": "1",
    }


def volume_names(repo: Path = REPO) -> list[str]:
    import yaml

    document = yaml.safe_load((repo / COMPOSE_FILES[1]).read_text(encoding="utf-8"))
    return sorted(document["volumes"])


class State:
    """``state.json`` in the history root: chunks done, step times, the seal."""

    def __init__(self, root: Path) -> None:
        self.path = root / "state.json"
        self.data: dict[str, Any] = (
            json.loads(self.path.read_text(encoding="utf-8"))
            if self.path.exists()
            else {}
        )

    def save(self) -> None:
        partial = self.path.with_suffix(".tmp")
        partial.write_text(json.dumps(self.data, indent=2) + "\n", encoding="utf-8")
        partial.replace(self.path)

    @property
    def sealed(self) -> bool:
        return bool(self.data.get("sealed_at"))

    @property
    def end(self) -> date:
        if "end" not in self.data:
            raise HistoryError("no end date yet; the first load fixes it")
        return date.fromisoformat(self.data["end"])

    def fix_end(self, now: datetime) -> None:
        """Set the end date once; a resumed load keeps it."""
        if "end" not in self.data:
            self.data["end"] = last_released_sunday(now).isoformat()
            self.save()

    def timed(self, name: str, seconds: float) -> None:
        self.data.setdefault("steps", []).append(
            {"step": name, "seconds": round(seconds, 1)}
        )
        self.save()


def on_root_disk(path: Path) -> bool:
    """Whether ``path`` (or its nearest existing parent) is on the ``/`` disk."""
    while not path.exists():
        path = path.parent
    return path.stat().st_dev == Path("/").stat().st_dev


def require_space(root: Path, minimum: int) -> None:
    for path, needed in ((root, minimum), (Path("/"), MIN_FREE_ROOT)):
        free = shutil.disk_usage(path).free
        if free < needed:
            msg = f"{path} has {free / GB:.1f} GB free, {needed / GB:.0f} GB needed"
            raise HistoryError(msg)


def prepare_root(root: Path, names: Sequence[str]) -> State:
    """Create the volume directories, or accept the ones this script made."""
    if on_root_disk(root):
        msg = f"{root} is on the disk of /; the history needs another one"
        raise HistoryError(msg)
    volumes = root / "volumes"
    state = State(root)
    if not state.data and volumes.exists() and any(volumes.glob("*/*")):
        msg = f"{volumes} holds data without a state.json; not this script's"
        raise HistoryError(msg)
    for folder in (root / "scratch", root / "logs", *(volumes / n for n in names)):
        if not folder.exists():
            folder.mkdir(parents=True)
            # Rootless Docker shows this user's group as gid 0, and the Spark
            # container runs as 50000:0, so group write lets it in.
            folder.chmod(0o775)
    if not state.data:
        state.data = {"seed": SEED, "scale": SCALE, "chunks": []}
        state.save()
    return state


# --- Landing -------------------------------------------------------------------


def check_manifests(client: BaseClient, bucket: str, end: date) -> int:
    """Refuse a landing bucket that holds a drop of another history.

    Returns the number of manifests read. Every one must name this seed and
    scale and a source and date of the range.
    """
    count = 0
    token: dict[str, str] = {}
    while True:
        page = client.list_objects_v2(Bucket=bucket, Prefix="", **token)
        for item in page.get("Contents", []) or []:
            key = str(item["Key"])
            if not key.endswith("/" + landing.MANIFEST_NAME):
                continue
            body = client.get_object(Bucket=bucket, Key=key)["Body"].read()
            manifest = json.loads(body)
            if (manifest.get("seed"), manifest.get("scale")) != (SEED, SCALE):
                msg = f"{key}: not seed {SEED}, scale {SCALE}; refusing this bucket"
                raise HistoryError(msg)
            day = date.fromisoformat(manifest["export_date"])
            if manifest.get("source_id") not in SOURCES or not FIRST <= day <= end:
                msg = f"{key}: outside the range of this history"
                raise HistoryError(msg)
            count += 1
        if not page.get("IsTruncated"):
            return count
        token = {"ContinuationToken": str(page["NextContinuationToken"])}


def land_days(
    client: BaseClient,
    env: Mapping[str, str],
    first: date,
    last: date,
    *,
    now: datetime,
    land: Callable[..., Any] = landing.land,
) -> list[str]:
    """Land every drop of the dates; return the ones that landed now.

    A drop already in raw is skipped, so a resumed chunk adds nothing. The
    planned rejections must be rejected, and nothing else may be.
    """
    landed = []
    for day in days(first, last):
        for source in SOURCES:
            for version in versions(source, day):
                label = f"{source} {day} v{version}"
                if landing.landed_version(
                    client, env["ODP_RAW_BUCKET"], source, day, [version]
                ):
                    continue
                try:
                    land(
                        client,
                        landing_bucket=env["ODP_LANDING_BUCKET"],
                        raw_bucket=env["ODP_RAW_BUCKET"],
                        source_id=source,
                        export_date=day,
                        now=now,
                        ingestion_ts=now,
                        work_root=Path(env["ODP_BIOGUARDIA_WORK_DIR"]),
                        version=version,
                        lookback_days=0,
                    )
                except landing.DropRejected as exc:
                    if (source, day) not in REJECTED:
                        raise HistoryError(f"unplanned rejection: {exc}") from exc
                    print(f"rejected as planned: {exc}", flush=True)
                    continue
                if (source, day) in REJECTED:
                    msg = f"{label} landed, but its planted defect should reject it"
                    raise HistoryError(msg)
                landed.append(label)
    return landed


def _land_day(env: dict[str, str], day: date, now: datetime) -> list[str]:
    """One date in a worker process, with its own S3 client."""
    from open_data_platform.object_storage import client_from_env

    return land_days(client_from_env(env), env, day, day, now=now)


def land_chunk(env: dict[str, str], first: date, last: date) -> list[str]:
    """Land the dates in parallel: every drop writes its own keys."""
    now = datetime.now(UTC)
    with ProcessPoolExecutor(max_workers=LAND_WORKERS) as pool:
        futures = [pool.submit(_land_day, env, day, now) for day in days(first, last)]
        return [label for future in futures for label in future.result()]


def missing_drops(client: BaseClient, raw_bucket: str, end: date) -> list[str]:
    """Differences between raw and the plan: absent drops and landed gaps."""
    out = []
    for source, day, version in planned_drops(end):
        found = landing.landed_version(client, raw_bucket, source, day, [version])
        if (found is None) != ((source, day) in REJECTED):
            out.append(f"{source} {day} v{version}")
    return out


# --- Checks over Trino ---------------------------------------------------------

Query = Callable[[str], str]


def trino_as(env: Mapping[str, str], user: str) -> Query:
    """Queries from the host as ``user``; one scalar each, over HTTPS."""
    from open_data_platform import trino_auth
    from open_data_platform.lakehouse.medallion_build import trino_scalar

    secrets = trino_auth.secrets_dir(env) / user
    client = {
        "ODP_TRINO_HOST": "localhost",
        "ODP_TRINO_PORT": env["ODP_TRINO_HTTPS_HOST_PORT"],
        "ODP_TRINO_USER": user,
        "ODP_TRINO_PASSWORD_FILE": str(
            secrets / ("odp.password" if user == "odp" else "password")
        ),
        "ODP_TRINO_CA_FILE": str(secrets / "trino-cert.pem"),
    }
    return lambda statement: trino_scalar(statement, client)


def gold_tables(query: Query, catalog: str) -> list[str]:
    name = "table_schema || '.' || table_name"
    found = query(
        f"SELECT array_join(array_agg({name} ORDER BY {name}), ',') "
        f"FROM {catalog}.information_schema.tables "
        "WHERE table_schema LIKE 'bioguardia\\_%' ESCAPE '\\'"
    )
    return [t for t in found.split(",") if t]


def unpublished_tables(
    query: Query, tables: Sequence[str], published_at: datetime
) -> list[str]:
    """Gold tables with an Iceberg commit after the published build."""
    late = []
    for table in tables:
        schema, _, name = table.partition(".")
        commit = query(
            "SELECT to_iso8601(max(committed_at)) "
            f'FROM iceberg.{schema}."{name}$snapshots"'
        )
        if datetime.fromisoformat(commit) > published_at:
            late.append(table)
    return late


ACTIVITY = """
SELECT cast(count(DISTINCT z.reserve_id) AS varchar) || ',' ||
  cast(count(DISTINCT z.uf) AS varchar)
FROM (
  SELECT zone_id FROM iceberg.bioguardia_biodiversity.mart_bioguardia_species_activity
  UNION
  SELECT zone_id FROM iceberg.bioguardia_operations.mart_bioguardia_patrol_coverage
) a JOIN iceberg.bioguardia_shared.dim_bioguardia_zones z ON z.zone_id = a.zone_id
"""
_EXECUTION = "source_id || ' ' || execution_id"
R1_EXECUTIONS = (
    f"SELECT array_join(array_sort(array_agg(DISTINCT {_EXECUTION})), ',')"
    " FROM iceberg.bioguardia_reconciliation.mart_bioguardia_export_control"
)
R1_CONTROL = (
    "SELECT cast(count(*) AS varchar) || ',' || cast(count_if(NOT matches) AS varchar)"
    " FROM iceberg.bioguardia_reconciliation.mart_bioguardia_export_control"
)
R1_LINEAGE = (
    "SELECT cast(count(*) AS varchar) || ',' || "
    "cast(count_if(unexplained_rows <> 0) AS varchar)"
    " FROM iceberg.bioguardia_reconciliation.mart_bioguardia_export_lineage"
)


RECORD = (
    "SELECT array_join(array_sort(array_agg(source_id || ' ' ||"
    " cast(export_date AS varchar) || if(drop_landed, ' landed', ' gap'))), ',')"
    " FROM iceberg.bioguardia_shared.mart_bioguardia_export_days"
)


def stream_hours(stream: str) -> str:
    """``<UTC day> <distinct hours>`` of one telemetry Silver table."""
    return (
        "SELECT array_join(array_sort(array_agg(d || ' ' || cast(n AS varchar))), ',')"
        " FROM (SELECT cast(cast(event_hour AT TIME ZONE 'UTC' AS date) AS varchar)"
        " AS d, count(DISTINCT event_hour) AS n"
        f" FROM iceberg.silver.bioguardia_telemetry__{stream} GROUP BY 1)"
    )


def r2_days(column: str, table: str, end: date) -> str:
    """``<UTC day> <column>``, distinct, over the days of the history.

    31 October and the day after the end are loaded only so that the days
    between them can be compared.
    """
    return (
        "SELECT array_join(array_sort(array_agg(DISTINCT"
        f" cast(utc_date AS varchar) || ' ' || {column})), ',')"
        f" FROM iceberg.bioguardia_reconciliation.{table}"
        f" WHERE utc_date BETWEEN DATE '{FIRST}' AND DATE '{end}'"
    )


def thin_telemetry_days(query: Query, end: date) -> list[str]:
    """UTC days of the backfill that Silver lacks, or holds in part.

    Readings and health come every hour. Alerts are few: at least one a day.
    """
    out = []
    for stream in STREAMS:
        found = dict(e.split(" ") for e in _entries(query(stream_hours(stream))))
        needed = 1 if stream == "alerts" else 24
        for day in days(*telemetry_range(end)):
            hours = int(found.get(str(day), 0))
            if hours < needed:
                out.append(f"{stream} {day}: {hours} h")
    return out


def r2_problems(query: Query, end: date) -> list[str]:
    """Days of the history R2 did not compare, and reasons nobody planted.

    A rejected ops drop had the counters of its day, so that day alone may be
    ``no_counters``, which is a day's status and a finding's reason.
    """
    uncounted = {str(d) for s, d in rejected_to(end) if s == OPS_SOURCE}
    planned = {
        f"{day} {'no_counters' if str(day) in uncounted else 'compared'}"
        for day in days(FIRST, end)
    }
    completeness = r2_days("day_status", "mart_bioguardia_stream_completeness", end)
    out = sorted(planned ^ set(_entries(query(completeness))))
    findings = r2_days("reason", "fct_bioguardia_stream_findings", end)
    for entry in _entries(query(findings)):
        day, reason = entry.split(" ")
        if reason == "no_counters" and day in uncounted:
            continue
        if reason not in R2_PLANTED:
            out.append(f"{day} finding {reason}")
    return out


def mart_days(table: str, column: str) -> str:
    return (
        f"SELECT array_join(array_agg(DISTINCT cast({column} AS varchar)), ',')"
        f" FROM iceberg.{table}"
    )


def short_marts(query: Query, end: date) -> list[str]:
    """Marts of ``MART_DAYS`` that lack a day of the range.

    Up to the last landed ops drop, where a mart that joins the batch ends.
    """
    last = max(d for d in days(FIRST, end) if (OPS_SOURCE, d) not in REJECTED)
    planned = {str(day) for day in days(FIRST, last)}
    out = []
    for table, column in MART_DAYS.items():
        if column is None:
            continue
        absent = sorted(planned - set(_entries(query(mart_days(table, column)))))
        if absent:
            out.append(f"{table} lacks {len(absent)} days from {absent[0]}")
    return out


def _entries(joined: str) -> list[str]:
    return [entry for entry in joined.split(",") if entry]


# --- Steps ---------------------------------------------------------------------


def utc_now() -> datetime:
    return datetime.now(UTC)


def wait_until_over(day: date) -> None:
    """Return once the UTC day is over; the backfill refuses an open one."""
    over = datetime.combine(day + timedelta(days=1), datetime.min.time(), UTC)
    if utc_now() < over:
        print(f"telemetry: waiting until {over:%Y-%m-%d %H:%M} UTC", flush=True)
    while (left := (over - utc_now()).total_seconds()) > 0:
        time.sleep(min(left, 600))


@dataclass
class History:
    """One invocation: the settings, the state, and how commands run."""

    env: dict[str, str]
    state: State

    @property
    def root(self) -> Path:
        return Path(self.env["ODP_HISTORY_ROOT"])

    def run(self, name: str, command: Sequence[str]) -> float:
        """Run a command with its output in ``logs/<name>.log``."""
        log = self.root / "logs" / f"{name}.log"
        began = time.monotonic()
        with log.open("ab") as out:
            status = subprocess.run(
                list(command),
                cwd=REPO,
                env=self.env,
                stdin=subprocess.DEVNULL,
                stdout=out,
                stderr=subprocess.STDOUT,
                check=False,
            ).returncode
        seconds = time.monotonic() - began
        print(f"{name}: exit {status}, {seconds:.0f} s", flush=True)
        if status != 0:
            raise HistoryError(f"{name} failed; see {log}")
        return seconds

    def compose(self, name: str, *arguments: str) -> float:
        return self.run(
            name, ["docker", "compose", "--profile", "lakehouse", *arguments]
        )

    def spark(self, name: str, *command: str) -> float:
        return self.compose(name, "run", "--rm", "-T", "spark", *command)

    def client(self) -> BaseClient:
        from open_data_platform.object_storage import client_from_env

        return client_from_env(self.env)

    def start(self, *services: str) -> None:
        """Free the fixed names (stops on another running stack), then start."""
        self.run("stack-names", ["scripts/stack_names.sh"])
        self.run(
            "trino-auth",
            [sys.executable, "-m", "open_data_platform.trino_auth", "setup"],
        )
        self.compose("up", "up", "-d", "--wait", *services)

    def warm_ivy(self) -> None:
        """Fill this checkout's Spark jar cache when it is cold (P2-08)."""
        cache = REPO / ".local" / "spark-ivy"
        for name in ("cache", "jars", "local"):
            folder = cache / name
            if not folder.exists():
                folder.mkdir(parents=True)
                folder.chmod(0o777)
        if not any(cache.glob("jars/*iceberg-spark-runtime*.jar")):
            self.spark("ivy-cache", "/opt/odp/spark/warm_ivy.sh")

    def probe_volumes(self) -> None:
        """Before the long steps: can Kafka and the producer write theirs?

        Only before the first drop is generated. Later, anything that starts
        Kafka's services by itself could put back a retention that deletes the
        past days the backfill sent and Bronze has not read (ODP-199).
        """
        streaming = ("docker", "compose", "--profile", "streaming")
        self.run("probe-kafka", [*streaming, "up", "-d", "--wait", "kafka"])
        self.stop_kafka()
        self.run(
            "probe-telemetry-state",
            [
                *(*streaming, "run", "--rm", "-T", "--no-deps"),
                *("--entrypoint", "python", "bioguardia-telemetry", "-c"),
                "import tempfile; tempfile.TemporaryFile(dir='/var/lib/bioguardia')",
            ],
        )

    def stop_kafka(self) -> None:
        self.run(
            "stop-kafka",
            ["docker", "compose", "--profile", "streaming", "stop", "kafka"],
        )

    def telemetry(self) -> None:
        """The backfill of ODP-199: Kafka, Bronze and Silver, not Gold.

        Its own call resumes a stopped range and sends nothing twice.
        """
        if self.state.data.get("telemetry_to"):
            return
        first, last = telemetry_range(self.state.end)
        # A resumed backfill has used part of the space already.
        started = self.state.data.get("telemetry_started")
        require_space(self.root, MIN_FREE_PIECE if started else MIN_FREE_TELEMETRY)
        wait_until_over(last)
        self.state.data["telemetry_started"] = True
        self.state.save()
        seconds = self.run(
            "telemetry",
            ["scripts/telemetry_backfill.sh", str(first), str(last), TELEMETRY_LABEL],
        )
        self.state.data["telemetry_to"] = str(last)
        self.state.timed("telemetry", seconds)
        self.stop_kafka()

    def disk_use(self, names: Sequence[str]) -> dict[str, int]:
        """MB per volume, read as root: each service owns its own files."""
        out = subprocess.run(
            [
                *("docker", "compose", "--profile", "lakehouse", "run", "--rm", "-T"),
                *("--no-deps", "--user", "0:0"),
                *("-v", f"{self.root / 'volumes'}:/history:ro", "spark"),
                *("du", "-sm", *(f"/history/{n}" for n in names)),
            ],
            cwd=REPO,
            env=self.env,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            text=True,
            check=False,
        )
        # The services are live, so du can meet a file that is gone and exit 1;
        # its totals still stand. Only a missing total is an error.
        lines = [line.split("\t") for line in out.stdout.splitlines()]
        sizes = {path.rsplit("/", 1)[-1]: int(size) for size, path in lines}
        if set(sizes) != set(names):
            raise HistoryError("could not measure the volumes")
        return sizes

    def medallion(self, step: str, label: str) -> None:
        seconds = self.spark(
            f"{label}-{step}",
            "python",
            "-m",
            "open_data_platform.lakehouse.medallion_build",
            step,
            "--run-label",
            label,
        )
        self.state.timed(f"{label} {step}", seconds)


def load(history: History) -> None:
    state, env = history.state, history.env
    if state.sealed:
        msg = "the history is loaded and sealed; a new load needs its own issue"
        raise HistoryError(msg)
    if absent := missing_blockers():
        msg = f"this checkout lacks {', '.join(absent)}; load after they merge"
        raise HistoryError(msg)
    if unchecked := marts_without_a_day_check(gold_models()):
        msg = f"add the day column to MART_DAYS first: {', '.join(unchecked)}"
        raise HistoryError(msg)
    fresh = not state.data.get("chunks")
    require_space(history.root, MIN_FREE_HISTORY if fresh else MIN_FREE_ROOT)
    history.start("postgres", "minio")
    # After the start: a load that another stack blocked has fixed nothing.
    state.fix_end(utc_now())
    end = state.end
    print(f"range {FIRST} to {end}, {len(rejected_to(end))} planned gaps", flush=True)
    client = history.client()
    from open_data_platform.object_storage import ensure_bucket

    for name in ("LANDING", "EVALUATION", "RAW", "WAREHOUSE"):
        ensure_bucket(client, env[f"ODP_{name}_BUCKET"])
    check_manifests(client, env["ODP_LANDING_BUCKET"], end)
    if not state.data.get("generated"):
        history.probe_volumes()
        seconds = history.run(
            "generate",
            [
                *(sys.executable, "-m", "open_data_platform.simulators.bioguardia"),
                *("export", "generate", "--source", "all", "--workers", "4"),
                *("--start", FIRST.isoformat(), "--end", end.isoformat()),
            ],
        )
        state.data["generated"] = True
        state.timed("generate", seconds)
    history.warm_ivy()
    for first, last in chunks(end):
        label = run_label(last)
        if label in state.data["chunks"]:
            continue
        require_space(history.root, MIN_FREE_ROOT)
        check_manifests(client, env["ODP_LANDING_BUCKET"], end)
        began = time.monotonic()
        landed = land_chunk(env, first, last)
        state.timed(f"{label} land", time.monotonic() - began)
        print(f"{label}: landed {len(landed)} drops", flush=True)
        for step in REFRESH:
            if step == "dbt-build" and last == end:
                history.telemetry()
            history.medallion(step, label)
            if step == "ensure-catalog":
                history.compose("up-trino", "up", "-d", "--wait", "trino")
        state.data["chunks"].append(label)
        state.save()
    # Up already, unless this run only had the checks left to do.
    history.compose("up-trino", "up", "-d", "--wait", "trino")
    verify(history)
    state.data["sealed_at"] = datetime.now(UTC).isoformat(timespec="seconds")
    state.save()
    print("sealed: the history is loaded; serve it with STEP=up")


def verify(history: History) -> None:
    """Read-only checks; raises after the last one when any failed."""
    env, state = history.env, history.state
    end = state.end
    client = history.client()
    failed = []

    def check(name: str, ok: bool, detail: str) -> None:
        print(f"{'PASS' if ok else 'FAIL'} {name}: {detail}", flush=True)
        if not ok:
            failed.append(name)

    manifests = check_manifests(client, env["ODP_LANDING_BUCKET"], end)
    planned = len(planned_drops(end))
    check("one seed and scale", manifests == planned, f"{manifests} of {planned}")
    wrong = missing_drops(client, env["ODP_RAW_BUCKET"], end)
    check("landed drops equal the plan", not wrong, ", ".join(wrong) or "no difference")

    odp = trino_as(env, "odp")
    reserves, states = (int(n) for n in odp(ACTIVITY).split(","))
    check(
        "activity in several reserves and states",
        reserves > 1 and states > 1,
        f"{reserves} reserves, {states} states",
    )
    # Raw markers say what landed; this says what reached Gold.
    executions = set(planned_executions(end))
    differ = set(odp(R1_EXECUTIONS).split(",")) ^ executions
    check(
        "R1 holds every landed drop",
        not differ,
        ", ".join(sorted(differ)) or f"{len(executions)} drops",
    )
    for name, statement in (("control", R1_CONTROL), ("lineage", R1_LINEAGE)):
        rows, bad = (int(n) for n in odp(statement).split(","))
        check(f"R1 {name}", rows > 0 and bad == 0, f"{rows} rows, {bad} unexplained")
    # governed-metrics-mcp reads from this which days are loaded. A build in
    # which a telemetry mart kept its last result leaves it behind (ODP-204).
    record = set(planned_record(end)) ^ set(_entries(odp(RECORD)))
    check(
        "the record of loaded days equals the plan",
        not record,
        ", ".join(sorted(record)) or "no difference",
    )
    first, last = telemetry_range(end)
    thin = thin_telemetry_days(odp, end)
    check(
        "telemetry of every UTC day",
        not thin,
        ", ".join(thin) or f"{first} to {last}",
    )
    problems = r2_problems(odp, end)
    check(
        "R2 compares every day, planted losses only",
        not problems,
        ", ".join(problems) or f"{FIRST} to {end}",
    )

    body = client.get_object(
        Bucket=env["ODP_DBT_ARTIFACTS_BUCKET"], Key="latest/run.json"
    )["Body"].read()
    published = json.loads(body)
    tables = gold_tables(odp, "iceberg")
    # dbt-build selects what is downstream of a pending Silver table, so a model
    # whose Silver input never ran (telemetry) is not built, without an error.
    models = gold_models()
    unbuilt = sorted(set(models) - set(tables))
    check(
        "every BioGuardia model is built",
        bool(models) and not unbuilt,
        f"{len(models)} models, not built: {', '.join(unbuilt) or 'none'}",
    )
    late = unpublished_tables(
        odp, tables, datetime.fromisoformat(published["published_at"])
    )
    check(
        "the published build is the last one",
        bool(tables) and not late and published["run_label"] == run_label(end),
        f"{published['run_label']}, {len(tables)} tables, "
        f"later commits: {', '.join(late) or 'none'}",
    )

    reader = trino_as(env, "governed-metrics-mcp")
    readable = gold_tables(reader, "iceberg_readonly")
    rows_of = {
        table: int(reader(f"SELECT count(*) FROM iceberg_readonly.{table}"))
        for table in readable
    }
    check(
        "governed-metrics-mcp reads every table",
        bool(tables) and readable == tables,
        f"{len(readable)} of {len(tables)} tables",
    )
    # A findings table may be empty; a mart of this history may not.
    marts = {t: n for t, n in rows_of.items() if ".mart_" in t}
    empty = [table for table, n in marts.items() if n == 0]
    check(
        "every mart has rows",
        bool(marts) and not empty,
        f"{len(marts)} marts, empty: {', '.join(empty) or 'none'}",
    )
    short = short_marts(odp, end)
    short += [f"{m} is not in MART_DAYS" for m in marts_without_a_day_check(models)]
    check(
        "every telemetry mart holds every day",
        not short,
        ", ".join(short) or f"{sum(c is not None for c in MART_DAYS.values())} marts",
    )

    dbt = (
        "python",
        "-m",
        "open_data_platform.lakehouse.dbt_exec",
        "test",
        *("--project-dir", "/opt/odp/repo/dbt", "--profiles-dir", "/opt/odp/repo/dbt"),
        *("--target-path", "/tmp/dbt-target", "--log-path", "/tmp/dbt-logs"),
        "--select",
    )
    schemas = sorted({model.partition(".")[0] for model in models})
    suites = {
        "dbt-reconciliation": history.spark,
        "dbt-unit": history.spark,
        "planted-compare": history.run,
        "telemetry-compare": history.run,
    }
    arguments: dict[str, tuple[Any, ...]] = {
        "dbt-reconciliation": (
            *dbt,
            *(f"path:tests/reconciliation/{s}" for s in schemas),
            "path:tests/reconciliation/reconciliation_internal",
            "path:tests/reconciliation/gold_audit",
        ),
        "dbt-unit": (
            *dbt,
            *(f"test_type:unit,path:models/{s}" for s in (*schemas, "gold_audit")),
            "tag:test_control",
        ),
        # R1 and R3 findings against the planted lists, both ways (ODP-101).
        "planted-compare": ([sys.executable, "scripts/odp_101_planted_compare.py"],),
        # Every telemetry event, copy and wrong clock against the simulator, per
        # device and day (ODP-199): R2 alone would accept a wrong reason.
        "telemetry-compare": (
            [
                *(sys.executable, "scripts/odp_199_backfill_compare.py"),
                *("--start", str(first), "--end", str(last)),
            ],
        ),
    }
    for name, run in suites.items():
        try:
            run(name, *arguments[name])
            check(name, True, "passed")
        except HistoryError as exc:
            check(name, False, str(exc))
    if failed:
        raise HistoryError(f"verify failed: {', '.join(failed)}")
    state.data["result"] = {
        "verified_at": datetime.now(UTC).isoformat(timespec="seconds"),
        "run_label": published["run_label"],
        "invocation_id": published["invocation_id"],
        "published_at": published["published_at"],
        "gold_tables": len(tables),
        "reserves_with_activity": reserves,
        "states_with_activity": states,
        "disk_mb": history.disk_use(volume_names()),
    }
    state.save()


def status(history: History) -> None:
    data = history.state.data
    print(f"project {PROJECT}, volumes {history.root / 'volumes'}")
    if "end" not in data:
        print("not loaded: a load stopped before it fixed the end date")
        return
    end = history.state.end
    print(f"range {FIRST} to {end}, seed {SEED}, scale {SCALE}")
    print(f"chunks loaded: {len(data.get('chunks', []))} of {len(chunks(end))}")
    print(f"telemetry loaded to: {data.get('telemetry_to', 'no')}")
    print(f"sealed: {data.get('sealed_at', 'no')}")
    for (source, day), reason in rejected_to(end).items():
        print(f"gap: {source} {day} ({reason})")
    for name, value in data.get("result", {}).items():
        print(f"{name}: {value}")
    for item in data.get("steps", []):
        print(f"{item['step']}: {item['seconds']:.0f} s")


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="The BioGuardia Gold history.")
    parser.add_argument("step", choices=("load", "up", "stop", "status", "verify"))
    step = parser.parse_args(argv).step
    try:
        env = settings(os.environ)
        root = Path(env["ODP_HISTORY_ROOT"])
        if step == "load":
            load(History(env, prepare_root(root, volume_names())))
            return 0
        if not (root / "state.json").exists():
            msg = f"no history in {root}; load it first"
            raise HistoryError(msg)
        history = History(env, State(root))
        if step == "up":
            history.start("postgres", "minio", "trino")
        elif step == "stop":
            history.stop_kafka()
            history.compose("stop", "stop")
        elif step == "verify":
            verify(history)
        else:
            status(history)
    except (RuntimeError, landing.LandingError) as exc:
        print(str(exc), file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())

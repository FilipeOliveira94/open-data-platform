"""BioGuardia Silver rules in Spark: the merged table equals a replace (ODP-149).

Needs the lakehouse services (``make up``; Spark runs in the ``spark``
service). The test renders the real drop-table scripts for scratch copies of
four ``bioguardia_ops`` contracts (source id ``odpb<run>``), so it writes only
scratch tables, and runs one ``spark-sql`` file. Each table goes through the
drops in the order the refresh would apply them, then a re-run of the last
batch, then a replace from the objects in force; the merged copy must equal
the replace, every column, ``EXCEPT ALL`` both ways:

- ``incidents`` (change, with tombstones): a newer row replaces, a late older
  row is ignored, a tombstone at or after the row deletes it, a tombstone of
  a key never seen does nothing, a tombstone before a newer row does not
  delete it; then a late version 2 of a date drops a key (it reverts to its
  row of an earlier date), drops a tombstone (the key comes back), changes a
  row and adds one.
- ``acoustic_detections`` (append): an in-file duplicate keeps its first
  record, a later date's copy of a key does not replace it, a text without
  an offset has no event day, a UTC instant lands on its ``-03:00`` day; a
  late version 2 removes a row it lacks and changes one.
- ``devices`` (snapshot): keys the latest execution lacks leave Silver; a
  late older execution changes nothing.
- the stated limit: an append key on another event day is a second row, and
  the whole-table key count finds it.

The tables are merge-on-read; the change table must end with delete files.
Rows are synthetic. The output is counts and values of synthetic keys; the
scratch tables and their audit rows are removed at the end.

Run with ``uv run pytest -m integration`` and this file's path.
"""

from __future__ import annotations

import os
import subprocess
import uuid
from dataclasses import replace
from pathlib import Path

import pytest

from open_data_platform.contracts.load import load_contracts
from open_data_platform.contracts.model import DataContract
from open_data_platform.lakehouse.bronze import bronze_columns
from open_data_platform.lakehouse.silver.cli import policy_for
from open_data_platform.lakehouse.silver.common import SilverBatch, render_silver_sql
from open_data_platform.lakehouse.silver.drops import CHANGED_DAYS_TABLE

pytestmark = pytest.mark.integration

ROOT = Path(__file__).resolve().parents[3]
WORK = "/opt/odp/work/test-bioguardia-silver"
BUCKET = os.environ.get("ODP_WAREHOUSE_BUCKET", "odp-warehouse")
RESULT = "odp-result"

T0 = "2026-10-01T08:00:00-03:00"
T1 = "2026-10-01T10:00:00-03:00"
T2 = "2026-10-02T10:00:00-03:00"
T3 = "2026-10-03T10:00:00-03:00"

Row = dict[str, str | None]


def _contract(dataset: str, source_id: str) -> DataContract:
    found = next(
        c
        for c in load_contracts()
        if (c.source_id, c.dataset) == ("bioguardia_ops", dataset)
    )
    return replace(found, source_id=source_id)


def _key(source_id: str, dataset: str, day: int, version: int = 1) -> str:
    dt = f"2026-10-{day:02d}"
    return (
        f"raw/{source_id}/{dataset}/dt={dt}/execution_id={dt}-v{version}/"
        f"{dataset}.csv.gz"
    )


def _value(value: str | None) -> str:
    if value is None:
        return "NULL"
    assert "'" not in value and "\\" not in value
    return f"'{value}'"


def _incident(key: str, updated_at: str, status: str = "open") -> Row:
    return {
        "incident_id": key,
        "reserve_id": "r1",
        "zone_id": "z1",
        "incident_type": "fire",
        "severity": "2",
        "reported_at": T0,
        "reported_by_type": "staff",
        "lat": "-3.100000",
        "lon": "-60.000000",
        "status": status,
        "status_changed_at": T0,
        "notes": "synthetic",
        "updated_at": updated_at,
    }


def _tombstone(key: str, deleted_at: str) -> Row:
    return {"table_name": "incidents", "record_id": key, "deleted_at": deleted_at}


def _detection(key: str, detected_at: str, sound: str = "bird") -> Row:
    return {
        "detection_id": key,
        "recording_id": "rec1",
        "device_id": "d1",
        "detected_at": detected_at,
        "sound_class": sound,
        "offset_s": "1",
        "duration_s": "2",
        "confidence": "0.90",
        "classifier_version": "v1",
    }


def _device(key: str, status: str = "active") -> Row:
    return {
        "device_id": key,
        "device_type": "acoustic",
        "model": "m1",
        "reserve_id": "r1",
        "zone_id": "z1",
        "lat": "-3.100000",
        "lon": "-60.000000",
        "installed_on": "2026-01-01",
        "firmware_version": "1.0",
        "status": status,
        "status_changed_at": T0,
        "updated_at": T0,
    }


class _Table:
    """One scratch Bronze table and its Silver scripts."""

    def __init__(self, dataset: str, source_id: str) -> None:
        self.dataset = dataset
        self.source_id = source_id
        self.contract = _contract(dataset, source_id)
        self.policy = policy_for(replace(self.contract, source_id="bioguardia_ops"))
        self.columns = bronze_columns(self.contract)
        self.bronze = f"bronze.`{source_id}__{dataset}`"
        self.silver = f"silver.`{source_id}__{dataset}`"

    def ddl(self) -> str:
        return (
            f"CREATE TABLE {self.bronze} ("
            + ", ".join(f"`{name}` STRING" for name in self.columns)
            + ") USING iceberg PARTITIONED BY (`dt`, `execution_id`) "
            f"LOCATION 's3a://{BUCKET}/test/{self.source_id}/bronze_{self.dataset}' "
            "TBLPROPERTIES ('format-version' = '2');"
        )

    def key(self, day: int, version: int = 1) -> str:
        return _key(self.source_id, self.dataset, day, version)

    def load(self, day: int, version: int, rows: list[Row]) -> str:
        """One INSERT of an execution's rows (an empty one inserts nothing)."""
        if not rows:
            return f"-- {self.dataset} {day} v{version}: no rows"
        dt = f"2026-10-{day:02d}"
        execution = f"{dt}-v{version}"
        values = []
        for index, data in enumerate(rows):
            row: Row = {name: None for name in self.columns}
            row.update(
                {
                    "source_id": self.source_id,
                    "execution_id": execution,
                    "_ingestion_ts": f"{dt}T06:00:00Z",
                    "raw_object_key": self.key(day, version),
                    "record_index": str(index),
                    "dt": dt,
                    "_execution_completed_ts": f"{dt}T06:00:00Z",
                    "_raw_etag": f"etag-{execution}",
                }
            )
            row.update(data)
            values.append("(" + ", ".join(_value(row[n]) for n in self.columns) + ")")
        return (
            f"INSERT INTO {self.bronze} ("
            + ", ".join(f"`{name}`" for name in self.columns)
            + ") VALUES\n  "
            + ",\n  ".join(values)
            + ";"
        )

    def write(self, batch: SilverBatch) -> str:
        return render_silver_sql(
            self.contract, BUCKET, self.policy, run_label=self.source_id, batch=batch
        )

    def cleanup(self) -> list[str]:
        return [
            f"DROP TABLE IF EXISTS {self.silver} PURGE;",
            f"DROP TABLE IF EXISTS silver.`{self.source_id}__{self.dataset}_merged`"
            " PURGE;",
            f"DROP TABLE IF EXISTS {self.bronze} PURGE;",
        ]


def _result(name: str, expression: str) -> str:
    return f"SELECT '{RESULT}', '{name}', CAST(({expression}) AS STRING);"


def _differ(left: str, right: str) -> str:
    return (
        f"SELECT COUNT(*) FROM (SELECT * FROM {left} EXCEPT ALL SELECT * FROM {right})"
    )


def _compare(table: _Table, rebuild: str, label: str) -> list[str]:
    """Copy the merged table, re-run nothing, replace, and compare."""
    copy = f"silver.`{table.source_id}__{table.dataset}_merged`"
    return [
        f"CREATE TABLE {copy} USING iceberg "
        f"LOCATION 's3a://{BUCKET}/test/{table.source_id}/{table.dataset}_merged' "
        f"AS SELECT * FROM {table.silver};",
        rebuild,
        _result(f"{label}.rows", f"SELECT COUNT(*) FROM {table.silver}"),
        _result(f"{label}.merged_rows", f"SELECT COUNT(*) FROM {copy}"),
        _result(f"{label}.only_in_replace", _differ(table.silver, copy)),
        _result(f"{label}.only_in_merge", _differ(copy, table.silver)),
    ]


def _change_scenario(source_id: str) -> tuple[list[str], list[str]]:
    deletes = _Table("deleted_records", source_id)
    incidents = _Table("incidents", source_id)
    v1 = {
        1: (
            [],
            [
                _incident("i1", T1),
                _incident("i2", T1),
                _incident("i3", T1),
                _incident("i4", T1),
                _incident("i8", T1),
            ],
        ),
        2: (
            [_tombstone("i3", T2), _tombstone("i9", T2), _tombstone("i8", T2)],
            [
                _incident("i1", T2, "closed"),
                _incident("i2", T0, "late"),
                _incident("i5", T2),
            ],
        ),
        3: (
            [_tombstone("i4", T2)],
            [_incident("i4", T3, "reopened"), _incident("i6", T3)],
        ),
    }
    late = (
        # v2 corrects i8's tombstone to before its row: the row survives.
        [_tombstone("i9", T2), _tombstone("i8", T0)],
        [_incident("i5", T2, "changed"), _incident("i7", T2)],
    )
    executions = ("2026-10-01-v1", "2026-10-02-v2", "2026-10-03-v1")
    lines = ["CREATE NAMESPACE IF NOT EXISTS bronze;", deletes.ddl(), incidents.ddl()]
    for day, (tombs, rows) in v1.items():
        lines += [deletes.load(day, 1, tombs), incidents.load(day, 1, rows)]
        first = day == 1
        lines += [
            deletes.write(SilverBatch((deletes.key(day),), replace=first)),
            incidents.write(SilverBatch((incidents.key(day),), replace=first)),
        ]
    lines += [deletes.load(2, 2, late[0]), incidents.load(2, 2, late[1])]
    superseding_deletes = SilverBatch(
        (deletes.key(2, 2),),
        superseded_keys=(deletes.key(2),),
        in_force_executions=executions,
    )
    superseding = SilverBatch(
        (incidents.key(2, 2),),
        superseded_keys=(incidents.key(2),),
        in_force_executions=executions,
    )
    lines += [deletes.write(superseding_deletes), incidents.write(superseding)]
    lines += [
        # A re-run of the last batch (a retry after a lost registry write).
        deletes.write(superseding_deletes),
        incidents.write(superseding),
        _result(
            "change.keys",
            f"SELECT concat_ws(',', sort_array(collect_list(concat(incident_id, ':', "
            f"status)))) FROM {incidents.silver}",
        ),
        _result(
            "change.delete_files",
            f"SELECT COUNT(*) FROM {incidents.silver}.delete_files",
        ),
    ]
    in_force = (deletes.key(1), deletes.key(2, 2), deletes.key(3))
    lines.append(deletes.write(SilverBatch(in_force, replace=True)))
    rebuild = incidents.write(
        SilverBatch(
            (incidents.key(1), incidents.key(2, 2), incidents.key(3)), replace=True
        )
    )
    lines += _compare(incidents, rebuild, "change")
    return lines, deletes.cleanup() + incidents.cleanup()


def _append_scenario(source_id: str) -> tuple[list[str], list[str]]:
    table = _Table("acoustic_detections", source_id)
    lines = [table.ddl()]
    batches = {
        1: [
            _detection("a1", T1),
            _detection("a2", T1, "first"),
            _detection("a2", T1, "second"),  # in-file duplicate: first record wins
            _detection("a3", "2026-10-01 10:00:00"),  # no offset: no event day
            _detection("a8", "2026-10-02T01:00:00+00:00"),  # local day 2026-10-01
        ],
        2: [
            _detection("a1", T1, "copy"),  # a later date's copy: ignored
            _detection("a4", T2),
            _detection("a6", T2),
        ],
        3: [
            _detection("a6", T2, "later"),  # ignored while 10-02 holds a6
            _detection("a9", T3),
        ],
    }
    for day, rows in batches.items():
        lines += [
            table.load(day, 1, rows),
            table.write(SilverBatch((table.key(day),), replace=day == 1)),
        ]
    keys = _result(
        "append.keys",
        "SELECT concat_ws(',', sort_array(collect_list(concat(detection_id, ':', "
        "sound_class, ':', coalesce(CAST(_event_day AS STRING), 'none'))))) "
        f"FROM {table.silver}",
    )
    # v2 of 10-02 changes a4, adds a5 and drops a1's copy and a6.
    lines.append(
        table.load(2, 2, [_detection("a4", T2, "changed"), _detection("a5", T2)])
    )
    superseding = SilverBatch(
        (table.key(2, 2),),
        superseded_keys=(table.key(2),),
        in_force_executions=("2026-10-01-v1", "2026-10-02-v2", "2026-10-03-v1"),
    )
    lines += [
        table.write(superseding),
        table.write(superseding),  # re-run
        keys.replace("'append.keys'", "'append.v2_keys'"),
    ]
    # v3 of 10-02 changes a4 again and drops a5.
    lines.append(table.load(2, 3, [_detection("a4", T2, "third")]))
    lines += [
        table.write(
            SilverBatch(
                (table.key(2, 3),),
                superseded_keys=(table.key(2), table.key(2, 2)),
                in_force_executions=(
                    "2026-10-01-v1",
                    "2026-10-02-v3",
                    "2026-10-03-v1",
                ),
            )
        ),
        keys,
    ]
    rebuild = table.write(
        SilverBatch((table.key(1), table.key(2, 3), table.key(3)), replace=True)
    )
    lines += _compare(table, rebuild, "append")
    return lines, table.cleanup()


def _snapshot_scenario(source_id: str) -> tuple[list[str], list[str]]:
    table = _Table("devices", source_id)
    lines = [
        table.ddl(),
        table.load(1, 1, [_device(f"dev{n}") for n in range(1, 21)]),
        table.write(SilverBatch((table.key(1),), replace=True)),
        table.load(
            2,
            1,
            [_device("dev1", "retired")]
            + [_device(f"dev{n}") for n in range(2, 20)]
            + [_device("dev21"), _device("dev22")],
        ),
        table.write(SilverBatch((table.key(2),), previous_key=table.key(1))),
        # A late version 2 of an older date is recorded and changes nothing.
        table.load(1, 2, [_device("dev99")]),
        _result(
            "snapshot.keys",
            "SELECT concat_ws(',', sort_array(collect_list(device_id))) "
            f"FROM {table.silver} "
            "WHERE device_id IN ('dev1', 'dev20', 'dev21', 'dev99')",
        ),
        _result(
            "snapshot.dev1",
            f"SELECT status FROM {table.silver} WHERE device_id = 'dev1'",
        ),
    ]
    rebuild = table.write(SilverBatch((table.key(2),), replace=True))
    lines += _compare(table, rebuild, "snapshot")
    return lines, table.cleanup()


def _limit_scenario(source_id: str) -> tuple[list[str], list[str]]:
    table = _Table("acoustic_detections", source_id)
    lines = [
        table.ddl(),
        table.load(1, 1, [_detection("a1", T1)]),
        table.write(SilverBatch((table.key(1),), replace=True)),
        table.load(2, 1, [_detection("a1", T2)]),  # same key, another event day
        table.write(SilverBatch((table.key(2),))),
        _result("limit.rows", f"SELECT COUNT(*) FROM {table.silver}"),
        _result(
            "limit.keys", f"SELECT COUNT(DISTINCT detection_id) FROM {table.silver}"
        ),
    ]
    return lines, table.cleanup()


def _spark_sql(sql: str, name: str) -> str:
    path = f"{WORK}/{name}.sql"
    command = (
        f"mkdir -p {WORK} && cat > {path} && "
        f"ODP_SPARK_SQL={path} bash /opt/odp/spark/run_silver.sh; "
        f"status=$?; rm -f {path}; exit $status"
    )
    completed = subprocess.run(
        [
            "docker",
            "compose",
            "--profile",
            "lakehouse",
            "run",
            "--rm",
            "--no-deps",
            "-T",
            "spark",
            "sh",
            "-c",
            command,
        ],
        cwd=ROOT,
        input=sql,
        capture_output=True,
        text=True,
        timeout=1800,
    )
    if completed.returncode != 0:
        tail = "\n".join(completed.stderr.splitlines()[-15:])
        pytest.fail(f"spark-sql failed:\n{tail}")
    return completed.stdout


def _results(stdout: str) -> dict[str, str]:
    found: dict[str, str] = {}
    for line in stdout.splitlines():
        parts = line.split("\t")
        if len(parts) == 3 and parts[0] == RESULT:
            found[parts[1]] = parts[2]
    return found


def test_drop_tables_merge_to_the_replace_of_the_executions_in_force() -> None:
    run = uuid.uuid4().hex[:8]
    sources = {
        "change": f"odpb{run}c",
        "append": f"odpb{run}a",
        "snapshot": f"odpb{run}s",
        "limit": f"odpb{run}l",
    }
    builders = {
        "change": _change_scenario,
        "append": _append_scenario,
        "snapshot": _snapshot_scenario,
        "limit": _limit_scenario,
    }
    sql: list[str] = []
    cleanup: list[str] = []
    for name, source_id in sources.items():
        lines, drops = builders[name](source_id)
        sql += lines
        cleanup += drops
        for audit in ("quality_counts", CHANGED_DAYS_TABLE):
            cleanup.append(
                f"DELETE FROM silver_audit.`{audit}` WHERE source_id = '{source_id}';"
            )
    try:
        found = _results(_spark_sql("\n".join(sql), f"test-{run}"))
    finally:
        _spark_sql("\n".join(cleanup), f"cleanup-{run}")

    for label in ("change", "append", "snapshot"):
        assert found[f"{label}.only_in_replace"] == "0", label
        assert found[f"{label}.only_in_merge"] == "0", label
        assert found[f"{label}.rows"] == found[f"{label}.merged_rows"], label
    # i1 reverts to 10-01 (v2 of 10-02 lacks it); i2's late older row is
    # ignored; i3 comes back (v2 drops its tombstone); i4's 10-03 row is
    # newer than its tombstone; i5 changed and i7 is new in v2; i8 survives
    # once v2 moves its tombstone before its row.
    assert found["change.keys"] == (
        "i1:open,i2:open,i3:open,i4:reopened,i5:changed,i6:open,i7:open,i8:open"
    )
    assert int(found["change.delete_files"]) > 0
    # a6 comes back from 10-03 once v2 of 10-02 drops it.
    assert found["append.v2_keys"] == (
        "a1:bird:2026-10-01,a2:first:2026-10-01,a3:bird:none,"
        "a4:changed:2026-10-02,a5:bird:2026-10-02,a6:later:2026-10-02,"
        "a8:bird:2026-10-01,a9:bird:2026-10-03"
    )
    # v3 drops a5, which no other execution holds.
    assert found["append.keys"] == (
        "a1:bird:2026-10-01,a2:first:2026-10-01,a3:bird:none,"
        "a4:third:2026-10-02,a6:later:2026-10-02,"
        "a8:bird:2026-10-01,a9:bird:2026-10-03"
    )
    assert found["snapshot.keys"] == "dev1,dev21"
    assert found["snapshot.dev1"] == "retired"
    assert found["snapshot.rows"] == "21"
    # The stated limit: the whole-table key check (full_key_check) finds it.
    assert (found["limit.rows"], found["limit.keys"]) == ("2", "1")

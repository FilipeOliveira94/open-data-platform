# Telemetry Silver and hourly aggregates (ODP-99)

Readings, health and alerts (ODP-203) from the BioGuardia telemetry Bronze tables ([telemetry stream to Bronze](telemetry-bronze.md)), deduplicated and placed in the UTC hour of their device clock, with skewed clocks quarantined. Readings also get the primary metric calibrated as of `event_time`, and hourly aggregates per device and per zone.

- Code: rules in `src/open_data_platform/streaming/telemetry_silver_rules.py` (pure Python), the Spark job in `telemetry_silver_spark.py` (`docker/spark/telemetry_silver.py` through `run_spark_kafka.sh`), the run wrapper in `telemetry_silver.py`.
- Orchestration: DAG `telemetry_silver_hourly` on the `bronze_bioguardia_telemetry` Asset; `make telemetry-silver ARGS=...` runs any mode by hand.
- Evidence: `tests/unit/streaming/test_telemetry_silver_rules.py` (rules and a property test of the devices diff), `tests/integration/lakehouse/test_telemetry_silver_spark.py` (the job against a Python oracle) and the live check below.

## Tables

All are Iceberg format 2, partitioned by `event_hour` (identity), so one hour is one set of partitions and is replaced whole. Names are `silver.bioguardia_telemetry__<dataset>`.

| Dataset | Grain | Content |
| --- | --- | --- |
| `readings` | `event_id` | Typed payload fields; the 12 metrics as doubles, the device type's primary metric calibrated; `primary_metric`, `primary_raw`, `calibration_gain`, `calibration_offset` (NULL without a device version); `_copies`, the survivor's `topic`, `kafka_partition`, `kafka_offset`, `kafka_ts`; `_written_run` |
| `health` | `event_id` | Typed payload fields, `_copies`, Kafka coordinates, `_written_run` |
| `alerts` | `event_id` | `alert_type`, `severity`, `confidence`, `_copies`, Kafka coordinates, `_written_run`. No zone |
| `readings_quarantine`, `health_quarantine`, `alerts_quarantine` | `event_id`, or a Bronze row when it has no `event_time` | `reason`, `event_id`, device, both times, `_copies`, Kafka coordinates. Never the payload: Bronze keeps it. Rows without `event_time` sit in the NULL `event_hour` partition, one per Bronze row |
| `readings_device_hour` | hour, device, metric of its type | `reading_count`, `value_count`, min, max, `value_sum` (`DECIMAL(24,6)`, exact, so the sum does not depend on order), mean |
| `readings_zone_hour` | hour, zone, device type, metric | `device_count` and the same sums over the device-hours of the zone |

`silver_audit.telemetry_changed_hours` holds one row per run, dataset and recomputed hour with its cause (`new_data`, `devices`, `backfill`, `rebuild`), written before any data commit. `lakehouse_state.telemetry_silver_runs` (PostgreSQL) holds one row per finished run: the Bronze and devices snapshot ids it read to, the watermark, the job's counts (`result`) and the check status.

## Rules

| Rule | Detail |
| --- | --- |
| Hour | The UTC hour of `event_time` (Bronze's parse of the device clock). Copies of an event share `event_time`, so they share an hour |
| Duplicates | One row per `event_id`: the first valid copy by `(kafka_ts, kafka_partition, kafka_offset)`, else the first copy. `_copies` counts the Bronze rows of the event |
| Invalid payload | Not JSON, `event_id` missing or unequal to Bronze's, no `device_id`, a device type outside the stream's, or a `gateway_time` that does not parse: `invalid_payload` |
| Clock window | Against the gateway's receive time: more than 5 minutes ahead is `clock_ahead`; more than 25 hours behind is `clock_behind`. Both bounds are inclusive (exactly 5 minutes ahead or 25 hours behind is accepted). Normal clocks run at most 1 s ahead; 25 h is the 12 h device buffer, 12 h of gateway replay after a stop, and 1 h for the catch-up. The simulator plants 2 h ahead and back to 2000-01-01 |
| No `event_time` | Bronze could not parse it: `event_time_invalid`, one quarantine row per Bronze row, appended once (Kafka coordinates are the key) |
| Watermark | `max(previous, latest accepted gateway_time − 12 h)`, per run. It is informational (Filipe, 2026-12-21, Q1 (a)): an event older than the watermark still lands in its hour, the hour is recomputed, and the run counts it as `after_watermark`. An hour is final only after about 25 h |
| Calibration | `primary = raw × calibration_gain + calibration_offset` in doubles, from the devices Type 2 version valid at `event_time` (`as_of_join_sql`: `valid_from <= t < valid_to`). No version: the calibrated value is NULL, the row stays, and the run counts it as `uncalibrated`. Other metrics are factory-calibrated and pass through |
| Zone | The zone of the device's version at the end of the hour's local day (UTC−3, the next local midnight `m`, ODP-175's rule `valid_from < m AND (valid_to IS NULL OR valid_to >= m)`), `unknown` without one. The offset is a whole hour, so a UTC hour never straddles local midnight |

## A run

1. The wrapper takes a PostgreSQL advisory lock (one run at a time, DAG or `make`), reads the current snapshot of the three Bronze tables and of `silver.bioguardia_ops__devices_scd2` from the catalog, and decides without Spark. It uses the devices snapshot only when the layer check `(bioguardia_ops, devices_scd2)` is not open; otherwise it keeps the last run's, and a later run catches up. With nothing new, it exits 99 and starts no Spark.
2. The job reads the Bronze rows appended since the last run's snapshot (an Iceberg incremental append scan, exclusive start). Their event hours are the new-data hours, per stream. When the last run holds no snapshot of a stream (alerts, on a stack whose last run predates ODP-203), the job reads that stream whole, once.
3. Readings only: it compares the devices versions at the last and the new snapshot, for the devices whose versions differ, and adds every hour Silver holds in which the calibration at some instant, or the end-of-day zone of its local day, changed (`changed_hours`).
4. It records the hours in `telemetry_changed_hours`, then recomputes each hour from every Bronze row in it and replaces it: one overwrite per table, in the order quarantine, readings, device-hour, zone-hour, then the health tables, then the alerts tables. Rows without `event_time` are appended to quarantine once.
5. On success the wrapper records the run with its check `open`. A failed job records nothing. A retry under a label already recorded (the task failed after recording) exits 0 without Spark.

`--full-rebuild` recomputes every table from all Bronze with one `CREATE OR REPLACE TABLE ... AS SELECT` each. `--hours FROM..TO` (whole UTC hours) also recomputes the hours with Bronze data in that range. Before its job starts, a rebuild or backfill is written to `lakehouse_state.telemetry_silver_pending`; the recorded run deletes it. Until then every run redoes it: a pending rebuild turns the next run into a rebuild, and a pending backfill widens the next run's range to hold it. So a killed rebuild or backfill is never left half done behind green hourly runs.

Rows reach Spark as data frames; statements carry table names, hours and run labels only. Output is counts, hours and snapshot ids.

## Pipeline design checklist

| Question | Answer |
| --- | --- |
| Change type | Append-only event stream keyed by `event_id`. Each hour is a function of its Bronze rows and the devices versions, so recomputing a hour is idempotent |
| Window and missed windows | From the last recorded run's Bronze snapshots (exclusive) to the current ones. A missed or failed run leaves nothing behind: the next reads every snapshot since |
| Re-run | The same run again gives the same rows (whole-hour overwrite). Nothing new: exit 99, no Spark, no commit. A full rebuild equals the incremental tables (Spark test and live round) |
| Deletes | The stream has none. Bronze deletes nothing. A devices change restates hours through the diff |
| What a run reads | New Bronze rows, all Bronze rows of the touched hours, two devices snapshots and the readings table's partition list. It grows with new data times touched hours, not with history; see the live measurements |
| Readers during and after a failed write | Each table commit is atomic. A run killed between commits leaves some tables of an hour newer than others (readings ahead of the aggregates, health or alerts; a quarantine table ahead of its accepted rows) until the retry, which starts from the same snapshots and recomputes a superset of hours. The run row, written last, marks a whole run |
| Ownership and concurrency | Only this job writes these tables; the advisory lock and `max_active_runs=1` keep one run at a time. The stream appends to Bronze during a run, and `transform_lakehouse` may write the devices table: the pinned snapshots isolate both |
| Triggers | The hourly `bronze_bioguardia_telemetry` Asset (ODP-98), which needs a fresh stream; several queued events make one run |
| Failure state | Before the first commit nothing changes. After some commits the run is not recorded; the changed-hours rows already list its hours. The DAG task fails and the checks task does not run. A failed rebuild or backfill stays pending, and the next run redoes it. A run is listed in `telemetry_silver_started` from before its Spark job until a run is recorded, so readers that ask `checks_passed` (R2) skip a half-written state |
| Evidence | Unit and property tests, the Spark test against the oracle (duplicates, both skews and their bounds, late upload, a killed run and its retry, a devices change, nothing new, backfill, rebuild), the DAG run-state tests and the live check below |

## Memory and event hours (ODP-207)

Every write is sorted by `event_hour`, so a write task has one Parquet file open at a time. Iceberg's default for a partitioned table is its fanout writer, which keeps one file open per partition and grew the driver heap with the number of hours: at the default 2 GB, a run over 175 hours failed with `Java heap space`. Two settings turn it off: the table property `write.spark.fanout.enabled = false` for tables created or rebuilt since ODP-207, and the write option `fanout-enabled = false` for tables that already existed. If rows ever reached the writer unsorted, Iceberg would fail the task, not drop them.

Measured on 2026-12-23 at the default heap (2 GB, 2 cores), scale 0.1, seed 7, on a copy of 15 backfilled days (the health-only runs each ran beside another job):

| Run | Before | After | Peak heap after a collection |
| --- | --- | --- | --- |
| 370 hours, 37.1 million Silver rows (`--hours`) | not run | 645 s | 1,412 MB |
| `--full-rebuild`, the same 370 hours | not run | 924 s | 1,580 MB |
| A devices change that restates all 362 held hours, with 111 hours of new rows | not run | 498 s | 1,570 MB |
| 175 hours, all new (17.1 million Bronze rows, the week that failed in ODP-199) | out of memory | 548 s | 1,631 MB |
| 100 hours (two runs each) | 171 s, 174 s | 163 s, 181 s | 1,392 MB (before: 1,694 MB) |
| 13 hours, the size of an hourly run (three runs each) | 56 s, 62 s, 67 s | 55 s, 57 s, 68 s | 574 MB (before: 562 MB) |
| Health only, 175 hours | out of memory | 92 s | 1,413 MB |
| Health only, 1,810 synthetic hours, 8.6 million rows | out of memory | 199 s | 1,654 MB |

After the first two runs, and after a run killed between two commits and its retry, the rows and checksums of all six tables equalled those the earlier code had written, over every hour it had written (`_written_run` excluded). The five hours of newer rows had no earlier version to compare with; `telemetry_silver check` passed over them too. The devices run left the four readings tables equal; its health table held only the new hours, so it was not compared.

The heap is not the whole footprint: the containers peaked at 7.9 GB (370 hours), 10.2 GB (rebuild) and 13.6 GB (devices change) by the kernel's count, which includes page cache that it can reclaim.

## Checks

`telemetry_silver check` (the DAG's second task) takes the run lock and runs Trino counts that must be 0 over the hours that every run with an unpassed check recorded: every distinct Bronze event of those hours, at the last run's snapshot, is one Silver or quarantine row (completeness); one row per `event_id`; keys present, `event_hour` equal to the hour of `event_time`, clock inside the window; no event both in Silver and in quarantine; device-hour counts equal the readings per device and hour; zone-hour sums equal device-hour sums. The runs then turn `passed` or `failed`; a failed check is retried on the next Asset event. The task emits `silver_bioguardia_telemetry` when they pass.

## What R2 (ODP-142) and Gold read

- Landed distinct events per device, day and stream: readings and health are the Silver rows plus quarantine (a quarantined event is landed). R2 takes alerts from Bronze `bioguardia_telemetry__alerts` (distinct `event_id`), because it counts every landed id, quarantined ones included, so alerts Silver does not change its numbers; and the gateway-skipped class from Bronze `bioguardia_telemetry__gateway` (`skipped_detail`, deduplicated by `record_id`).
- The day comes from `event_id` (`<device>-<yyyymmdd>-...`, the true emission day), not from `event_time`, which a skewed clock moves.
- `_copies` gives the duplicates per event.
- R2 finds changed hours from the tables' `$files` metadata and the day a stream has passed from the accepted `event_time` per Kafka partition, not from `telemetry_changed_hours` or the run row's watermark ([gold layer](gold-layer.md#stream-completeness-odp-142)). `dbt-build` calls `telemetry_silver.checks_passed`: while a run is in flight or was killed, a run's check is `open` or `failed`, or a rebuild or backfill is unfinished, R2 keeps its last result.
- ODP-204 (watershed) and ODP-102 (wildfire): calibrated readings, the zone-hour aggregates on the ODP-175 zone rule, and alerts (high water, smoke and heat). An alert has no zone: the mart joins the devices Type 2 table for it.

## Limits

- The incremental read needs the last processed Bronze snapshot. When ODP-60 expires snapshots, it must keep each Bronze telemetry table's snapshot recorded by the last run (`lakehouse_state.telemetry_silver_runs`), or the next run must be a `--full-rebuild`.
- A run recomputes every touched hour from all its Bronze rows: about 13 hours per hourly run when outage uploads arrive 12 h late, and every held hour from the first changed calibration onward after a devices drop with late calibrations.
- A run caches its working rows on the container's disk, not in the driver heap. The largest run measured (15.3 million new rows, 29 hours) drew free disk space down by about 6 GB, shared with Bronze and the tables it wrote. After a longer stop, check free space first, or the run fails with nothing recorded and must be run again.
- The limit of a run over many hours is this disk, not the heap. At scale 0.1 a run took 26 to 34 MB of the container's `/tmp` per event hour, readings and health together: 9.6 GB for 370 hours, 6.0 GB for 175 and 3.4 GB for 100. Free space on the host fell by 12 GB in the 370-hour run. Nine weeks (1,512 hours) in one run would need about 40 to 50 GB of `/tmp` (estimate). Only a `--full-rebuild`, a wide `--hours` or a devices check left open for weeks gets there: the simulator enters a calibration at most about 5 days late, so a weekly devices drop restates about 13 days.
- No compaction or expiry of these tables (ODP-104, ODP-60).
- The advisory lock does not wait: a second run or check while one holds it fails at once with a message naming the lock (a manual `make telemetry-silver` during a DAG run fails one of them; the DAG retries on the next Asset event).
- With no recorded run and an open devices check, a run waits (exit 99, the DAG task shows skipped) until the check passes; it says so in its log line.
- If a run is killed after some commits and a devices write then opens the Type 2 check, the retry keeps the last recorded devices snapshot: hours restated at the newer one sit beside aggregates at the older one until the check passes and a later run reads the change.
- Dedup and the Silver-or-quarantine check work per hour, on the premise that copies of an event share `event_time` (the producer re-sends the same message).
- During a gateway replay that lags by more than 2 hours, an event from a clock 2 hours ahead is no longer ahead of its `gateway_time`, so it passes the window and lands in the wrong hour, alerts included ([ODP-191](https://github.com/FilipeOliveira94/open-data-platform/issues/191)).
- A metric that is missing or does not parse is NULL; `value_count` below `reading_count` in the device-hour table counts them.
- Health and alerts have no aggregates; the gateway topic has no Silver table (R2 reads Bronze).
- An alert keeps `alert_type`, `severity` and `confidence` as sent. A value outside the documented list or range is not quarantined, and one that is missing or does not parse is NULL.
- The first run that reads a stream whole does not count its old events in `after_watermark`: the watermark comes from runs that never read that stream. The three streams share it, so one that lands ahead of another's backlog raises the backlog's count. The count is only reported: it selects no hour and no row.
- Past days are loaded a week at a time, each piece with one run ([telemetry backfill](telemetry-backfill.md)); the clock window compares with their scheduled send time.

## Operations

```bash
make telemetry-silver ARGS=run                       # one run; exit 99 when nothing is new
make telemetry-silver ARGS="run --full-rebuild"
make telemetry-silver ARGS="run --hours 2026-12-21T00:00:00+00:00..2026-12-21T06:00:00+00:00"
make telemetry-silver ARGS=check                     # Trino checks of unchecked runs
make telemetry-silver ARGS=status                    # last runs with their counts
make telemetry-silver-check STEP=run|reference|kill|rebuild|drop|calibration
```

## Live check

2026-12-21 and 2026-12-22, on this worktree's own Compose stack (WSL2, Docker Desktop), with the producer and the stream to Bronze running from 16:15Z, the ops drop of 2026-12-19 landed and the devices Type 2 table built (`make live-bronze live-silver`). Each round ran `make telemetry-silver-check STEP=...`; every run ended with `telemetry_silver check` passing (10 checks, completeness included) and the independent reference (`scripts/odp_99_telemetry_reference.py`) finding 0 differing rows on all six tables.

| Round | What it showed |
| --- | --- |
| First run (`odp99-run-20261221T162827`) | 58 s for 12 hours. Readings: 277,776 new Bronze rows, 277,490 Silver rows, 286 duplicate copies, 197 uncalibrated. Health: 247,211 new, 246,974 rows, 237 duplicates. No quarantine, `after_watermark` 0, watermark 04:27:59Z |
| Kill | The run was killed 26 s in, after the readings commit: no run recorded, Trino read every table (readings 313,262 rows from the killed commit beside the previous aggregates). The retry (`odp99-retry-20261221T163327`, same snapshots) took 42 s |
| Stop and replay | The producer stopped 16:35Z to 16:49Z. The next run (`odp99-run-20261221T165225`) took 50 s for 3 hours: 179,637 new readings, 507 duplicate copies; 159,766 new health rows. Of the readings received after the first run, 44,385 arrived more than 10 minutes after their `event_time`, 144 more than 1 hour after (at most 2 h 38 min); all landed in their own hour, `after_watermark` 0 |
| Rebuild | Stream to Bronze stopped; catch-up run 48 s; the next run found nothing new (exit 99, no Spark, 1 s); `--full-rebuild` took 61 s for 12 hours; the fingerprints (rows and checksum, `_written_run` excluded) of all six tables equal the incremental ones: readings 510,761 rows, health 454,625, device-hour 106,471, zone-hour 61,530 |
| Normal hour | One hour after the rebuild, the run (`odp99-run-20261221T175652`) took 75 s: 557,605 new readings and 495,049 new health rows, 1,056 and 937 duplicate copies, 761 uncalibrated readings. Device-buffered uploads touched 8 hours, which it rewrote whole (1,067,692 readings rows); `after_watermark` 0 |
| Late calibration and backlog (`odp99-run-20261222T114453`) | 2026-12-22, after the ops drop of 2026-12-21 landed and the Type 2 table was rebuilt, with about 15 hours of stream not yet read. The run took 355 s for 29 hours: 8,015,544 new readings and 7,284,118 new health rows. The devices change named 13 held hours (`devices_hours`), one of them with no new data; 277 devices got a new calibration that covers readings from before 18:00Z on 2026-12-21, which Silver already held (counted in Trino by joining Silver readings to the Type 2 versions) |
| Clock skew (`odp99-run-20261222T114453`, `odp99-run-20261222T115948`) | The planted clock-behind windows of 2026-12-22 (03:32 to 04:32Z and 08:43 to 10:43Z) put 30 readings and 45 health rows in quarantine (50 events in the first run, 25 more in the second; a run's `quarantined` count covers every hour it rewrites, so the counts of two runs overlap). Both planted devices were found (`planted_missing` 0) and no other device was quarantined. No clock-ahead window fell in the data; the Spark test covers it |
| Run during a replay (`odp99-run-20261222T115948`) | The previous run read Bronze while the stream was still replaying a 6-hour stop. This run took 214 s for the rest: 1,728,879 new readings and 1,379,779 new health rows, `after_watermark` 5 (1 reading, 4 health rows), each in its own hour |

`after_watermark` is 0 while the stream keeps up. After a long stop, a run can read Bronze mid-replay. Here Bronze already held a gateway time of 11:40Z while events after 08:45Z were still missing, so the watermark was ahead of uploads yet to land and the next run counted 5 of them. The hours are recomputed all the same.

The first attempt at the backlog run ran out of driver heap (2 GB): the job cached the raw payload beside the parsed fields, in memory. It now drops the payload before the dedup and caches on disk.

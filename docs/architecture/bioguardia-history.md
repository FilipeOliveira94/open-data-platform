# BioGuardia Gold history

[ODP-187](https://github.com/FilipeOliveira94/open-data-platform/issues/187), epic [`bioguardia-gold`](../epics/bioguardia-gold.md).

One batch history of BioGuardia, from landing to Gold, at seed 7 and scale 0.1. `governed-metrics-mcp` v0.1 is evaluated on it, and its answers are pinned to these Iceberg snapshots. After the load the history is read-only by rule: no live check, refresh, rebuild or snapshot expiry runs on it.

It exists because the per-issue live checks mix scales in one set of volumes, and the generator maps zones to reserves differently at each scale.

## Start and stop

From any checkout of this repository, the main one included:

```bash
make bioguardia-history STEP=up      # PostgreSQL, MinIO and Trino on the history
make bioguardia-history STEP=status  # range, gaps, published build, disk, step times
make bioguardia-history STEP=verify  # read-only checks, needs STEP=up first
make bioguardia-history STEP=stop
```

Trino answers on `https://localhost:8443` and MinIO on `http://localhost:9000`, as on every stack ([Trino access](trino-access.md), [published dbt artifacts](dbt-artifacts.md)). The history uses the stack's fixed container names and ports, so it cannot run beside another checkout's stack ([ODP-168](https://github.com/FilipeOliveira94/open-data-platform/issues/168)). `STEP=up` removes another checkout's stopped containers (volumes kept) and stops with an error when one is running.

## Where it lives

| Item | Value |
| --- | --- |
| Compose project | `odp-bioguardia-history` |
| Compose files | `docker-compose.yml` and `docker-compose.bioguardia-history.yml` |
| Data | `~/odp-data/bioguardia-history/volumes/<volume>`, on `/home` (ext4) |
| State and logs | `state.json` and `logs/` in the same folder |

- The volumes are named volumes bound to those directories. Docker's data root is on `/`, which is too small, and it does not move. `/mnt/data` is NTFS on a hard disk, so it holds no database.
- Nothing belongs to a worktree. Removing a worktree, a container or even the volume object leaves the directories in place. Deleting `~/odp-data/bioguardia-history` deletes the history.
- `scripts/bioguardia_history.py` sets the project and its settings from `.env.example` and ignores the checkout's `.env`: the credentials in the volumes are the ones the load used.

## Rules

- **No live check writes to it.** `scripts/lib/live_check.sh` stops a check script while this stack runs.
- **No `make live-*`, `dbt-build` or DAG on it.** A build that changes a `bioguardia_*` table without publishing makes the published manifests describe other tables. That happened after the ODP-175 check.
- **Snapshot expiry** (ODP-60) and any reload need a new review in `governed-metrics-mcp` first.
- **One seed and scale.** The loader refuses other settings, and refuses a landing bucket with a manifest of another seed, scale or date. The Compose override pins the export service to the same values.

## Range and gaps

Export dates from 2026-11-01, `bioguardia_ops` and `bioguardia_finance`, planted defects on, schema version 2 from 2026-12-15. The range ends on the last Sunday whose drops are released when the load starts, at the earliest 2026-12-20 (Filipe, 2026-12-22). A Sunday's drops are complete on the Monday at 06:00 BRT. `load` writes the end date to `state.json` before it generates anything, and a resumed load keeps it; `STEP=status` prints it.

No end date is chosen in advance: the history loads as soon as every blocker has merged, and a planted rejection in the latest week is accepted as a gap like any other (Filipe, 2026-12-23).

A planted file defect makes the landing reject the whole drop. The date stays a gap, and nothing fills it. These are all the rejections up to 2027-01-31; the ones after the end date do not apply. The loader refuses an end after 2027-01-31 until the list is extended.

| Source | Export date | Planted defect |
| --- | --- | --- |
| `bioguardia_finance` | 2026-11-02 (Monday) | `fine_payments` truncated |
| `bioguardia_ops` | 2026-11-12 (Thursday) | `deforestation_alerts` truncated |
| `bioguardia_ops` | 2026-11-23 (Monday) | `deforestation_alerts` truncated |
| `bioguardia_ops` | 2026-11-25 (Wednesday) | `incidents` truncated |
| `bioguardia_ops` | 2026-12-20 (Sunday) | `deleted_records` truncated, `deforestation_alerts` missing |
| `bioguardia_ops` | 2026-12-22 (Tuesday) | `planting_lots` truncated |
| `bioguardia_ops` | 2027-01-09 (Saturday) | `staff` truncated |
| `bioguardia_finance` | 2027-01-11 (Monday) | `fine_payments` missing |
| `bioguardia_ops` | 2027-01-15 (Friday) | `reserves` missing |
| `bioguardia_ops` | 2027-01-19 (Tuesday) | `fire_hotspots` missing |

What each end date gives a comparison of the latest week with the one before:

| End (Sunday) | Load can start from (Monday, 06:00 BRT) | Gaps in the latest week | Gaps in the week before |
| --- | --- | --- | --- |
| 2026-12-20 | 2026-12-21 | ops 12-20 | none |
| 2026-12-27 | 2026-12-28 | ops 12-22 | ops 12-20 |
| 2027-01-03 | 2027-01-04 | none | ops 12-22 |
| 2027-01-10 | 2027-01-11 | ops 01-09 | none |
| 2027-01-17 | 2027-01-18 | finance 01-11, ops 01-15 | ops 01-09 |
| 2027-01-24 | 2027-01-25 | ops 01-19 | finance 01-11, ops 01-15 |
| 2027-01-31 | 2027-02-01 | none | ops 01-19 |

- No end date up to 2027-01-31 gives two gap-free weeks at the end of the range.
- `mart_bioguardia_export_days` ends at each source's last landed date. With the end on 2026-12-20 it does not show that ops gap; with any later end in the table it shows every gap.
- Ops 2026-12-15 has a version 2. Both versions land, and version 2 supersedes version 1.

A unit test derives this list from the generator (`tests/unit/infrastructure/test_bioguardia_history.py`).

## How it is loaded

`make bioguardia-history STEP=load`, once, on empty volumes:

1. Fix the end date, then generate the drops into `odp-landing` (101 for an end on 2026-12-20, 14 more per extra week) and the planted lists into `odp-evaluation`.
2. For each chunk that ends on a Sunday (seven for 2026-12-20, one more per extra week): land its drops, then run the `live-refresh` steps (`bronze` to `dbt-build`) under the run label `bioguardia-history-<last date>`.
3. In the last chunk only, just before its `dbt-build`: the telemetry backfill (below).
4. Run `verify`. When it passes, seal the history: `load` then refuses to run.

The last chunk's `dbt-build` is the published build, for the batch and the telemetry marts. Nothing builds after it; `verify` runs dbt tests only, and fails when any `bioguardia_*` table has a commit later than `latest/run.json`.

The load runs on native Linux only (Filipe, 2026-12-23). It refuses a data folder on the disk of `/`, which WSL's is, and a checkout that lacks what a blocker adds: ODP-142, ODP-199, ODP-203, ODP-204 or ODP-102.

### Telemetry

The telemetry marts hold data for the history's range (Filipe, 2026-12-23), from ODP-199's backfill:

```bash
scripts/telemetry_backfill.sh 2026-10-31 <Monday after the end> bioguardia-history-telemetry
```

- **Range.** One UTC day more on each side, because reconciliation R2 compares a day only when the stream started before it and reached 15:00 UTC of the next one. The telemetry tables therefore also hold 31 October and the Monday, which have no daily export; R2 does not compare those two.
- **Wait.** The Monday has to be over in UTC, 21:00 in Brasília. A load that gets there earlier waits.
- **Kafka.** The backfill's messages carry past timestamps, so any other command that starts Kafka's services deletes the ones Bronze has not read yet. The loader starts none between a failed backfill and its next call. Do not start any by hand either: run `STEP=load` again.
- **Memory.** When telemetry Silver runs out of memory, resume with `ODP_SPARK_DRIVER_MEMORY=4g make bioguardia-history STEP=load`.

### What `verify` checks

| Check | Fails when |
| --- | --- |
| One seed and scale | A landing manifest names another one, or one is missing |
| Landed drops, and R1's executions | Raw or Gold differs from the plan and its gaps |
| Several reserves and states | Activity covers one only |
| R1 control and lineage | A total or a row is unexplained |
| Record of loaded days | `mart_bioguardia_export_days` differs from the planned dates and gaps |
| Telemetry of every UTC day | Silver readings or health lack one of the 24 hours of a day, or Silver alerts lack a day |
| R2 | A day of the range is not `compared`, except a rejected ops day (`no_counters`), or a finding has a reason nobody planted. `gateway_skipped` counts as one: the backfill has no gateway stop |
| Every model is built | A `bioguardia_*` model of the checkout has no table. `dbt-build` selects what is downstream of a pending Silver table, so it skips a model whose Silver input never ran without an error |
| Every mart has rows | A `mart_*` table is empty |
| Every telemetry mart holds every day | A mart of ODP-204 or ODP-102 lacks a day of the range, up to the last landed ops drop. The loader's `MART_DAYS` names each one's day column, or says that it has one row per event; `load` refuses a mart that is not there |
| Published build | It is not the last chunk's, or a table changed after it |
| Read access | `governed-metrics-mcp` cannot read a table |
| dbt | A reconciliation, unit or control test fails |
| Planted compare (ODP-101) | R1 or R3 findings differ from the planted lists |
| Telemetry compare (ODP-199) | Events, copies or wrong clocks differ from the simulator's, per device and day |

Run it from the commit that loaded the history: a later checkout may hold newer models.

### Pipeline design checklist

| Question | Answer |
| --- | --- |
| Change type | Per contract, unchanged: this load calls the existing steps. Telemetry is append-only by `event_id` |
| Window and missed windows | Fixed dates from the generator's plan. A date that does not land is a planned gap or stops the load. Late telemetry of a day comes with the next day, which is why the backfill has one more |
| Re-run | A stopped load resumes at its step. A drop already in raw is skipped, the refresh steps skip what is not pending, and the backfill sends only what is missing. A sealed history refuses a load. A full rebuild is a new load in a new folder |
| Deletes | Batch deletes arrive in `deleted_records` and are applied by Silver as on any stack. The rejected drops' tombstones never land. Telemetry has none |
| What a run reads | One chunk's drops, plus what each step reads on any stack; change tables are read whole. The last `dbt-build` reads all the telemetry at once |
| Reader view | None during the load; readers start after the seal |
| Ownership and concurrency | This project's own volumes, one load at a time, in the one lane that runs a stack (ODP-168). Within a chunk, four processes land different dates |
| Trigger | By hand. It starts nothing downstream |
| Failure | The step stops the load and names its log; tables keep their last commit. The history stays unsealed until `verify` passes. An unplanned rejection stops the load, and so does a planned gap that lands |
| Evidence | `verify` on the loaded history. Its gaps, a resumed load and each failure of `verify` are unit tests; re-runs and kills of each step were tested live by the issue that built it |

Disk: a new load needs 55 GB free on `/home` and 10 GB on `/`; the backfill needs 35 GB on `/home` when it first starts, and 15 GB when it resumes. A 7-day piece takes 9.8 GB while it runs and keeps 2.2 GB ([ODP-199](telemetry-backfill.md#live-check)). Spark's shuffle files go to the work volume, not to `/`. Before generating anything, `load` starts Kafka once and writes to the producer's state volume, so that a volume a container cannot write shows up in the first minutes.

### A failed history

Rename it, never delete it (Filipe, 2026-12-23), and file an issue for the bug. The containers have to go first, because they hold the old folder; this removes no volume and no data:

```bash
ids=$(docker ps -aq --filter label=com.docker.compose.project=odp-bioguardia-history)
docker stop $ids && docker rm $ids
mv ~/odp-data/bioguardia-history ~/odp-data/bioguardia-history-failed-<date>
```

The loader does not write the coverage ledger (ADR-0025): `state.json` and the list of gaps in this file are the record.

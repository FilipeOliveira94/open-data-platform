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

Filipe accepted 2027-01-03 as the end date (2026-12-22). The load must start from 2027-01-04 06:00 BRT and before 2027-01-11 06:00 BRT: outside that window the loader takes another Sunday, and it does not check for this one. If the blockers have not all merged by then, do not load; ask Filipe for a new end date.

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
3. Run `verify`. When it passes, seal the history: `load` then refuses to run.

The last chunk's `dbt-build` is the published build. Nothing builds after it; `verify` runs dbt tests only, and fails when any `bioguardia_*` table has a commit later than `latest/run.json`.

The load waits for four issues (Filipe, 2026-12-22): ODP-158 and a new issue that flags out-of-range values (being filed from ODP-158's thread), so that bad values are flagged before the history loads, and ODP-142 and ODP-102, so that the published manifest holds the telemetry models too. `dbt-build` selects only the models downstream of a pending Silver table, so a telemetry model whose Silver input never ran would be skipped without an error. `verify` compares the checkout's `bioguardia_*` models with the tables in Gold and fails, naming the ones that were not built. Run it from the commit that loaded the history: a later checkout may hold newer models.

Two things must be settled before the load, once ODP-142 and ODP-102 have merged:

- Whether the telemetry marts hold data for this range (Filipe decides). The producer emits live events and replays at most its 12-hour device buffer, so it cannot generate November.
- How the telemetry models get built. The load has no telemetry Silver step yet, so a model that reads only telemetry Silver would stay unbuilt and `verify` would fail after the whole load. The loader does not check that the four issues have merged.

| Pipeline question | Answer |
| --- | --- |
| Re-run | A stopped load resumes in its chunk. A drop already in raw is skipped, and the refresh steps skip what is not pending |
| Failure | The step's error and its log name the chunk. The history stays unsealed until `verify` passes |
| Unplanned rejection | The load stops. A planned gap that lands stops it too |
| Reader view | None during the load; readers start after the seal |
| Disk | The load needs 30 GB free on `/home` and 3 GB on `/`. Spark's shuffle files go to the work volume, not to `/` |

The loader does not write the coverage ledger (ADR-0025): `state.json` and the table above are the record.

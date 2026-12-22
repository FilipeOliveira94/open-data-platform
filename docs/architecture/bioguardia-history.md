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

Export dates 2026-11-01 to 2026-12-20, `bioguardia_ops` and `bioguardia_finance`, planted defects on, schema version 2 from 2026-12-15. A planted file defect makes the landing reject the whole drop. The date stays a gap, and nothing fills it.

| Source | Export date | Planted defect |
| --- | --- | --- |
| `bioguardia_finance` | 2026-11-02 (Monday) | `fine_payments` truncated |
| `bioguardia_ops` | 2026-11-12 (Thursday) | `deforestation_alerts` truncated |
| `bioguardia_ops` | 2026-11-23 (Monday) | `deforestation_alerts` truncated |
| `bioguardia_ops` | 2026-11-25 (Wednesday) | `incidents` truncated |
| `bioguardia_ops` | 2026-12-20 (Sunday) | `deleted_records` truncated, `deforestation_alerts` missing |

- The week of 14 to 20 December has no ops data for its Sunday: six days against seven in the week of 7 to 13 December.
- `mart_bioguardia_export_days` ends at each source's last landed date, so it shows the other four gaps but not ops 2026-12-20.
- Ops 2026-12-15 has a version 2. Both versions land, and version 2 supersedes version 1.

A unit test derives this list from the generator (`tests/unit/infrastructure/test_bioguardia_history.py`).

## How it is loaded

`make bioguardia-history STEP=load`, once, on empty volumes:

1. Generate the 101 drops into `odp-landing`, and the planted lists into `odp-evaluation`.
2. For each of seven chunks that end on a Sunday: land its drops, then run the `live-refresh` steps (`bronze` to `dbt-build`) under the run label `bioguardia-history-<last date>`.
3. Run `verify`. When it passes, seal the history: `load` then refuses to run.

The last chunk's `dbt-build` is the published build. Nothing builds after it; `verify` runs dbt tests only, and fails when any `bioguardia_*` table has a commit later than `latest/run.json`.

| Pipeline question | Answer |
| --- | --- |
| Re-run | A stopped load resumes in its chunk. A drop already in raw is skipped, and the refresh steps skip what is not pending |
| Failure | The step's error and its log name the chunk. The history stays unsealed until `verify` passes |
| Unplanned rejection | The load stops. A planned gap that lands stops it too |
| Reader view | None during the load; readers start after the seal |
| Disk | The load needs 30 GB free on `/home` and 3 GB on `/`. Spark's shuffle files go to the work volume, not to `/` |

The loader does not write the coverage ledger (ADR-0025): `state.json` and the table above are the record.

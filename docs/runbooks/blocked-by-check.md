# Blocked by an open check

Id: `blocked-by-check`

Error types: `blocked_by_check`, `check_failed`, `volume_drop`

After each write of Bronze and Silver, a check compares the table with what was read. Until it passes, the check is **open**, and no later layer is built on that table. This is the protection working: the failure to solve is the one that opened the check, not the block.

## Symptoms

| `error_type` | Step | Meaning |
| --- | --- | --- |
| `check_failed` | `bronze-checks`, `silver-checks` and others | A check found a difference. The log above the line has the statement, `expected` and `got` |
| `blocked_by_check` | `silver`, `silver-scd2`, `stage-quarantine`, `dbt-build` | The step did not start. The message names each open check: `gold blocked: check not passed for silver <source>.<dataset> (failed)` |
| `volume_drop` | `silver`, `silver-scd2` | A delivery has far fewer rows than the one before. Silver was not changed |

- `watershed_gold_hourly` is skipped with `check not passed for …`.
- Gold stays as it was, for every source, while one check is open.

## Confirm

1. List the open checks. `failed`: it ran and found a difference. `pending`: the table was written and the check has not run yet:

   ```bash
   docker compose exec -T postgres sh -c 'psql -U "$POSTGRES_USER" -d iceberg' <<'SQL'
   SELECT layer, source_id, dataset, status, expected_rows, marked_by_run, checked_by_run, checked_at
   FROM lakehouse_state.layer_checks WHERE status <> 'passed' ORDER BY layer, source_id, dataset;
   SQL
   ```

2. Find the failure that came first. The later ones are only its result:

   ```bash
   docker compose exec -T postgres sh -c 'psql -U "$POSTGRES_USER" -d iceberg' <<'SQL'
   SELECT started_at, run_label, step, error_type, error_message FROM lakehouse_state.step_runs
   WHERE status = 'failed' AND started_at > now() - interval '7 days' ORDER BY started_at LIMIT 20;
   SQL
   ```

3. For `volume_drop`, set `SOURCE` and `DATASET` (from `silver-scd2` the line has only the source, and the log above it names the dataset) and compare the size of the last deliveries:

   ```bash
   docker compose exec -T postgres sh -c 'psql -U "$POSTGRES_USER" -d iceberg' <<SQL
   SELECT run_label, objects_promoted, rows_appended, table_rows, recorded_at
   FROM lakehouse_state.bronze_refreshes
   WHERE source_id = '$SOURCE' AND dataset = '$DATASET' ORDER BY recorded_at DESC LIMIT 10;
   SQL
   ```

## Next step

| What you found | Do |
| --- | --- |
| The check failed because a service was down (`trino_unavailable` and similar in the first failure) | Solve that with [service-unavailable](service-unavailable.md), then run the checks again as below |
| `pending`, and the run that wrote the table was stopped | Run the checks again as below |
| `failed` with different counts | Stop here. The table does not hold what was read. Take the statement, `expected` and `got` to the owner of the platform |
| `volume_drop`, and the delivery is short by mistake | Ask the owner of the source for a complete one: [source-file-rejected](source-file-rejected.md) |
| `volume_drop`, and the owner of the source confirms the smaller number | Accept it for one run as below |

Run the checks again. A refresh first checks everything that is open, then goes on:

```bash
docker compose --profile orchestration exec -T airflow-scheduler airflow dags trigger transform_lakehouse
```

Accept a real drop in volume, for one dataset and one run, while `transform_lakehouse` does not run. This is a whole refresh. (stack names)

```bash
make live-refresh REFRESH_FLAGS="--allow-volume-drop $SOURCE.$DATASET"
```

## Do not

- Do not update `lakehouse_state.layer_checks` to `passed`, and do not delete its rows. Gold would be built on data that failed.
- Do not edit `lakehouse_state.bronze_promotions` so that the counts agree.
- Do not use `--allow-volume-drop` before the owner of the source has confirmed the number. For a snapshot, Silver then deletes every key that is not in the delivery.
- Do not delete the Bronze partition or the raw objects to load them again.

## Verify the fix

- The first command returns no row.
- `dbt_build` of the same run succeeded.

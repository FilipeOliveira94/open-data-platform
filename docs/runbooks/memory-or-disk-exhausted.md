# Memory or disk exhausted

Id: `memory-or-disk-exhausted`

Error types: `spark_out_of_memory`, `spark_disk_full`, `trino_resources`

Spark runs inside the container that starts it: `airflow-scheduler` for the DAGs, and a container of its own for `make`. Its driver has `ODP_SPARK_DRIVER_MEMORY` (2 GB unless set). All volumes share the disk of the machine.

## Symptoms

| Line | What ran out |
| --- | --- |
| `spark_out_of_memory` | The memory of the Spark driver |
| `spark_error` with `killed by signal 9` | Often the memory of the machine: the system killed Spark |
| `spark_disk_full` | The disk Spark writes its temporary files to |
| `trino_resources` | The memory of Trino, or no node could take the query |
| `postgres_error` with SQLSTATE `53100` | The disk, seen by PostgreSQL |
| `s3_error` | Can be the disk, seen by MinIO |

- A service ended with status 137 (killed), or several fail to write at once.
- `telemetry-bronze` keeps no more lines in its log when less than 1 GB is free.

## Confirm

1. Free disk, as the steps see it, and the biggest work folders:

   ```bash
   docker compose --profile lakehouse run --rm -T --no-deps spark \
     sh -c 'df -h /opt/odp/work /tmp; du -sm /opt/odp/work/* 2>/dev/null | sort -rn | head -n 10'
   ```

2. What Docker uses in total:

   ```bash
   docker system df
   ```

3. Memory in use now, and whether a container was killed for memory:

   ```bash
   docker stats --no-stream --format 'table {{.Name}}\t{{.MemUsage}}\t{{.MemPerc}}'
   docker compose --profile lakehouse --profile orchestration --profile streaming --profile telemetry ps --all --quiet \
     | xargs docker inspect --format '{{.Name}} killed for memory: {{.State.OOMKilled}}, last exit status: {{.State.ExitCode}}'
   ```

4. The tables that take the most space in MinIO:

   ```bash
   docker compose exec -T postgres sh -c 'psql -U "$POSTGRES_USER" -d iceberg' <<'SQL'
   SELECT namespace, table_name, stored_bytes / 1048576 AS stored_mb, live_bytes / 1048576 AS live_mb, snapshots
   FROM lakehouse_state.storage_bytes
   WHERE run_label = (SELECT run_label FROM lakehouse_state.storage_bytes ORDER BY recorded_at DESC LIMIT 1)
   ORDER BY stored_bytes DESC LIMIT 15;
   SQL
   ```

## Next step

**Disk**

1. Free space outside the platform first, such as downloads and old images of other projects.
2. Delete the work folders of old runs. They are scratch. The step keeps the last `ODP_WORK_RETENTION_DAYS` (7) days. (stack names)

   ```bash
   make live-prune-work
   ```

3. If the tables themselves fill the disk, stop and take the list from step 4 of `Confirm` to the owner of the platform. Old snapshots are not deleted automatically, and there is no safe command for it here.

**Memory**

1. Look for a second heavy job at the same time, such as a `make live-*` target beside a DAG, or another project. Let one finish.
2. If the driver alone needs more and the machine has it, raise `ODP_SPARK_DRIVER_MEMORY` in `.env`. Wait until no task runs, then give the new value to Airflow:

   ```bash
   docker compose --profile orchestration up -d --wait airflow-apiserver airflow-scheduler airflow-dag-processor
   ```

**Then** start a run. It does what is still pending:

```bash
docker compose --profile orchestration exec -T airflow-scheduler airflow dags trigger transform_lakehouse
```

## Do not

- Do not delete volumes, or run `docker volume prune` or `docker system prune --volumes`.
- Do not delete objects in the raw or warehouse bucket to make room. The catalog still points to them, and Bronze cannot be built again without raw.
- Do not delete `/opt/odp/checkpoints`. The stream would lose its place.
- Do not delete the work folder of a run that has not ended.

## Verify the fix

- The first command shows free space. Keep at least 20 GB before a large refresh.
- The step that failed succeeds in the new run, and `killed for memory` is `false` for every container.

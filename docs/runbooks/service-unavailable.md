# Service unavailable

Id: `service-unavailable`

Error types: `postgres_unavailable`, `s3_unavailable`, `spark_catalog`, `spark_storage`, `trino_unavailable`, `trino_external`, `trino_timeout`, `kafka_unavailable`

A step needs PostgreSQL (the Iceberg catalog and the state of the runs) and MinIO (the data). Checks and dbt also need Trino, and the telemetry stream needs Kafka.

## Symptoms

| `error_type` | What did not answer |
| --- | --- |
| `postgres_unavailable`, `spark_catalog` | PostgreSQL |
| `s3_unavailable`, `spark_storage` | MinIO |
| `trino_unavailable` | Trino, or it is starting or stopping |
| `trino_external` | Trino answered. PostgreSQL or MinIO behind it did not. When both are up, Trino may hold an old password: [credential-rejected](credential-rejected.md) |
| `trino_timeout` | Trino answered, and the query took longer than `ODP_TRINO_QUERY_TIMEOUT` (600 seconds) |
| `kafka_unavailable` | Kafka. The service `telemetry-bronze` then restarts and writes one line per start |

- Several steps or DAGs fail within a few minutes of each other.
- With PostgreSQL down, `lakehouse_state.step_runs` has no row for the failure. The log of the task has the line.
- `spark_storage` with `InvalidAccessKeyId` or `SignatureDoesNotMatch` is a login: [credential-rejected](credential-rejected.md).

## Confirm

1. The state of every service. `Exited`, `Restarting` or `unhealthy` is the answer:

   ```bash
   docker compose --profile lakehouse --profile orchestration --profile streaming --profile telemetry \
     ps --all --format 'table {{.Service}}\t{{.Status}}'
   ```

2. Ask each one from inside the network, with the logins the steps use. It prints `ok` or an `error_type`:

   ```bash
   docker compose --profile lakehouse run --rm -T --no-deps spark python - <<'PY'
   import os
   import psycopg
   from open_data_platform.lakehouse.medallion_build import trino_scalar
   from open_data_platform.object_storage import client_from_env
   from open_data_platform.step_failure import describe

   def postgres():
       psycopg.connect(host=os.environ["POSTGRES_HOST"], port=os.environ["POSTGRES_PORT"], connect_timeout=5,
                       user=os.environ["POSTGRES_USER"], password=os.environ["POSTGRES_PASSWORD"],
                       dbname=os.environ["ICEBERG_CATALOG_DB"]).close()
   def minio():
       client_from_env(os.environ).list_objects_v2(Bucket=os.environ["ODP_RAW_BUCKET"], MaxKeys=1)
   def trino():
       trino_scalar("SELECT 1", os.environ)

   for service in (postgres, minio, trino):
       try:
           service()
           print(service.__name__, "ok")
       except Exception as exc:
           print(service.__name__, describe(exc, os.environ).error_type)
   PY
   ```

3. For `trino_timeout`, see how busy Trino is:

   ```bash
   docker compose --profile lakehouse exec -T trino odp-trino --output-format TSV_HEADER \
     --execute "SELECT state, count(*) AS queries, min(created) AS oldest FROM system.runtime.queries GROUP BY state"
   ```

## Next step

1. When a service ended with status 137 or a disk is full, go to [memory-or-disk-exhausted](memory-or-disk-exhausted.md) first. It would stop again.
2. Start what is down. PostgreSQL and MinIO come first, because the others need them:

   ```bash
   docker compose up -d --wait postgres minio
   docker compose --profile lakehouse up -d --wait trino
   ```

   Only when the telemetry stream is in use:

   ```bash
   docker compose --profile streaming up -d --wait kafka
   ```

   When Docker says that a container name is already in use, another stack on this machine has it. Ask before you stop or remove it.
3. A failed write step is tried again twice, 2 minutes apart, so a short stop heals by itself. The check steps are not tried again. If the run has ended as failed, start a new one. It does what is still pending:

   ```bash
   docker compose --profile orchestration exec -T airflow-scheduler airflow dags trigger transform_lakehouse
   ```

4. `trino_timeout` with a healthy Trino: wait until the other queries end, then start the run. If the same step runs out of time again, take it to the owner of the platform with the query from the log.

`telemetry-bronze` needs nothing: Docker starts it again, and it goes on from its checkpoint. If it was down for long, read [stream-stopped-or-behind](stream-stopped-or-behind.md).

## Do not

- Do not run `docker compose down -v`, `docker volume rm` or `docker volume prune`. The volumes are the lakehouse, the catalog and the logs.
- Do not start with a new, empty volume to get a service up. Without its catalog, the data in MinIO cannot be read.
- Do not run `docker compose --profile orchestration stop` without service names. It also stops PostgreSQL and MinIO.

## Verify the fix

- The second command prints `ok` for each service.
- The new run of `transform_lakehouse` succeeds. Skipped tasks are fine: they had nothing to do.

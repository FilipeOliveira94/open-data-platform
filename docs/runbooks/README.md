# Runbooks for pipeline failures

One runbook for each kind of failure, from the diagnosis to the next step. Each has the same five headings: `Symptoms`, `Confirm`, `Next step`, `Do not`, `Verify the fix`. The ids, file names and headings do not change, so a link to one stays valid.

## Runbooks

| Id | Runbook | Failure | `error_type` |
| --- | --- | --- | --- |
| `source-file-rejected` | [source-file-rejected.md](source-file-rejected.md) | A file of a drop is missing, damaged or not what the manifest says | `input_rejected` |
| `drop-not-delivered` | [drop-not-delivered.md](drop-not-delivered.md) | The drop of a day did not arrive in time | `drop_overdue` |
| `contract-mismatch` | [contract-mismatch.md](contract-mismatch.md) | Tables or columns differ from the contract, or do not exist | `input_rejected`, `spark_missing_object` |
| `invalid-records` | [invalid-records.md](invalid-records.md) | Records break the rules of their contract | `input_rejected`, `spark_bad_value` |
| `service-unavailable` | [service-unavailable.md](service-unavailable.md) | PostgreSQL, MinIO, Trino or Kafka does not answer, or not in time | `postgres_unavailable`, `s3_unavailable`, `spark_catalog`, `spark_storage`, `trino_unavailable`, `trino_external`, `trino_timeout`, `kafka_unavailable` |
| `memory-or-disk-exhausted` | [memory-or-disk-exhausted.md](memory-or-disk-exhausted.md) | Spark or Trino ran out of memory, or a disk is full | `spark_out_of_memory`, `spark_disk_full`, `trino_resources` |
| `credential-rejected` | [credential-rejected.md](credential-rejected.md) | A service refused a login | `postgres_login`, `s3_access_denied`, `spark_storage`, `trino_login` |
| `dbt-model-or-test-failed` | [dbt-model-or-test-failed.md](dbt-model-or-test-failed.md) | A Gold model or a dbt test failed | `dbt_compile`, `dbt_test_failed`, `dbt_error`, `trino_user_error` |
| `blocked-by-check` | [blocked-by-check.md](blocked-by-check.md) | A check found a difference, and later steps wait for it | `blocked_by_check`, `check_failed`, `volume_drop` |
| `stream-stopped-or-behind` | [stream-stopped-or-behind.md](stream-stopped-or-behind.md) | The telemetry stream stopped, or Kafka deleted what it had not read | `stream_stale`, `kafka_data_loss`, `kafka_error` |

When a type is in more than one row, the `message` of the failure line decides. Each runbook quotes its messages under `Symptoms`.

## Types without a runbook

These name no single cause. Read the `message`, then the log above the line.

| `error_type` | Why it has none | Where to look first |
| --- | --- | --- |
| `spark_error` | Any Spark failure that is on no list | `killed by signal 9`: [memory-or-disk-exhausted](memory-or-disk-exhausted.md) |
| `s3_error` | Any other S3 failure, a full MinIO disk included | [memory-or-disk-exhausted](memory-or-disk-exhausted.md) |
| `s3_not_found` | A bucket or key that should exist does not: a wrong bucket name, or another stack's volumes | The bucket names in the environment, and the Compose project that runs |
| `postgres_error` | Any other PostgreSQL failure; the message has the SQLSTATE | SQLSTATE `53100` is a full disk: [memory-or-disk-exhausted](memory-or-disk-exhausted.md) |
| `trino_internal` | A fault inside Trino | The query in the log above the line. If it comes back, [service-unavailable](service-unavailable.md) |
| `configuration` | A setting is missing or wrong; the message names it | The setting. When the message names a contract: [contract-mismatch](contract-mismatch.md) |
| `terminated` | Somebody or a time limit stopped the step | The lines below it: `Process timed out` or `stopped by Airflow` |
| `unexpected` | An error the platform does not know; the message has its class and place in the code | The code at that place |

## Find the failure

Every failed step ends its log with one line, `event=step_failed run_id=… step=… error_type=… message=…`. For the steps of `transform_lakehouse` and of the `make live-*` targets, PostgreSQL has the same type and message:

```bash
docker compose exec -T postgres sh -c 'psql -U "$POSTGRES_USER" -d iceberg' <<'SQL'
SELECT started_at, run_label, step, error_type, error_message
FROM lakehouse_state.step_runs WHERE status = 'failed'
ORDER BY started_at DESC LIMIT 10;
SQL
```

For any task of Airflow, with `RUN_ID` set, from its log in MinIO:

```bash
docker compose exec -T minio sh -c 'MC_HOST_odp="http://$MINIO_ROOT_USER:$MINIO_ROOT_PASSWORD@localhost:9000" \
  mc find odp/odp-airflow-logs/task-logs --path "*run_id=$1/*" --exec "mc cat {}"' sh "$RUN_ID" \
  | grep -oE 'event=step_failed .*message=[^"]*"[^"]*'
```

A task is tried up to three times. Look at the last try, and at whether a later run has already succeeded.

## Names in the commands

Run the commands from the repository root. They use these variables; set the ones a runbook asks for:

| Variable | Value | Where it is |
| --- | --- | --- |
| `RUN_ID` | The run | `run_id` of the failure line |
| `SOURCE` | The source, such as `bioguardia_ops` | `source_id` |
| `DATASET` | The dataset | `dataset` |
| `EXPORT_DATE` | The day of the drop, `YYYY-MM-DD` | The `message`, after the source. The date in the `run_id` of a landing is one day later |

```bash
export RUN_ID='…' SOURCE='…' DATASET='…' EXPORT_DATE='…'
```

The commands use the default names of the buckets and of the catalog database (`iceberg`).

## Before you run a command

- `Confirm` commands only read data. The two that are `make` targets, `coverage-report` and `dbt-parse`, also start the services they need. They all print names, states and counts, never a secret or the value of a record. Keep it so when you change a query: do not select `business_key`, `detail` or a column of a source table. The full log of a step can quote a value.
- **`make` targets and other stacks.** A target marked "(stack names)" first removes the **stopped** containers of any other Compose project that has the names `odp-postgres`, `odp-minio`, `odp-kafka` or `odp-debezium`. Volumes stay. When one of them runs, the target stops and names its project: ask before you stop that stack.
- Do not run a `make live-*` target while `transform_lakehouse` runs. Both write the same tables.

## Not covered

- The CDC consumer (`make cdc-stream`) writes no failure line and is started by hand.
- The other ingestion DAGs have only a line with an exit status, `error_type=unexpected`. Their log has the cause.

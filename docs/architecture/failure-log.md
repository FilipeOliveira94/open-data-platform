# Failure line of a step

[ODP-54](https://github.com/FilipeOliveira94/open-data-platform/issues/54) and [ODP-219](https://github.com/FilipeOliveira94/open-data-platform/issues/219), epic [`observability`](../epics/observability.md). Code: `src/open_data_platform/step_failure.py`, `src/open_data_platform/lakehouse/child_failure.py` and, for a step that dies without its line, `airflow/dags/step_line.py`.

A failed `medallion_build`, BioGuardia landing or hourly telemetry step, and a failed `telemetry-bronze` service, ends with one line that says what failed, where and why:

```text
event=step_failed run_id="scheduled__2026-12-26T03:00:00+00:00" step=silver layer=silver source_id=bioguardia_ops dataset=incidents error_type=spark_bad_value message="spark run_silver.sh failed for bioguardia_ops__incidents.sql with status 1: Spark CAST_INVALID_INPUT"
```

It is the last line the step's process writes, on stderr. Airflow stores it in the `event` field of a JSON record and adds lines of its own after it. The full output of Spark and dbt stays above it, as before.

## Who writes it

| Process | `step` | `run_id` |
| --- | --- | --- |
| `medallion_build` | Its step, such as `silver` | The `--run-label`: the Airflow run id, or `make-<UTC time>` |
| BioGuardia landing | `wait-for-drop` (the sensor), `land-drop` | The Airflow run id, or `make-<UTC time>` |
| Hourly telemetry | `landing-report`, `telemetry-silver`, `telemetry-silver-checks` | The Airflow run id, or `make-<UTC time>` |
| `telemetry-bronze` service | `telemetry-bronze` | The time the service started, `2026-12-27T12:00:00Z` |
| The Airflow wrapper, for any step that ended without its line | The `medallion_build` step, else the task id with `-` for `_` | The Airflow run id |

- **The wrapper's line.** The wrapper names a file in `ODP_FAILURE_LINE_FILE`, and the step creates it after its line. When a failed step left no file (SIGKILL, a failed import), the wrapper writes the line in the task log: `unexpected` with the signal or exit status, or `terminated` when the step was stopped.
- **The service.** `telemetry_bronze_service.py` starts the Spark job and writes the line when the job fails or is killed. Docker restarts the service, so a cause that stays gives one line per start. `docker stop` writes none. The service's log, this line included, is [kept in MinIO](service-log.md) (ODP-220).
- **A rejected correction is not a failure.** A landing that succeeds and rejects a new version of an earlier day writes no line. The reason is in its log as `<source> <date> v2: <what is wrong>`, and nowhere else. The [lineage events](lineage.md) name the rejected file, without the reason.
- **Limit.** The other ingestion DAGs (Olist, DummyJSON, IBGE, storefront, `olist_synth_cdc`) have only the wrapper's line, which gives the exit status and no cause. The CDC consumer has none.

## Fields

`key=value`, in this order. A value with other characters than letters, digits, `.`, `_` and `-` is a JSON string. A field that does not apply is left out.

| Field | Meaning |
| --- | --- |
| `event` | Always `step_failed` |
| `run_id` | The run, unchanged ("Who writes it" above) |
| `step` | The step ("Who writes it" above) |
| `layer` | `bronze`, `silver` or `gold`. Not set for `ensure-catalog`, `prune-work`, `storage` and in the wrapper's line |
| `source_id` | The source. For dbt, the schema of the model, as in `dataset_runs` |
| `dataset` | The dataset. For dbt, the first model that failed or that the failed test belongs to; when Trino was lost, the first one that lost it. When several datasets fail in one check step, the first one; the message names the others. `bronze` and `silver` name the table in work, also when a delivery cannot be prepared or a written table cannot be registered. `silver-scd2` writes five tables in one job and names only the source |
| `error_type` | One of the values below |
| `message` | One line, never empty, at most 500 characters |

For `medallion_build`, `lakehouse_state.step_runs` stores the same `error_type` and `message` (`error_message`). Rows written before ODP-54 hold the class of the exception.

## Finding the run

`run_id` is the run of the step. An `execution_id` in landing and Bronze names one delivery of data: by default it is built from the run id of the landing, and a later run can read it. The line does not hold it.

Airflow run ids repeat between DAGs: the ops and finance landings of a day have the same one. The key of a failure is the DAG (in the path of the task log), `run_id`, `step` and `source_id`. The [lineage events](lineage.md) of a step have the same four values, and name the files and tables it read and wrote.

The run id has two spellings:

| Spelling | Where |
| --- | --- |
| Unchanged, `scheduled__2026-12-26T03:00:00+00:00` | This line, the Airflow run, `run_label` of `step_runs`, `dataset_runs` and `table_io` in `lakehouse_state`, `run_label` in the published [`run.json`](dbt-artifacts.md) |
| Safe, `scheduled__2026-12-26T03_00_00_00_00` | The work folder, S3 prefixes, the promotion registry (`bronze_promotions`, `layer_checks` and others), `storage_bytes`, the audit tables in Iceberg |

The safe spelling replaces each character outside `A-Z a-z 0-9 . _ -` with `_`, then drops `.` and `_` at both ends. Rows and files written before ODP-54 have the safe spelling everywhere and are not rewritten.

## Error types

The type names the underlying error, not the wrapper that caught it. A test compares this list with the code. What to do about each one is in the [runbooks](../runbooks/README.md) (ODP-217).

| Value | Meaning |
| --- | --- |
| `spark_out_of_memory` | Spark ran out of memory |
| `spark_disk_full` | No space left on the disk Spark writes to |
| `spark_bad_value` | A value could not be converted or computed |
| `spark_missing_object` | A table, schema, column or file does not exist |
| `spark_storage` | Spark could not use S3 |
| `spark_catalog` | Spark could not use the Iceberg catalog in PostgreSQL |
| `spark_error` | Any other Spark failure, a kill by signal included |
| `trino_unavailable` | Trino does not answer, or it is starting or stopping. A dbt step has this type as soon as one of its nodes failed so, and names that node, whatever else failed |
| `trino_login` | Trino refused the login |
| `trino_timeout` | The query ran out of time |
| `trino_user_error` | Trino's `USER_ERROR`: a wrong value, table or statement |
| `trino_resources` | Trino's `INSUFFICIENT_RESOURCES` |
| `trino_external` | Trino's `EXTERNAL`: the catalog or the storage behind it |
| `trino_internal` | Trino's `INTERNAL_ERROR`, or an unexpected HTTP status |
| `dbt_compile` | The dbt project does not parse or compile |
| `dbt_test_failed` | A dbt test found rows |
| `dbt_error` | Any other dbt failure. A model that Trino refused gets the Trino value |
| `kafka_unavailable` | Kafka does not answer |
| `kafka_data_loss` | Kafka deleted messages the stream had not read |
| `kafka_error` | Any other Kafka failure |
| `s3_unavailable` | MinIO does not answer |
| `s3_access_denied` | MinIO refused the credentials or the action |
| `s3_not_found` | A bucket or key does not exist |
| `s3_error` | Any other S3 failure |
| `postgres_unavailable` | PostgreSQL does not answer |
| `postgres_login` | PostgreSQL refused the login, Spark's catalog connection included |
| `postgres_error` | Any other PostgreSQL failure |
| `check_failed` | A check of the platform found a difference |
| `blocked_by_check` | The step did not start: an earlier check is open |
| `input_rejected` | The input does not follow its contract, or a compressed file is cut short |
| `drop_overdue` | A BioGuardia drop did not arrive in time, or is not there when `land-drop` runs |
| `volume_drop` | The volume guard found too few rows |
| `stream_stale` | The telemetry stream made no progress |
| `configuration` | A setting is missing or wrong |
| `terminated` | The step was stopped by SIGTERM or Ctrl-C |
| `unexpected` | None of the above; the message names the exception and its place in the code |

## What the message may contain

Spark, Trino, dbt and PostgreSQL quote row values in their errors, often on the first line. So the message never copies their text. It has two sources:

1. The text of the platform's own exceptions, which is written in this repository: its first non-empty line, after a filter for CPF, e-mail, the values of secret variables of 8 characters or more, and what follows `password=` and similar names ([the same as in the service's log](service-log.md#what-is-masked)).
2. A phrase built from codes and names: a SQLSTATE, an S3 error code, the class of an exception. A word found in Spark's or dbt's output is used only when it is on a fixed list in the code. A dbt node is named from dbt's own result file, or when a file of the project has that name.

An error that is not on a list becomes `spark_error`, `dbt_error` or `unexpected`, and the message says less. Add the word to the list in `child_failure.py`; do not repeat the text.

An exception raised with `f"… {exc}"` around another system's error would break rule 1. A unit test fails on a new one.

An unexpected exception also prints its traceback above the line, with places and class names and without messages.

The raw Spark and dbt output above the line can still quote a row value. Who may read it is a decision of the [epic](../epics/observability.md#decisions).

## Stopped steps

On SIGTERM, which the Airflow wrapper sends when a task times out or is stopped from Airflow (marked failed or cleared, for example), the step writes the line with `terminated`, waits for its `step_runs` row, and dies of the signal. A step with [lineage events](lineage.md) uploads them first, so the count of lost events comes before the line; when MinIO hangs, the line comes 5 seconds later. The row is written meanwhile, and the step waits for it until 5 seconds after the signal. It runs no clean-up code of a table write that it did not run before. If PostgreSQL does not answer in time, the line is there and the row is not. A step killed while it uploads leaves only the [wrapper's line](#who-writes-it).

The line does not tell the two apart. Airflow's own lines below it do: `Process timed out` for the time limit, `stopped by Airflow` for a stop ([how a task is stopped](airflow-local.md#stopping-a-task-odp-221)).

## Child processes

Spark's error stream is copied through unchanged while it is searched for the listed words. When a process that Spark or dbt left behind keeps that stream open, the step waits 5 seconds and goes on.

`medallion_build` makes dbt write its log file (`dbt-logs/dbt.log` in the work folder) as JSON, to find the reason when dbt stops before its first model. It deletes `run_results.json` before each dbt call, so a retry does not report the models of the attempt before it.

## Checks

`tests/unit/lakehouse/test_step_failure.py` covers each value of the list, the planted CPF, e-mail and password, and every step. `scripts/odp_54_failure_line_check.sh` makes seven real failures on fresh volumes, four by hand and three through Airflow, and compares each line with its `step_runs` row. On 2026-12-26, with BioGuardia drops at scale 0.1:

| Failure | Started by | `error_type` |
| --- | --- | --- |
| Wrong MinIO password | Hand | `s3_access_denied` |
| Wrong PostgreSQL password | Hand | `postgres_login`, and no `step_runs` row |
| Trino stopped during the Bronze checks | Airflow | `trino_unavailable` |
| Spark driver with 480 MB | Hand | `spark_out_of_memory` |
| A dbt model that does not compile | Hand | `dbt_compile` |
| A dbt test that finds a row | Airflow | `dbt_test_failed` |
| A task time limit of 40 seconds | Airflow | `terminated` |

The run with the failing dbt test had one run id in Airflow, the line, `step_runs`, `dataset_runs` and `run.json`.

`scripts/odp_219_failure_line_check.sh` does the same for landing, the telemetry steps, the service and the wrapper. On 2026-12-27, on fresh volumes with BioGuardia drops at scale 0.1, each failure gave one line, and no line held a secret:

| Failure | Started by | `step` | `error_type` |
| --- | --- | --- | --- |
| A drop file shorter than its manifest says | Hand | `land-drop` | `input_rejected` |
| Wrong MinIO password | Hand | `land-drop` | `s3_access_denied` |
| Wrong PostgreSQL password | Hand | `land-drop` | `postgres_login` |
| Wrong PostgreSQL password | Hand | `telemetry-silver` | `postgres_login` |
| Wrong PostgreSQL password | Docker | `telemetry-bronze` | `postgres_login` |
| Kafka stopped | Docker | `telemetry-bronze` | `kafka_unavailable` |
| Spark process of the stream killed | Docker | `telemetry-bronze` | `spark_error` |
| No drop by the deadline | Airflow | `wait-for-drop` | `drop_overdue` |
| No progress of the stream | Airflow | `landing-report` | `stream_stale` |
| Process of the `bronze` step killed | Airflow | `bronze` | `unexpected`, written by the wrapper |

A landing that rejected a corrected version of an earlier day, and `docker stop` of the service, wrote no line.

`scripts/odp_227_cause_check.sh` does it for two causes that had the wrong type before [ODP-227](https://github.com/FilipeOliveira94/open-data-platform/issues/227). On 2026-12-27, on a copy of the volumes of the first check, each gave one line, and the step succeeded after the cause was gone:

| Failure | Started by | `step` | `error_type` |
| --- | --- | --- | --- |
| Trino stopped during `dbt-build`; the first of 48 failed nodes was cut in its query | Hand | `dbt-build` | `trino_unavailable` |
| A raw file cut in half, with a manifest that matches it | Hand | `bronze` | `input_rejected` |

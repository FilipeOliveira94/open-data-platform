# Local Airflow

P3-01 runs Apache Airflow on the Compose `orchestration` profile. `docker compose up` still starts only PostgreSQL and MinIO.

| Component | Setting |
| --- | --- |
| Image | `odp-runtime:airflow3.4.0-spark3.5.8`, built from `docker/runtime` on `apache/airflow:3.4.0-python3.12` (P3-03). P3-01 and P3-02 ran the upstream image directly |
| Executor | `LocalExecutor` |
| Metadata database | `airflow` on the Compose PostgreSQL 16. Not `odp` and not `iceberg` |
| UI | `http://localhost:8081` (`AIRFLOW_PORT`) |
| Task logs | `s3://odp-airflow-logs/task-logs` on the Compose MinIO |

The host port is 8081 because Trino published 8080 when Airflow was added (since ODP-141 Trino publishes HTTPS 8443 only). Inside the network the API server listens on 8080.

Services: `airflow-db-create`, `airflow-init`, `airflow-apiserver`, `airflow-scheduler`, and `airflow-dag-processor`. There is no Redis, Celery worker, Flower, or triggerer. Celery and Flower are not a later issue. The revisit condition is a written requirement for self-hosted multi-node workers.

`platform_health` is the P3-01 smoke DAG: one `BashOperator` that prints `platform_health ready`, with no schedule. `EmptyOperator` is not used. Airflow 3.4 evaluates that operator in the scheduler and does not send it to the executor, so it never writes a task log.

P3-02 adds the ingestion wrappers. They have no schedule. P3-03 adds `transform_lakehouse` (no schedule) and `reconcile_gold` (weekly). P3-04 adds `ingest_olist_synth_cdc_daily`, the daily schedule on the PostgreSQL extract. Since P3-13 every ingestion DAG emits a raw Asset that schedules `transform_lakehouse`. P3-05 adds `ingest_olist_synth_cdc_weekly`, a trailing seven-day re-extract for late commits. Phase 4 sets the CDC schedule. P3-06 adds the [window coverage ledger, gap report, and backfill parameters](#window-coverage-gap-report-and-backfill-p3-06).

Since P3-04 every DAG sets `is_paused_upon_creation=True`. A DAG that appears for the first time is paused, and a run created while it is paused stays `queued`. Unpause a DAG before you trigger it:

```bash
docker compose --profile orchestration exec -T airflow-scheduler \
  airflow dags unpause <dag_id>
```

The flag only applies when the metadata database first records the DAG. DAGs that were already in the `airflow` database keep their paused state. There is no need for `docker compose down -v`.

## Start

PostgreSQL and MinIO must be up. The metadata database is created by `airflow-db-create`. The log bucket is created by `make airflow-up` and again by `airflow-init`.

```bash
make airflow-up
```

Local placeholders live in `.env.example`. Compose uses those defaults when `.env` does not override them. The admin user is `AIRFLOW_ADMIN_USER` (`airflow`). The password is `AIRFLOW_ADMIN_PASSWORD` (`odp`). The Fernet key and JWT secret are local placeholders in the same file.

## UI

Open `http://localhost:8081` and sign in with the admin user. The health endpoint is `http://localhost:8081/api/v2/monitor/health`.

## CLI

```bash
docker compose --profile orchestration exec -T airflow-scheduler airflow version
docker compose --profile orchestration exec -T airflow-scheduler airflow dags list
```

Do not print `airflow config get-value database sql_alchemy_conn`. That value contains the database password.

## Task logs

A finished task writes its log to MinIO. The Airflow containers also keep a spool on the `odp_airflow_logs` volume until the upload completes. Ingestion CLIs log each stage with ``logging.info`` on stdout: the stage name, the dataset, the object key, and counts of records, bytes, and quarantine findings. Those lines do not include a record or a field value. Failures use stderr. Airflow records stdout as info and stderr as error, and stores both in the task log.

The MinIO object remains after the three Airflow services stop and after a host reboot, as long as the MinIO volume `odp_minio_data` remains. `docker compose down -v` deletes that volume and the logs with it. A task killed before the upload finishes can lose that attempt.

The connection id is `minio_logs`. The endpoint inside Compose is `http://minio:9000`. Credentials are the existing MinIO root user and password, passed through the container environment. They are not command arguments.

## Stop

```bash
docker compose --profile orchestration stop airflow-apiserver airflow-scheduler airflow-dag-processor
```

Name the services. `docker compose --profile orchestration stop` with no service names also stops PostgreSQL and MinIO, because those two are not on a profile. It does not remove volumes. Spark and Trino stay up; they are on the `lakehouse` profile.

The health payload reports `triggerer` as `down`. This profile does not run a triggerer. `metadatabase`, `scheduler`, and `dag_processor` are the components that should be `healthy`.

Airflow skips masking for a secret shorter than 5 characters. The local placeholder `odp` is shorter, so each CLI call prints that warning. The metadata-database URL in the migrate log is still redacted.

## Ingestion wrappers (P3-02)

P3-02 ran the upstream `apache/airflow:3.4.0-python3.12` image. Since P3-03 the services run the runtime image built on it; the Airflow Python environment is unchanged. That image already imports `boto3` 1.43.117, `psycopg` 3.3.6, and `yaml` 6.0.3. The package is not installed into `site-packages`. Compose mounts `src/`, `config/`, `pyproject.toml`, `tests/fixtures`, and `data/raw` under `/opt/odp/repo` and sets `PYTHONPATH=/opt/odp/repo/src`. Contract, fixture, and Olist root discovery walk parents of `__file__` and reach `/opt/odp/repo`. The whole repository is not mounted, so `.env` and `.git` stay on the host.

There is one PostgreSQL server, the Compose service `postgres`. It holds three databases. `airflow-db-create` is a one-shot `psql` client of that server, not a second server.

| Database | Role |
| --- | --- |
| `odp` | olist-synth extract and seed (`POSTGRES_DB`) |
| `airflow` | Airflow metadata (`AIRFLOW_DB`) |
| `iceberg` | Iceberg JDBC catalog (`ICEBERG_CATALOG_DB`) |

Inside the Airflow containers, `POSTGRES_HOST` is `postgres` and `POSTGRES_PORT` is `5432`. That port is the Compose network port. `MINIO_ENDPOINT_URL` is `http://minio:9000`. The host `.env` values `localhost` and the published Postgres port are not copied into these containers. The metadata URL still uses database `airflow`. `AIRFLOW__CORE__DAG_RUN_CONF_OVERRIDES_PARAMS` is `True`, which is also the image default, so `airflow dags trigger -c` JSON overrides DAG params.

Kaggle credentials are the container variables `KAGGLE_API_TOKEN`, `KAGGLE_USERNAME`, and `KAGGLE_KEY`. They are not task arguments.

Each ingestion task runs `python` with an argument vector and `cwd=/opt/odp/repo`. There is no shell. Retries are 2, the delay is 2 minutes, and the execution timeout is 30 minutes. `schedule` is `None` and `catchup` is false; `ingest_olist_synth_cdc_daily` (P3-04) is the one scheduled ingestion DAG, and it catches up missed days. `airflow/dags/ingest_common.py` holds the task defaults and is listed in `.airflowignore`.

Since P3-04 `run_python_args` starts the child with `start_new_session=True`, so the child and everything it starts (`spark-sql`, Java, dbt) share one process group. When the wait ends, normally or through an exception, the group gets `SIGTERM`; whatever is left after 10 seconds gets `SIGKILL`. The Airflow task timeout (`AirflowTaskTimeout`) derives from `BaseException` in Airflow 3.4 and arrives while the task waits, so it takes this path. So does a stop from Airflow since ODP-221 ([below](#stopping-a-task-odp-221)). `tests/unit/infrastructure/test_run_python_args.py` checks that no child or grandchild survives a timeout, a grandchild that ignores `SIGTERM`, another exception, a non-zero exit, and a zero exit that leaves a grandchild behind.

`execution_id` defaults to the Airflow `run_id`. A new run keeps the previous raw object. Passing `execution_id` in the trigger conf overwrites the keys of that id. The storefront `seed`, `count`, and `event_time_start` stay the documented generator inputs. The PostgreSQL window bounds stay required and are not calculated here.

| DAG | Entrypoint |
| --- | --- |
| `platform_env` | `python /opt/odp/check_ingest_env.py` with steps `imports`, `contracts`, `minio_raw`, `minio_write`, `olist_synth_cdc` |
| `ingest_olist` | `python -m open_data_platform.ingestion.olist` |
| `ingest_dummyjson_products` | `python -m open_data_platform.ingestion.dummyjson_products` |
| `ingest_ibge_localidades` | `python -m open_data_platform.ingestion.ibge_localidades` |
| `ingest_demo_storefront` | `python -m open_data_platform.ingestion.demo_storefront` |
| `ingest_olist_synth_cdc` | `python -m open_data_platform.ingestion.olist_synth_cdc extract` |
| `seed_olist_synth_cdc` | `python -m open_data_platform.ingestion.olist_synth_cdc seed` |

`imports` runs first. The other four `platform_env` tasks run in parallel. `minio_raw` heads `ODP_RAW_BUCKET` and does not create it. `minio_write` puts, reads, and deletes `airflow-env/ready.txt` in `MINIO_SMOKE_BUCKET`. `olist_synth_cdc` checks `current_database()` and that schema `olist_synth` exists. It does not seed. Output names the database, the bucket, and the contract count. It does not print passwords or object bodies.

`ingest_olist_synth_cdc` passes `window_start` and `window_end` through. It does not calculate a daily or weekly window and does not trigger `transform_lakehouse`. The daily window is `ingest_olist_synth_cdc_daily` (below). `seed_olist_synth_cdc` truncates `olist_synth.sellers`, `olist_synth.customers`, `olist_synth.orders`, and `olist_synth.order_items`, then loads `tests/fixtures/olist_synth_cdc/synthetic.json`. It is not upstream of the extract DAG.

`execution_id` defaults to the Airflow `run_id`. A new run keeps the previous raw object. A trigger conf that sets `execution_id` overwrites the keys of that id. The three PostgreSQL extract DAGs default to `<dag_id>__<run_id>` instead (P3-06): run ids repeat across DAGs, and two DAGs that extract the same source must not share a raw prefix (see [Window coverage](#window-coverage-gap-report-and-backfill-p3-06)).

Each DAG must be unpaused first (see above).

```bash
docker compose --profile orchestration exec -T airflow-scheduler \
  airflow dags trigger platform_env
docker compose --profile orchestration exec -T airflow-scheduler \
  airflow dags trigger -c '{"seed":7,"count":100,"event_time_start":"2026-10-18T00:00:00Z"}' \
  ingest_demo_storefront
docker compose --profile orchestration exec -T airflow-scheduler \
  airflow dags trigger -c '{"window_start":"2026-10-17T00:00:00Z","window_end":"2026-10-18T00:00:00Z"}' \
  ingest_olist_synth_cdc
docker compose --profile orchestration exec -T airflow-scheduler \
  airflow dags trigger seed_olist_synth_cdc
```

## Verification (2026-11-12)

`make airflow-up` brought `airflow-apiserver`, `airflow-scheduler`, and `airflow-dag-processor` to healthy. `airflow version` printed `3.4.0`. `docker compose config --services` without the profile listed `minio` and `postgres`.

`GET /api/v2/monitor/health` reported `metadatabase`, `scheduler`, and `dag_processor` as `healthy`. `triggerer` was `down`.

`airflow dags list` showed `platform_health`. A manual run `manual__2026-11-12T15:04:09.043021+00:00` finished `ready` as `success` (pid 303, duration 3.704131 seconds). MinIO then held one object:

`task-logs/dag_id=platform_health/run_id=manual__2026-11-12T15:04:09.043021+00:00/task_id=ready/attempt=1.log`

That object was 5502 bytes and contained the fixed line. It did not contain the MinIO password, the Fernet key, or the JWT secret. After `docker compose --profile orchestration stop airflow-apiserver airflow-scheduler airflow-dag-processor`, MinIO still listed that one object. PostgreSQL and MinIO stayed up.

A second `airflow-init` printed `Database migration done!` and `airflow already exists in the db`. The UI login page loaded at `http://localhost:8081/auth/login/`.

An earlier `docker compose --profile orchestration stop` with no service names also stopped PostgreSQL and MinIO. Spark and Trino stayed up. PostgreSQL and MinIO were started again before the log check above. The object was still in the bucket after that MinIO restart.

## Verification (2026-11-12, P3-02)

Staged Olist CSVs were already present (9 ecommerce files and 2 funnel files). `seed_olist_synth_cdc` run `manual__2026-11-12T17:12:21.152531+00:00` finished `success`. After it, `olist_synth` held sellers 5, customers 2, orders 2, and order items 2. The `updated_at` span matched the synthetic fixture: sellers `2026-10-16T23:00:00Z` to `2026-10-24T00:00:00Z`, customers `2026-10-17T09:00:00Z` to `2026-10-20T09:00:00Z`, orders `2026-10-17T10:00:00Z` to `2026-10-19T10:00:00Z`, and order items `2026-10-17T11:00:00Z` to `2026-10-19T11:00:00Z`.

`platform_env` run `manual__2026-11-12T17:06:20.317037+00:00` finished `success`. Tasks `imports`, `contracts`, `minio_raw`, `minio_write`, and `olist_synth_cdc` finished `success`. The smoke object `airflow-env/ready.txt` was absent after `minio_write`.

The ingestion runs finished `success`. Each raw `execution_id` is that run's `run_id`. No quarantine object was written for these runs.

| DAG | Run | Landing |
| --- | --- | --- |
| `ingest_demo_storefront` | `manual__2026-11-12T17:07:18.562508+00:00` | `events.jsonl`, 100 lines |
| `ingest_olist_synth_cdc` | `manual__2026-11-12T17:07:21.830105+00:00` | customers 1, order items 1, orders 1, sellers 2 |
| `ingest_dummyjson_products` | `manual__2026-11-12T17:07:25.326561+00:00` | 7 pages, 194 products |
| `ingest_ibge_localidades` | `manual__2026-11-12T17:07:28.755226+00:00` | `municipios.json`, 5_571 rows |
| `ingest_olist` | `manual__2026-11-12T17:07:32.636801+00:00` | 11 CSV objects |

The PostgreSQL extract window was `2026-10-17T00:00:00Z` inclusive to `2026-10-18T00:00:00Z` exclusive. `COUNT(*)` on `olist_synth` for that window was 1, 1, 1, and 2, the same counts as the raw JSON arrays. The five ingestion task logs did not contain the MinIO password, the Kaggle token, the Fernet key, or the JWT secret.

`uv run ruff check src tests airflow docker/airflow` passed. `uv run ruff format --check src tests airflow docker/airflow` passed. `uv run pytest tests/unit` → 324 passed in 13.00s. The DAG contract tests were re-run after the `execution_id` default change: 29 passed.

`ingest_demo_storefront` run `manual__2026-11-12T19:13:59.070074+00:00` finished `success`. The task log recorded the stage lines as `info`: `stage=generated` with `record_count=100` and `byte_count=16071`, then `stage=wrote` for `events.jsonl` with `finding_count=0`. `uv run ruff check src tests airflow docker/airflow` passed. `uv run ruff format --check src tests airflow docker/airflow` passed. `uv run pytest tests/unit` passed 330.

## Transform DAGs (P3-03)

### One runtime image

`docker/runtime/Dockerfile` builds `odp-runtime:airflow3.4.0-spark3.5.8`. The Airflow services and the lakehouse `spark` service run it. There is no other Spark or dbt install.

| Piece | Source |
| --- | --- |
| Airflow `3.4.0` | `apache/airflow:3.4.0-python3.12`, unchanged |
| Spark `3.5.8` and Temurin JRE `17.0.20` | Copied from `spark:3.5.8-java17@sha256:5363cd7d…` (`/opt/spark`, `/opt/java/openjdk`). That image is a build stage only. No service runs it |
| dbt Core `1.12.6`, dbt-trino `1.11.0` | Venv `/opt/dbt-venv`, installed with `--require-hashes` from `docker/runtime/dbt-requirements.txt` |

`dbt-requirements.txt` is `uv export --only-group dbt` from `uv.lock`. The `dbt` group is not in `default-groups`, so `uv sync` does not install dbt on the host. Since P3-10 the Airflow pins are the `airflow` group, also outside `default-groups`: a plain `uv sync` installs neither, and the DagBag tests (`test_dagbag.py`, `test_run_python_args.py`) skip with `pytest.importorskip`. `make test` and CI run `uv run --group airflow --group dbt pytest tests/unit`, so they still load every DAG. The `dbt` group is there for `test_dbt_unit_test_inputs.py` (ODP-249), which parses the project and compiles the unit tests without Trino; without the group it skips, and fails when `CI` is set. Before P3-03, Make ran Spark in `spark:3.5.8-java17` and dbt on the host through `uv run dbt`. The decision record is the addendum in [ADR-0005](../decisions/0005-compute-and-transform.md).

`make runtime-build` builds the image. `make airflow-up` builds it when it is missing or stale. `docker compose run` builds it when it is missing.

### Medallion build steps

`python -m open_data_platform.lakehouse.medallion_build <step> --run-label <label>` is the one entrypoint. Make passes `make-<UTC timestamp>`, one label per `make` invocation. Airflow passes the run id. Rendered SQL, the Bronze counts, local staging files, and dbt `target/` and logs go to the named volume `odp_lakehouse_work` at `/opt/odp/work/<label>`. The label is also part of every staging key in the warehouse bucket, so a `make` run and a DAG run never share staging ([ADR-0024](../decisions/0024-incremental-lakehouse-refresh.md)).

Since P3-13 the write steps are incremental. A step with nothing to do writes no table, prints why, and exits with `--skip-exit-code` (0 by default, 99 from the DAG). `--full-rebuild` (`make live-rebuild`) rebuilds every table from all complete raw objects; it is never scheduled.

| Step | What it calls |
| --- | --- |
| `bronze` | Creates the catalog database and `lakehouse_state` if missing, promotes new raw objects (`lakehouse.refresh.refresh_bronze`), runs `run_bronze.sh` once per changed dataset, then registers the objects and opens their Bronze check. Skips when nothing is new, no later layer is pending, and no check is open |
| `bronze-checks` | Every open Bronze check ([quality gate](#quality-gate-p3-16)): Trino `COUNT(*)` against the registry row total stored with the write. Records `passed` or `failed` per dataset. Skips when no Bronze check is open |
| `silver` | Renders and runs `run_silver.sh` for each dataset pending for Silver, then clears its flag, opens its Silver check, and marks Gold pending. Fails without writing when a dataset to build has an open Bronze check. Skips when nothing is pending and no Silver check is open |
| `silver-scd2` | The BioGuardia SCD Type 2 tables ([SCD Type 2](silver-layer.md#refresh-and-checks-odp-96), ODP-96): fails while a Bronze check of the five master tables or the manifest is open; starts Spark only when a table has an execution past its watermark, after opening the five tables' Silver checks. Skips when nothing is past the watermark and no Silver check is open |
| `silver-checks` | Every open Silver check, the SCD Type 2 checks included. Records the result per dataset. Skips when no Silver check is open |
| `stage-quarantine` | While Gold is pending and no check is open: `lakehouse.quarantine_stage` reads new and replaced sidecars, `run_bronze.sh` merges them in one commit, then `lakehouse_state.quarantine_stagings` records them; with nothing new, no Spark run (ODP-148) |
| `dbt-build` | While Gold is pending and no check is open: `dbt build --select source:silver.<table>+ … --exclude tag:reconciliation` for the pending Silver datasets (ODP-147; every model with `--full-rebuild`), publishes `manifest.json` and `semantic_manifest.json` ([dbt artifacts](dbt-artifacts.md)), then clears the Gold marks it read |
| `gold-watershed` | `dbt build` of the two BioGuardia watershed marts and their tests, between ops drops ([hourly watershed refresh](#hourly-watershed-refresh-odp-205)). Skips while an input is not ready. Leaves the Gold marks and the published dbt artifacts alone, and refuses `--full-rebuild` |
| `dbt-parse` / `dbt-reconcile` | `dbt parse`, `dbt test --select tag:reconciliation` |
| `prune-work` | Deletes the scratch folders of earlier runs past `ODP_WORK_RETENTION_DAYS` ([retention](#work-directory-retention-p3-10)). Skips when none is old enough |

`medallion_build` runs each process with an argument vector and no shell. Credentials stay in the container environment. Trino checks use the client protocol over HTTPS at `ODP_TRINO_HOST:ODP_TRINO_PORT` (`trino:8443`) as `odp`, with the password from `ODP_TRINO_PASSWORD_FILE` ([Trino access](trino-access.md), ODP-141). A mismatch prints the statement, the expected value, and the result, then fails the step.

`spark-sql` writes `derby.log` and `metastore_db` to its working directory. The runtime user cannot write the mounted repository, so each Spark script changes to `${TMPDIR:-/tmp}` first.

`tests/unit/lakehouse/test_medallion_build.py` covers the steps without Compose.

### Spark resource caps (P3-10)

Spark runs in local mode inside the scheduler container (DAGs) or the `spark` service (Make), so it shares that container's CPU and memory with Airflow. `run_bronze.sh` and `run_silver.sh` start `spark-sql` with `--master local[${ODP_SPARK_CORES}]` and `--driver-memory ${ODP_SPARK_DRIVER_MEMORY}`. Compose sets both from `.env` (defaults `2` and `2g`). The scripts exit 1 before Spark starts when a value is not a positive integer or a size such as `2g` or `1536m`. Every script under `docker/spark` that starts Spark also sets `spark.sql.session.timeZone=UTC`, so timestamp parsing never depends on the JVM default (review R16); `tests/unit/infrastructure/test_spark_scripts.py` fails when a launcher lacks it. The limit is recorded in the [ADR-0005](../decisions/0005-compute-and-transform.md) addendum.

### Work directory retention (P3-10)

What is in `odp_lakehouse_work` (`/opt/odp/work`): one folder per run label, holding that step's scratch only. That is the rendered Spark SQL, Bronze count files, local staging copies, Spark metrics files while a step runs, and dbt `target/` and `dbt-logs`. No step reads another label's folder; `medallion_build` resolves only its own (`run_dir`).

What `prune-work` deletes: folders under `/opt/odp/work` whose newest file is older than `ODP_WORK_RETENTION_DAYS` (default 7). It never deletes the current run's folder, files at the volume root, or anything a symlink points to.

What it does not touch: Airflow DAG runs, task instances, and the metadata database; Airflow task logs (`/opt/airflow/logs` and the `ODP_AIRFLOW_LOG_BUCKET` bucket); Iceberg tables and the catalog; raw objects; the promotion registry and run log; and the run-label staging keys in the warehouse bucket. None of them live under the work root.

`transform_lakehouse` runs it as `prune_work`, a task with no upstream or downstream edge. It runs beside the refresh, so it never blocks a layer, and a failed refresh still fails the DAG run. `make live-prune-work` runs the same step for Make-only use. Age is the newest file mtime, so a run that wrote nothing for longer than the retention period would lose its folder; no step comes close to that today.

### DAGs

| DAG | Schedule | Tasks |
| --- | --- | --- |
| `transform_lakehouse` | None (also triggered by `ingest_olist_synth_cdc_daily`, P3-04) | `bronze` → `bronze_checks` → `silver` → `silver_scd2` (ODP-96) → `silver_checks` → `stage_quarantine` → `dbt_build` → `record_storage`, and `prune_work` beside them (P3-10) |
| `reconcile_gold` | `@weekly` | `dbt_reconcile` |
| `watershed_gold_hourly` | The `silver_bioguardia_telemetry` Asset ([ODP-205](#hourly-watershed-refresh-odp-205)) | `gold_watershed` |

The tasks use the P3-02 `DEFAULT_ARGS` from `ingest_common.py`: 2 retries, a 2-minute delay, and a 30-minute execution timeout. Since P3-16 the two check tasks have `retries=0`: a failed check is a data result, and it stays open for the next refresh. Both DAGs set `max_active_runs=1` and `catchup=False`. `transform_lakehouse` is linear. All Spark steps share one Ivy cache and one container, so two Spark steps do not run at the same time. Quarantine staging does not read Bronze or Silver. It runs after `silver_checks` only for that reason.

Until P3-04, `reconcile_gold` was unpaused at creation and did not wait for `transform_lakehouse`, so a reconciliation run could read a table that was being replaced. P3-04 closes that with a pool (next section).

Trino (profile `lakehouse`) must be up for the check steps and dbt:

```bash
docker compose --profile lakehouse up -d --wait trino
docker compose --profile orchestration exec -T airflow-scheduler \
  airflow dags trigger transform_lakehouse
docker compose --profile orchestration exec -T airflow-scheduler \
  airflow dags trigger reconcile_gold
```

`tests/unit/infrastructure/test_dagbag.py` loads `airflow/dags` with the pinned Airflow in a `DagBag`. It checks zero import errors, the DAG ids (ten at P3-03, eleven since P3-04), the task order, the shared retries and timeout, and the entrypoint of each task. Since P3-04 it also checks that every DAG is paused at creation, the exact set of `lakehouse_gold` tasks, the daily timetable and window, and the `extract` → `trigger_transform` dependency. Success, retry, and failed-run behavior on a live scheduler is P3-09.

### `lakehouse_gold` pool (P3-04)

`lakehouse_gold` is an Airflow pool with 1 slot. `airflow-init` creates it with `airflow pools set lakehouse_gold 1 …`, which also resets the slot count on every start. A task in a pool that does not exist is never scheduled: the Airflow 3.4 scheduler logs `Tasks using non-existent pool … will not be scheduled`.

| DAG | Tasks in the pool |
| --- | --- |
| `transform_lakehouse` | `bronze`, `silver`, `silver_scd2`, `stage_quarantine`, `dbt_build`: every step that writes tables |
| `reconcile_gold` | `dbt_reconcile` |
| `telemetry_silver_hourly` | `telemetry_silver` (ODP-99) |
| `watershed_gold_hourly` | `gold_watershed` (ODP-205) |

`bronze_checks` and `silver_checks` only read through Trino and use `default_pool`. With one slot, a reconciliation run never overlaps a write, and two writes never overlap either. The slot is per task, not per run. Between two pooled transform steps, a waiting `dbt_reconcile` can take the slot. It then reads a lakehouse that is half rebuilt (for example new Bronze and old Silver and Gold), but no table changes while it reads. `tests/unit/infrastructure/test_dagbag.py` checks the exact list of pooled tasks. The `check_contracts` DAG (P10-08) joins the same pool.

The pool was chosen over an Asset that `dbt_build` emits. An Asset only orders runs. A manual reconciliation or a second rebuild can still overlap, and the weekly cadence would become "after every build".

### Stopping a task (ODP-221)

Marking a running task failed or successful, clearing it, or failing its run stops the step with it. The same happens when a task process loses Airflow's API server for too long.

1. Airflow notices at the task's next heartbeat, at most 5 seconds later, and sends `SIGTERM` to the task process. Its handler only calls the operator's `on_kill`, so every task uses `StepOperator` or `StepSensor` from `ingest_common.py`, where `on_kill` leaves a note that the wait for the step reads every 0.2 seconds.
2. The wrapper stops the step's process group as above: `SIGTERM`, then `SIGKILL` after 10 seconds.
3. The task ends with `stopped by Airflow`. A task marked failed stays failed. After an outage of the API server its retries apply.

Airflow kills the task process itself 60 seconds after its `SIGTERM`, but only 5 seconds after it in an API server outage. The step would survive that, so a small process, `airflow/dags/step_guard.py`, runs beside each step in a session of its own. When the task process is gone before the step, it stops the step in the same way.

Airflow frees the pool slot when the task is marked, before the step has ended. So the pooled tasks also share a file lock, `/tmp/odp-lakehouse-gold.lock` in the scheduler container, where LocalExecutor runs them all. The task process and the guard hold it until no process of the step is left, even if the task process was killed. (After a kill, Airflow 3.4 also keeps the slot for up to 60 seconds while the step holds the task's output.) The next pooled task, of another run or a retry, waits for it and writes `waiting for the previous lakehouse_gold step to end` to its log. The wait counts towards its time limit; if it does not end, restart `airflow-scheduler`, which ends every process of a step. Steps started by Make run in another container and do not take the lock.

dbt dies of a stop without cancelling its statements, and Trino goes on with them for up to 5 minutes. So the wrapper also cancels them ([ODP-223](https://github.com/FilipeOliveira94/open-data-platform/issues/223)):

- Each pooled step gets a random token in `ODP_STEP_TOKEN`. dbt writes it into a comment of every query (`query-comment` in `dbt/dbt_project.yml`), and the wrapper writes it into the lock file.
- When the step is stopped, passes its time limit or fails by itself, the wrapper runs `open_data_platform.lakehouse.trino_stop` once no process of the step is left. It cancels the running dbt queries with that token, waits for their end and logs `trino_stop: <n> statements cancelled in Trino`. Queries of any other client go on, a dbt run by hand included.
- The token leaves the lock file when the step ends well or Trino confirms the end. A token still there, for example after a killed task process, makes the next pooled step cancel first, before it starts.
- Each attempt takes 30 seconds at most. Without a confirmation the log says `statements of a stopped step may still run in Trino`. The next step then goes on, and later ones try again.

**Limit:** in three cases a statement can still write its table after its step has ended, until Trino drops it after 5 minutes: the log has the line above; the task process was killed and no pooled step followed; the `airflow-scheduler` container was recreated, which loses the lock file (a restart keeps it). Wait 5 minutes then before you start a step with Make. After a recreated container, wait before a new run too. Steps started by Make have no token, so stopping one leaves its statements running.

`tests/unit/infrastructure/test_stopped_step.py` stops and kills real task processes through Airflow's own task runner. `scripts/odp_221_stop_check.sh` does the same to `silver` and `dbt_build` on a live stack.

## Verification (2026-11-13, P3-03)

Local Compose with PostgreSQL, MinIO, Trino, and the three Airflow services on `odp-runtime:airflow3.4.0-spark3.5.8`. `airflow dags list` showed `transform_lakehouse` and `reconcile_gold`. `airflow dags list-import-errors` returned no data. Times are UTC, as Airflow records them.

`transform_lakehouse` run `manual__2026-11-14T03:25:52.218916+00:00` finished `success` in 10 min 12 s. Each task succeeded on attempt 1.

| Task | Duration | Result |
| --- | --- | --- |
| `bronze` | 5 min 05 s | Catalog database present. 18 Spark files |
| `bronze_checks` | 1 s | 18 of 18 Trino counts equal to the raw read of this run |
| `silver` | 4 min 07 s | 18 Spark files |
| `silver_checks` | 3 s | 20 of 20 checks `ok` |
| `stage_quarantine` | 14 s | 1_603 findings staged |
| `dbt_build` | 31 s | PASS=287 WARN=0 ERROR=0 (55 table models, 232 schema tests) |

`reconcile_gold` run `manual__2026-11-14T03:36:32.717852+00:00` ran after that build and finished `success`: PASS=56 WARN=0 ERROR=0 in 590 s, inside the 30-minute task timeout. When the DAG first appeared, the scheduler also started `scheduled__2026-11-08T00:00:00+00:00` on its own, as described above. That run passed 56 of 56 against the Gold built before this issue.

Trino after the DAG run, compared with [P2-09](phase-2-live-run.md):

| Anchor | P2-09 | P3-03 DAG run |
| --- | --- | --- |
| Silver geolocation | 738_332 | 738_332 |
| Silver olist_synth_cdc customers / orders / items / sellers | 2 / 2 / 2 / 3 | 2 / 2 / 2 / 3 |
| `mart_late_orders` | 6_534 | 6_534 |
| On-time / eligible | 89_936 / 96_470 | 89_936 / 96_470 |
| `dim_customers` / `dim_zip_prefix` / `dim_date` / `dim_municipality` | 96_096 / 19_015 / 3_774 / 5_571 | same |
| Quarantine findings staged | 1_603 | 1_603 |
| Gold tables | 55 | 55 |
| `dbt build` / reconciliation | PASS=287 / PASS=56 | PASS=287 / PASS=56 |

Bronze row counts are not the P2-09 values. Bronze geolocation is 2_000_326, against 1_000_163 in P2-09. The raw prefixes now hold two Olist executions (`run-001` and the P3-02 Airflow run), and Bronze keeps every execution under a prefix. `bronze_checks` compares with the raw read of the same run, and Silver dedup returns the P2-09 counts.

The Make path calls the same steps. `make live-bronze` (323 s, 18/18 checks), `make live-silver` (241 s, 20/20), `make live-gold` (43 s, quarantine 1_603 and PASS=287), and `make dbt-test-reconciliation` (558 s, PASS=56) exited 0. `make test-iceberg-poc` printed `2`. `make test-catalog-probe` printed Spark `2` and Trino `"2"`. `make dbt-parse` and `make spark-ivy-warm` exited 0 in the runtime image with the existing `.local/spark-ivy` cache.

The seven task logs in MinIO did not contain the MinIO password, the Fernet key, or the JWT secret. `uv run ruff check src tests airflow docker/airflow` passed. `uv run ruff format --check src tests airflow docker/airflow` passed. `uv run pytest tests/unit` → 348 passed.

## Daily PostgreSQL schedule (P3-04)

`ingest_olist_synth_cdc_daily` runs `extract`. On success the task emits the `raw_olist_synth_cdc` Asset, which schedules `transform_lakehouse` (P3-13).

| Setting | Value |
| --- | --- |
| Timetable | `CronDataIntervalTimetable("0 0 * * *", timezone="UTC")` |
| Window | The run's data interval, `[data_interval_start, data_interval_end)` = `[D-1 00:00Z, D 00:00Z)` for the run at `D 00:00Z` (21:00 in Brasília) |
| Catchup | `True`, `start_date` 2026-11-19. After a pause or a scheduler outage, the scheduler creates one run per missed day, oldest first, one at a time. On a fresh database the first run is the 2026-11-19 window. Days before `start_date` are a backfill (P3-06). Until 2026-11-20 05:20Z the DAG had `catchup=False`; the live run below used that setting |
| Settle lag | The `settle` sensor (`TimeDeltaSensor`, `mode="reschedule"`) holds `extract` until `D 00:00Z + 15 min` (P3-16). It does not defer: the stack has no triggerer (D-006). A caught-up window is already past the lag |
| Ingestion timestamp | `--ingestion-ts {{ dag_run.run_after.isoformat() }}` (P3-16): `D 00:00Z` for a scheduled run, the trigger time for a manual one. Every try writes under the same `dt=` |
| `max_active_runs` | 1 |
| Paused at creation | Yes |
| Params | `execution_id` only. No window params |
| After the extract | Asset event `odp-raw://olist_synth_cdc`. Until P3-13 a `TriggerDagRunOperator` started `transform_lakehouse` |

The timetable is explicit. In Airflow 3.4 `[scheduler] create_cron_data_intervals` defaults to `False`, so a cron string becomes a `CronTriggerTimetable` whose data interval has zero length. The extract rejects a bound that is not UTC midnight, so the timetable stays in UTC. Midnight in São Paulo is 03:00Z.

The extract task renders `--window-start {{ data_interval_start.isoformat() }}` and `--window-end {{ data_interval_end.isoformat() }}`. The DAG does not calculate the window. `validate_window` in the package still checks it. A run without a data interval renders empty bounds, and the extract exits 1 (`window bound must be ISO-8601`) before it connects.

How each kind of run gets its window in Airflow 3.4:

| Run | Window |
| --- | --- |
| Scheduled | The interval that just ended. Run id `scheduled__<D>T00:00:00+00:00`, logical date `D-1` |
| `airflow dags trigger -l <date>` | The last complete UTC day before the trigger time. The CLI infers the interval from `run_after` (now), not from `-l`. `-l` only sets the logical date |
| `airflow dags trigger` without `-l` | No data interval. The extract fails |
| `airflow backfill create --from-date D --to-date D` | `[D, D+1)`. See [Backfill](#backfill-parameters) |

The transform runs only after a successful extract, because only a successful task emits the Asset event. See [Lakehouse refresh trigger](#lakehouse-refresh-trigger-p3-13) for how several events coalesce.

Idempotency:

- A retry or a cleared task keeps the run id, so `execution_id` stays the same. The extract overwrites the same raw keys while the ingestion date is the same. Identical content keeps the same ETag, so Bronze does not promote it again; changed content gets a new ETag, and Bronze replaces that object's rows in one `MERGE`.
- A new run of the same window, for example a manual trigger on the same day as the scheduled run, has a new run id. It writes a new execution next to the previous one. Bronze keeps both and Silver deduplicates by key. This is the P3-02 rule: a new run keeps the previous raw object.
- No window is skipped. The window comes only from the schedule and no watermark is stored, so with `catchup=False` a day the scheduler missed would never be extracted, without any error. `catchup=True` closes that gap. A record of covered windows and a gap report are P3-06.
- Every caught-up run emits an Asset event. Events that arrive while a refresh runs start one follow-up refresh, which promotes every new window at once (P3-13).
- The `dt=` segment comes from the run's `run_after`, not the try's clock (P3-16). Until P3-16 it was the real ingestion date, so a retry that crossed UTC midnight wrote a second complete prefix with the same execution id (review R14).

### Watermark, settle lag, and snapshot (P3-16)

- `schema.sql` adds a `BEFORE UPDATE` trigger, `set_updated_at`, on each `olist_synth` table. When an `UPDATE` leaves `updated_at` unchanged, the trigger sets it to `clock_timestamp()`, the time of the row change rather than the transaction start. A writer that sets `updated_at` explicitly keeps its value. `INSERT` is untouched; the column is `NOT NULL`.
- The extract checks `pg_trigger` and fails before reading when a table lacks the trigger. `python -m open_data_platform.ingestion.olist_synth_cdc apply-schema` (idempotent) adds it to an existing database without reseeding.
- The extract refuses a window before `window_end + 15 min` (`coverage.SETTLE_LAG`). Bounds stay at UTC midnight.
- The four datasets of a window are read in one `REPEATABLE READ, READ ONLY` transaction before any write. `orders` and `order_items` come from the same snapshot. A read failure writes nothing.

Residual late commit: a transaction whose `UPDATE` ran before `D 00:00Z` and that commits after `D 00:15Z` has an `updated_at` inside `[D-1, D)` but was not visible to the daily read. The [weekly re-extract](#weekly-postgresql-re-extract-p3-05) reads that day again one day after the week ends, and backfills (P3-06) cover the rest. Streaming CDC (Phase 4) is the exact path.

Since P3-13 `transform_lakehouse` promotes only the new raw objects and rebuilds only the Silver datasets they changed. Measured costs are in [Bronze layer](bronze-layer.md#incremental-refresh-p3-13).

## Weekly PostgreSQL re-extract (P3-05)

`ingest_olist_synth_cdc_weekly` re-extracts seven days of the olist-synth tables through the same P1-06 extract and `postgres_extract_task` as the daily DAG. Purpose, against the daily grain: the daily run at `D 00:00Z` reads `[D-1, D)` once, so a row whose `updated_at` falls in that day but whose transaction commits after the run is never in a daily window. The weekly run reads those days again after they had time to settle.

| Setting | Value |
| --- | --- |
| Timetable | `CronDataIntervalTimetable("0 0 * * 1", timezone="UTC")`, Monday 00:00Z |
| Data interval | `[W-7, W)` for the run at Monday `W 00:00Z` |
| Extract window | The data interval shifted back one day: `[W-8, W-1)`, Sunday 00:00Z to Sunday 00:00Z (Sunday through Saturday). Rendered as `data_interval_start.subtract(days=1)` and `data_interval_end.subtract(days=1)` |
| Catchup | `True`, `start_date` 2026-11-16. The first scheduled run is 2026-11-23 and extracts `[2026-11-15, 2026-11-22)`. Missed weeks run one at a time, oldest first |
| `max_active_runs` | 1 |
| Paused at creation | Yes |
| Execution id | `params.execution_id or (dag.dag_id ~ '__' ~ run_id)` since P3-06. Until then it was `params.execution_id or run_id`, which repeats the daily run id at Monday 00:00Z (both `scheduled__<W>T00:00:00+00:00`) and for backfills |
| After the extract | Asset event `odp-raw://olist_synth_cdc`, which schedules `transform_lakehouse` (P3-13) |

Why one day of lag. With `[W-7, W)` the last day of the window, Sunday, would have the same 00:00Z edge as its daily run: a Sunday row committed after Monday 00:00Z would miss both. With `[W-8, W-1)` every day in the window had at least one full day after its daily run before the weekly run reads it. Consecutive windows tile without gap or overlap (`test_weekly_windows_tile_without_gaps`). Filipe approved the shift on 2026-11-21; the roadmap text said `[W-7, W)`.

Pipeline design checklist:

| Question | Answer |
| --- | --- |
| Change type | `incremental_window`. The weekly execution repeats rows the daily executions already landed. Silver keeps the latest `updated_at` per key, so a repeated row stays one row; a tie keeps identical values and only the lineage columns may point at the weekly execution |
| Window and watermark | From the data interval only, no stored watermark. A missed week is caught up. Overlap with the daily windows is the point of the DAG. Not covered: a row committed after the weekly run that covers its `updated_at`; backfill (P3-06) and CDC (Phase 4) cover it |
| Re-run and backfill | A cleared run keeps its run id and overwrites the same raw keys; identical content keeps the ETag and Bronze does not promote it again. A new run of the same week writes a new execution; Silver deduplicates. Both proven below |
| Deletes | A hard delete is never extracted. The row stays in Silver and Gold (P3-12). CDC (Phase 4) is the delete path |
| What a run reads | PostgreSQL: seven days of `updated_at`. Bronze: only the weekly objects (P3-13). Silver rebuilds the `olist_synth_cdc` tables from Bronze, which grows with history (P3-13 behavior). Raw keeps each day twice: once daily, once weekly |
| Reader view | Unchanged: atomic replace (P3-11) |
| Ownership and concurrency | Monday 00:00Z starts the daily and the weekly run together. Both only read PostgreSQL and write different raw prefixes because the execution id carries the DAG id (P3-06; the P3-05 claim that the run ids differ was wrong, see [the collision](#execution-id-collision-found-by-p3-06)). Their two Asset events lead to at most one extra transform run (`batch_asset_events=True`) |
| Trigger | The schedule or a manual trigger with `-l`. Downstream: the raw Asset |
| Failure | A failed extract writes no `_COMPLETE` marker and emits no Asset event. Retries (2) keep the run id and overwrite the same keys. Silver reads every window, complete or not, for `incremental_window`; a partial weekly object only repeats rows |
| Evidence | `scripts/p3_05_weekly_check.sh`, below |

A manual trigger needs `-l`. `airflow dags trigger ingest_olist_synth_cdc_weekly -l <now>` gets the last complete Monday week before the trigger time as its data interval; on 2026-11-21 that is `[2026-11-09, 2026-11-16)`, so the extract window is `[2026-11-08, 2026-11-15)`. Without `-l` the bounds render empty and the extract fails before it connects.

## Window coverage, gap report, and backfill (P3-06)

[ADR-0025](../decisions/0025-extract-window-coverage-ledger.md). Each successful PostgreSQL extract records one row per dataset in `ingestion_state.extract_coverage` (catalog database `ICEBERG_CATALOG_DB`). The DAGs pass `--frequency`, `--dag-id {{ dag.dag_id }}`, and `--airflow-run-id {{ run_id }}`.

| Column | Meaning |
| --- | --- |
| `source_id`, `dataset`, `execution_id` | Primary key. A cleared or reprocessed run keeps its run id and overwrites its own row; a new run of the same window adds a row |
| `frequency` | `daily` (1-day window), `weekly` (7-day window), or `manual` (the `ingest_olist_synth_cdc` DAG and a `make` or CLI extract). A `CHECK` rejects a daily or weekly row with the wrong window length, and the extract rejects it before it connects |
| `window_start`, `window_end` | The half-open extract window, UTC midnight |
| `dag_id`, `airflow_run_id` | Null outside Airflow |
| `row_count` | Rows fetched for the window, quarantined ones included |
| `recorded_at` | When the ledger row was written |

The extract writes the rows in one transaction, after every dataset has its `_COMPLETE` marker. A failed extract records nothing, so the window shows as a gap. If the ledger write fails after the raw write, the task fails and the retry rewrites the same raw keys.

### Gap report

`make coverage-report FREQUENCY=daily` (or `weekly`) runs `python -m open_data_platform.ingestion.coverage report --frequency <f>`. The report rebuilds the expected windows of the cadence from its first window up to the last window due at report time (`as_of`, now in the CLI), or the last recorded window end when that is later. A window is due once its end plus the cadence run delay has passed. A DAG that stopped therefore shows every window since then as a gap (P3-16, review R7). Until P3-16 the expected windows ended at the last recorded window, so a stopped DAG reported no gap.

| Cadence | First window | Expected windows | Due at |
| --- | --- | --- | --- |
| `daily` | `[2026-11-19, 2026-11-20)`, the DAG `start_date` | `[D, D+1)` for every day | `D+1 00:15Z` (settle lag) |
| `weekly` | `[2026-11-15, 2026-11-22)`, the first interval shifted back one day | `[W-8, W-1)` for every Monday `W` | `W 00:00Z` (one day after the window end) |

| Finding | Rule | Error |
| --- | --- | --- |
| Gap | An expected window without a row for one of the four datasets | Yes |
| Overlap | Two different recorded windows of the same frequency that intersect (for example a weekly backfill on a non-Monday) | Yes |
| Re-run | The same window recorded by more than one execution | No, counted |
| Before start | A window that starts before the first window (a backfill before `start_date`) | No, listed |

Daily and weekly windows overlap by design (P3-05) and are never compared with each other. `manual` rows are not part of either report. The command prints window dates, dataset names, and counts. It exits 0 when clean, 1 on a gap or an overlap, and 2 when the ledger cannot be read. The cadence start dates live in `coverage.CADENCES`; a unit test fails if they drift from the DAG `START_DATE`.

### Backfill parameters

Airflow 3.4 selects a past window only through `airflow backfill create`. `airflow dags trigger -l` sets the logical date, but the data interval still comes from the trigger time (see [Daily PostgreSQL schedule](#daily-postgresql-schedule-p3-04)).

| DAG | Command | Window per logical date `L` |
| --- | --- | --- |
| `ingest_olist_synth_cdc_daily` | `airflow backfill create --dag-id ingest_olist_synth_cdc_daily --from-date A --to-date B` | One run per day `L` in `[A, B]` (both inclusive), window `[L, L+1)` |
| `ingest_olist_synth_cdc_weekly` | `airflow backfill create --dag-id ingest_olist_synth_cdc_weekly --from-date A --to-date B` | One run per Monday `L` in `[A, B]`, window `[L-1, L+6)` (Sunday to Saturday) |

| Option | Effect |
| --- | --- |
| `--reprocess-behavior none` (default) | Creates runs only for logical dates without a run. A covered window is skipped |
| `--reprocess-behavior failed` | Also re-runs failed runs |
| `--reprocess-behavior completed` | Also re-runs successful runs. The existing run is cleared and keeps its run id, so the extract overwrites its raw keys and ledger rows |
| `--max-active-runs 1` | Pass it. The backfill does not inherit the DAG's `max_active_runs=1`: without the flag, the six daily runs below started within 60 ms of each other. Parallel extracts are safe (distinct raw keys and ledger rows), but one at a time, oldest first, matches catchup |
| `--dry-run` | Lists the logical dates without creating runs |

Each backfill run emits the `raw_olist_synth_cdc` Asset. `transform_lakehouse` (`max_active_runs=1`, `batch_asset_events=True`) runs once for the first event, and one follow-up consumes every event queued meanwhile. A backfill of N windows therefore gives far fewer than N refreshes, and each refresh promotes only raw objects not promoted before (ADR-0024).

## BioGuardia landing (ODP-94)

`ingest_bioguardia_ops` and `ingest_bioguardia_finance` land the daily export drops of [`odp-landing`](../sources/bioguardia-ops-export.md) in raw. The work is `open_data_platform.ingestion.bioguardia.landing`; the DAG files only wire it (`ingest_common.bioguardia_landing_tasks`).

| Setting | Value |
| --- | --- |
| Timetable | `CronDataIntervalTimetable("0 0 * * *", timezone="America/Sao_Paulo")`: the data interval is one export date, `[D 00:00-03:00, D+1 00:00-03:00)` |
| Start, catchup | `start_date` 2026-11-26 00:00-03:00 (the first export date), `catchup=True`, `max_active_runs=1`, paused at creation |
| `wait_for_drop` | `PythonSensor` in reschedule mode, poke every 5 minutes, running `landing status`. Done when the date has a complete (`_SUCCESS`), released (`released_at` not after now) drop. Fails without retries once the expected release (02:00 ops, 06:00 finance, local, the next day) is 12 hours past; a catchup run of an old missing date fails on its first poke. The 36-hour sensor `timeout` is a backstop |
| `land_drop` | `landing land --source S --window-start <interval start>`, 90-minute timeout. Exit 77 (a drop that failed its checks) fails without retries; other failures retry twice |
| Outlet | `raw_bioguardia_ops` or `raw_bioguardia_finance`, which schedule `transform_lakehouse` (ODP-95) |
| Environment | `ODP_LANDING_BUCKET` and `ODP_BIOGUARDIA_LANDING_WORK_DIR` (`/opt/odp/work/bioguardia-landing`, on the lakehouse work volume) |

What `land_drop` does, in order:

1. Takes the newest version of the date that is complete and released. A newer version not released yet (written in advance with `--allow-future`) neither lands nor hides the released one.
2. Checks `_SUCCESS` against the manifest's SHA-256, then the manifest against the path and the contracts. The manifest must list every table of the source's contracts (`canopy_surveys` only on the first day of a month). A manifest whose table schema the contract does not know fails the drop.
3. Streams every file to the work directory and checks its bytes and SHA-256. Then it reads the ids of `species` and `zones` from those files, and counts and classifies each file's records, streamed; an id that is not there is a `missing_reference` ([data contracts](data-contracts.md#invalid-records), ODP-189). A `species` or `zones` file without ids fails the drop. The first failure rejects the drop: nothing is written to raw or the ledger, and the message names the file and the check, never a value.
4. Writes each table file byte for byte, its quarantine sidecar and its `_COMPLETE`, then the manifest and the drop's `_COMPLETE`, then the coverage rows (one per table and one for `export_manifest`) in one transaction. If the ledger write fails, the drop's `_COMPLETE` is removed again and the task fails, so the retry lands and records the drop. The keys are in [raw storage layout](raw-storage-layout.md#bioguardia-drops-odp-94).
5. Checks the previous seven export dates for a released version 2 that is not in raw yet, and lands it the same way. A version 2 that fails its checks is logged (`stage=lookback_rejected`) and leaves the landed version in place; the run still succeeds. A version 2 released later than seven days is not picked up: the date that has just left the window is checked once more, and a released version above the one in raw is logged as `stage=version_outside_lookback`. `landing land --source S --export-date D --export-version 2` lands either by hand, or exits 77.

From export date 2026-12-15 the generator adds `power_source` to `devices` (schema version 2, [ops export](../sources/bioguardia-ops-export.md)). In the `devices` contract (since its version 2, ODP-146) `power_source` carries `since_schema_version: 2`, so the landing accepts a `devices` file of schema version 1 or 2 and checks each file against the fields of the `schema_version` its manifest entry names ([data contracts](data-contracts.md#evolution)). A schema version the contract does not accept, or columns that do not match it, fail the drop (exit 77). Bronze adds the column to the table with the contract and reads NULL for it in schema version 1 files (below).

The record classifier keeps key hashes in a SQLite file in the work directory; SQLite's sort for the duplicate check may spill to the system temp directory of the container.

A re-run of a date writes the same keys. A run that failed after its retries (the ledger or MinIO down) leaves its date without a drop marker and the window a gap; clearing the failed run in Airflow lands and records it again. `landing land --export-date D` (with `--export-version N` for one version, `--no-coverage` to leave the ledger alone) runs the same code outside Airflow.

The coverage report reads the BioGuardia sources with `make coverage-report SOURCE=bioguardia_ops` (or `bioguardia_finance`). A window counts as covered when its `export_manifest` row exists, so `canopy_surveys`, which a drop holds only on the first day of a month, is never a gap. A window is due at its expected release plus the 12-hour deadline. A version 2 shows as a re-run of its date, not an overlap.

## BioGuardia Bronze (ODP-95)

The `bronze` step of `transform_lakehouse` promotes landed BioGuardia drops into 25 Bronze tables per refresh run: the 23 tables and one `export_manifest` table per source. The code is `open_data_platform.lakehouse.bronze_drops`, called from `promote_bronze` for every contract of `DROP_SOURCES` (`contracts/model.py`). Their Silver is ODP-149 ([BioGuardia drops](silver-layer.md#bioguardia-drops-odp-149)): the `silver` step merges each drop once it is whole in Bronze, and quarantine staging stages their sidecars like any other source's. No Gold model reads them yet, so `dbt-build` clears their Gold marks without building.

A drop table file holds up to 19M records, which the P3-13 path (every object parsed in Python memory, then staged as JSONL) cannot carry. Here Python reads only small objects: the listing of the source's `export_manifest` prefix, each new drop's manifest and markers, the first line of each CSV file and the quarantine sidecars. Spark reads the gzip files from `s3a://` itself.

| Rule | Detail |
| --- | --- |
| Candidate drops | A drop whose `export_manifest` `_COMPLETE` exists and whose manifest the registry has not recorded for `export_manifest`. Only that prefix is listed whole; a table's prefix is listed only for candidate drops |
| Order | Every table of a source, then its `export_manifest`. A drop stays a candidate until all its tables are in Bronze; a table execution the registry already holds is not written again |
| Checks before Spark | The table's prefix holds exactly the manifest's file and a `_COMPLETE` that lists it; the ETag did not change since the listing; the object metadata names the source and execution; a CSV header equals the manifest's columns; the manifest's columns are contract fields and its format is the contract's; a sidecar index is below the manifest's row count. Each failure names the key, never a value |
| Partitions | `(dt, execution_id)`, `dt` the export date and `execution_id` `<date>-v<N>` ([ADR-0026](../decisions/0026-bronze-partitions-and-run-metadata.md), amended). Version 1 and version 2 of one date are separate partitions |
| Write | One `INSERT OVERWRITE ... PARTITION (dt = D, execution_id = X)` per execution, one Iceberg commit each. `--full-rebuild` is one `CREATE OR REPLACE TABLE ... AS SELECT` over every complete drop |
| Reading | CSV: `multiLine`, `FAILFAST`, the header checked in Python, an empty cell NULL. JSONL: read as text and parsed with `from_json(... MAP<STRING, STRING>)`; a record that is not an object or has a key outside the manifest's columns fails the write (`assert_true`) |
| `record_index` | `monotonically_increasing_id()` masked to its low 33 bits. A gzip file is one Spark partition, so this is the record's position in the file, as in the sidecar |
| Quarantine | The sidecar's `record_index -> reasons` goes to a staging JSONL file and is joined by `record_index` into `_quarantine_reasons` |
| `export_manifest` | One row per table entry of the manifest, with the drop's envelope fields; nested values (`columns`, `control_totals`, `key`, `time_range`) are compact JSON text. Rows go through a staging JSONL file |
| Schema change | A contract field the table lacks is added with `ALTER TABLE ... ADD COLUMNS` before the insert; older rows read NULL. A file without a contract field writes NULL in it. A table column the contract dropped is written NULL |
| Row counts | After each partition write, the script asserts (`assert_true`) that the partition holds the manifest's `rows` (which the landing checked against the file); a mismatch fails the write and leaves the execution unregistered. The registry records that count, and the Bronze total-count check compares the sum with the table. `scripts/odp_95_bronze_check.sh` checks every `(table, execution)` against the Bronze `export_manifest` |
| No values in SQL | Only object paths, column names, partition values and the object's metadata (each checked against its format) are rendered. Reasons and manifest rows reach Spark only as staging files |

A table that was created before this layout (partitioned by `dt` only) fails the incremental write with a message to run `make live-rebuild` once.

Pipeline design checklist:

| Question | BioGuardia Bronze |
| --- | --- |
| Change type | Every table is written per execution, whatever its `update_pattern`: Bronze keeps each delivery. Snapshot, change and append semantics, deletes and "version 2 supersedes version 1" are Silver's (ODP-149) |
| Window and watermark | The window is the drop (export date and version), from the landing. A missed date is a landing gap (coverage report). A late version 2 is a new execution and a new partition |
| Re-run and backfill | A re-run of a registered drop writes nothing. A retry after a failure rewrites only the unregistered executions, each with `INSERT OVERWRITE` of its own partition, so the same rows replace the same partition. `make live-rebuild` recreates every table from all complete drops |
| Deletes | Bronze sees a delete only as a `deleted_records` row; nothing is removed from Bronze |
| What a run reads | The `export_manifest` listing of each source (one object per drop and version), plus the candidate drops' objects. The write reads no existing table data (`table_io`: no scanned files, one added file per execution) |
| Reader view | Each partition appears in one commit, so a reader never sees half an execution. During a refresh, or after one failed mid-way, a drop can be in some tables and not others; it is complete once its `export_manifest` rows exist, which is what Silver will read |
| Ownership and concurrency | `transform_lakehouse` (one active run, the `lakehouse_gold` pool) or `make live-bronze`. Staging is under `bronze/_staging/<run_label>/` and is deleted after each dataset's registration |
| Trigger | The `raw_bioguardia_*` Assets; drops landing close together are batched into one run (`batch_asset_events`) |
| Failure | A failed Spark write leaves the table at its previous snapshot and the execution unregistered; the next refresh writes it. A failed count check runs after its partition's commit, so the short partition stays visible until the next refresh overwrites it; after a failed `make live-rebuild` the registry still holds the old executions, and only another rebuild repairs the table (the message says which). Raw and markers are never changed. Bronze plans every dataset before Spark runs, as for the other sources, so a drop that fails a planning check (a missing marker, a changed object, a header mismatch) fails the whole `bronze` step and holds back the other sources' refresh until it is fixed. The landing checks make such a drop unlikely; the failure names the key |
| Evidence | The live check in the PR and [the epic doc](../epics/bioguardia-ingest.md): five drops, a version 2 behind a newer date, two defect days, a no-new-raw refresh, a Spark write killed mid-run, parity with the P3-13 parser, and storage |

### Storage per table

`record_storage`, the last task of `transform_lakehouse` (`none_failed`, after `dbt_build`), runs `medallion_build storage`. For every Iceberg table it writes one row to `lakehouse_state.storage_bytes (run_label, namespace, table_name, stored_bytes, stored_objects, live_bytes, data_files, delete_files, total_records, snapshots, recorded_at)`: `stored_bytes` lists every object under the table's location (all snapshots), the other columns come from the current snapshot's summary. With snapshot expiry deferred (ODP-60), `stored_bytes` growing faster than `live_bytes` is what old snapshots cost, and a growing `delete_files` count is the read cost of merge-on-read until compaction. The step never fails a refresh; an error prints its type and records nothing.

## Lakehouse refresh trigger (P3-13)

Every ingestion DAG emits an Airflow Asset per raw source it lands, on the success of its ingest or extract task:

| DAG | Assets |
| --- | --- |
| `ingest_olist` | `raw_olist_brazilian_ecommerce`, `raw_olist_marketing_funnel` |
| `ingest_dummyjson_products` | `raw_dummyjson_products` |
| `ingest_ibge_localidades` | `raw_ibge_localidades` |
| `ingest_demo_storefront` | `raw_demo_storefront` |
| `ingest_olist_synth_cdc`, `ingest_olist_synth_cdc_daily` | `raw_olist_synth_cdc` |
| `ingest_bioguardia_ops`, `ingest_bioguardia_finance` | `raw_bioguardia_ops`, `raw_bioguardia_finance` (ODP-95) |

The URI is `odp-raw://{source_id}`. `transform_lakehouse` is scheduled on any of them (`AssetAny`) with `max_active_runs=1`. No DAG uses `TriggerDagRunOperator`. A manual `transform_lakehouse` trigger still works.

The telemetry stream is not an ingestion DAG: it lands Bronze through the Compose service `telemetry-bronze`. The hourly `telemetry_bronze_hourly` DAG reports on it and emits `bronze_bioguardia_telemetry` (`odp-bronze://bioguardia_telemetry`) after a fresh hour, for the hourly Silver work (ODP-99). Silver emits `silver_bioguardia_telemetry` (`odp-silver://bioguardia_telemetry`) once its checks pass, for the [hourly watershed refresh](#hourly-watershed-refresh-odp-205) ([telemetry stream to Bronze](telemetry-bronze.md#hourly-landing-report)).

Each write task of the transform after `bronze` uses the trigger rule `none_failed`, so a skipped step does not stop a layer that is still pending from an earlier failed run. A check task keeps `all_success` and is skipped when its write step was skipped. A step with nothing to do exits 99, which `run_python_args` turns into a skipped task. Since P3-16 a write step does not skip while a check of its layer is open, so the check task still runs; see [Quality gate](#quality-gate-p3-16).

## Hourly watershed refresh (ODP-205)

`watershed_gold_hourly` brings new telemetry hours into the river-level and drought marts without waiting for the daily ops drop. The chain is `telemetry_bronze_hourly` (every hour, a fresh stream) → `telemetry_silver_hourly` → its checks → the `silver_bioguardia_telemetry` Asset → `gold_watershed`. What the marts hold is in [Watershed marts](gold-layer.md#watershed-marts-odp-204).

| Question | Answer |
| --- | --- |
| What it writes | `bioguardia_watershed.mart_bioguardia_river_gauge_hours` and `mart_bioguardia_soil_drought`, one Iceberg commit each. The findings, the record of loaded days, the Gold marks and the published dbt artifacts change only with `dbt_build` |
| When it ends skipped | A Bronze or Silver check is open, a telemetry Silver run has not passed its checks, a telemetry Silver table is missing, or the first Gold build has not run. The task log names the reason |
| Nothing new | The task runs dbt, finds no changed day and commits nothing |
| Missed, failed or killed run | The marts compare the fingerprints of their input files, so the next run or `dbt_build` catches up. There is no window to backfill |
| Beside other writers | Never: it takes the one slot of the `lakehouse_gold` pool. A long daily refresh delays it, and the events queued meanwhile make one follow-up run |
| What a run leaves behind | One scratch folder under `/opt/odp/work`. Only the `prune_work` task of `transform_lakehouse` deletes old ones ([retention](#work-directory-retention-p3-10)), so with that DAG paused they add up, about 24 a day |

Measured by `scripts/odp_205_hourly_check.sh` on 2026-12-25 and 26 (live producer, scale 0.1):

| Measure | Result |
| --- | --- |
| Event to mart | The newest event waited under 3 minutes, and an event that just missed a run about 60 minutes, over one full hourly cycle. A long daily refresh adds to it |
| Time of one refresh | 9 s for the task, 18 s for the first one after the stack started |
| Disk per run, both marts | About 70 kB with two hours of data in the day: 17 kB of data and the rest Iceberg metadata |
| Disk per day, both marts | 2 to 4 MB in the first days (estimate): 24 runs, each writing the changed days, usually today and yesterday, and the table metadata. The metadata lists every earlier snapshot, so the daily growth itself increases until snapshots expire ([ODP-60](https://github.com/FilipeOliveira94/open-data-platform/issues/60)): from the growth between the runs, roughly 10 MB a day after a week and 40 MB after a month (extrapolated, not measured) |
| Scratch per run | 10 MB, so about 240 MB a day and 1.7 GB over the 7 days that `prune_work` keeps (estimate) |

A kill in Trino can land just after the MERGE commits, and the query still reads as failed. The commit is one Iceberg snapshot, so the mart holds the old day or the new one, never a mix. In the check, the next run left both marts right in both cases.

Run it:

1. Build Gold once with an ops drop landed (`transform_lakehouse` or `make live-gold`).
2. Start the stream with `make telemetry-bronze-up`.
3. Unpause the three DAGs, all created paused:

```bash
for dag in telemetry_bronze_hourly telemetry_silver_hourly watershed_gold_hourly; do
  docker compose --profile orchestration exec -T airflow-scheduler airflow dags unpause "$dag"
done
```

When it does not refresh:

| What you see | Do |
| --- | --- |
| No run | `telemetry_silver_hourly` emits its Asset only after its checks pass. Look at that DAG first, then at the stream (`make telemetry-bronze ARGS=status`) |
| Skipped, `check not passed for …` | Fix the failed Bronze or Silver check. It runs again with the next `transform_lakehouse` ([quality gate](#quality-gate-p3-16)) |
| Skipped, `a telemetry Silver run has not passed its checks` | `make telemetry-silver ARGS=check`, or `ARGS=run` after a killed run. The next Asset event starts the refresh |
| Skipped, `the first Gold build has not created the marts yet` | Run `transform_lakehouse` with an ops drop landed |
| Failed | The marts keep the last commit that worked. Read the dbt error in the task log; two retries, then the next event |

To refresh now, trigger it: `airflow dags trigger watershed_gold_hourly`. To stop only this refresh, pause it; `dbt_build` still builds both marts with each ops drop.

## Execution metadata (P3-08)

Every `medallion_build` step, from Make or from `transform_lakehouse`, records its run in `lakehouse_state` in the catalog database ([ADR-0026](../decisions/0026-bronze-partitions-and-run-metadata.md)). `run_label` is the Airflow run id unchanged, or `make-<UTC time>` for Make. Rows written before ODP-54 have `_` in place of `:` and `+`.

A failed step also ends its log with one line, `event=step_failed …`, that holds the same run id, error type and message ([failure line](failure-log.md), ODP-54). When the step died without writing it, the Airflow wrapper does (ODP-219). In a task log, lines of the wrapper ([the cancel in Trino](#stopping-a-task-odp-221)) and of Airflow can follow it.

| Table | Grain | Columns |
| --- | --- | --- |
| `step_runs` | One attempt of one step | `started_at`, `finished_at`, `seconds`, `status` (`ran`, `skipped`, `failed`), `full_rebuild`, `error_type`, `error_message` (the failure line's type and message; one line, no values) |
| `dataset_runs` | Run, layer (`bronze`, `silver`, `gold`), dataset | `status`, `mode`, `objects_read`, `rows_read`, `rows_written`, `table_rows`, `seconds`. Gold rows are dbt models: `source_id` is the model schema |
| `table_io` | Run, layer, dataset, Iceberg table | `scanned_files`, `skipped_files`, `scanned_bytes`, `rows_scanned`; `added_files`, `removed_files`, `added_rows`, `removed_rows`, `total_rows` |

An Airflow retry of the same run adds a `step_runs` row and replaces the `dataset_runs` and `table_io` rows of its datasets. The rows are kept across runs; P5-03 charts them. A run-log write failure prints `run log: … not recorded` to stderr and does not fail the step.

Bronze `rows_read` is the rows staged from new raw objects. Silver `rows_read` is the rows its Spark script scanned from the Bronze table. `rows_written` is what the Iceberg commit added. The scan and commit counts come from the Spark event log and the Iceberg commit reports of each script, parsed and deleted after the run; nothing from them is printed.

```sql
-- Duration and status of each step, latest runs first.
SELECT run_label, step, status, seconds, error_type
FROM lakehouse_state.step_runs ORDER BY started_at DESC LIMIT 20;

-- What each Bronze MERGE scanned, per run and table.
SELECT d.run_label, io.table_name, io.scanned_files, io.skipped_files,
       io.scanned_bytes, io.added_files, d.rows_read, d.seconds
FROM lakehouse_state.dataset_runs d
JOIN lakehouse_state.table_io io USING (run_label, layer, source_id, dataset)
WHERE d.layer = 'bronze' ORDER BY d.recorded_at;
```

```bash
docker compose exec postgres psql -U "$POSTGRES_USER" -d iceberg -c \
  "SELECT run_label, step, status, seconds FROM lakehouse_state.step_runs ORDER BY started_at DESC LIMIT 10"
```

Trino errors in the check steps name `errorName`, `errorType`, and `errorCode`. The `nextUri` loop stops after `ODP_TRINO_QUERY_TIMEOUT` seconds in total (default 600), cancels the query, and fails the step.

## Quality gate (P3-16)

Until P3-16 a check step checked only the tables its own run wrote. A refresh with no new raw object after a failed check skipped the check, and the `none_failed` rule then built Silver, and later Gold, on data that had failed (review R1). The check state now lives in the promotion registry, table `lakehouse_state.layer_checks`:

| Column | Meaning |
| --- | --- |
| `layer`, `source_id`, `dataset` | Primary key. `layer` is `bronze` or `silver` |
| `status` | `pending` (written, not checked), `failed`, or `passed`. Pending and failed checks are open |
| `expected_rows` | Bronze only: the registry row total stored with the write. A later run re-checks without the earlier run's work dir |
| `marked_by_run`, `marked_at` | The write that opened the check |
| `checked_by_run`, `checked_at` | The check run that recorded `status` |

| Event | Effect |
| --- | --- |
| Bronze registers objects of a dataset | Its Bronze check becomes `pending`, in the transaction that marks Silver pending |
| Silver writes a dataset | Its Silver check becomes `pending`, in the transaction that clears its Silver flag |
| A check step runs | It runs every open check of its layer, one dataset at a time, records `passed` or `failed` for each, and fails if any failed. A write that lands while the check runs leaves the check `pending` |
| `silver` would build a dataset with an open Bronze check | The step fails before writing and names the dataset |
| `stage-quarantine` or `dbt-build` while any check is open | The step fails before writing and names the checks |
| `bronze` or `silver` has nothing to write but a check is open | The step ends as "ran", so the check task after it is not skipped |

A dataset with no row has not been written since the gate existed and has no open check. A Trino error during a check is recorded as `failed`; the next refresh runs it again. The check tasks have `retries=0`.

Pipeline design checklist:

| Question | Answer |
| --- | --- |
| Change type | No `update_pattern` changes. The trigger makes `updated_at` reliable for the `olist_synth_cdc` datasets |
| Window and watermark | Daily and weekly windows are unchanged. The daily read waits 15 minutes past the window end. A missed window shows as a gap, now also after the last recorded window. A commit later than the lag is left to the weekly re-extract |
| Re-run and backfill | A retry keeps `dt=`, so it overwrites the same keys. Re-running a check on unchanged Bronze gives the same result. `--full-rebuild` opens every check and goes through the same gate |
| Deletes | Not applicable: no delete path changes. A hard delete in olist-synth is still invisible to the window extract (P3-12) |
| What a run reads | A re-check is one Trino `COUNT(*)` (Bronze) or the Silver checks of each open dataset. No raw history is read again |
| Reader view | A Bronze table that failed stays queryable; nothing in Silver or Gold is built on it. Atomic replace (P3-11) is unchanged |
| Ownership and concurrency | Only the `transform_lakehouse` steps (`max_active_runs=1`) and the `make live-*` targets write `layer_checks`. A result is stored only if `marked_at` is unchanged, so a mark made during a check survives |
| Trigger | Same Asset schedule. Each later run re-checks whatever is still open |
| Failure | A failed check leaves `failed` in the registry and fails its task with no retry. The next refresh runs it again before Silver or Gold. A blocked write step fails with the dataset and check names |
| Evidence | Unit tests, `pytest tests/integration`, and `scripts/p3_16_gate_check.sh` (below) |

## Orchestration success and failure scenarios (P3-09)

`scripts/p3_09_orchestration_check.sh <scenario>...` drives the shipped DAGs on the local Airflow (`make airflow-up`, Trino up). It triggers runs with the Airflow CLI and reads three things, all read only: task states and try numbers from the Airflow metadata database, step results from `lakehouse_state.step_runs` (P3-08), and table versions from `iceberg_tables.metadata_location` in the JDBC catalog. Each check prints `PASS` or `FAIL`. The exit status is 1 when any check fails. Output goes to `.local/p3-09/<scenario>.log`: states, try numbers, counts, and durations, no row values.

Faults are injected from outside the code and undone at the end. An `EXIT` trap restores them if the script stops early:

| Fault | How | Undone by |
| --- | --- | --- |
| olist-synth source down | `ALTER DATABASE odp ALLOW_CONNECTIONS false`. PostgreSQL itself stays up because it also holds the Airflow metadata database | `ALLOW_CONNECTIONS true` |
| Query engine down | `docker compose stop trino` | `up -d --wait trino` |
| Write killed mid-run | SIGTERM to the Silver step's process group, 5 s after its Spark JVM starts (the path an Airflow timeout takes) | Task retry |
| Bronze check mismatch | `BEFORE UPDATE` trigger on `lakehouse_state.layer_checks` that adds 1 to the `orders` expected count | Trigger dropped; the count corrected |

### Unit tests that cover the same logic

| Behavior | Test |
| --- | --- |
| Exit status to task state (0 success, 99 skipped, other failed); the process group is stopped on timeout or kill | `tests/unit/infrastructure/test_run_python_args.py` |
| Retries 2 on extract and write steps, 0 on check steps; `none_failed` on later write steps; `max_active_runs=1`; catchup and paused at creation | `tests/unit/infrastructure/test_dagbag.py` |
| A refresh with nothing new writes nothing and exits 99; a failed Spark write leaves the dataset unregistered, and a retry stages it again | `tests/unit/lakehouse/test_refresh.py` |
| A failed check blocks Silver and Gold on the next refresh until it passes | `tests/unit/lakehouse/test_refresh.py` (`test_a_failed_check_blocks_silver_and_gold_on_the_next_refresh`) |
| Planted gap, trailing gap, and overlap in the coverage report | `tests/unit/ingestion/test_coverage.py` |

### Result (2026-11-24, local Airflow 3.4.0, LocalExecutor)

| Scenario | What was done | Result |
| --- | --- | --- |
| Missed day after a pause (`catchup`) | Daily DAG paused at 2026-11-23 23:19Z, over midnight. The olist-synth database was refusing connections, then the DAG was unpaused at 00:08Z | One `scheduled__2026-11-24T00:00:00+00:00` run for `[11-23, 11-24)`. `settle` held it until 00:15:23Z. All 3 extract tries failed and the run failed. No coverage row and no Asset event, so no transform run. The gap report exited 1 with `gap [2026-11-23,2026-11-24)`. Connections were allowed and the run cleared: try 4 succeeded under the same run id, the report was `clean`, and one refresh followed (100 s, six steps ran) |
| Happy path (`happy`) | Manual extract `[10-19, 10-20)`, daily backfill of 10-11, weekly run triggered with `-l now`, `reconcile_gold` | Every run succeeded. Each extract (about 10 s) was followed by one refresh: 120 s, 90 s, and 100 s. The weekly interval was `[11-16, 11-23)`. `reconcile_gold` took 580 s |
| Retry, extract (`retry`) | Daily backfill of 10-07 with the olist-synth database refusing try 1 | Try 1 failed and try 2 succeeded 2 min later. Both tries rendered the same `--ingestion-ts`: the execution's raw objects sit under one `dt=` prefix |
| Retry, write step (`retry`) | Trino stopped while `dbt_build` ran try 1, started before the retry | `dbt_build` failed on try 1 and succeeded on try 2. The refresh succeeded (150 s) |
| Retry and failed run, `reconcile_gold` (`reconcile`) | Trino down on try 1; then down for every try; then cleared | Try 1 failed (27 s) and try 2 succeeded (562 s). With Trino down, 3 tries failed (27, 25, 24 s) and the run failed. After the clear, try 4 succeeded (541 s) |
| Failed Silver write (`write-failure`) | SIGTERM to the Silver process group during try 1, while a Trino count loop ran on the four Silver `olist_synth_cdc` tables | Try 1 failed after 9 s. All four Silver tables kept their previous `metadata_location` and count. 152 reader queries, none failed or saw an empty table. Try 2 rebuilt Silver (65 s) and the refresh succeeded |
| Refresh with no new raw object (`no-new-raw`) | Manual `transform_lakehouse` with nothing pending | Run succeeded in 14 s. `bronze`, `silver`, `stage_quarantine`, and `dbt_build` skipped (`step_runs` 0.1 to 0.7 s). None of the 94 Iceberg tables got a new version |
| Two upstream runs during one refresh (`coalesce`) | Extract A started a refresh; extracts B and C finished while it was still running | Two transform runs in total: the first and one follow-up. The follow-up consumed both Asset events (`dagrun_asset_event`) and succeeded |
| Failed check, then a refresh with no new raw object (`gate`) | Planted mismatch on the Bronze `orders` check, extract, then two manual refreshes | r1: `bronze_checks` failed on its only try, and `silver`, `silver_checks`, `stage_quarantine`, `dbt_build` were `upstream_failed`. r2 (no new raw): `bronze` 1 s, `bronze_checks` failed again, Silver not built, Silver `orders` kept its version. r3, after the plant was removed: the check passed and Silver and Gold were built |

### Airflow 3.4 behavior found by the script

- A DAG with a data-interval timetable that is triggered without a logical date has no data interval. The extract rejects the empty bounds (by design, P3-04), so a manual daily or weekly run needs `airflow dags trigger -l <timestamp>`.
- A one-day backfill of the day after an earlier one-day backfill was refused with `already exists`. The backfill run id carries the interval end (`backfill__<D+1>`). The script picks days that have no daily run on them or next to them.
- `task_instance` keeps one row per try. The current state is the row with the highest `try_number`.
- A manual run has no logical date, so `airflow tasks clear -s/-e` cannot select it. The script clears a run through the REST API (`clearTaskInstances` with `dag_run_id`). The admin password reaches the container as an environment variable, not an argument.
- The runtime image has no `kill`, `ps`, or `pgrep` binaries. The script reads `/proc` and sends signals through `bash -c`.

Not covered: a scheduler or worker crash during a task (as opposed to a task failure), and Spark driver resource limits (P3-10).

## Verification (2026-11-20, P3-04)

Local Compose with PostgreSQL, MinIO, Trino, and the three Airflow services on `odp-runtime:airflow3.4.0-spark3.5.8`. Times are UTC.

`make airflow-up` ran `airflow-init`, which printed `Pool lakehouse_gold created`. `airflow pools list` showed `lakehouse_gold` with 1 slot next to `default_pool` (128). `airflow dags list-import-errors` returned no data. `airflow dags list` showed `ingest_olist_synth_cdc_daily` paused, the only DAG new to the metadata database. The ten older DAGs kept their unpaused state, as described above.

`seed_olist_synth_cdc` run `manual__2026-11-20T03:41:23.189741+00:00` finished `success`. That CLI trigger, without `-l`, had no logical date and no data interval.

### Daily runs

| Run | How it started | Data interval | Extract landing | Result |
| --- | --- | --- | --- | --- |
| `scheduled__2026-11-20T00:00:00+00:00` | `airflow dags unpause` (catchup off: last complete day) | `2026-11-19T00:00Z` → `2026-11-20T00:00Z` | 4 empty arrays (3 bytes each) | `success` |
| `manual__2026-11-20T03:42:53.785961+00:00` | `airflow dags trigger -l 2026-11-20T03:45:00+00:00` | `2026-11-19T00:00Z` → `2026-11-20T00:00Z` (logical date 03:45) | 4 empty arrays | `success` |
| `backfill__2026-10-18T00:00:00+00:00` | `airflow backfill create --from-date 2026-10-17T00:00:00+00:00 --to-date 2026-10-17T00:00:00+00:00` | `2026-10-17T00:00Z` → `2026-10-18T00:00Z` | sellers 2, customers 1, orders 1, order items 1 | `success` |

Each extract log line `stage=extract_started` carried the same `window_start` and `window_end` as the data interval, and `execution_id` equal to the run id. `COUNT(*)` on `olist_synth` for `[2026-10-17, 2026-10-18)` was 2, 1, 1, and 1, the same as the raw arrays. For `[2026-11-19, 2026-11-20)` it was 0 across the four tables. No quarantine finding was written. Each `trigger_transform` logged `Dag Run triggered successfully.` for `transform_lakehouse`.

### Triggered transform runs

`transform_lakehouse` ran the three triggered runs one after another (`max_active_runs=1`). Every task succeeded on attempt 1.

| Run id | Start → end | Duration | `bronze` | `bronze_checks` | `silver` | `silver_checks` | `stage_quarantine` | `dbt_build` |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `ingest_olist_synth_cdc_daily__scheduled__2026-11-20T00:00:00+00:00` | 03:41:50 → 04:02:12 | 20 min 22 s | 5 min 00 s | 4 s | 4 min 07 s | 3 s | 13 s | 31 s |
| `ingest_olist_synth_cdc_daily__manual__2026-11-20T03:42:53.785961+00:00` | 04:02:12 → 04:11:34 | 9 min 22 s | 4 min 27 s | 1 s | 4 min 01 s | 3 s | 13 s | 29 s |
| `ingest_olist_synth_cdc_daily__backfill__2026-10-18T00:00:00+00:00` | 04:11:35 → 04:21:26 | 9 min 51 s | 4 min 53 s | 1 s | 4 min 07 s | 3 s | 12 s | 27 s |

Each `dbt_build` printed PASS=287 WARN=0 ERROR=0. The backfill-triggered run passed 18 Bronze checks and 20 Silver checks. After it, Trino showed Silver `olist_synth_cdc` customers 2, orders 2, order items 2, and sellers 3, the P2-09 values, while Bronze sellers held 11 rows across executions. `gold_staging.quarantine_findings` held 1_603 rows.

### Pool serialization

`reconcile_gold` run `manual__2026-11-20T03:42:11.378124+00:00` was triggered while the first transform's `bronze` ran. `dbt_reconcile` stayed `scheduled` until `bronze` released the slot.

| Task | Start | End |
| --- | --- | --- |
| `transform_lakehouse.bronze` | 03:41:50.8 | 03:46:50.9 |
| `transform_lakehouse.bronze_checks` (default pool) | 03:46:51.6 | 03:46:56.0 |
| `reconcile_gold.dbt_reconcile` | 03:46:51.6 | 03:57:12.4 |
| `transform_lakehouse.silver` | 03:57:14.6 | 04:01:21.8 |

No two `lakehouse_gold` tasks overlapped. `dbt_reconcile` took the slot between `bronze` and `silver`, as the pool section describes, so that transform run took 20 min 22 s instead of about 10. `dbt_reconcile` passed 56 of 56 (PASS=56 WARN=0 ERROR=0).

### Re-execution of the same run

`airflow tasks clear ingest_olist_synth_cdc_daily -s 2026-10-17T00:00:00+00:00 -e 2026-10-17T00:00:00+00:00 -y` cleared the backfill run. `extract` (attempt 2) wrote the same four keys under `dt=2026-11-20/execution_id=backfill__2026-10-18T00:00:00+00:00/` with the same counts (2/1/1/1). The sellers prefix for `dt=2026-11-20` still held three objects: one per run id. `trigger_transform` reset the existing run `ingest_olist_synth_cdc_daily__backfill__2026-10-18T00:00:00+00:00` instead of creating a fourth. That run finished `success` again (04:23:23 → 04:33:29, 10 min 06 s; every task on attempt 2). `dbt_build` printed PASS=287. Bronze sellers stayed at 11 rows, Silver `olist_synth_cdc` stayed 2/2/2/3, and `gold_staging.quarantine_findings` stayed 1_603.

The 33 task-log objects of these runs (8 daily, 24 transform, 1 reconciliation) did not contain the MinIO password, the Fernet key, or the JWT secret. The PostgreSQL placeholder `odp` is shorter than 5 characters and was not scanned.

Unit checks for this issue: `uv run pytest tests/unit` → 364 passed. `uv run ruff check src tests airflow docker/airflow` and `uv run ruff format --check src tests airflow docker/airflow` passed. `make lint` passed. Before the commit, a temporary mutation that dropped `start_new_session` and `killpg` made all six tests in `test_run_python_args.py` fail; the file was restored.

### What differed from the plan

| Item checked | Result |
| --- | --- |
| Cron string in Airflow 3.4 | `create_cron_data_intervals` is `False`; a cron string gives `CronTriggerTimetable` with a zero-length interval. Confirmed. The DAG uses `CronDataIntervalTimetable` |
| Task in a missing pool | The scheduler never schedules it. Confirmed in the 3.4 scheduler source. `airflow-init` creates the pool |
| `AirflowTaskTimeout` hierarchy | Derives from `BaseException`, as does `AirflowTaskTerminated`. Confirmed |
| `airflow dags trigger -l` | Diverged from the plan. The flag sets the logical date only. The data interval comes from the trigger time, so `-l 2026-10-17…` does not select that window. A specific past window used `airflow backfill create` |
| `airflow dags trigger` without `-l` | No logical date and no data interval. The daily extract would fail on empty bounds |

## Verification (2026-11-21, P3-05)

`scripts/p3_05_weekly_check.sh` ran on the local stack (Airflow profile, Trino). `scripts/p3_05_late_commit.py` plants synthetic sellers with bound parameters and prints counts only; the Trino queries hold window bounds and table names, no key or value. Output went to `.local/p3-05/`.

| Step | Result |
| --- | --- |
| On-time seller, `updated_at` 2026-11-13 06:00Z, committed before the daily run | PostgreSQL window `[2026-11-13, 2026-11-14)`: 1 seller |
| `airflow backfill create` daily for 2026-11-13 | `backfill__2026-11-14T00:00:00+00:00` success in 1.5 s. Asset-triggered transform success in 106 s. Silver window: 1 seller; Bronze window: 1 row |
| Late seller, `updated_at` 2026-11-13 12:00Z, committed after the daily run | PostgreSQL window: 2 sellers. Silver window still 1: the daily window missed it |
| `airflow dags trigger ingest_olist_synth_cdc_weekly -l 2026-11-21T15:51:03+00:00` | `manual__2026-11-21T15:51:08.631343+00:00` success; extract 1.9 s. Raw key `sellers_2026-11-08_2026-11-15.json`. Asset-triggered transform success in 105 s |
| After the weekly run | Silver sellers 5 → 6, 6 distinct keys. Silver window 2 = PostgreSQL window 2. Bronze window 3 rows: the on-time seller from the daily and the weekly execution, the late seller once. Customers, orders, and order items: 2 rows, 2 keys each, unchanged |
| `airflow tasks clear` of the same weekly run | Extract attempt 2 success in 1.1 s, same key. Transform success in 6.7 s. Silver and Bronze counts unchanged |

An earlier pass of the same script on 2026-11-12, a day with no seller before the late commit, also passed. It planted one more synthetic seller (`updated_at` 2026-11-12 12:00Z). The three synthetic sellers stay in PostgreSQL, raw, Silver, and Gold. Their ids start with `p3-05-late-`.

Not run: a scheduled weekly run. The first one is 2026-11-23 00:00Z.

Unit checks: `uv run pytest tests/unit` → 417 passed, with five new DagBag tests for the weekly timetable, intervals, rendered window, tiling, and empty bounds. `make lint` passed.

## Verification (2026-11-21, P3-06)

On the local stack (Airflow, Trino, Spark profile), with the daily and weekly DAGs unpaused. `make coverage-report` ran in the runtime image. Counts and durations come from `ingestion_state.extract_coverage`, `lakehouse_state.bronze_refreshes`, the Airflow `task_instance` table, and Trino. Silver `olist_synth_cdc` before the first step: sellers 6, customers 2, orders 2, order items 2.

| Step | Result |
| --- | --- |
| Empty ledger | `make coverage-report FREQUENCY=daily`: `expected_windows=0`, clean, exit 0 |
| (a) `backfill create` daily `--from-date 2026-11-20 --to-date 2026-11-20 --reprocess-behavior completed` | The existing `scheduled__2026-11-21T00:00:00+00:00` run was cleared and re-run under the same run id (extract 1.1 s). Four ledger rows for `[2026-11-20, 2026-11-21)`, 0 rows each. The transform promoted 0 objects (same key, same ETag) |
| Gap report after (a) | `gaps=1`: `gap [2026-11-19,2026-11-20) missing=sellers,customers,orders,order_items` (that window ran before the ledger existed). Exit 1 |
| (b) `backfill create` daily `--from-date 2026-11-14 --to-date 2026-11-19 --reprocess-behavior completed` | Six runs (five new, one reprocessed) for `[2026-11-14, 2026-11-20)`. All six started within 60 ms of each other: the backfill does not inherit `max_active_runs=1`. Extracts 1.1 to 1.2 s |
| Refreshes for (b) | One `transform_lakehouse` run, 18:19:58 → 18:21:45 (107 s): Bronze promoted 6 objects per dataset and appended 0 rows (empty windows); Silver 54.8 s, `dbt_build` 30.4 s. Six windows, one refresh |
| Gap report after (b) | Daily clean, exit 0: 2 expected windows, 0 gaps, 0 overlaps, 5 windows before start |
| (d) `backfill create` weekly `--from-date 2026-11-09 --to-date 2026-11-09 --max-active-runs 1` | `backfill__2026-11-16T00:00:00+00:00`, window `[2026-11-08, 2026-11-15)` = `[L-1, L+6)`, sellers 3. It found the collision below |
| Repair: daily 2026-11-15 and weekly 2026-11-09 with `--reprocess-behavior completed` after the execution id fix | Execution ids `ingest_olist_synth_cdc_daily__backfill__2026-11-16T00:00:00+00:00` and `ingest_olist_synth_cdc_weekly__backfill__…`. Two events, two refreshes: the weekly event arrived while the first refresh ran and started one follow-up. Bronze sellers 20 → 23 (the 3 weekly rows). Silver sellers stayed 6, the 3 `p3-05-late-` sellers once each |
| (c) `backfill create` daily `--from-date 2026-11-19 --to-date 2026-11-20 --reprocess-behavior completed --max-active-runs 1` | Both covered windows re-run in order under new execution ids (`<dag_id>__<run_id>`). Two refreshes: the first listed before the second extract had finished `order_items`; the follow-up promoted that object. Bronze appended 0 rows |
| After (c) | Silver unchanged: sellers 6, customers 2, orders 2, order items 2. Daily report: 0 gaps, 0 overlaps, `rerun [2026-11-19,2026-11-20)` and `rerun [2026-11-20,2026-11-21)`, clean, exit 0. Weekly report: 0 gaps, 1 window before start, clean |

### Execution id collision found by P3-06

Until this issue, the PostgreSQL DAGs used `params.execution_id or run_id`. Airflow run ids are unique per DAG, not across DAGs. The daily backfill for logical date 2026-11-15 and the weekly backfill for 2026-11-09 were both `backfill__2026-11-16T00:00:00+00:00`, and both ran on ingestion date 2026-11-21. The weekly extract wrote into the daily prefix `raw/olist_synth_cdc/<dataset>/dt=2026-11-21/execution_id=backfill__2026-11-16T00:00:00+00:00/`. It cleared the daily `_COMPLETE` marker and wrote one that listed only its own object. Bronze treats a prefix whose objects differ from its marker as incomplete, so the 3 weekly sellers were not promoted, while the task ended `success`. The weekly ledger rows also overwrote the daily rows of that execution id. The same collision happens on the scheduled path every Monday 00:00Z: both runs are `scheduled__<W>T00:00:00+00:00`. The first would have been 2026-11-23.

The fix is `POSTGRES_EXECUTION_ID = "{{ params.execution_id or (dag.dag_id ~ '__' ~ run_id) }}"` in `ingest_common.py`, used only by `postgres_extract_task`. The other ingestion DAGs each own one source and keep `run_id`. A DagBag test renders the daily and weekly extract at the same Monday instant and asserts distinct execution ids. The stray prefix from 2026-11-21 stays in raw storage: Bronze ignores it as incomplete, and its daily object was already promoted on 2026-11-21 18:19Z.

Unit checks: `uv run pytest tests/unit` and `make lint` passed (counts in [`docs/history/status-log.md`](../history/status-log.md)).

## Verification (2026-11-22, P3-16)

`scripts/p3_16_gate_check.sh` ran on the local stack (PostgreSQL, MinIO, Trino, runtime image with the branch source mounted) on 2026-11-22 03:17Z. Each step is the `medallion_build` CLI that the DAG tasks call.

| Run | Step and result | Seconds |
| --- | --- | --- |
| Setup | Extract on the old schema: exit 1, `olist_synth tables without the set_updated_at trigger: sellers, customers, orders, order_items` | 3 |
| Setup | `apply-schema`: 4 triggers. Manual extract `[2026-10-19, 2026-10-20)`: 4 objects | 1, 3 |
| r1 | `bronze`: 8 objects promoted, `orders` and `order_items` written (9 rows each). Then `orders.expected_rows` was raised from 9 to 10 in `layer_checks` (the planted failure) | 30 |
| r1 | `bronze-checks`: exit 1. `customers`, `order_items`, `sellers` passed; `orders` failed | 4 |
| r2 | `bronze`: no new raw object, exit 0, "downstream work is pending" | 2 |
| r2 | `bronze-checks`: ran the open check again, exit 1, `orders` failed | 2 |
| r2 | `silver`: exit 1, `silver blocked: bronze check not passed for olist_synth_cdc.orders (failed)`; no table written | 2 |
| r2 | `dbt-build`: Gold not pending, no model built | 2 |
| r3 | Planted value restored to 9. `bronze-checks`: `orders` passed | 2 |
| r3 | `silver`: 4 tables. `silver-checks`: 4 passed. `stage-quarantine`, then `dbt-build` PASS=287 | 54, 3, 15, 41 |
| r4 | `bronze`: nothing new, nothing pending, skipped. `bronze-checks`: no check open, skipped | 3, 2 |

After r2, Silver was still pending for all four `olist_synth_cdc` datasets and Gold was not pending. After r3, `pending_layers` was empty and all eight checks were `passed`. The r1 `customers` and `sellers` objects had no new rows (`rows_appended=0`) but were registered, so their checks opened and passed.

The extract changes were tested in `tests/integration/ingestion/test_olist_synth_cdc_ingest.py` against the scratch database:
- An `UPDATE` that leaves `updated_at` out gets a time at or after the statement.
- An explicit value is kept.
- A commit from another session made between the `orders` and `order_items` reads does not show in the extracted `order_items`.
- A dropped trigger fails the extract.

The existing round-trip test now sets `updated_at` explicitly in its rewrite, because the trigger would otherwise move the row out of its window.

The `settle` sensor and the rendered `--ingestion-ts` on an actual retry were not run on a live scheduler here. P3-09 ran both on 2026-11-24: the sensor held the 2026-11-24 run until 00:15:23Z, and a retried extract wrote under one `dt=` prefix. See [Orchestration success and failure scenarios](#orchestration-success-and-failure-scenarios-p3-09).

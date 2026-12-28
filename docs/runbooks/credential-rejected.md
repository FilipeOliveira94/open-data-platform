# Credential rejected

Id: `credential-rejected`

Error types: `postgres_login`, `s3_access_denied`, `spark_storage`, `trino_login`

The passwords of PostgreSQL and MinIO come from `.env` when a container is **created**. Trino and the telemetry stream hold copies of both, to reach the catalog and the data. The password of Trino itself is a file, which the service `trino-auth-init` copies into a volume.

## Symptoms

| `error_type` | Who refused |
| --- | --- |
| `postgres_login` | PostgreSQL. A failure of `medallion_build` then has no row in `lakehouse_state.step_runs`, only the line in the log |
| `s3_access_denied`; `spark_storage` with `InvalidAccessKeyId`, `SignatureDoesNotMatch` or `AccessDenied` | MinIO |
| `trino_login` | Trino |

- It fails at once and on every try. Trying again does not help.
- It usually starts after `.env` changed, after a password was replaced, or after only some of the containers were created again.

`spark_storage` with any other word is [service-unavailable](service-unavailable.md).

## Confirm

1. Try each login with the values a new container gets. It prints `ok` or an `error_type`, never a value:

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

2. See when the containers were created. One that is older than the last change of `.env` still has the old value:

   ```bash
   docker compose --profile lakehouse --profile orchestration --profile streaming --profile telemetry \
     ps --all --format 'table {{.Service}}\t{{.CreatedAt}}\t{{.Status}}'
   ```

| Result | Meaning |
| --- | --- |
| All `ok`, and Airflow still fails | Airflow's containers have an old value |
| `postgres_login` | `.env` differs from the password the database was created with. PostgreSQL reads `.env` only once, when its volume is new |
| `s3_access_denied` | `.env` changed after MinIO was created |
| All `ok`, and Trino fails with `trino_external` | Trino's container has an old value. `trino ok` only means that Trino accepts the login |
| `trino_login` | The copy of the Trino password in the volume is old |

## Next step

- **PostgreSQL:** put the earlier password back in `.env`, then do what the next point says after `.env` is right: Trino and the telemetry stream may have been created with the wrong one. Changing the password for good is a planned step of the owner of the platform.
- **MinIO:** decide which value is right, put it in `.env`, and create MinIO and Trino again. Compose does it for each one whose value changed, and the data stays:

  ```bash
  docker compose --profile lakehouse up -d --wait postgres minio trino
  ```

  When the telemetry stream is in use, start it again too, as in [stream-stopped-or-behind](stream-stopped-or-behind.md).

- **Trino:** copy the password files again and restart Trino:

  ```bash
  docker compose --profile lakehouse up -d --force-recreate trino-auth-init trino
  docker compose --profile lakehouse up -d --wait trino
  ```

- **Then**, when no task runs, create Airflow's containers again so that they get the same values:

  ```bash
  docker compose --profile orchestration up -d --wait airflow-apiserver airflow-scheduler airflow-dag-processor
  ```

- Start a run. It does what is still pending:

  ```bash
  docker compose --profile orchestration exec -T airflow-scheduler airflow dags trigger transform_lakehouse
  ```

## Do not

- Do not print a password to compare it: no `docker compose config`, no `env` in a container, no `cat .env`. The output stays in a log or a chat.
- Do not put a password in a command line or in a query.
- Do not delete the PostgreSQL or MinIO volume to start with a new password. The catalog and all the data would be gone.
- Do not replace the Trino password while another stack on this machine uses it. All of them read the same files.

## Verify the fix

- The first command prints `ok` for each service.
- The new run of `transform_lakehouse` succeeds.

# On-call agent access

`pipeline-oncall-agent` reads the evidence of a failed run with accounts of its own, which cannot write (ODP-218, epic [`metrics-access`](../epics/metrics-access.md)). This page covers MinIO and PostgreSQL. Trino and Airflow are [ODP-252](https://github.com/FilipeOliveira94/open-data-platform/issues/252).

## Accounts

| Service | Login | Reads | Password file |
| --- | --- | --- | --- |
| MinIO | `pipeline-oncall-agent` | list and read of `odp-airflow-logs`, `odp-service-logs`, `odp-dbt-artifacts` and `odp-lineage` | `~/.config/odp/oncall/minio.password` |
| PostgreSQL | `pipeline_oncall_agent` | `SELECT` on the schemas `lakehouse_state` and `ingestion_state` of the catalog database (`iceberg`), tables made later included | `~/.config/odp/oncall/postgres.password` |

- The bucket names come from the platform's settings. A setting that names the landing, raw, warehouse or evaluation bucket stops the command.
- A bucket that does not exist yet answers `NoSuchBucket`, and can be read once it exists. A missing object answers `NoSuchKey`.
- PostgreSQL allows the role five connections, starts its transactions read-only and ends one that is idle for 60 seconds. The role can switch its own defaults off; it still has no right to write.
- Raw task logs can quote row values. Filipe accepted that on 2026-12-26, while the data is synthetic or public.

## Command

The stack has to be running. The command asks only the running `minio` and `postgres` services of this checkout's Compose project. It starts, stops and removes no container.

| Command | What it does |
| --- | --- |
| `make oncall-access` | Makes or repairs both accounts and keeps their passwords |
| `make oncall-access ONCALL_ARGS="--rotate minio"` | Gives the account a new password. The old one, its temporary tokens (MinIO) and its open sessions (PostgreSQL) end |
| `make oncall-access ONCALL_ARGS="--remove postgres"` | Removes the account, then its password file |

`--rotate` and `--remove` take `minio` or `postgres` and can be repeated. `ODP_ONCALL_SECRETS_DIR` names another folder for the passwords; the folder has mode 700 and each file 600.

The accounts belong to one stack, and the password folder is shared by every checkout of this user. Another stack takes the password in the file when the command runs there. After a rotation, run plain `make oncall-access` on each other stack that has the account: until then, the old password works there, and a second `--rotate` would make another one. After a removal, run the same `--remove` on each of them.

Each run checks the result and fails when an account has more than this page says: another policy, a group or an access key in MinIO; another membership, database, schema, table or sequence right in PostgreSQL.

## Rights that every PostgreSQL login had

PostgreSQL gives each login some rights through `PUBLIC`. The command closes these, for every login that is not a superuser:

- connecting to any database of the server;
- in the catalog database: temporary tables, large objects, advisory locks and messages in the write-ahead log. A lock could hold back a platform job, and messages could fill the log that the CDC slot may keep.

Before any change it looks for logins that would lose one of them. It names them and stops, with one exception (Filipe, 2027-01-02): the two source logins, `ODP_SOURCE_READER_USER` and `ODP_CDC_USER`, lose `postgres` and `template1`. They use neither. The command prints that loss and goes on.

When it stops, run the matching statement as the platform user, then the command again:

| The command names | Statement |
| --- | --- |
| A login that needs the database | `GRANT CONNECT ON DATABASE <database> TO <login>;` |
| A source login, for a database made after the last run | `REVOKE CONNECT ON DATABASE <database> FROM PUBLIC;` after a check that no other login needs it |
| A login with `temporary tables in <catalog>` | `GRANT TEMPORARY ON DATABASE <catalog> TO <login>;` |
| A login with `large objects, locks and WAL messages` | `GRANT EXECUTE ON FUNCTION <function> TO <login>;` in the catalog database, for each function it uses; for one that uses none, `REVOKE CONNECT ON DATABASE <catalog> FROM <login>;` |

A database made later is open to every login, this one included, until it is closed in that way. `--remove` leaves the `PUBLIC` rights closed.

## Passwords

The command makes them and writes each one only after the service has accepted it. They reach the containers through standard input, never as an argument. PostgreSQL gets the SCRAM verifier and not the password, so a statement log has no password in it. When a rotation fails, run the same rotation again: a run without `--rotate` would bring back the old password. When a step fails, the message has the step or PostgreSQL's error code, without the tool's output.

MinIO would let the account make access keys of its own, which survive a password change; its policy refuses that. It can still ask for a temporary token of up to seven days, with its own rights. Each run of the command ends those tokens.

## Checks

`tests/unit/infrastructure/test_oncall_access.py` needs no stack. `scripts/odp_218_access_check.sh` runs the command on a PostgreSQL and a MinIO of its own, in the Compose project `odp-218`, and tries each read and refusal from the host.

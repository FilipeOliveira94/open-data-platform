# On-call agent access

`pipeline-oncall-agent` reads the evidence of a failed run with accounts of its own, which cannot write (ODP-218 and ODP-252, epic [`metrics-access`](../epics/metrics-access.md)): one in each of MinIO, PostgreSQL, Trino and Airflow.

## Accounts

| Service | Login | Reads | Password file |
| --- | --- | --- | --- |
| MinIO | `pipeline-oncall-agent` | list and read of `odp-airflow-logs`, `odp-service-logs`, `odp-dbt-artifacts` and `odp-lineage` | `~/.config/odp/oncall/minio.password` |
| PostgreSQL | `pipeline_oncall_agent` | `SELECT` on the schemas `lakehouse_state` and `ingestion_state` of the catalog database (`iceberg`), tables made later included | `~/.config/odp/oncall/postgres.password` |
| Trino | `pipeline-oncall-agent` | `SELECT` on eight BioGuardia finding tables, in the catalog `iceberg_readonly` | `~/.config/odp/trino/pipeline-oncall-agent/password`, with `trino-cert.pem` beside it |
| Airflow | `pipeline-oncall-agent` | what the standard role Viewer reads | `~/.config/odp/oncall/airflow.password` |

- The bucket names come from the platform's settings. A setting that names the landing, raw, warehouse or evaluation bucket stops the command.
- A bucket that does not exist yet answers `NoSuchBucket`, and can be read once it exists. A missing object answers `NoSuchKey`.
- PostgreSQL allows the role five connections, starts its transactions read-only and ends one that is idle for 60 seconds. The role can switch its own defaults off; it still has no right to write.
- Trino: [`rules.json`](../../docker/trino/rules.json) names each table. A new finding table is refused until it has a rule, and a unit test fails until somebody decides on it. The account can read the rows, keys included; that the agent only counts them is its own rule. More in [Trino access](trino-access.md).
- Airflow: besides runs and tasks, Viewer reads task logs, XCom, DAG source code, pools, jobs, import errors and assets. It reads no connection, variable, configuration or audit log, and it changes only its own password, profile and favourite DAGs (Filipe, 2027-01-02).
- Raw task logs can quote row values. Filipe accepted that on 2026-12-26, while the data is synthetic or public.

## Command

The stack has to be running. The command asks only the running `minio`, `postgres`, `trino` and `airflow-apiserver` services of this checkout's Compose project, and it starts, stops and removes none of them. For Trino it runs `trino-auth-init` once, in a container that is then gone. When a service is not running, it names it, does the others and ends with status 1.

| Command | What it does |
| --- | --- |
| `make oncall-access` | Makes or repairs the four accounts and keeps their passwords |
| `make oncall-access ONCALL_ARGS="--rotate minio"` | Gives the account a new password. The old one ends, and with it the temporary tokens (MinIO), the open sessions (PostgreSQL) and the login tokens (Airflow) |
| `make oncall-access ONCALL_ARGS="--remove postgres"` | Removes the account, then its password file. Trino is different, see below |

`--rotate` and `--remove` take `minio`, `postgres`, `trino` or `airflow` and can be repeated. `ODP_ONCALL_SECRETS_DIR` names another folder for the passwords, and `ODP_TRINO_SECRETS_DIR` the one of Trino; each folder has mode 700 and each file 600.

The accounts belong to one stack, and the password folder is shared by every checkout of this user. Another stack takes the password in the file when the command runs there. After a rotation, run plain `make oncall-access` on each other stack that has the account: until then, the old password works there, and a second `--rotate` would make another one. After a removal, run the same `--remove` on each of them.

Each run checks the result and fails when an account has more than this page says: another policy, a group or an access key in MinIO; another membership, database, schema, table or sequence right in PostgreSQL; another role or a group in Airflow, or a Viewer role with more rights than the list in `oncall_access/airflow.py`, which an upgrade can cause. In Trino it compares the rules of the running container with the ones of the checkout. After a Viewer role that is too wide or old rules in Trino, the account stays and its password is saved: the command says so, and a rotation that got that far has ended the old password.

### Trino

- **After a `git pull` that changes `rules.json`**, Trino still runs with the old rules, because the file is mounted on its own. The command then fails and prints the command that recreates Trino.
- **Removing the account is final only after a PR that takes the user out of the repository** (`rules.json` and `trino_auth.py`). `--remove trino` replaces the password in Trino and deletes the file, so nobody has a working password. The next `make trino-auth`, and every Make target that runs it, makes a new password and its file again.
- **When a rotation or a removal fails halfway**, the file already has the new password and the running Trino may still accept the old one. The command says so. Any later run finishes a rotation. After a failed removal, run the same `--remove trino` again: a plain run would keep the account.
- **When a secret of the Trino server or the password file of `odp` or `governed-metrics-mcp` is missing or empty**, the command fails and changes nothing in Trino, because a new one would lock that user out of the running Trino. `make trino-auth` makes a missing one, and that user then has a new password.
- **Run it with the `ODP_TRINO_SECRETS_DIR` that started Trino.** The command copies that folder into the running Trino, as every Make target with `trino-auth` does. It does not notice another complete folder, whose passwords, certificate and shared secret then replace the ones of this Trino and its clients.
- **A checkout from before ODP-252 takes the user out of `password.db`**, because its Make targets rebuild that file with the two users they know. Run `make oncall-access` from an updated checkout to bring it back. The other users keep their passwords.

### Airflow

A login token lasts 24 hours, is not tied to the password and can be renewed. So a rotation deletes the user and makes another one, and a token of the deleted user is refused. The API server remembers the user of a token for 30 seconds (`[fab] cache_ttl`); `--rotate airflow` and `--remove airflow` wait that long before they end. A plain run keeps the user and its tokens.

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

The command makes them and writes each one only after the service has accepted it. They reach the containers through standard input, never as an argument. PostgreSQL gets the SCRAM verifier and not the password, so a statement log has no password in it. Trino gets a PBKDF2 entry. When a rotation fails, run the same rotation again: a run without `--rotate` would bring back the old password. When a step fails, the message has the step or PostgreSQL's error code, without the tool's output.

MinIO would let the account make access keys of its own, which survive a password change; its policy refuses that. It can still ask for a temporary token of up to seven days, with its own rights. Each run of the command ends those tokens.

## Checks

`test_oncall_access.py` and `test_trino_access_rules.py`, in `tests/unit/infrastructure/`, need no stack. `scripts/odp_218_access_check.sh` runs the command on a PostgreSQL and a MinIO of its own, in the Compose project `odp-218`, and tries each read and refusal from the host. `scripts/odp_252_access_check.sh` does the same for Trino and Airflow, in the project `odp-252`.

# PostgreSQL logical replication prerequisites

Issue: [ODP-43](https://github.com/FilipeOliveira94/open-data-platform/issues/43) · Epic: [Streaming CDC](../epics/cdc-streaming.md)

This page covers what the Compose PostgreSQL provides for change data capture: the WAL settings, which database is replicated, the two least-privilege roles and the publication. Debezium, the replication slot and the Kafka topics are in [Debezium CDC](debezium-cdc.md) (ODP-44).

## Server settings

The `postgres` service in `docker-compose.yml` starts PostgreSQL 16 with:

| Setting | Value | Why |
| --- | --- | --- |
| `wal_level` | `logical` | Logical decoding needs it. The image default is `replica`. |
| `max_slot_wal_keep_size` | `1GB` | Caps the WAL a replication slot can hold back. Without a cap, a stopped consumer keeps WAL forever and fills the disk that the Airflow metadata and the Iceberg catalog share. A slot past the cap is invalidated, and Debezium must take a new snapshot. |
| `max_wal_senders`, `max_replication_slots` | defaults (10, 10) | Enough for one Debezium connector. |

`wal_level` takes effect only on a server start. An existing stack picks it up with `docker compose up -d postgres`, which recreates the container and keeps the data volume.

## What is replicated

The server holds three databases:

| Database | Holds | Replicated |
| --- | --- | --- |
| `POSTGRES_DB` (`odp`) | the `olist_synth` OLTP source | yes, through the publication |
| `AIRFLOW_DB` (`airflow`) | Airflow metadata | no |
| `ICEBERG_CATALOG_DB` (`iceberg`) | Iceberg JDBC catalog, promotion registry (`lakehouse_state`), coverage ledger (`ingestion_state`) | no |

A publication and a logical replication slot belong to one database, so nothing outside `POSTGRES_DB` can be decoded through them. `setup-roles` refuses to run when `AIRFLOW_DB` or `ICEBERG_CATALOG_DB` equals `POSTGRES_DB`.

The source and platform state still share one server, so a server restart or a full disk affects both. A separate source server, usable beyond CDC, is planned as [ODP-127](https://github.com/FilipeOliveira94/open-data-platform/issues/127).

## Publication

`odp_cdc_olist_synth` is created `FOR TABLES IN SCHEMA olist_synth` with `publish = 'insert, update, delete, truncate'`. A table added to the schema later joins the publication without a change. Debezium in ODP-44 uses it with `publication.autocreate.mode=disabled`, so the connector never needs ownership of the tables.

The seed (`python -m open_data_platform.ingestion.olist_synth_cdc seed`) truncates the four tables, and that truncate is published. ODP-45 decides how the CDC path treats it.

Every `olist_synth` table has a primary key and the default replica identity, so an update or delete event carries the row's key. The integration test checks `pg_class.relreplident = 'd'` and the primary key of each table.

## Roles

| Role | Used by | Attributes | Privileges |
| --- | --- | --- | --- |
| `POSTGRES_USER` (`odp`) | seed, schema, role setup, Airflow, Iceberg catalog, promotion registry, coverage ledger | superuser (image default) | everything |
| `odp_source_reader` | the windowed batch extract and the `platform_env` check | `LOGIN NOREPLICATION`, `default_transaction_read_only = on` | `CONNECT` on `POSTGRES_DB`, `USAGE` on `olist_synth`, `SELECT` on its tables |
| `odp_cdc` | Debezium ([ODP-44](debezium-cdc.md)) | `LOGIN REPLICATION` | `CONNECT` on `POSTGRES_DB`, `USAGE` on `olist_synth`, `SELECT` on its tables (initial snapshot) |

Neither new role is superuser or can create databases or roles, or bypass row-level security. `ALTER DEFAULT PRIVILEGES` grants `SELECT` on tables the admin creates in `olist_synth` later.

`setup-roles` also revokes `CONNECT` and `TEMPORARY` on `AIRFLOW_DB` and `ICEBERG_CATALOG_DB` from `PUBLIC`, so the two roles cannot open a session there. The two places that create those databases (`airflow-db-create` and `medallion_build ensure-catalog`) revoke the same privileges right after `CREATE DATABASE`, so the order of setup and creation does not matter. Every platform client connects as the superuser, which the revoke does not affect.

The extract reads `ODP_SOURCE_READER_USER` and `ODP_SOURCE_READER_PASSWORD`. It fails when the password is unset and never falls back to `POSTGRES_USER`. The coverage ledger write after an extract still uses `POSTGRES_USER` on `ICEBERG_CATALOG_DB`.

## Setup

```bash
make source-roles
```

The target starts PostgreSQL, then runs `python -m open_data_platform.ingestion.olist_synth_cdc setup-roles` in the runtime image as the platform admin. `airflow-init` runs the same command, so `make airflow-up` sets the roles up too. The command:

1. applies the `olist_synth` schema (idempotent);
2. creates or updates both roles and sets their passwords;
3. grants, revokes, and creates or updates the publication.

It runs in one transaction and can be repeated: a second run leaves the same grants (integration test `test_setup_is_idempotent`).

## Passwords

`ODP_SOURCE_READER_PASSWORD` and `ODP_CDC_PASSWORD` are local placeholders in `.env.example`, the same class as `POSTGRES_PASSWORD`. Override them in `.env`, never in git.

- `setup-roles` asks libpq (`PGconn.encrypt_password`) for the SCRAM-SHA-256 verifier on the client and sends only the verifier in `CREATE ROLE` or `ALTER ROLE`, as `psql`'s `\password` does. The plain password never reaches SQL text, the server log or `pg_stat_activity`. A unit test plants both passwords and checks that no statement contains them.
- The verifier itself is in the statement text. PostgreSQL logs the text of a failed statement (`log_min_error_statement = error`), so a failed setup can write the verifier to the server log. A verifier is a salted hash that can be attacked offline, not the password; with these local placeholders that is accepted.
- PostgreSQL is published on the host port `POSTGRES_PORT`, and the placeholders are public in `.env.example`, as `POSTGRES_PASSWORD` already is. Set real values in `.env` on any machine reachable from a network.
- The CDC password reaches only `airflow-init` and the `make source-roles` container (passed by name with `-e`, not in argv). The read-only password is in the shared runtime environment because every extract task needs it.
- To rotate a password, change it in `.env` and run `make source-roles`.

## Checks

Integration tests in `tests/integration/infrastructure/test_postgres_logical_replication.py` run on temporary databases of the Compose server:

- `wal_level` is `logical` and the slot cap is `1GB`;
- the read-only role reads `olist_synth`, cannot write even after it turns read-only off, cannot create a table, and cannot connect to the platform databases;
- the CDC role creates a temporary `pgoutput` slot and decodes exactly one update through the publication, while an insert into an unpublished table is absent; it cannot write or connect to the platform databases;
- the setup is idempotent;
- one daily batch window runs on the read-only role, writes the fixture's row counts and records its coverage rows.

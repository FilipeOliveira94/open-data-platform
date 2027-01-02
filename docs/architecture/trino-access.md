# Trino access

Every Trino client authenticates with a password over HTTPS ([ADR-0030](../decisions/0030-trino-authentication.md), ODP-141). This page covers the listeners, users and rules, the setup step, rotation, and how `governed-metrics-mcp` connects.

## Listeners

| Listener | Published on the host | Serves |
| --- | --- | --- |
| HTTPS 8443 | `127.0.0.1:${ODP_TRINO_HTTPS_HOST_PORT}` (default 8443), loopback only | every user request, with a password; `trino:8443` inside Compose |
| HTTP 8080 | no | the node's own discovery and the image healthcheck; a user request gets `403 Authentication over HTTP is not enabled` |

`ODP_TRINO_HOST_PORT` (HTTP, before ODP-141) is gone. An old `.env` that still sets it has no effect, so the HTTPS port never lands on 8080 by accident.

## Users and rules

| User | Who uses it | Catalog | Access |
| --- | --- | --- | --- |
| `odp` | dbt, the medallion checks, Airflow tasks, `odp-trino` in the Trino container | `iceberg` (and every other) | everything |
| `governed-metrics-mcp` | the `governed-metrics-mcp` server on the host | `iceberg_readonly` only | `SELECT` on schemas matching `bioguardia_.*`; nothing else |
| `pipeline-oncall-agent` | the on-call agent on the host ([on-call access](oncall-access.md), ODP-252) | `iceberg_readonly` only | `SELECT` on eight finding tables, each named in its own rule; nothing else |

`docker/trino/rules.json` is Trino's file-based system access control: for each section the first rule that matches wins, names must match whole, and a user with no rule gets nothing. For `governed-metrics-mcp`:

- Catalogs: `iceberg_readonly` read-only; `iceberg`, `system` and any other catalog denied. `SHOW CATALOGS` lists `iceberg_readonly` only.
- Tables: `SELECT` on `iceberg_readonly.bioguardia_*.*`. The grant is per schema, so a new mart in a `bioguardia_` schema needs no edit. `information_schema` lists only those schemas. Bronze, Silver, `silver_audit`, `gold_audit`, `gold_staging`, `gold_shared` and the Olist Gold schemas are refused.
- No schema ownership, procedures, catalog functions (only `system.builtin`), session properties, impersonation, or view of other users' queries.

`pipeline-oncall-agent` gets the same refusals. Its rules name whole tables, so a metadata table such as `"<table>$partitions"`, which shows column bounds, is refused too. A new `fct_*findings` model fails `test_trino_access_rules.py` until it has a rule or is listed there as not for the agent.

`iceberg_readonly` (`docker/trino/catalog/iceberg_readonly.properties`) is `iceberg.properties` plus `iceberg.security=read_only`: the same tables, but the connector refuses every write, DDL and `ALTER TABLE ... EXECUTE`. The file rules alone let table procedures such as `optimize` and `expire_snapshots` run for a user with only `SELECT` (first live run of ODP-141); the read-only connector stops them. A unit test keeps the two catalog files identical apart from that line.

Two rules keep the schema grant safe:

- No schema outside BioGuardia Gold may start with `bioguardia_`. `tests/unit/infrastructure/test_trino_access_rules.py` checks the dbt project and every schema named in `src/`, `docker/spark/` and `scripts/`. ODP-97's restricted namespace gets a deny rule above the grant.
- BioGuardia Gold has no views: a Trino view runs with its owner's rights (`odp`), so one over Silver would expose it. The same test file checks it.

## Secrets

`make trino-auth` (also a prerequisite of every Make target that starts Spark, Trino or Airflow) runs `python -m open_data_platform.trino_auth setup`. It creates what is missing in `ODP_TRINO_SECRETS_DIR` (default `~/.config/odp/trino`; an absolute path, since Compose does not expand `~`) and leaves the rest alone. Directories are mode 700 and secret files 600; it refuses a directory that group or others can open. It prints names and paths, never a value.

| Path | Holds | Reaches |
| --- | --- | --- |
| `server/password.db` | PBKDF2 entries (HMAC-SHA1, 100,000 iterations) for every user | Trino |
| `server/shared-secret` | `internal-communication.shared-secret` | Trino, as an environment variable its entrypoint reads from the file |
| `server/trino.pem`, `server/trino-cert.pem` | TLS key and self-signed certificate (`trino`, `localhost`, `127.0.0.1`; 825 days) | Trino |
| `server/odp.password` | `odp` password for `odp-trino` | Trino container |
| `odp/odp.password`, `odp/trino-cert.pem` | `odp` password and certificate | `spark` and the Airflow services at `/run/odp-trino` |
| `governed-metrics-mcp/password`, `governed-metrics-mcp/trino-cert.pem` | the MCP password and certificate | never mounted; the host client reads them |
| `pipeline-oncall-agent/password`, `pipeline-oncall-agent/trino-cert.pem` | the on-call agent's password and certificate | never mounted; the agent reads them on the host |

The `trino-auth-init` service (profiles `lakehouse` and `orchestration`) runs as root once per `up`, copies `server/` into the `odp_trino_server_auth` volume (owner uid 1000, Trino) and `odp/` into `odp_trino_client_auth` (owner `AIRFLOW_UID`), mode 600. It binds the host directories with `create_host_path: false` and stops with the missing file's name when `make trino-auth` has not run. `trino`, `spark` and `airflow-scheduler` wait for it.

How each client passes the password without putting it in argv, Compose or SQL:

- dbt: `medallion_build` reads `ODP_TRINO_PASSWORD_FILE` and gives the dbt process `DBT_ENV_SECRET_TRINO_PASSWORD`, which `dbt/profiles.yml` uses (`method: ldap`, `http_scheme: https`, `cert` from `ODP_TRINO_CA_FILE`). dbt scrubs `DBT_ENV_SECRET_*` values from its logs, and the ODP-139 artifact scan also checks the published manifest for that value.
- `medallion_build.trino_scalar`: HTTPS with a Basic `Authorization` header, trusting only `ODP_TRINO_CA_FILE`. It sends the header only to the origin of its first request, and its errors name the HTTP status, never the value.
- Check scripts that run dbt with their own selection: `python -m open_data_platform.lakehouse.dbt_exec <dbt args>` in the `spark` container. It sets `DBT_ENV_SECRET_TRINO_PASSWORD` the same way and execs dbt; a unit test fails if a script under `scripts/` calls the dbt binary directly.
- Shell checks and scripts: `docker compose exec -T trino odp-trino --execute "..."`. The wrapper (`docker/trino/odp-trino.sh`) reads the password into `TRINO_PASSWORD`, which the Trino CLI reads itself. A plain `trino` call in the container uses HTTP and is refused.

### Rotation

`make trino-auth TRINO_AUTH_ARGS="--rotate governed-metrics-mcp"` replaces that password and rebuilds `password.db`; `odp`, `shared-secret` and `tls` work the same way. Trino reloads `password.db` within 5 seconds, but the copy in its volume changes only when `trino-auth-init` runs again: `docker compose --profile lakehouse up -d trino-auth-init trino`. For `pipeline-oncall-agent`, `make oncall-access ONCALL_ARGS="--rotate trino"` does both steps and tries the old and the new password. A new shared secret or certificate needs a Trino restart (`--force-recreate trino`).

## Connecting governed-metrics-mcp

From the host, with any Trino client that supports password authentication:

| Setting | Value |
| --- | --- |
| URL | `https://localhost:8443` (or `ODP_TRINO_HTTPS_HOST_PORT`) |
| User | `governed-metrics-mcp` |
| Password | contents of `~/.config/odp/trino/governed-metrics-mcp/password` (read the file; do not copy it into a config that gets committed) |
| Certificate | `~/.config/odp/trino/governed-metrics-mcp/trino-cert.pem` |
| Catalog | `iceberg_readonly` |

For example `trino.dbapi.connect(host="localhost", port=8443, user="governed-metrics-mcp", http_scheme="https", auth=BasicAuthentication(user, password), verify=cert_path, catalog="iceberg_readonly")`.

## Checks

- Unit, no stack: `test_trino_access_rules.py`, `test_trino_compose_contract.py`, `test_trino_auth_setup.py` under `tests/unit/infrastructure/`, and the `trino_scalar` and dbt tests in `tests/unit/lakehouse/test_medallion_build.py`.
- Live: `uv run pytest -m integration tests/integration/infrastructure/test_trino_auth_live.py` (needs `make trino-auth`, Trino up and BioGuardia Gold built). It checks reads, denials with an `odp` positive control, every write and table procedure on both catalogs, refused logins and impersonation, plain HTTP, and that no secret appears in Trino's logs, `docker inspect`, process argv or `system.runtime.queries`.
- A change to how clients authenticate greps every direct `dbt`, `trino` and `odp-trino` call (Makefile, `scripts/`, DAGs, tests), not only the shared helpers.

## Limits

- Self-signed certificate; clients must trust `trino-cert.pem`. It lasts 825 days and `setup` does not check its expiry: when clients start failing TLS, run `make trino-auth TRINO_AUTH_ARGS="--rotate tls"` and recreate Trino. Generating it needs OpenSSL 3 (`-noenc`).
- A Compose command that starts `trino`, `spark` or Airflow without a Make target (for example `docker compose run spark` on a fresh machine) stops on the missing secrets directory until `make trino-auth` has run once.
- Whoever can read `~/.config/odp/trino/odp/` can log in as `odp` on 8443. Those files are as private as `.env`, which already holds the MinIO root credentials that read every table directly.
- Superset (ODP-75) and JupyterLab (ODP-74) need their own users and rules when they arrive; a read-only user reads through `iceberg_readonly`, since file rules do not stop `ALTER TABLE ... EXECUTE`.

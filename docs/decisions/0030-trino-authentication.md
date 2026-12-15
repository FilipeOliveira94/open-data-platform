# ADR-0030: Every Trino client authenticates

| Field | Value |
| --- | --- |
| Status | approved |
| Date opened | 2026-12-12 |
| Date decided | 2026-12-15 |
| Owner | Filipe Oliveira |
| Index ID | D-030 |
| Related issues | ODP-141, ODP-137, ODP-97, ODP-74, ODP-75 |
| Supersedes | — |
| Superseded by | — |

## Context / problem

`governed-metrics-mcp` needs a Trino user that reads BioGuardia Gold and nothing else. Compose Trino had no authentication and published HTTP 8080 on the host, so any client could claim any user name, `odp` included: a read-only user was only a label. On a native Linux Docker engine the host also routes to the container IPs, so an unpublished but unauthenticated listener is still reachable from the host.

## Decision

Trino authenticates every user request with a password over HTTPS (port 8443, self-signed certificate). HTTP 8080 stays for the node's own discovery and the image healthcheck and refuses user requests (`allow-insecure-over-http=false`); it is not published. Two users exist:

- `odp`: dbt, the medallion checks, the Airflow tasks and the in-container CLI (`odp-trino`). Full access through the `iceberg` catalog.
- `governed-metrics-mcp`: read-only, only through the `iceberg_readonly` catalog (the same Iceberg tables with `iceberg.security=read_only`), and only on schemas matching `bioguardia_.*`.

Access is file-based system access control (`docker/trino/rules.json`): first match wins, unknown users get nothing, no impersonation, no `system` catalog, no session properties or procedures for the MCP user. The read-only catalog exists because the file rules alone let `ALTER TABLE ... EXECUTE` (optimize, expire_snapshots, remove_orphan_files, drop_extended_stats) through for a user with only `SELECT`; the first live run showed it. The connector refuses those.

Secrets live outside the repository in `ODP_TRINO_SECRETS_DIR` (default `~/.config/odp/trino`, directories 700, files 600), written by `make trino-auth`. A root one-shot service, `trino-auth-init`, copies the server files into a volume owned by uid 1000 (Trino) and the `odp` client files into a volume owned by `AIRFLOW_UID`. The MCP password is never mounted. The shared secret reaches Trino through an environment variable that its entrypoint reads from the file; dbt gets the `odp` password as `DBT_ENV_SECRET_TRINO_PASSWORD`, which dbt scrubs from logs and artifacts. No value is in Compose, argv or SQL text. Details: [`docs/architecture/trino-access.md`](../architecture/trino-access.md).

## Alternatives considered

| Option | Pros | Cons | Why not (if rejected) |
| --- | --- | --- | --- |
| A. Password only on the published HTTPS port; Compose clients keep unauthenticated HTTP 8080 | Smaller change; no client edits | On native Linux the host reaches `172.x.x.x:8080` and can claim `odp` | Filipe chose B (ODP-141 plan, Q1) |
| B. Every client authenticates (chosen) | No unauthenticated user path on any listener | dbt, the checks and about ten CLI call sites change; secrets must reach uid 50000 and uid 1000 | — |
| Rules only, MCP on the `iceberg` catalog | One catalog | Table procedures ran for the MCP user (live run) | Fails the read-only acceptance |
| bcrypt password file | Stronger hash | Needs a new dependency to write it | Trino also takes PBKDF2 (HMAC-SHA1, 100,000 iterations), which the standard library writes |

## Consequences and trade-offs

- `make trino-auth` runs before every target that starts Spark, Trino or Airflow; a stack started by hand without it stops at `trino-auth-init` with the missing file named.
- Superset (ODP-75) and JupyterLab (ODP-74) need their own users and rules. ODP-97 adds a deny rule for its restricted namespace above the MCP grant.
- The certificate is self-signed for `trino`, `localhost` and `127.0.0.1`, valid 825 days; clients trust `trino-cert.pem`. `make trino-auth TRINO_AUTH_ARGS="--rotate tls"` replaces it.
- A host process that can read the `odp` client files (the host user) can still log in as `odp` on 8443. Those files are as private as `.env`, which already holds the MinIO root credentials.

## Evidence / validation

ODP-141 PR: unit tests for the rules, the Compose wiring and the secret writer; the live suite `tests/integration/infrastructure/test_trino_auth_live.py` (reads, denials with positive controls, every write and table procedure on both catalogs, refused logins, impersonation, plain HTTP, secrets absent from logs, `docker inspect`, process argv and query text); and the existing clients run once through the new paths.

## Revisit when

- A client cannot use password authentication (for example a BI tool that needs OAuth).
- Trino adds table-procedure rules to file-based system access control, which would make the read-only catalog unnecessary.
- The platform leaves the single-host Compose setup.

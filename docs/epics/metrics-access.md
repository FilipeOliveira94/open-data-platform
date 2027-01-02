# Metrics access

Epic issue: [ODP-137](https://github.com/FilipeOliveira94/open-data-platform/issues/137) · Slug: `metrics-access`
Its issues are the epic issue's sub-issues on GitHub; this doc does not list them.

## Definition

Tools outside the platform read governed Gold metrics and build metadata without write access.

## Decisions

- 2026-12-08 (Filipe, [`docs/BIOGUARDIA.md`](../BIOGUARDIA.md)): epic created for the interfaces that the AI projects `governed-metrics-mcp` and `pipeline-oncall-agent` read. `governed-metrics-mcp` v0.1 needs three of them, all in milestone v0.3.0 BioGuardia batch Gold: dbt semantic models and metrics next to the BioGuardia Gold models, `manifest.json` and `semantic_manifest.json` published per Gold build, and a read-only Trino user limited to BioGuardia Gold.
- The interfaces read; they never write a table. Metric definitions live in the dbt project next to the models they aggregate, not in the consuming tool.
- The Gold boundary of `docs/BIOGUARDIA.md` applies to every metric: no metric is built on a column that Gold may not select.
- 2026-12-09 (Filipe, ODP-139 plan): the dbt artifacts go to a dedicated bucket, `odp-dbt-artifacts`, so a reader policy can grant one bucket. The newest 30 per-run copies are kept, by count, so storage does not depend on the build rate. The published manifest has `unit_tests` and `metadata.env` emptied; neither AI project needs unit-test fixture rows. Layout and reader contract: [`docs/architecture/dbt-artifacts.md`](../architecture/dbt-artifacts.md).

- 2026-12-15 (Filipe, ODP-141 plan): every Trino client authenticates, not only the published port, because on native Linux Docker the host reaches the container IPs ([ADR-0030](../decisions/0030-trino-authentication.md)). No admin login is meant for the host; operators use `docker compose exec trino odp-trino`. Secrets live in `~/.config/odp/trino`. `governed-metrics-mcp` gets `SELECT` on `bioguardia_*` schemas, granted per schema so new marts need no edit, through the read-only catalog `iceberg_readonly`: the file rules alone let `ALTER TABLE ... EXECUTE` run for a SELECT-only user (first live run). Setup and connection: [`docs/architecture/trino-access.md`](../architecture/trino-access.md).

- 2026-12-15 (Filipe, ODP-140 plan): the BioGuardia metrics are dbt semantic models and metrics in a `semantic.yml` next to each mart, including `mart_bioguardia_alert_response` (ODP-138); reconciliation marts have none. A measure exists only where the column adds up; the Shannon index is published as the mean of weekly per-zone-method values, and carbon stock as semi-additive (latest month per zone, summed across zones). `dbt-metricflow` is added to the runtime image so the live check compiles each metric with MetricFlow and compares it with a direct aggregate of the mart. Rules and checks: [`docs/architecture/semantic-layer.md`](../architecture/semantic-layer.md).

- 2026-12-22 (Filipe, ODP-190): the carbon stock metrics take each zone's latest measured month in the period, not its latest month, and a measurement has no age limit, because whoever asks chooses the period. This replaces the carbon rule of 2026-12-15 above. The rule lives in the semantic layer; the mart still carries nothing from another month. Details: [Carbon stock at the latest measured month](../architecture/semantic-layer.md#carbon-stock-at-the-latest-measured-month).

- 2027-01-02 (Filipe, ODP-218 plan): `pipeline-oncall-agent` gets one read-only account per service, in two parts: MinIO and PostgreSQL in ODP-218, Trino and Airflow in ODP-252.
  1. Trino: the eight finding tables, each granted by name.
  2. Airflow: the standard Viewer role.
  3. PostgreSQL: the rights that every login has through `PUBLIC` are closed. Before any change the command names each login that would lose access, and stops. The one accepted loss, which it prints: the source logins (`ODP_SOURCE_READER_USER`, `ODP_CDC_USER`) lose the databases `postgres` and `template1`, which they do not use.

  4. ODP-252 plan, same day: up to 1,250 added lines; `--rotate airflow` and `--remove airflow` wait 30 seconds, until Airflow has forgotten the old user; the command fails when the Viewer role has more rights than planned; after `--remove trino`, `make trino-auth` makes a password again until a PR takes the user out of the repository; a failed copy into Trino is said, with the command to run again.

  Accounts, rotation and removal: [`docs/architecture/oncall-access.md`](../architecture/oncall-access.md).

## Reports

None yet.

## User feedback

None recorded yet.

## Contributing factors

- Before ODP-141, Compose Trino had no authentication and published port 8080 to the host, so any client could claim any user name; a read-only user needed authentication first.
- The `pipeline-oncall-agent` interfaces (structured logs, OpenLineage, runbooks) are ODP-54, ODP-219, ODP-220, ODP-57 and ODP-217 in the `observability` epic. Its read-only accounts are ODP-218 and ODP-252 in this one.

## Limitations

- No metrics server or query API: the tools read the published files and query Trino themselves.
- The semantic manifest names catalog `iceberg`; `governed-metrics-mcp` reads `iceberg_readonly` and must map the catalog when it compiles a metric (ODP-140). MetricFlow cannot stop a reader from summing a metric over a dimension its description says to group by (method, species, check_day, and species for the occupancy camera-day counts).
- The manifest sanitizer removes known value-bearing parts and the secret scan skips values under 8 characters ([limits](../architecture/dbt-artifacts.md#what-is-removed-before-publishing)). `pipeline-oncall-agent` has a read-only MinIO account (ODP-218); any other reader of `odp-dbt-artifacts` uses the MinIO credentials of `.env`.
- A PostgreSQL database made after the last `make oncall-access` is open to every login, the on-call role included, until its `PUBLIC` rights are closed (ODP-218, [how](../architecture/oncall-access.md#rights-that-every-postgresql-login-had)).
- A checkout from before ODP-252 takes the on-call user out of Trino when one of its Make targets runs, and `make oncall-access` copies whatever complete folder `ODP_TRINO_SECRETS_DIR` names into the running Trino, as `make trino-auth` does ([both](../architecture/oncall-access.md#trino)).
- The Trino certificate is self-signed (clients trust `trino-cert.pem`), and whoever can read `~/.config/odp/trino/odp/` can log in as `odp`; those files are as private as `.env`. Superset and JupyterLab need their own Trino users later (ODP-141).

## Risks

- A metric that aggregates a column differently from the mart it describes (`hi:published-numbers`).
- A credential or a row value in a published manifest, or a read-only user that can read or write more than BioGuardia Gold (`hi:secrets`, `hi:personal-data`).

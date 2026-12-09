# Metrics access

Epic issue: [ODP-137](https://github.com/FilipeOliveira94/open-data-platform/issues/137) · Slug: `metrics-access`
Its issues are the epic issue's sub-issues on GitHub; this doc does not list them.

## Definition

Tools outside the platform read governed Gold metrics and build metadata without write access.

## Decisions

- 2026-12-08 (Filipe, [`docs/BIOGUARDIA.md`](../BIOGUARDIA.md)): epic created for the interfaces that the AI projects `governed-metrics-mcp` and `pipeline-oncall-agent` read. `governed-metrics-mcp` v0.1 needs three of them, all in milestone v0.3.0 BioGuardia batch Gold: dbt semantic models and metrics next to the BioGuardia Gold models, `manifest.json` and `semantic_manifest.json` published per Gold build, and a read-only Trino user limited to BioGuardia Gold.
- The interfaces read; they never write a table. Metric definitions live in the dbt project next to the models they aggregate, not in the consuming tool.
- The Gold boundary of `docs/BIOGUARDIA.md` applies to every metric: no metric is built on a column that Gold may not select.

## Reports

None yet.

## User feedback

None recorded yet.

## Contributing factors

- Compose Trino has no authentication today and publishes port 8080 to the host, so any client can claim any user name; a read-only user needs authentication first.
- The `pipeline-oncall-agent` interfaces (structured logs, OpenLineage, runbooks) are ODP-54, ODP-57 and ODP-59 in the `observability` epic.

## Limitations

- No metrics server or query API: the tools read the published files and query Trino themselves.

## Risks

- A metric that aggregates a column differently from the mart it describes (`hi:published-numbers`).
- A credential or a row value in a published manifest, or a read-only user that can read or write more than BioGuardia Gold (`hi:secrets`, `hi:personal-data`).

# Exploration and BI

Epic issue: [ODP-121](https://github.com/FilipeOliveira94/open-data-platform/issues/121) · Slug: `exploration-bi`
Its issues are the epic issue's sub-issues on GitHub; this doc does not list them.

## Definition

Analysts explore and chart verified Gold marts read-only through Trino in JupyterLab and Superset.

## Decisions

- 2026-12-02: epic created at the epics migration ([proposal](../history/epics-migration.md)); scope and acceptance moved from the phase-era roadmap into each issue body. Phase 8 of [`ROADMAP-phases.md`](../history/ROADMAP-phases.md) had the goal and acceptance this epic keeps.
- JupyterLab explores iteratively; Superset holds saved charts over verified Gold metrics; Grafana stays for operations; the report site publishes exported images and embeds neither ([ADR-0017](../decisions/0017-dataviz.md)).
- Spark stays the Bronze and Silver writer and dbt-trino the Gold writer: notebooks and Superset never write.
- Superset metadata lives in a PostgreSQL database that is neither `odp` nor `iceberg`.

## Reports

None yet.

## User feedback

None recorded yet.

## Contributing factors

- The site figures 1–10 come from these charts and one notebook (`report-site`).

## Limitations

- Out of scope: Superset SQL Lab as the exploration product, SSO, public embedding, row-level security as a product, new business metrics, committed notebook outputs or row extracts.

## Risks

- A chart that invents or misstates a figure (`hi:published-numbers`).

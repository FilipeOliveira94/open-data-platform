# Observability

Epic issue: [ODP-117](https://github.com/FilipeOliveira94/open-data-platform/issues/117) · Slug: `observability`
Its issues are the epic issue's sub-issues on GitHub; this doc does not list them.

## Definition

An operator can diagnose any pipeline run from structured logs, metrics, dashboards, lineage and alerts.

## Decisions

- 2026-12-02: epic created at the epics migration ([proposal](../history/epics-migration.md)); scope and acceptance moved from the phase-era roadmap into each issue body. Phase 5 of [`ROADMAP-phases.md`](../history/ROADMAP-phases.md) had the goal and acceptance this epic keeps, with the footprint work split into `footprint`.
- Metrics are measured, never invented; demonstrated lineage matches actual executions ([ADR-0009](../decisions/0009-observability.md), [ADR-0010](../decisions/0010-lineage.md)).
- Grafana is for operations, never business BI (`exploration-bi` holds Superset).
- 2026-12-02: lineage for the stream waits for its own issue (Filipe); OpenLineage starts from the batch path.

## Reports

- The P3-08 refresh records (run duration and rows read per layer) are the first data for the pipeline dashboards; figure 11 of the site comes from the dashboard.

## User feedback

None recorded yet.

## Contributing factors

- Shared logging fields (execution id, source, layer) must not carry row values or secrets (AGENTS.md §8).

## Limitations

- Stream-specific metrics wait for `cdc-streaming`.

## Risks

- Logs carrying secrets or row values about people (`hi:secrets`, `hi:personal-data`).

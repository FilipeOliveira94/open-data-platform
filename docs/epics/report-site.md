# Platform report site

Epic issue: [ODP-122](https://github.com/FilipeOliveira94/open-data-platform/issues/122) · Slug: `report-site`
Its issues are the epic issue's sub-issues on GitHub; this doc does not list them.

## Definition

The public static site on GitHub Pages reports the platform's verified results.

## Decisions

- 2026-12-02: epic created at the epics migration ([proposal](../history/epics-migration.md)); scope and acceptance moved from the phase-era roadmap into each issue body. Phase 9 (Site v1) and Refactor R1-02 of [`ROADMAP-phases.md`](../history/ROADMAP-phases.md) set its rules; each area's site update issue now sits in this epic.
- Content rule: every site change uses only facts from closed, verified issues. The site summarizes the platform; `PROJECT_STATUS.md`, the epic docs and the ADRs stay the source of truth.
- A site diagram is a branded diagram-design image, light and dark, under `docs/assets/diagrams/`, not a text or Mermaid block.
- Figure captions record the question, value, grain, what the rate excludes, the Gold table, the tool, the version and the run id; the number in the caption is the number in the image. Images show aggregates only: no order id, review text, e-mail, customer name or single-person location.
- 2026-12-02: the Home page shows milestones instead of phases.

### Pages and figures

| Page | Role |
| --- | --- |
| Home | What the platform is, current status by milestone, the on-time delivery chart |
| Architecture | Stack, medallion, contracts, batch vs stream, the read path through Trino |
| Pipeline | Ingestion to Gold, one chart per Gold domain, orchestration and CDC once verified |
| Operations | Quality, lineage, CI, resource footprint, the Grafana image |
| Reference | Links to the repository, ADRs, roadmap, setup and the figure manifest |

Figures 1–10 (Superset and JupyterLab over Gold marts) arrive with the `exploration-bi` site update; figure 11 (refresh duration per layer, Grafana) with the `observability` one. The full figure table is in [`ROADMAP-phases.md`](../history/ROADMAP-phases.md) ("Platform report site — growth scheme").

## Reports

- 2026-11-28, P9-06: live site check ([`phase-9-live-run.md`](../architecture/phase-9-live-run.md)).

## User feedback

None recorded yet.

## Contributing factors

- Each area's live run compares the site to its result and fixes any mismatch.

## Limitations

- No backend, CMS, authentication or analytics pixels; no embedded live BI.

## Risks

- A page that states a wrong number or status (`hi:published-numbers`).
- An image or caption that exposes a person (`hi:personal-data`).

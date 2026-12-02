# Changelog

Release notes, one entry per closed milestone, grouped by value. Written by the PR that closes the milestone.

## v0.1.0 Batch lakehouse and report site (2026-12-02)

Value: the batch platform runs end to end on the local stack, and a public site reports its verified results.

- Multi-source batch ingestion (historical datasets, a public API, PostgreSQL by daily and weekly window, a fictional storefront clickstream) lands auditable raw data with run metadata.
- Bronze, Silver and Gold Iceberg tables refresh incrementally from new raw objects only, with one atomic commit per table replace, executable contracts, quarantine and exact decimal money.
- Airflow runs the daily and weekly extracts with catch-up, records window coverage and reports gaps; dbt builds and reconciles Gold.
- The platform report site is live on GitHub Pages: https://filipeoliveira94.github.io/open-data-platform/
- CI skips its heavy jobs on docs-only pull requests ([ODP-109](https://github.com/FilipeOliveira94/open-data-platform/issues/109)).

History: this milestone was created at the epics migration and holds the one closed issue of the phase-era work, ODP-109. The phases before it (Phase 0 to 3, Phase 9, Refactor R1 and Phase 11 issues P11-01 to P11-04) had no GitHub issues; their scope and evidence are in [`docs/history/ROADMAP-phases.md`](docs/history/ROADMAP-phases.md) and [`docs/history/status-log.md`](docs/history/status-log.md).

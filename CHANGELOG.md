# Changelog

Release notes, one entry per closed milestone, grouped by value. Written by the PR that closes the milestone.

## v0.4.0 BioGuardia telemetry in Gold (2026-12-26)

Value: the BioGuardia telemetry stream reaches Gold beside the daily drops, with each sensor's calibration at the time of the event, a count of what the stream lost, and river levels, flood alerts and drought refreshed about every hour.

- The telemetry stream lands in Bronze at least once and reaches Silver every hour, deduplicated, with skewed clocks quarantined, readings calibrated as of the event time, and hourly aggregates per device and zone; alerts keep their own table ([ODP-98](https://github.com/FilipeOliveira94/open-data-platform/issues/98), [ODP-99](https://github.com/FilipeOliveira94/open-data-platform/issues/99), [ODP-203](https://github.com/FilipeOliveira94/open-data-platform/issues/203)).
- Five BioGuardia master tables keep their history as SCD Type 2, built from the daily snapshots; Silver takes each device's calibration from it, and Gold counts each device-day in the zone where the device was that day ([ODP-173](https://github.com/FilipeOliveira94/open-data-platform/issues/173), [ODP-174](https://github.com/FilipeOliveira94/open-data-platform/issues/174), [ODP-96](https://github.com/FilipeOliveira94/open-data-platform/issues/96), [ODP-175](https://github.com/FilipeOliveira94/open-data-platform/issues/175), [ODP-176](https://github.com/FilipeOliveira94/open-data-platform/issues/176)).
- Stream completeness (R2) compares what each device says it sent with what Silver holds, per device and UTC day, and names the cause of a difference ([ODP-142](https://github.com/FilipeOliveira94/open-data-platform/issues/142)).
- Watershed and wildfire marts, with their metrics: river levels, flood alerts and soil drought; fire detection lead times and fire risk per zone ([ODP-204](https://github.com/FilipeOliveira94/open-data-platform/issues/204), [ODP-102](https://github.com/FilipeOliveira94/open-data-platform/issues/102)).
- River levels, flood alerts and drought no longer wait for the daily drop: an hourly DAG refreshes them after each checked telemetry Silver run and marks the days without a drop as provisional, which the metrics leave out ([ODP-205](https://github.com/FilipeOliveira94/open-data-platform/issues/205)).
- Silver flags values and dates that a contract does not allow, timestamps that do not parse, and references to species or zones that do not exist; the rows stay in Silver, and Gold reports them as findings for all but eight tables, whose violations are only in Silver and staging ([ODP-158](https://github.com/FilipeOliveira94/open-data-platform/issues/158), [ODP-188](https://github.com/FilipeOliveira94/open-data-platform/issues/188), [ODP-189](https://github.com/FilipeOliveira94/open-data-platform/issues/189), [ODP-196](https://github.com/FilipeOliveira94/open-data-platform/issues/196)).
- Metrics state what they cover: Gold names a day as loaded only after every metric mart has it, carbon stock takes each zone's latest measured month, and each zone has one code at every scale ([ODP-201](https://github.com/FilipeOliveira94/open-data-platform/issues/201), [ODP-190](https://github.com/FilipeOliveira94/open-data-platform/issues/190), [ODP-200](https://github.com/FilipeOliveira94/open-data-platform/issues/200)).
- Past days of telemetry can be loaded, a week of it (scale 0.1) fits in Spark's default memory, and one durable history of 50 export days, landing to Gold, is kept for `governed-metrics-mcp` to be evaluated on ([ODP-199](https://github.com/FilipeOliveira94/open-data-platform/issues/199), [ODP-207](https://github.com/FilipeOliveira94/open-data-platform/issues/207), [ODP-187](https://github.com/FilipeOliveira94/open-data-platform/issues/187)).

Not in this release: snapshot expiry and compaction (ODP-60, ODP-104), so disk use grows with every refresh, and the outage drills (ODP-105). End-to-end exactly-once is not claimed.

## v0.3.0 BioGuardia batch Gold (2026-12-15)

Value: the 23 BioGuardia daily datasets reach reconciled Gold marts, which `governed-metrics-mcp` reads through dbt semantic models, published build manifests and a read-only Trino user.

- The two daily exports (operations and finance) land under executable contracts, the devices table's schema version 2 included, and reach Bronze and Silver with every record's lineage; Silver merges each drop incrementally and records the event days it changed ([ODP-94](https://github.com/FilipeOliveira94/open-data-platform/issues/94), [ODP-146](https://github.com/FilipeOliveira94/open-data-platform/issues/146), [ODP-95](https://github.com/FilipeOliveira94/open-data-platform/issues/95), [ODP-149](https://github.com/FilipeOliveira94/open-data-platform/issues/149), [ODP-133](https://github.com/FilipeOliveira94/open-data-platform/issues/133)).
- Gold marts cover biodiversity, patrol coverage, restoration, incidents, enforcement and deforestation alert response, with exact decimal money, quality findings, a Gold boundary test that keeps personal and free-text columns out, and a test that no published double is NaN ([ODP-103](https://github.com/FilipeOliveira94/open-data-platform/issues/103), [ODP-157](https://github.com/FilipeOliveira94/open-data-platform/issues/157), [ODP-138](https://github.com/FilipeOliveira94/open-data-platform/issues/138), [ODP-166](https://github.com/FilipeOliveira94/open-data-platform/issues/166)).
- Reconciliation proves the numbers: each drop's control totals against Bronze, every row Silver lacks explained by its rule, and every fine against its payments in exact BRL by class; every planted defect of the generated drops is found ([ODP-101](https://github.com/FilipeOliveira94/open-data-platform/issues/101)).
- Gold refreshes only the sources that changed, and quarantine staging reads only new sidecars ([ODP-147](https://github.com/FilipeOliveira94/open-data-platform/issues/147), [ODP-148](https://github.com/FilipeOliveira94/open-data-platform/issues/148)).
- Metric access: dbt semantic models and MetricFlow metrics over BioGuardia Gold, `manifest.json` and `semantic_manifest.json` published per Gold build, and Trino behind TLS and passwords with a read-only Gold user ([ODP-140](https://github.com/FilipeOliveira94/open-data-platform/issues/140), [ODP-139](https://github.com/FilipeOliveira94/open-data-platform/issues/139), [ODP-141](https://github.com/FilipeOliveira94/open-data-platform/issues/141)).

Not in this release: the telemetry stream, its completeness check (R2) and the wildfire and watershed marts are v0.4.0 (Stage 2).

## v0.2.0 PostgreSQL changes stream into the lakehouse (2026-12-08)

Value: PostgreSQL inserts, updates and deletes reach the lakehouse continuously, beside the daily and weekly batch, with their semantics written down.

- The OLTP source runs logical replication on the shared PostgreSQL server, with least-privilege roles for the batch extract and for CDC, and a WAL cap so an abandoned slot cannot fill the disk ([ODP-43](https://github.com/FilipeOliveira94/open-data-platform/issues/43)).
- Debezium Connect on the shared Kafka broker writes every `olist_synth` insert, update, delete and truncate to Kafka at least once, as JSON with exact decimals; `make cdc-demo` shows each change type ([ODP-44](https://github.com/FilipeOliveira94/open-data-platform/issues/44), [ODP-45](https://github.com/FilipeOliveira94/open-data-platform/issues/45)).
- A Spark Structured Streaming consumer applies those changes, deletes included, to its own `stream.*` Iceberg tables, ordered and deduplicated per key, with a rebuild path when it falls behind the 72-hour retention ([ODP-46](https://github.com/FilipeOliveira94/open-data-platform/issues/46)).
- The report site shows results from a fresh full lakehouse rebuild ([ODP-126](https://github.com/FilipeOliveira94/open-data-platform/issues/126)).

Not in this release: no Gold mart reads the stream tables yet, and SCD Type 2, the resilience scenarios, the batch regression check and the CDC live run moved to later work when BioGuardia batch Gold became the priority ([`docs/epics/cdc-streaming.md`](docs/epics/cdc-streaming.md)).

## v0.1.0 Batch lakehouse and report site (2026-12-02)

Value: the batch platform runs end to end on the local stack, and a public site reports its verified results.

- Multi-source batch ingestion (historical datasets, a public API, PostgreSQL by daily and weekly window, a fictional storefront clickstream) lands auditable raw data with run metadata.
- Bronze, Silver and Gold Iceberg tables refresh incrementally from new raw objects only, with one atomic commit per table replace, executable contracts, quarantine and exact decimal money.
- Airflow runs the daily and weekly extracts with catch-up, records window coverage and reports gaps; dbt builds and reconciles Gold.
- The platform report site is live on GitHub Pages: https://filipeoliveira94.github.io/open-data-platform/
- CI skips its heavy jobs on docs-only pull requests ([ODP-109](https://github.com/FilipeOliveira94/open-data-platform/issues/109)).

History: this milestone was created at the epics migration and holds the one closed issue of the phase-era work, ODP-109. The phases before it (Phase 0 to 3, Phase 9, Refactor R1 and Phase 11 issues P11-01 to P11-04) had no GitHub issues; their scope and evidence are in [`docs/history/ROADMAP-phases.md`](docs/history/ROADMAP-phases.md) and [`docs/history/status-log.md`](docs/history/status-log.md).

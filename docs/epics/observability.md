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
- 2026-12-26 (Filipe, start of v0.5.0), for the whole milestone:
  1. **ODP-54 is three PRs.** ODP-54 defines the failure line and uses it in `medallion_build`. ODP-219 (Med, Md) adds landing, the telemetry steps and a step process that dies without a line. ODP-220 (Hi, Sm) puts the log of `telemetry-bronze` in MinIO.
  2. **Retention.** Lineage events and the stream service log are kept for 30 days. Airflow task logs and the run records in PostgreSQL stay without a limit, as today.
  3. **Lineage from landing.** The landing step writes its own OpenLineage events, with the official client, and names only the files and tables it read and wrote. Spark and dbt use the official integrations, which may be added as two pinned dependencies (ODP-57).
  4. **Run records in Grafana.** Grafana reads `lakehouse_state` straight from PostgreSQL with a read-only login. Prometheus is for live state, such as Kafka and disk (ODP-56).
  5. **Alerts appear only in Grafana** in v0.5.0. No e-mail and no chat message, so no text about failures leaves the PC (ODP-59).
  6. **The alerts:** a step that failed after its last retry; a drop more than 12 hours late; the stream without progress for 15 minutes; the stream stopped for 48 hours, which leaves 24 before Kafka deletes data; Gold not rebuilt for 36 hours (ODP-59).
  7. **Raw task logs.** The account of `pipeline-oncall-agent` may read them, although Spark and dbt output in them can quote a row value (ODP-218). This holds while the data is synthetic or public, and **ends if real personal data ever enters the platform**.
- 2026-12-26 (Filipe): the order of the milestone is ODP-54, 221, 219, 220, 57, 218, 217, 55, 56, 59. ODP-221, from the [lakehouse](lakehouse.md) epic, joined it because ODP-54's live check found that a task stopped from Airflow leaves its step running. ODP-223 was split from it and can start once it is merged.
- 2026-12-26 (plan of ODP-54, no objection from Filipe): Grafana asks for a password and listens only on this PC; monitoring is its own Compose profile, off when nobody uses it; there is no lineage server; the read-only accounts of ODP-218 are created by a command, as in ODP-141; ODP-57 is Hi, because a listener on every Spark run can put SQL text and environment variables into events.
- 2026-12-27 (Filipe, plan of ODP-220), for the [log of `telemetry-bronze`](../architecture/service-log.md):
  1. Decision 7 above covers this log too, with the same end: it holds only while the data is synthetic or public.
  2. Kafka's `INFO` seek messages are left out and counted. Warnings and errors stay, and `docker logs` keeps everything.
  3. When 200 MB of logs wait for MinIO, the oldest are kept and new ordinary lines are dropped and counted. The failure line, the counts and the end line are still written.
- 2026-12-27 (Filipe, plan of ODP-57), for the [lineage events](../architecture/lineage.md):
  1. **Bronze and Silver write their own events**, with the official client, as landing does. This replaces the Spark half of decision 3 of 2026-12-26. In a test run, none of the 45 events of the official Spark integration named an Iceberg table, and a `MERGE` that failed was reported as `COMPLETE`. dbt keeps the official integration.
  2. A step killed by SIGKILL or a power loss writes no `FAIL`. Its `START` stays without an end.
  3. An event that cannot be written while the step runs is lost, and the task log has the count. Lineage never fails a step.
  4. The telemetry steps and the other sources' landings are left out, for ODP-237.
  5. Two PRs: ODP-235 has the writer and the BioGuardia landing, ODP-57 has Bronze to Gold.
- 2026-12-28 (Filipe, new estimate of ODP-57): this replaces item 5 above with three PRs. ODP-241 has Bronze and Silver, and ODP-57 keeps the Type 2 tables, quarantine and Gold. With it, for the lineage events:
  1. Bronze also names the quarantine sidecars it reads, and an event lists every delivery, without a limit.
  2. The failure line names the dataset when a delivery cannot be prepared for Bronze or a written table cannot be registered.
  3. When a step is stopped, its events go before its failure line, which can come up to 5 seconds later when MinIO hangs.
  4. Bronze and Silver report each table when it is registered, so a killed step loses fewer events.
  5. A step blocked by an open check is tested by hand: in Airflow the check task fails first.
- 2026-12-28 (Filipe, review of ODP-241, PR #242), two accepted limits of the lineage events:
  1. The audit tables that the Silver scripts write (`silver_audit.quality_counts`, `silver_audit.changed_days`) stay out of the events. They are bookkeeping, and `lakehouse_state.table_io` has them.
  2. A stopped step may end up to 9 ms after the 5 seconds of item 3 above when MinIO hangs: its process ended up to 5.009 s after SIGTERM. The 5 s wait stays. Airflow's wrapper kills the step after 10 s.
- 2027-01-01 (Filipe, review of ODP-57, PR #250), for the lineage events:
  1. A dbt step that is stopped while dbt works may have a `FAIL` without table names, even when dbt had built some tables. This is one more accepted exception of ODP-57.
  2. ODP-57 may close without a live `dbt-unit` that passes. [ODP-249](https://github.com/FilipeOliveira94/open-data-platform/issues/249) brings that evidence.
- 2027-01-02 (Filipe, ODP-255): `scd2_job.py` and `telemetry_silver.py` log Spark at `WARN` (`docker/spark/log4j2-console.properties`). The other jobs of `run_spark_kafka.sh` keep their `INFO` lines, which the service log of `telemetry-bronze` needs.
- 2026-12-27 (Filipe, follow-up of ODP-220): the `INFO` lines of Spark's `TaskSetManager`, `ShuffleBlockFetcherIterator`, `Executor` and `DataWritingSparkTask` are left out of that log and counted too. The cost is that it no longer shows when a task started and ended. A task that failed is still there ([ODP-236](../architecture/service-log.md#what-a-reader-can-rely-on)).

## Reports

- The P3-08 refresh records (run duration and rows read per layer) are the first data for the pipeline dashboards; figure 11 of the site comes from the dashboard.

## User feedback

None recorded yet.

## Contributing factors

- Shared logging fields (execution id, source, layer) must not carry row values or secrets (AGENTS.md §8).

## Limitations

- The [runbooks](../runbooks/README.md) (ODP-217) are read by `pipeline-oncall-agent`, which is evaluated on finding causes by itself. What they must not mention is in `tests/unit/infrastructure/test_runbooks.py`, and they link to no page outside their folder. They do not cover the CDC consumer, which writes no failure line.
- Stream-specific metrics wait for `cdc-streaming`.
- Prometheus has no password, so any user or program on this PC can read its [metrics](../architecture/monitoring.md#access) (ODP-55). Metrics must carry no row values.
- The 30 days of the stream service log count from its upload, so a log that waited on the checkpoint volume can exist for up to about 60 days, and stays there while the service never starts ([ODP-220](../architecture/service-log.md#the-30-days)). Nothing alerts on a failed upload.
- With the telemetry simulator running, that log grows by about 1.2 to 2 MB an hour, up to about 1.4 GB in 30 days (estimated from the size of a trigger, [ODP-236](../architecture/service-log.md#size)).
- Lineage covers the BioGuardia landing (ODP-235) and every step from Bronze to Gold (ODP-241, ODP-57). The other landings and the telemetry steps have none until ODP-237, so a Gold table of another source can be followed back to Bronze's raw objects and no further. In Gold the inputs are those a dbt model declares, and a dbt step that is stopped names no table ([Gold events](../architecture/lineage.md#what-is-in-an-event)). A missing event is not written later, and nothing alerts on one: the count is only in the task log ([when an event is missing](../architecture/lineage.md#when-an-event-is-missing)).

## Risks

- Logs carrying secrets or row values about people (`hi:secrets`, `hi:personal-data`).

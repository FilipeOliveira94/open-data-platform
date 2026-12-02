# Security and privacy

Epic issue: [ODP-120](https://github.com/FilipeOliveira94/open-data-platform/issues/120) · Slug: `security-privacy`
Its issues are the epic issue's sub-issues on GitHub; this doc does not list them.

## Definition

Secrets and personal data never reach logs, process arguments, SQL text, artifacts or Gold.

## Decisions

- 2026-12-02: epic created at the epics migration ([proposal](../history/epics-migration.md)); scope and acceptance moved from the phase-era roadmap into each issue body. It holds the Phase 6 security checks (P6-06) and the Phase 11 PII protection (P11-08).
- Runtime data exposure rules: AGENTS.md §8. Spark secrets go through `docker/spark/credentials.sh`, never `--conf`; statement builders keep row values out of SQL text, with a unit test per builder.
- BioGuardia data is synthetic; no real personal data enters the platform ([ADR-0027](../decisions/0027-bioguardia-synthetic-sources.md)).

## Reports

None yet.

## User feedback

None recorded yet.

## Contributing factors

- PII protection depends on the snapshot expiry of `footprint`: an erased person's data must also leave old snapshots.

## Limitations

- No direct identifier, free-text PII, single-person location or erased person's data may reach Gold, logs or SQL text; this is proven per issue, not assumed.

## Risks

- Secrets in argv, logs or the repository (`hi:secrets`).
- PII reaching Gold, logs or the site (`hi:personal-data`).

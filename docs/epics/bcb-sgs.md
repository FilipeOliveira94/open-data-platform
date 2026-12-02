# BCB SGS source

Epic issue: [ODP-115](https://github.com/FilipeOliveira94/open-data-platform/issues/115) · Slug: `bcb-sgs`
Its issues are the epic issue's sub-issues on GitHub; this doc does not list them.

## Definition

The BCB SGS daily series are ingested by business-day window through Bronze, Silver and Gold under their ODbL terms.

## Decisions

- 2026-12-02: epic created at the epics migration ([proposal](../history/epics-migration.md)); scope and acceptance moved from the phase-era roadmap into each issue body. It held Phase 10's source issues (P10-02, P10-04, P10-05).
- The source is BCB SGS series 1 (US dollar, selling rate) and 11 (Selic) under ODbL 1.0, compared with other candidates in ADR-0023 (planned, ODP-82), following [ADR-0018](../decisions/0018-historical-dataset-redistribution.md): exact license, official link, attribution and redistribution, each with its check date.
- No extract of the source is in version control. The source note records ODbL 1.0, the check date and the attribution to Banco Central do Brasil.
- Update pattern `incremental_window` by date, daily on business days; window union per `(codigo_serie, data)`.
- The source part does not use Data Contract CLI.

## Reports

None yet.

## User feedback

None recorded yet.

## Contributing factors

- `data-quality` uses this source for its freshness and volume checks: Friday's data is on time on Monday, and a missing business day is a gap.
- The public API is untrusted input; tests do not depend on it.

## Limitations

- Two series only.

## Risks

- Redistributing data outside its license (`hi:source-license`).
- A window write that loses or duplicates days (`hi:table-data`).

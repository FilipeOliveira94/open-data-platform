# Epics migration: FilipeOliveira94/open-data-platform

<!-- The audit thread's proposal and, once Filipe approves it, the mapping file that `change-ledger migrate --plan` applies.
     Keep every section, in this order, with these headings and columns, so the five proposals read side by side.
     Rules: ~/.agents/claude/frameworks/epics-migration.md. migrate reads only the header list and the tables of sections 3–6. -->

- **Repo:** FilipeOliveira94/open-data-platform
- **Prefix:** ODP
- **Hi areas:** table-data, cdc-semantics, personal-data, secrets, published-numbers, source-license, agent-ci

## 1. Summary

| Measure | Count |
| --- | --- |
| Issues, open | 66 |
| Issues, closed | 1 |
| Epics proposed (new / from existing issues) | 12 / 0 |
| Milestones open / closed | 3 / 1 |
| keep | 25 |
| later | 36 |
| merge | 0 |
| not-planned | 6 |
| completed (commit found) | 0 |
| flag | 0 |
| Labels renamed / deleted / kept | 1 / 10 / 0 (plus 6 `phase:*` deleted unlisted) |

A data platform built in phases: Phases 0–3, 9, R1 and P11-01 to P11-04 shipped before GitHub issues existed (they stay in `docs/history/ROADMAP-phases.md`), and the 66 open issues are the rows of Phases 4, 5, 6, 8, 10 and 11, one per roadmap row with the row's acceptance in the body. The proposal groups them into 12 area epics, opens three versioned milestones (v0.2 CDC, v0.3 observability and footprint, v0.4.0 BioGuardia to Silver) after the closed historical v0.1, and puts everything else in later. The six "Phase N documentation and status" issues close as not planned, because the milestone-close step now does their work; their site-fix duty moves into the six live runs, which get their own titles. Updated 2026-12-02 with Filipe's answers and the cross-repo decisions (round 2).

## 2. Project block

| Line | Value | Why |
| --- | --- | --- |
| Framework | epics | Migration to the epics framework (agent-config #30) |
| ID prefix | ODP | Assigned prefix |
| Hi areas | table-data, cdc-semantics, personal-data, secrets, published-numbers, source-license, agent-ci | Splits today's "Hi risk here" line, with the shared names where the concern is shared. `table-data`: a write, merge, delete, backfill or retention job that can silently lose or corrupt table data. `cdc-semantics`: CDC duplicates, deletes, ordering and replay. `personal-data`: PII or row values about people reaching query text, logs, artifacts, the site or Gold (§8). `secrets`: credentials reaching argv, `--conf`, logs or the repo (§8). `published-numbers`: anything that changes a number the README, the site or Gold publishes. `source-license`: adopting or redistributing a source dataset (license, attribution; P1-01 and P10-02 were rated Hi for this). `agent-ci`: agent rules and CI gates (every repo; no open issue carries it yet) |
| Release notes | CHANGELOG.md, English | Default; no end users beyond readers of the report site |
| Extra labels | - | No label outside the scheme is kept |

## 3. Labels

| Action | Label | New name | Issues |
| --- | --- | --- | --- |
| rename | bug | type:fix | 0 |
| delete | accessibility | | 0 |
| delete | documentation | | 0 |
| delete | duplicate | | 0 |
| delete | enhancement | | 0 |
| delete | good first issue | | 0 |
| delete | help wanted | | 0 |
| delete | invalid | | 0 |
| delete | question | | 0 |
| delete | wontfix | | 0 |

## 4. Milestones

The repo has no milestones and no releases. All four are created, versioned in delivery order; the closed v0.1 records past work and holds the one closed issue (#109).

| Action | Title | New title | State | Due | Value delivered |
| --- | --- | --- | --- | --- | --- |
| create | v0.2.0 Streaming CDC beside batch | | open | | PostgreSQL inserts, updates and deletes reach the lakehouse continuously, with stated semantics, while the daily and weekly batch keep working |
| create | v0.3.0 Measured, observable platform | | open | | An operator can diagnose a failed or slow run from logs, metrics and lineage, and knows what the local stack costs to run |
| create | v0.4.0 BioGuardia feeds in Silver | | open | | The 24M-row daily exports and the 1M-events-an-hour telemetry stream land in Bronze and Silver with their change types, deletes and SCD Type 2 dimensions |
| create | v0.1.0 Batch lakehouse and report site | | closed | | The batch lakehouse runs daily and weekly on Airflow with quality gates, and a public site reports its verified results (Phases 0–3 and 9, R1, P11-01 to P11-04, P6-11) |

## 5. Epics

| Slug | Issue | Title | Definition |
| --- | --- | --- | --- |
| cdc-streaming | new | Streaming CDC | PostgreSQL row changes reach the lakehouse continuously through logical replication, Debezium, Kafka and Spark Structured Streaming with explicit delete, duplicate, ordering and replay semantics. |
| data-quality | new | Data quality gates | Readers rely only on Silver and Gold tables that passed executable contract checks for schema, quality, freshness and volume. |
| bcb-sgs | new | BCB SGS source | The BCB SGS daily series are ingested by business-day window through Bronze, Silver and Gold under their ODbL terms. |
| lakehouse | new | Lakehouse table writes | Bronze, Silver and Gold tables are written and refreshed so that a reader never sees a partial or unaudited table. |
| observability | new | Observability | An operator can diagnose any pipeline run from structured logs, metrics, dashboards, lineage and alerts. |
| footprint | new | Resource footprint | The resources the local stack uses are measured and kept within stated bounds. |
| ci-testing | new | CI and test automation | Every pull request is gated by automated checks, and recovery paths have recorded test evidence. |
| security-privacy | new | Security and privacy | Secrets and personal data never reach logs, process arguments, SQL text, artifacts or Gold. |
| exploration-bi | new | Exploration and BI | Analysts explore and chart verified Gold marts read-only through Trino in JupyterLab and Superset. |
| report-site | new | Platform report site | The public static site on GitHub Pages reports the platform's verified results. |
| bioguardia-ingest | new | BioGuardia ingestion | The BioGuardia daily exports and telemetry stream land in Bronze and Silver with their change types, deletes and history intact. |
| bioguardia-gold | new | BioGuardia Gold | BioGuardia Gold answers the agency's use cases from reconciled data. |

## 6. Issues

Sorted by Action (keep, later, merge, not-planned, completed, flag), then Epic, then issue number.

| Issue | Action | Title | Epic | Type | Risk | Size | Hi | Milestone | Blocked by | Commit | Into | Body | Comment |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| #94 | keep |  | bioguardia-ingest | planned | Hi | Lg | table-data | v0.4.0 BioGuardia feeds in Silver |  | | | docs/history/issue-bodies/94.md | |
| #95 | keep |  | bioguardia-ingest | planned | Hi | Lg | table-data | v0.4.0 BioGuardia feeds in Silver | #94 | | | roadmap | |
| #96 | keep |  | bioguardia-ingest | planned | Hi | Md | table-data | v0.4.0 BioGuardia feeds in Silver | #95 | | | roadmap | |
| #98 | keep |  | bioguardia-ingest | planned | Hi | Lg | table-data | v0.4.0 BioGuardia feeds in Silver |  | | | docs/history/issue-bodies/98.md | |
| #99 | keep |  | bioguardia-ingest | planned | Hi | Lg | table-data | v0.4.0 BioGuardia feeds in Silver | #96, #98 | | | roadmap | |
| #43 | keep |  | cdc-streaming | planned | Med | Sm |  | v0.2.0 Streaming CDC beside batch |  | | | docs/history/issue-bodies/43.md | |
| #44 | keep |  | cdc-streaming | infrastructure | Med | Md |  | v0.2.0 Streaming CDC beside batch | #43 | | | docs/history/issue-bodies/44.md | |
| #45 | keep |  | cdc-streaming | planned | Hi | Md | cdc-semantics | v0.2.0 Streaming CDC beside batch | #44 | | | roadmap | |
| #46 | keep |  | cdc-streaming | planned | Hi | Lg | cdc-semantics | v0.2.0 Streaming CDC beside batch | #45 | | | docs/history/issue-bodies/46.md | |
| #47 | keep |  | cdc-streaming | maintenance | Lo | Sm |  | v0.2.0 Streaming CDC beside batch | #45, #46 | | | roadmap | |
| #48 | keep |  | cdc-streaming | planned | Hi | Md | cdc-semantics | v0.2.0 Streaming CDC beside batch | #46, #47 | | | roadmap | |
| #49 | keep |  | cdc-streaming | planned | Med | Sm |  | v0.2.0 Streaming CDC beside batch | #46 | | | roadmap | |
| #50 | keep |  | cdc-streaming | planned | Hi | Lg | table-data | v0.2.0 Streaming CDC beside batch | #46, #47 | | | docs/history/issue-bodies/50.md | |
| #52 | keep | CDC live run and consistency check | cdc-streaming | research | Med | Md |  | v0.2.0 Streaming CDC beside batch | #46, #48, #49, #51 | | | docs/history/issue-bodies/52.md | |
| #109 | keep |  | ci-testing | infrastructure | Med | Sm |  | v0.1.0 Batch lakehouse and report site |  | | |  | |
| #58 | keep |  | footprint | research | Med | Md |  | v0.3.0 Measured, observable platform |  | | | docs/history/issue-bodies/58.md | |
| #60 | keep |  | footprint | optimization | Hi | Md | table-data | v0.3.0 Measured, observable platform | #58 | | | docs/history/issue-bodies/60.md | |
| #54 | keep |  | observability | infrastructure | Hi | Md | secrets, personal-data | v0.3.0 Measured, observable platform |  | | | docs/history/issue-bodies/54.md | |
| #55 | keep |  | observability | infrastructure | Med | Md |  | v0.3.0 Measured, observable platform | #54 | | | roadmap | |
| #56 | keep |  | observability | infrastructure | Med | Md |  | v0.3.0 Measured, observable platform | #55 | | | roadmap | |
| #57 | keep |  | observability | infrastructure | Med | Md |  | v0.3.0 Measured, observable platform |  | | | docs/history/issue-bodies/57.md | |
| #59 | keep |  | observability | infrastructure | Med | Sm |  | v0.3.0 Measured, observable platform | #56 | | | roadmap | |
| #62 | keep | Observability and footprint live run and consistency check | observability | research | Med | Md |  | v0.3.0 Measured, observable platform | #56, #57, #58, #59, #60, #61 | | | docs/history/issue-bodies/62.md | |
| #51 | keep |  | report-site | visibility | Med | Sm |  | v0.2.0 Streaming CDC beside batch | #47, #48, #49, #50 | | | roadmap | |
| #61 | keep |  | report-site | visibility | Hi | Sm | published-numbers | v0.3.0 Measured, observable platform | #56, #57, #58, #59, #60 | | | roadmap | |
| #82 | later |  | bcb-sgs | research | Hi | Sm | source-license | - |  | | | docs/history/issue-bodies/82.md | |
| #84 | later |  | bcb-sgs | planned | Hi | Md | table-data | - | #83 | | | roadmap | |
| #85 | later |  | bcb-sgs | planned | Hi | Md | table-data | - | #84 | | | roadmap | |
| #101 | later |  | bioguardia-gold | planned | Hi | Md | published-numbers | - | #95, #99 | | | roadmap | |
| #102 | later |  | bioguardia-gold | planned | Hi | Lg | published-numbers | - | #97, #99, #101 | | | roadmap | |
| #103 | later |  | bioguardia-gold | planned | Hi | Lg | published-numbers | - | #95, #97 | | | roadmap | |
| #107 | later | BioGuardia live run and consistency check | bioguardia-gold | research | Med | Md |  | - | #105, #106 | | | docs/history/issue-bodies/107.md | |
| #104 | later |  | bioguardia-ingest | optimization | Hi | Md | table-data | - | #60, #98 | | | roadmap | |
| #105 | later |  | bioguardia-ingest | planned | Hi | Md | table-data | - | #94, #95, #96, #97, #98, #99, #100, #101, #102, #103, #104 | | | roadmap | |
| #64 | later |  | ci-testing | infrastructure | Med | Sm |  | - |  | | | docs/history/issue-bodies/64.md | |
| #65 | later |  | ci-testing | infrastructure | Med | Md |  | - | #64 | | | roadmap | |
| #66 | later |  | ci-testing | infrastructure | Med | Md |  | - |  | | | docs/history/issue-bodies/66.md | |
| #67 | later |  | ci-testing | infrastructure | Med | Md |  | - | #48 | | | roadmap | |
| #71 | later | CI and security live run and consistency check | ci-testing | research | Med | Sm |  | - | #64, #65, #66, #67, #68, #69, #70 | | | docs/history/issue-bodies/71.md | |
| #81 | later |  | data-quality | research | Med | Sm |  | - |  | | | docs/history/issue-bodies/81.md | |
| #83 | later |  | data-quality | planned | Med | Md |  | - | #81, #82 | | | docs/history/issue-bodies/83.md | |
| #86 | later |  | data-quality | planned | Med | Md |  | - | #81, #85 | | | roadmap | |
| #87 | later |  | data-quality | planned | Med | Md |  | - | #81, #86 | | | roadmap | |
| #88 | later |  | data-quality | planned | Med | Md |  | - | #86, #87 | | | roadmap | |
| #89 | later |  | data-quality | planned | Med | Md |  | - | #88 | | | roadmap | |
| #90 | later |  | data-quality | planned | Med | Md |  | - | #88 | | | roadmap | |
| #92 | later | Contracts live run and consistency check | data-quality | research | Med | Md |  | - | #89, #90, #91 | | | docs/history/issue-bodies/92.md | |
| #73 | later |  | exploration-bi | research | Med | Md |  | - |  | | | docs/history/issue-bodies/73.md | |
| #74 | later |  | exploration-bi | planned | Med | Md |  | - | #73 | | | roadmap | |
| #75 | later |  | exploration-bi | infrastructure | Med | Md |  | - | #73 | | | roadmap | |
| #76 | later |  | exploration-bi | planned | Hi | Md | published-numbers | - | #75 | | | docs/history/issue-bodies/76.md | |
| #77 | later |  | exploration-bi | maintenance | Lo | Sm |  | - | #74, #76 | | | roadmap | |
| #79 | later | Exploration and BI live run and consistency check | exploration-bi | research | Med | Md |  | - | #74, #76, #77, #78 | | | docs/history/issue-bodies/79.md | |
| #100 | later |  | footprint | optimization | Med | Md |  | - | #95, #99 | | | roadmap | |
| #69 | later |  | lakehouse | planned | Hi | Lg | table-data | - |  | | | docs/history/issue-bodies/69.md | |
| #70 | later |  | report-site | visibility | Med | Sm |  | - | #64, #65, #66, #67, #68, #69 | | | roadmap | |
| #78 | later |  | report-site | visibility | Hi | Sm | published-numbers | - | #74, #76, #77 | | | roadmap | |
| #91 | later |  | report-site | visibility | Med | Sm |  | - | #89, #90 | | | roadmap | |
| #106 | later |  | report-site | visibility | Hi | Sm | published-numbers, personal-data | - | #105 | | | roadmap | |
| #68 | later |  | security-privacy | security | Hi | Md | secrets | - | #64 | | | roadmap | |
| #97 | later |  | security-privacy | security | Hi | Lg | personal-data | - | #60, #95, #96 | | | roadmap | |
| #53 | not-planned | | | | | | | | | | | | Superseded by the epics framework (agent-config #30): the milestone-close PR updates PROJECT_STATUS.md, writes the release notes and walks the risk checklist, and the live run of this area (P4-09 #52) records and fixes the site comparison. Old scope: docs/history/ROADMAP-phases.md. |
| #63 | not-planned | | | | | | | | | | | | Superseded by the epics framework (agent-config #30): the milestone-close PR updates PROJECT_STATUS.md, writes the release notes and walks the risk checklist, and the live run of this area (P5-08 #62) records and fixes the site comparison. Old scope: docs/history/ROADMAP-phases.md. |
| #72 | not-planned | | | | | | | | | | | | Superseded by the epics framework (agent-config #30): the milestone-close PR updates PROJECT_STATUS.md, writes the release notes and walks the risk checklist, and the live run of this area (P6-07 #71) records and fixes the site comparison. Old scope: docs/history/ROADMAP-phases.md. |
| #80 | not-planned | | | | | | | | | | | | Superseded by the epics framework (agent-config #30): the milestone-close PR updates PROJECT_STATUS.md, writes the release notes and walks the risk checklist, and the live run of this area (P8-06 #79) records and fixes the site comparison. Old scope: docs/history/ROADMAP-phases.md. |
| #93 | not-planned | | | | | | | | | | | | Superseded by the epics framework (agent-config #30): the milestone-close PR updates PROJECT_STATUS.md, writes the release notes and walks the risk checklist, and the live run of this area (P10-11 #92) records and fixes the site comparison. Old scope: docs/history/ROADMAP-phases.md. |
| #108 | not-planned | | | | | | | | | | | | Superseded by the epics framework (agent-config #30): the milestone-close PR updates PROJECT_STATUS.md, writes the release notes and walks the risk checklist, and the live run of this area (P11-17 #107) records and fixes the site comparison. Old scope: docs/history/ROADMAP-phases.md. |

## 7. Questions for Filipe

Answered by Filipe on 2026-12-02 (with the cross-repo decisions in `~/.local/share/epics-framework/decisions-2.md`). The rows above apply each answer.

1. **Open milestones and order** (#43–#62, #94–#99): (a) CDC, then observability and footprint, then BioGuardia to Silver, versioned v0.2, v0.3, v0.4.
2. **Past work without issues:** no backfill. The rows stay in `docs/history/ROADMAP-phases.md` and the `CHANGELOG.md` history entry; the closed v0.1 holds #109 only.
3. **Phase documentation issues** (#53, #63, #72, #80, #93, #108): not planned. The six live runs (#52, #62, #71, #79, #92, #107) take "fix and redeploy any site mismatch" into their acceptance (body files) and get their own titles.
4. **BCB SGS and write-audit-publish:** separate epics `bcb-sgs` (#82, #84, #85) and `lakehouse` (#69); an epic never mixes two objectives. 12 epics; `lakehouse` has one issue (W1 accepted).
5. **Hi areas:** `personal-data` and `secrets` replace `data-exposure`; `agent-ci` added; `table-data`, `cdc-semantics`, `published-numbers`, `source-license` kept.
6. **Type rules:** pipelines are product (`planned`); live runs are `research`; retention and skew (#60, #100, #104) are `optimization`.
7. **Conditional dependencies:** #67 blocked by #48; #57 without a Phase 4 dependency.
8. **Ledger row #282** (P4-01, scrapped plan): dropped (`abandoned`) on 2026-12-02.

## 8. Validation

`change-ledger migrate --plan docs/history/epics-migration.md` (dry run, 2026-12-02, agent-config `main` after #32):

```text
FilipeOliveira94/open-data-platform: 403 changes to make, 13 warnings, 0 errors; run again with --yes to apply
```

| Part | Changes |
| --- | --- |
| Labels | rename `bug` → `type:fix`; reset colour and description of the 6 `risk:`/`size:` labels; create 8 `type:`, `epic`, `needs:filipe`, `blocked`, 12 `epic:` and 7 `hi:` labels; delete 9 unused defaults and 6 `phase:*` |
| Milestones | create v0.2.0, v0.3.0, v0.4.0 open and v0.1.0 closed |
| Epics | create 12 epic issues |
| Issues | 61 issues: labels, `Formerly <old ID>` comment, title (6 live runs get new text), body, parent epic, milestone (25), blocked-by links; 6 issues: not-planned comment |
| For Filipe | `gh issue close` (not planned) for #53, #63, #72, #80, #93, #108 |

Warnings that stay:

| Warning | Issues | Why it stays |
| --- | --- | --- |
| W7 | #43, #54, #57, #58, #64, #66, #69, #73, #81, #82, #94, #98 | Every dependency in their old `Depends on` is already met: done rows (P0-10, P0-12, P3-11, P3-16, P11-02, P11-04) or verified phases (1, 2, 3). Each body file has a `## Dependencies` section that records this, so Blocked by stays empty. #57's conditional "and 4 if streaming" was dropped by Filipe (section 7, answer 7). `migrate` warns whenever an old `Depends on` exists and Blocked by is empty, even when a Body file covers it |
| W1 | `lakehouse` (1 issue, #69) | Filipe: an epic never mixes two clearly distinct objectives (section 7, answer 4; decision 13) |

Bodies checked with `--show-body`, one per shape:

| Shape | Issue | Result |
| --- | --- | --- |
| `roadmap` | #45 | Scope = title, Acceptance = old row, Notes = "Scope moved …" |
| Body file, links made absolute | #43 | the review link points to `blob/main/docs/history/reviews/…` |
| Body file, dependencies met | #57 | `## Dependencies` above Notes |
| Body file, live run | #52 | new Scope, site-fix sentence in Acceptance |
| Body file, corrected count | #83 | "18 existing contracts" |

**Why 24 body files:**
- The old roadmap's acceptance cells use repo-relative links (`docs/reviews/…`, `docs/architecture/…`), and `Body: roadmap` copies them as they are. On a GitHub issue, those links resolve against the issue URL and break. Today's issue bodies use absolute links.
- The body files for #43, #44, #46, #50, #60, #66, #69 and #76 make those links absolute and point them at the post-migration paths (`docs/history/reviews/`). Those paths resolve once the docs PR merges.
- The fix belongs in `migrate`, which should make relative links absolute; this is reported to the agent-config thread.

## 9. Docs

| File | Action | Target |
| --- | --- | --- |
| ROADMAP.md | copy, frozen (before the rewrite) | docs/history/ROADMAP-phases.md (done in this branch) |
| ROADMAP.md | rewrite from template | ROADMAP.md |
| PROJECT_STATUS.md | copy, frozen (phase baselines) | docs/history/PROJECT_STATUS-phases.md |
| PROJECT_STATUS.md | rewrite from template | PROJECT_STATUS.md |
| docs/status-log.md | move, frozen | docs/history/status-log.md |
| docs/project-genesis.md | move, frozen (already has a historical banner) | docs/history/project-genesis.md |
| docs/reviews/2026-11-21-verified-issues-review.md | move, frozen | docs/history/reviews/2026-11-21-verified-issues-review.md |
| ROADMAP.md "Pipeline design checklist" | move (it is a rule, not an attribute; AGENTS.md §6 points to it) | docs/pipeline-design-checklist.md |
| ROADMAP.md phase Goal, Out of scope, phase acceptance, Phase 11 pipeline rules, Target update patterns, site growth scheme and figure table, Candidates, Source refresh matrix | split by area into the epic docs (the refresh matrix gets the R1-03 names) | docs/epics/<slug>.md |
| — | new, from template | docs/epics/<slug>.md (one per epic, 12) |
| — | new | CHANGELOG.md (one entry for the closed milestone) |
| AGENTS.md | block lines from section 2; §3, §6, §12 phase rules become milestone rules; status-log entries stop | AGENTS.md |
| docs/agent-workflow.md | phase wording becomes milestone and epic wording | docs/agent-workflow.md |
| README.md, site/README.md, docs/architecture/*, DECISIONS.md | fix the stale lines found in the audit (section 10) | same files |
| tests/unit/site/test_site_content.py, tests/unit/infrastructure/test_r1_03_rename.py, site/src/content/docs/index.mdx | follow the new ROADMAP.md (section 10, prerequisite 1) | same files |
| docs/history/issue-bodies/*.md | new: 24 body files (#83 count corrected to 18; six live runs with new Scope and site-fix duty; absolute links; met dependencies recorded) | stays, frozen |

## 10. Risks and notes

**Order:**
1. Prerequisite PR #112 adds the shared PR-text check. No script or workflow reads labels or milestones.
2. After #112 merges, Filipe says yes, and then `migrate --yes` runs. Its new epic issues take the next free numbers, #113 or later.
3. The docs PR follows `migrate --yes`. The epic docs and the new `ROADMAP.md` need the epic issue numbers that only `migrate --yes` creates. The roadmap-reading tests change in the same commit as the new `ROADMAP.md`.

**Prerequisites for the docs PR (repo-specific blockers):**

1. **Tests and the site read the old roadmap** (fixed in the docs PR, or a prerequisite PR if cleaner, per Filipe). `tests/unit/site/test_site_content.py` parses `## Phase overview` (`| Phase |` rows) and every `| P\d+-\d\d |` row's Status column. It checks that the site Home status table (`site/src/content/docs/index.mdx:17`) matches the overview, and that "planned" sentences on the site name unverified items. The new ROADMAP.md has neither, so the docs PR has to rewrite those two tests (milestone and issue status instead of phases) and the Home table. The PR is then no longer docs-only: full CI runs, and `code-reviewer` applies.
2. **The R1-03 rename test scans tracked files.** `tests/unit/infrastructure/test_r1_03_rename.py` fails on `postgres_oltp` names outside listed historical files. The frozen `docs/history/ROADMAP-phases.md` and `docs/history/status-log.md` hold them, so `docs/history/` joins `HISTORICAL_PREFIXES`, and the moved paths replace the old ones in `HISTORICAL_FILES`.
3. **`tests/unit/infrastructure/test_ci_docs_skip.py`** requires every test that reads Markdown (`ROADMAP`, `DECISIONS`, `docs/`) to carry `pytest.mark.docs`. The rewritten tests keep the mark.
4. **Links into moved files.** About 20 Markdown files link `docs/status-log.md` and `ROADMAP.md#…` phase anchors, and ADRs cite roadmap phase sections. The docs PR rewrites them, and a link check runs before the PR.

**Other notes:**

- **Bodies.** Every open issue already carries its roadmap row's acceptance verbatim (links made absolute), but no `## Scope`. `Body: roadmap` adds `## Scope` (empty: the old rows have no Scope column) and `## Acceptance` above the old body. The phase-level Goal and acceptance live only in the old roadmap; the epic docs carry them. #83 uses a body file that corrects "19 existing contracts" to 18, and the six live runs use body files that add the site-fix duty. Decision 8 of round 2 (Scope = title when the old roadmap has none; strip stale lines such as "Source of truth: ROADMAP.md" from the kept notes) lands in `migrate` with the agent-config follow-up; the body files already follow it.
- **Titles.** All 61 retitled issues lose their legacy ID (`P4-01: …` → `ODP-43: …`), and a `Formerly P4-01: …` comment keeps it searchable. The six live runs get their own titles (for example #52 "CDC live run and consistency check"); every other title keeps its text.
- **#109 (P6-11)** carries no labels today. Its row sets Med/Sm, the roadmap's expected rating, which the ledger also records as seen.
- **Dependencies.** "Blocked by" comes from each issue's "Depends on" cell, keeping links between open issues only. Dependencies on done rows (P0-10, P2-01, P3-*, P9-05, P11-02 to P11-04, "Phase 3") are already met and are dropped. Ranges ("P11-05 to P11-15") are expanded without the live runs they span (the old "P6-01 to P6-09" also covered P6-07, which itself depends on P6-10, a cycle), and links to the six not-planned issues are dropped. Issue numbers were created in each phase's suggested order, so "dependencies first, then issue number" reproduces every old order list.
- **Stale items fixed in the docs PR** (audit evidence; history files stay frozen):
  - The P6-11 row says "Not started", but the issue is closed by #111.
  - The roadmap's cross-cutting "Language" row says Portuguese; AGENTS.md says English.
  - The roadmap "Estimated window" is out of date.
  - README :25 and :12 contradict the code.
  - README :233 describes the old CI.
  - The Node version differs between README and site/README.
  - `site/README.md` cites PROJECT_STATUS as the fact source.
  - `phase-2-lakehouse.md` describes FULL_OVERWRITE, which P3-13 superseded.
  - `bronze-layer.md` and `silver-layer.md` still call ADR-0012 "proposed".
  - The BioGuardia docs give the issue range and status P11-01 to P11-18.
  - DECISIONS.md has D-007 Implemented "—", D-012 "OLTP operations", D-015 "IaC", and D-022/D-023 reserved with no note.
  - PROJECT_STATUS still has `extract_postgres_oltp`, the Phase 11 row, a stale Latest validation, and a future-tense weekly run.
- **Main checkout.** `/home/filipe/open-data-platform` is on `feat/p11-04-spark-kafka-proof`, clean. PR #41 merged it, and it has 0 commits that are not on `main`. Old worktrees `ci/p6-11-docs-only-skip`, `docs/agent-config-sync` and `odp-site-3d` are fully merged too. None of them affects the migration.
- **For comparing proposals:** this repo has no milestones, no closed-without-PR issues, no merges and no flags. Every judgment call was a question in section 7, now answered.

# Open Data Platform — Agent Instructions

## 1. Project Goal

Build a reproducible open-source data platform that supports local development on Windows 11 through WSL2 and Docker Compose. The core is open source only and has no cloud deployment path ([ADR-0029](docs/decisions/0029-open-source-only-platform.md)).

The platform demonstrates:
- Multiple source ingestion: historical datasets, APIs, PostgreSQL, and a fictional storefront clickstream.
- Batch processing and CDC/streaming.
- A lakehouse with Bronze, Silver and Gold layers.
- Apache Airflow orchestration and dbt analytics.
- Data quality, lineage, observability, and a measured local resource footprint with the machine cost to run it.
- Automated testing and CI/CD.

What it is for, who it serves and the principles that settle trade-offs: [docs/PRODUCT.md](docs/PRODUCT.md).

## 2. Working Language

- Use English for everything: replies to Filipe (he may write in Portuguese), code, identifiers, comments, commit messages, PRs and documentation.
- Explain architectural decisions and trade-offs clearly.

## 3. Mandatory Workflow

For each task:

1. Inspect the existing codebase and current project documentation.
2. Read the GitHub issue (scope and acceptance), its epic doc in `docs/epics/`, `PROJECT_STATUS.md`, `ROADMAP.md` and relevant ADRs.
3. Check the issue's milestone and dependencies. Identify dependencies, assumptions, risks and acceptance criteria.
4. Check the issue's Size and Risk (see "Size and risk" below) and plan it. Hi risk or Lg size: present the plan in the thread and stop until Filipe approves it. Anything else: implement after planning. The plan cites the milestone's decisions in the epic doc and asks Filipe only what they and the issue leave open.
5. Implement the smallest coherent increment. When extracting repeated logic or choosing module boundaries (ingestion sources, Spark jobs, statement builders), use the `module-boundaries` skill; the principles in §4 take precedence.
6. Run relevant tests, linting and validation commands, then the [`verify` skill](.claude/skills/verify/SKILL.md) on any change to pipelines, models, the stack or the report site.
7. Inspect the results and fix regressions caused by the changes.
8. Run the review gates in "Agent workflow" below and fix blocking findings.
9. Update documentation, the epic doc when a decision or limitation outlives the PR, and `PROJECT_STATUS.md` when the current state changes (§12).
10. Commit on the issue branch, push it and open a PR to `main` (see §13), then report to Filipe: the PR link, the last commit hash, changed files, commands executed, test results, reviewer verdicts, limitations and the next step.
11. Filipe reviews the PR and merges it. GitHub deletes the merged branch automatically.

### Size and risk (in force since 2026-11-24)

- Every issue carries a Size (Sm, Md, Lg) and a Risk (Lo, Med, Hi) on the scale in `~/.agents/claude/workflow.md`, as `risk:` and `size:` labels and in the roadmap's "Expected/Seen Risk" and "Expected/Seen Size" columns; until an issue has one, Claude rates it in the plan.
- The roadmap changes at milestone start and end ("Roadmap and ratings" in `~/.agents/claude/frameworks/epics.md`). Other issue PRs leave `ROADMAP.md` alone, except a new issue's row and a row whose scope Filipe changed; their ratings go to the ledger through `change-ledger finish`.
- **Lo or Med risk at Sm or Md size:** Claude plans and implements straight through to the PR (§13), keeping the review gates ("Plan stops" in "Agent workflow" below).
- **Hi risk or Lg size:** Claude plans and STOPS: it runs `po-reviewer` on the plan, presents the plan with its verdict in the thread and waits for Filipe's approval before touching code. Approval arrives in the same thread, sometimes with adjustments. The thread runs at Opus high effort, set when it starts; Claude never switches its model or effort by itself; a switch happens only when Filipe decides it, except the weekly-limit handoff to Codex (§13). A Hi-risk plan names what could go silently wrong and the tests written first; an Lg plan proposes a split ("Size cap" in "Agent workflow" below).
- Claude may raise a rating while planning and says why; it never lowers one without Filipe.

### Agent workflow

Language, size and risk, review gates and model policy: `~/.agents/claude/workflow.md` (repo `FilipeOliveira94/agent-config`).

- **Profile:** reviewed
- **Language:** English for everything.
- **Framework:** epics
- **ID prefix:** ODP
- **Hi areas:** table-data, cdc-semantics, personal-data, secrets, published-numbers, source-license, agent-ci
- **Hi risk here (Filipe, 2026-12-15):** a change is Hi when it alters a shared mechanism, not when it only uses one. `table-data`: a change to the shared machinery that writes, merges, deletes, expires or backfills table data (the incremental MERGE and refresh, Bronze promotion, quarantine staging, work and snapshot expiry) in a way that can silently lose or corrupt rows; a new table, model or mart built on that machinery is not. `cdc-semantics`: CDC duplicates, deletes, ordering or replay. `personal-data`: real personal data anywhere; synthetic personal data reaching the site, logs, SQL text or artifacts. `secrets`: a secret reaching argv, logs, query text or the repository (§8). `published-numbers`: a change to a number shown on the report site, including the mart, model or query that computes it. `source-license`: redistributing a dataset outside its license (ADR-0018). `agent-ci`: CI, the PR-text check, agent files or review gates that could stop checking silently. New data, marts, models or metrics that the site does not show are Med at most. Ratings given before 2026-12-15 stay as they are; this does not lower them.
- **Plan stops:** Hi risk or Lg size; Filipe, 2026-12-15. Sm and Md work at Lo or Med risk goes straight to the PR and keeps its other review gates (`code-reviewer`, then `po-reviewer` on the finished branch above Sm + Lo).
- **Decision questions (Filipe, 2026-12-15):** settled once per milestone, at milestone start, and recorded with their date in the epic doc's "Decisions" (`docs/epics/<slug>.md`). An issue plan cites those decisions and asks Filipe only what the epic doc and the issue leave open.
- **Size cap (Filipe, 2026-12-15):** a plan that comes out Lg proposes a split into Sm or Md sub-issues, filed per the framework (`change-ledger issues --new`), before any implementation. Only an issue that cannot be split stays Lg, and its plan says why.
- **One lane (Filipe, 2026-12-15):** one dev thread at a time runs the Docker Compose stack, each PR from an up-to-date `main`. A second thread runs only work that needs no stack (unit tests, `make lint`, the site build, docs). This holds until the stack has per-worktree container names and host ports ([ODP-168](https://github.com/FilipeOliveira94/open-data-platform/issues/168)).
- **Extra reviewers:** none
- **Skip review:** none
- **Model exceptions:** none
- **OpenAI project access:** approved
- **CI docs list:** default. The `docs-checks` job still runs on every PR: unit tests marked `docs` read Markdown, so a docs-only PR can break them (ODP-109). A new test that reads Markdown carries `pytest.mark.docs`; `tests/unit/infrastructure/test_ci_docs_skip.py` fails otherwise.
- **Shared resources:** the Docker Compose stack. Its containers have fixed names (`odp-postgres`, `odp-minio`, `odp-kafka`) and fixed host ports from `.env` (PostgreSQL 5432, MinIO 9000/9001, Trino 8443 (HTTPS), Airflow 8081, Kafka 9094), so only one checkout runs it at a time; `make stack-names`, a prerequisite of every stack target, removes another checkout's stopped containers (volumes kept) and stops on a running one, naming its Compose project. That is why work runs in one lane (the "One lane" line above) until ODP-168. Its volumes (warehouse bucket, PostgreSQL, Airflow logs, Kafka) are named after the Compose project, which defaults to the checkout folder, so a worktree that starts the stack gets empty volumes of its own and never touches another checkout's data. Unit tests, `make lint` and the site build need no stack and run in any number of worktrees. Only the lane's thread starts the stack; before its live check, it stops any stack a previous thread left running (ask Filipe if one is running) and seeds the worktree's own volumes.

Do not mark a task complete unless its acceptance criteria have been verified.

Do not silently change architecture, dependencies or acceptance criteria.

Record what was implemented and what the checks showed. Do not record pauses, retries, or other recovery steps that do not change how to operate the result.

An entry point that belongs to the issue and was not run is not verified. Name it and say why before treating the issue as done.

`PROJECT_STATUS.md` holds the current state only (open milestones, what is live, health, waiting on Filipe, known limits), no history. Scope and acceptance live in the GitHub issues; attributes in `ROADMAP.md`; epic decisions and limitations in `docs/epics/<slug>.md`; full ADRs in `DECISIONS.md`; release notes in `CHANGELOG.md`. `docs/history/` is the frozen phase-era archive (status log, old roadmap, reviews) and is no longer maintained.

Do **not** treat `PROJECT_STATUS.md` as durable evidence storage. The PR description, architecture docs, epic docs and ADRs carry the verified facts themselves; they must not rely on `PROJECT_STATUS.md` as the only (or primary) citation, because it is rewritten as the state changes.

## 4. Architecture Principles

- Prefer simple, modular, reproducible solutions over unnecessary infrastructure.
- Keep business logic separate from Airflow DAGs and infrastructure configuration.
- Make batch pipelines idempotent and support controlled backfills.
- Define explicit data contracts and document schema evolution.
- Design CDC consumers to handle retries, duplicates and deletes.
- Keep raw data auditable and preserve lineage metadata.
- Use environment-specific configuration without duplicating business logic.
- Validate compatibility between storage, table formats, catalogs and query engines before adopting a combination.
- Do not introduce a new technology without explaining its purpose and operational cost.

## 5. Python and SQL

- Use type hints and clear interfaces.
- Follow Ruff formatting and linting rules.
- Add unit tests for meaningful business logic.
- Use parameterized SQL and explicit transaction boundaries where appropriate.
- Avoid hard-coded credentials, paths and environment-specific assumptions.
- Pin and lock dependencies. Do not leave versions floating.
- Keep tests deterministic and independent of public API availability.

## 6. Data Engineering Requirements

- Record ingestion timestamps, source identifiers and execution IDs where relevant.
- Distinguish event time, processing time and ingestion time.
- Define primary keys and table grain explicitly.
- Handle nulls, duplicate records and invalid schemas intentionally. Do not drop them silently.
- Validate business metrics against source data.
- Document partitioning, file sizing and incremental processing strategies.
- Treat exactly-once end-to-end processing as a claim requiring explicit proof; do not assume it from Kafka or Spark alone.
- A source or table rename that must keep its counts copies the raw history (landing and Bronze) to the new name first. Re-extracting from the source loses the keys that were deleted there, which the batch path never saw deleted.
- Every plan for a pipeline step (ingestion, Bronze, Silver, Gold, schedule, trigger, backfill, stream) answers each row of the [pipeline design checklist](docs/pipeline-design-checklist.md): change type, window and missed windows, re-run, deletes, what a run reads as history grows, what readers see during and after a failed write, table ownership and concurrency, triggers, failure state, and the evidence that exercises those paths.

## 7. Environment and Tooling

- Primary development environment: Windows 11, WSL2 Ubuntu and Docker Desktop.
- Prefer Linux paths inside WSL2.
- Do not assume PowerShell syntax in Linux scripts or Bash syntax in PowerShell commands.
- Use Docker Compose for local services and end-to-end verification.
- Use open-source components that run on the local stack. Do not add a managed cloud service or a cloud deployment path (ADR-0029).
- Do not install or upgrade system-wide dependencies without explaining the impact.

## 8. Security and Cost

- Never commit secrets, credentials, access tokens or sensitive datasets. Do not hard-code them in source.
- Not committing a value is not enough. Do not place row values or secrets in query text, process arguments, exception messages, or `print` output. Counts, names, paths, and field names are fine. Write rows to a data file and reference the path. Spark secrets go through `docker/spark/credentials.sh`, not `--conf`. Detail: Runtime data exposure below.
- Use `.env.example` for variable names and safe placeholders.
- Treat public API responses and downloaded files as untrusted input.
- CI needs no cloud credentials.
- Do not run destructive Docker volume operations without explicit user approval.
- Do not invent performance metrics, cost figures, lineage or benchmark results.
- Footprint and cost-to-run figures come from measurements on a stated machine and state their assumptions; label estimates as estimates.

### Runtime data exposure

Query text, process arguments, and driver logs are logs too.

- Do not interpolate field values, primary keys, payloads, or free text into SQL that Spark, Trino, or dbt will submit. Counts, dataset names, column names, and object paths are fine. Write the rows to a data file and reference the path, as Bronze does.
- Do not put secrets in `--conf`, argv, or a logged command. Pass them through a mode-600 properties file or an environment variable the library reads itself. `docker/spark/credentials.sh` is the Spark writer. Keep `spark.redaction.regex` covering `password`, `secret`, and `access.key`.
- Exception messages and `print` output name the failing index, field, or dataset. They do not include the cell value or the record.
- A test that compares a fixture may show that fixture in a pytest failure. Do not print live extracts on success. Do not enable dbt `store_failures` unless the failure table is an explicit, reviewed store.
- Any new statement builder needs a unit test where a planted value is absent from the SQL and present only in the data file. `tests/unit/infrastructure/test_spark_credentials.py` fails if a `docker/spark/*.sh` script other than `credentials.sh` assigns `jdbc.password`, `fs.s3a.secret.key`, or `fs.s3a.access.key`.

## 9. Testing and Verification

- Run the narrowest relevant tests first.
- Run broader checks before declaring a milestone complete.
- Do not claim tests passed if they were not executed.
- Distinguish code validation, integration validation and real end-to-end execution.
- If a dependency or external service is unavailable, report the limitation rather than inventing a successful result.
- Test failure recovery and idempotency, not only the happy path.
- Markdown: every table has a header row that names its columns, drawn from context (`Issue ODP-43 | Detail`, `Validation | Detail`). Never an empty `| | |` header, which GFM renders as a blank row on top. `make lint` checks it.

## 10. Scope Control

- Work on one issue or one small, coherent task at a time.
- Do not implement work from several issues or milestones in a single change.
- Do not introduce Kubernetes unless an explicit requirement justifies it.
- Avoid duplicate tools for the same responsibility.
- Prefer an explicit TODO or a documented blocker over speculative implementation.

## 11. Completion Report

At the end of every task, report:

- Objective and implementation summary.
- Files created or modified.
- Commands executed.
- Tests passed and failed.
- Acceptance criteria satisfied and remaining.
- Known limitations and risks.
- Suggested next issue.

The user makes final architectural decisions and approves significant changes.

## 12. Issue Close Checklist

Before the closing commit of an issue, check each item and update only what the verified evidence supports:

- `ROADMAP.md`: nothing, unless this is the milestone's first issue (the expected halves of its rows, ratings on labels, dependencies set), a new issue found during the work (its row), or the milestone's last open issue (`change-ledger set --seen-risk … --seen-size …`, `change-ledger roadmap --write`, the Status of the milestone's rows, the `CHANGELOG.md` entry and the milestone-close checklist; `change-ledger milestone` prints both). An issue PR's rating goes to the ledger with `change-ledger finish --seen-risk … --seen-size …`, and the PR text states it.
- The PR description: the checks run and their results (commands, counts, run ids), what was not verified, and the reviewer verdicts. It replaces the phase-era status-log entry; `docs/history/status-log.md` is frozen.
- The epic doc: a decision, report or limitation that outlives this PR, dated, with the PR or ADR.
- `PROJECT_STATUS.md`: only what the PR changes in the current state (in progress, live, health, known limits). No history.
- An ADR or `DECISIONS.md` entry changes to `approved` only with evidence from a verified issue.
- `README.md` changes only at milestone close.

Prompts for planning, implementing and closing an issue are in `docs/agent-workflow.md`.

## 13. Git

Roles (flow in force since 2026-11-24):

- **Filipe** picks the issue, approves plans, reviews the PR, merges it (GitHub deletes the merged branch automatically), and makes final decisions. He decides any switch of a thread's model or effort, with one standing exception (Filipe, 2027-01-01): at a confirmed weekly Claude limit, the work and its required reviews move to Codex without asking him, as "Model policy" and "Reviewers" in `workflow.md` say. A 5-hour limit never switches. Codex then takes the two roles below under the same plan approvals, gates and data limits: a separate Codex reviewer gives each required review, never the thread that wrote the change. The PR is ready to merge only after Claude's required reviewers pass its latest commit, and Filipe merges it.
- **Claude in T3 Code** (Claude Opus) implements each issue: rating, plan, implement, run checks, tests and the review gates, commit. The agent never merges.
- **Review subagents** (Sonnet): `po-reviewer` checks the plan of every issue rated Hi risk or Lg size, and the finished branch of every issue rated above Sm + Lo, against the acceptance criteria; `code-reviewer` checks the branch for bugs, security issues and regressions. They report; they never edit, merge or push.

No agent merges, deletes a branch or pushes `main`.

Branch and PR flow (in force since 2026-11-20, same as Filipe's other repositories):

- Start each issue on a new branch from an updated `origin/main`, named `<type>/<issue-or-topic>` (for example `feat/odp-43-logical-replication`).
- Each issue thread works in its own git worktree on that branch, never in the main checkout, and never switches the branch of a checkout it did not create ("T3 threads" in `workflow.md`). Parallel worktrees share the Docker stack: see **Shared resources** in §3.
- Use Conventional Commits on that branch. Filipe's order to implement authorizes the agent to commit, push the branch, and open the PR.
- Open one PR to `main` per issue. Its body gives the summary, `Closes #<issue>` and `Part of #<epic>` (the PR-text check reads them), the checks and their results, and what was not verified.
- Filipe reviews and merges; GitHub deletes the merged branch automatically. The agent never merges, never deletes a branch, never pushes `main`, and never force-pushes unless Filipe asks.
- After a merge, update local `main` with `git pull --ff-only` before starting the next branch.

AGENTS.md is the single source; CLAUDE.md imports it.
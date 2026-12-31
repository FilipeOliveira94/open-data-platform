---
name: verify
description: "Finds the bugs in your own change before the review gates do: run it on real rows, try to break it, and report counts. Use before review, once the code and its unit tests are done, for any change to pipelines, models, the stack or the report site. Not for a change to docs alone."
---

# Verify your own change

Assume the change is wrong and look for the rows that show it. Reviewers read code; you can run it. Stop when each behaviour the issue promises has a count behind it, or is listed as not run.

## Without the stack

Run `make lint` and `make test` on their own and read their exit status. `make test` includes the `airflow` group; without it, those tests skip. Build the site if a page changed. Run a new check script against stubs before it takes the stack. A Spark stub reports every table that the rendered SQL writes, not only the target.

Anything that reads or writes a table needs the stack: the `live-*` and `dbt-*` targets, `tests/integration` and the DAGs.

## Taking and giving back the stack

Only the thread that holds the lane starts the stack, even when nothing is running ("One lane" and "Shared resources" in [AGENTS.md](../../../AGENTS.md#agent-workflow)). Before you start anything, list every container, stopped ones too, with its Compose project.

- **Another ODP project is running:** leave it and ask Filipe, naming the project. Do the rest meanwhile and report that the live part waits.
- **Another project's containers are stopped:** the make targets that start services (`make up`, `make spark-ivy-warm`, `live-*`, `dbt-*` and others) first run `make stack-names`, which removes the ones with fixed names. Allow that only once you have confirmed that their thread is finished and that only the container goes, never a volume. Otherwise, and always for `odp-bioguardia-history`, run none of these targets: wait, or start your own containers under other names with a Compose override.
- **Yours:** its own project name, volumes and copy of the data. A new worktree has no `.env`, Spark jars or staged Olist files; `make spark-ivy-warm` gets the jars, under the rule above. [live_check.sh](../../../scripts/lib/live_check.sh) has the helpers and the rules for a check script. Its `pgq` calls `odp-postgres` by name, so replace it when yours has another name.
- **Done:** stop your stack, keep its volumes, say so.

## Real rows

Use the entry point that ships (the DAG, the make target, the command) and the smallest data that reaches the changed branch. For a pipeline step, the plan's answers to the [design checklist](../../../docs/pipeline-design-checklist.md) are the list of paths to run. Load every source that the checks you run will read. First show that your input reaches the change: count the rows it touches. An input that was ignored looks just like one that was handled well. Run a new integration test once after the unit suite, since files the unit run leaves behind (`docker/spark/__pycache__`) can break it.

## Try to break it

Pick every class that can apply, and say why the others cannot.

- **Again.** The same run, the same window, a replay after a crash. Compare counts and content; the word `ran` or `skipped` proves neither.
- **Halfway.** Kill it between a write and the record of that write. Then stop a service it depends on in the middle of a step. The next run redoes the work, a reader never sees half of it, and the error names the real cause.
- **Bad input.** It is refused before any state is written, and the next good run works.
- **Awkward rows.** Late, repeated, out of order, deleted and restored. A corrected version that arrives clean. One snapshot delivered on two dates. The random histories of a property test cover every input shape the planner accepts, such as versions that drop and restore keys.
- **Nothing there.** A missing file, an empty file, an empty topic, a first run on an empty catalog. "Nothing new" has to be true, not the result of a failed read.
- **Rebuild against incremental.** Compare both ways, row by row: exact for decimals, to a stated precision for floats, without build ids. `--full-rebuild` passes no `--full-refresh` to dbt, and a `MERGE` of 0 rows can be a recompute that found no difference, so read in the model which one it was. In a live comparison, look up expected keys with a default: a `KeyError` prints the key exactly when the row was lost.
- **Neighbours.** Every reader, writer and direct caller of what you changed, not only the shared helper.
- **Private values.** Plant one, then look for it in logs, SQL text, errors and Gold.
- **Your own check.** Break the thing on purpose and watch the check fail. No rows, no tests selected, all skipped or an empty answer is a failure. Look out for helpers that hide an error and return nothing, above all just after a service restarts.

## What to report

For each behaviour: what ran, the counts before and after, what they were reconciled with, what broke, and what did not run and why. "The run ended" and exit status 0 are not evidence. Print counts and names, never row values. Label a figure computed offline as computed until a live run replaces it.

Fix a bug in your change before review. An older bug becomes its own issue. A change someone sees in a browser also goes through the `browser-proof` skill.

#!/usr/bin/env bash
# ODP-148 live evidence: incremental quarantine staging.
#
# Each stage-quarantine run prints one summary line (listed, read, new,
# replaced, removed, findings staged, table rows expected); the script keeps
# those lines with the step duration. Findings are compared as counts per
# source_dataset, reason and silver_action. Output is names, counts and
# durations, never row values.
#
#   seed  Land the batch sources that need no staged files on this checkout's
#         own Compose volumes (IBGE and DummyJSON call their public APIs,
#         demo_storefront is generated, olist_synth_cdc gets its schema, the
#         synthetic fixture and one window), then Bronze, Silver and the first
#         stage-quarantine: an empty registry takes the full path. These
#         sources have no invalid records on a fresh stack, so plant() writes
#         a synthetic sidecar (planted reason, fake keys) next to each new raw
#         object of IBGE, DummyJSON and olist_synth orders after the Silver
#         checks, as an ingestion with invalid records would.
#   check Scenarios on the seeded stack. dbt-build is not run, so Gold stays
#         pending and every stage-quarantine call stages:
#         1. three rounds of new ingestions: read equals the sidecars that
#            round added, while listed grows.
#         2. nothing new: no Spark, the table version and registry unchanged.
#         3. one sidecar rewritten with its first finding only (as a re-run of
#            its execution would): replaced 1, read 1.
#         4. one sidecar deleted (as a re-run without invalid records does):
#            removed 1, read 0.
#         5. counts after the incremental runs equal a --full-rebuild.
#         6. the findings table dropped, registry kept: the full path.
#         7. a planted table row the registry does not know: the next MERGE
#            fails its count check naming make live-rebuild, the registry is
#            not written, and --full-rebuild recovers.
#         After each write the table total equals the registry's sum.
#
# Local stack only. Usage: scripts/odp_148_quarantine_check.sh seed|check|all
set -u
cd "$(dirname "${BASH_SOURCE[0]}")/.."
OUT=".local/odp-148"
mkdir -p "${OUT}"
# shellcheck source=scripts/lib/live_check.sh
. scripts/lib/live_check.sh

RUN=("${COMPOSE[@]}" --profile lakehouse run --rm -T spark)
WINDOW_START=2026-10-01T00:00:00Z
WINDOW_END=2026-12-01T00:00:00Z
SUMMARY="${OUT}/summaries.tsv"

timed() {  # timed <name> <command...>; logs rc and seconds, keeps the output
  local name="$1"; shift
  local start rc
  start=$(date +%s)
  "$@" > "${OUT}/${name}.out" 2>&1
  rc=$?
  log "${name}: rc=${rc} seconds=$(( $(date +%s) - start ))"
  grep -E "^(stage-quarantine|silver|bronze):|FAIL|rror" "${OUT}/${name}.out" \
    | tail -4 | sed 's/^/    /' | tee -a "${OUT}/${SCENARIO}.log"
  return "${rc}"
}
step() {  # step <label> <medallion step> [flags...]
  local label="$1" name="$2"; shift 2
  timed "${label}-${name}" "${RUN[@]}" python -m open_data_platform.lakehouse.medallion_build \
    "${name}" --run-label "${label}" "$@"
}
stage() {  # stage <label> [flags...]: stage-quarantine, keep its summary line
  local label="$1"; shift
  local start rc
  start=$(date +%s)
  step "${label}" stage-quarantine "$@"
  rc=$?
  printf '%s\t%s\t%s\t%s\n' "${SCENARIO}" "${label}" "$(( $(date +%s) - start ))" \
    "$(grep -m1 '^stage-quarantine: \(full\|incr\)' "${OUT}/${label}-stage-quarantine.out")" >> "${SUMMARY}"
  return "${rc}"
}
upstream() {  # upstream <label>: the refresh steps before Gold
  local s
  for s in bronze bronze-checks silver silver-checks; do
    step "$1" "${s}" || return 1
  done
}
field() {  # field <label> <name>: a number from the label's summary line
  grep -m1 '^stage-quarantine: \(full\|incr\)' "${OUT}/$1-stage-quarantine.out" \
    | grep -o "$2 [0-9]*" | head -1 | awk '{print $NF}'
}
table_version() {
  pgq "${CATALOG_DB}" "SELECT metadata_location FROM iceberg_tables WHERE table_namespace = 'gold_staging' AND table_name = 'quarantine_findings'"
}
registry() {  # sidecars and the sum of their finding counts
  pgq "${CATALOG_DB}" "SELECT count(*), coalesce(sum(finding_count), 0) FROM lakehouse_state.quarantine_stagings"
}
registry_rows() {
  pgq "${CATALOG_DB}" "SELECT quarantine_object_key, etag, finding_count, run_label FROM lakehouse_state.quarantine_stagings ORDER BY 1"
}
table_total() { trino "SELECT count(*) FROM iceberg.gold_staging.quarantine_findings" | tr -d '"'; }
counts() {  # counts <file>: findings per source_dataset, reason, silver_action
  trino "SELECT source_dataset, reason, silver_action, count(*) FROM iceberg.gold_staging.quarantine_findings GROUP BY 1, 2, 3 ORDER BY 1, 2, 3" > "${OUT}/$1"
}
check_total() {
  check "table total equals the registry sum ($(table_total) vs $(registry | awk '{print $2}'))" \
    test "$(table_total)" -eq "$(registry | awk '{print $2}')"
}
sidecar_edit() {  # sidecar_edit first-line|delete <key>: changes one raw sidecar
  "${RUN[@]}" python -c '
import sys
from open_data_platform.object_storage import client_from_env
import os
mode, key = sys.argv[1], sys.argv[2]
bucket = os.environ.get("ODP_RAW_BUCKET", "odp-raw")
client = client_from_env(os.environ)
if mode == "delete":
    client.delete_object(Bucket=bucket, Key=key)
else:
    body = client.get_object(Bucket=bucket, Key=key)["Body"].read()
    first = body.splitlines(keepends=True)[0]
    client.put_object(Bucket=bucket, Key=key, Body=first, ContentType="application/x-ndjson")
print("edited 1 sidecar")
' "$1" "$2"
}
plant() {  # plant <round>: a synthetic sidecar next to each raw object of the round
  # None of these sources has invalid records on a fresh stack, and the Olist
  # CSVs that do are not staged in this checkout. The sidecars carry the
  # ingestion's layout and line shape, a reason of their own and fake keys
  # (sample-<n>), never a value from the raw object. They land after the
  # Silver checks, so Silver and its gate are unchanged; stage-quarantine
  # reads only sidecars, so it sees what an ingestion with invalid records
  # would have written.
  "${RUN[@]}" python -c '
import json, os, sys
from open_data_platform.object_storage import client_from_env
tag = sys.argv[1]
bucket = os.environ.get("ODP_RAW_BUCKET", "odp-raw")
client = client_from_env(os.environ)
written = 0
for prefix in ("raw/ibge_localidades/municipios/", "raw/dummyjson_products/products/",
               "raw/olist_synth_cdc/orders/"):
    kwargs = {"Bucket": bucket, "Prefix": prefix}
    while True:
        page = client.list_objects_v2(**kwargs)
        for item in page.get("Contents", []):
            key = item["Key"]
            name = key.rsplit("/", 1)[-1]
            if f"-{tag}/" not in key or name.startswith("_"):
                continue
            lines = 3 + written % 3
            body = "".join(
                json.dumps({"record_index": i, "reason": "odp148_sidecar", "field": "sample",
                            "primary_key": {"id": f"sample-{i}"}}) + "\n"
                for i in range(lines)
            ).encode()
            sidecar = "quarantine/" + key.removeprefix("raw/") + ".jsonl"
            client.put_object(Bucket=bucket, Key=sidecar, Body=body,
                              ContentType="application/x-ndjson")
            written += 1
        if not page.get("IsTruncated"):
            break
        kwargs["ContinuationToken"] = page["NextContinuationToken"]
print(f"wrote {written} sidecars")
' "$1-${TAG}"
}
land() {  # land <round>: one new execution of each source that writes sidecars
  timed "ibge-$1" "${RUN[@]}" python -m open_data_platform.ingestion.ibge_localidades \
    --execution-id "odp148-ibge-$1-$TAG"
  timed "dummyjson-$1" "${RUN[@]}" python -m open_data_platform.ingestion.dummyjson_products \
    --execution-id "odp148-dummyjson-$1-$TAG"
  timed "synth-$1" "${RUN[@]}" python -m open_data_platform.ingestion.olist_synth_cdc extract \
    --window-start "${WINDOW_START}" --window-end "${WINDOW_END}" --execution-id "odp148-synth-$1-$TAG"
}

seed() {
  SCENARIO=seed
  log "### seed on compose project $(basename "$PWD")"
  "${COMPOSE[@]}" up -d --wait postgres minio > /dev/null
  "${COMPOSE[@]}" --profile lakehouse up -d --wait trino > /dev/null
  timed ivy make spark-ivy-warm
  step odp148-seed ensure-catalog
  timed storefront "${RUN[@]}" python -m open_data_platform.ingestion.demo_storefront \
    --execution-id odp148-storefront --seed 148 --count 200 --event-time-start 2026-12-01T00:00:00Z
  timed synth-schema "${RUN[@]}" python -m open_data_platform.ingestion.olist_synth_cdc apply-schema
  timed synth-seed "${RUN[@]}" python -m open_data_platform.ingestion.olist_synth_cdc seed
  timed source-roles make source-roles
  land seed
  upstream "odp148-seed-$TAG"
  timed sidecars-seed plant seed
  stage "odp148-seed-$TAG"
  check "the first run takes the full path" \
    grep -q "full restage (no staged sidecar registered)" "${OUT}/odp148-seed-$TAG-stage-quarantine.out"
  check_total
}

scenario_growth() {
  SCENARIO=growth
  log "### three rounds of new ingestions"
  local round before after listed read prev_listed
  prev_listed=""
  for round in 1 2 3; do
    before=$(registry | awk '{print $1}')
    land "${round}"
    upstream "odp148-g${round}-$TAG"
    timed "sidecars-${round}" plant "${round}"
    stage "odp148-g${round}-$TAG"
    after=$(registry | awk '{print $1}')
    listed=$(field "odp148-g${round}-$TAG" listed)
    read=$(field "odp148-g${round}-$TAG" read)
    log "  round ${round}: listed ${listed}, read ${read}, registered ${before} -> ${after}"
    check "round ${round} reads only the sidecars it added" test "${read}" -eq "$(( after - before ))"
    if [[ -n "${prev_listed}" ]]; then
      check "round ${round} lists more sidecars than the last" test "${listed}" -gt "${prev_listed}"
    fi
    prev_listed="${listed}"
    check_total
  done
}

scenario_noop() {
  SCENARIO=no-new-data
  log "### nothing new"
  local version registry_before
  version=$(table_version)
  registry_rows > "${OUT}/noop-registry-before.txt"
  stage "odp148-noop-$TAG"
  registry_rows > "${OUT}/noop-registry-after.txt"
  check "the run says nothing changed" \
    grep -q "no new, replaced or removed sidecar" "${OUT}/odp148-noop-$TAG-stage-quarantine.out"
  check "no Spark script ran" \
    bash -c "! grep -q '^spark run_bronze.sh' '${OUT}/odp148-noop-$TAG-stage-quarantine.out'"
  check "the table version is unchanged" test "$(table_version)" == "${version}"
  check "the registry is unchanged" diff -q "${OUT}/noop-registry-before.txt" "${OUT}/noop-registry-after.txt"
}

scenario_replaced() {
  SCENARIO=replaced
  log "### one sidecar rewritten with its first finding"
  local key total_before count
  read -r key count < <(pgq "${CATALOG_DB}" "SELECT quarantine_object_key, finding_count FROM lakehouse_state.quarantine_stagings WHERE finding_count >= 2 ORDER BY 1 LIMIT 1")
  if ! require "a sidecar with two findings or more" "${key:-}"; then return; fi
  total_before=$(table_total)
  timed edit-first-line sidecar_edit first-line "${key}"
  stage "odp148-replaced-$TAG"
  check "replaced 1, read 1" test "$(field "odp148-replaced-$TAG" replaced)/$(field "odp148-replaced-$TAG" read)" == "1/1"
  check "the table lost the sidecar's other findings" test "$(table_total)" -eq "$(( total_before - count + 1 ))"
  check_total
}

scenario_removed() {
  SCENARIO=removed
  log "### one sidecar deleted"
  local key total_before count
  read -r key count < <(pgq "${CATALOG_DB}" "SELECT quarantine_object_key, finding_count FROM lakehouse_state.quarantine_stagings ORDER BY 1 DESC LIMIT 1")
  if ! require "a registered sidecar" "${key:-}"; then return; fi
  total_before=$(table_total)
  timed edit-delete sidecar_edit delete "${key}"
  stage "odp148-removed-$TAG"
  check "removed 1, read 0" test "$(field "odp148-removed-$TAG" removed)/$(field "odp148-removed-$TAG" read)" == "1/0"
  check "the table lost the sidecar's findings" test "$(table_total)" -eq "$(( total_before - count ))"
  check "the key left the registry" test -z "$(pgq "${CATALOG_DB}" "SELECT 1 FROM lakehouse_state.quarantine_stagings WHERE quarantine_object_key = '${key}'")"
  check_total
}

scenario_dropped() {
  SCENARIO=dropped-table
  log "### findings table dropped, registry kept"
  trino "DROP TABLE iceberg.gold_staging.quarantine_findings" > /dev/null
  check "the table is gone" test -z "$(table_version)"
  stage "odp148-dropped-$TAG"
  check "the run takes the full path" \
    grep -q "full restage (gold_staging.quarantine_findings is missing)" "${OUT}/odp148-dropped-$TAG-stage-quarantine.out"
  check_total
}

scenario_parity() {
  SCENARIO=parity
  log "### incremental counts against a full rebuild"
  counts parity-incremental.tsv
  stage "odp148-full-$TAG" --full-rebuild
  counts parity-full.tsv
  log "  groups: $(grep -c . "${OUT}/parity-full.tsv"), findings: $(table_total)"
  check "counts per source_dataset, reason and silver_action are equal" \
    diff -q "${OUT}/parity-incremental.tsv" "${OUT}/parity-full.tsv"
  check_total
}

scenario_drift() {
  SCENARIO=drift
  log "### a table row the registry does not know fails the count check"
  local key
  # A synthetic row under a key no sidecar has: what a lost registry write
  # for a since-deleted sidecar would leave.
  trino "INSERT INTO iceberg.gold_staging.quarantine_findings VALUES ('odp148_drift', 'sample', 'odp148_drift.sample', 'odp148_sidecar', NULL, '{}', 0, 'quarantine/odp148_drift/sample/dt=2026-12-10/execution_id=drift/x.jsonl', 'drift', 'flagged', 0)" > /dev/null
  key=$(pgq "${CATALOG_DB}" "SELECT quarantine_object_key FROM lakehouse_state.quarantine_stagings WHERE finding_count >= 2 ORDER BY 1 LIMIT 1")
  if ! require "a sidecar with two findings or more" "${key}"; then return; fi
  timed edit-drift sidecar_edit first-line "${key}"
  registry_rows > "${OUT}/drift-registry-before.txt"
  stage "odp148-drift-$TAG"
  check "the step fails" test "$?" -ne 0
  check "the failure names the recovery" \
    grep -q "row count differs from the staging registry; run make live-rebuild" "${OUT}/odp148-drift-$TAG-stage-quarantine.out"
  registry_rows > "${OUT}/drift-registry-after.txt"
  check "the registry is not written" diff -q "${OUT}/drift-registry-before.txt" "${OUT}/drift-registry-after.txt"
  stage "odp148-recover-$TAG" --full-rebuild
  check "a full rebuild recovers" test "$?" -eq 0
  check "the row the registry did not know is gone" test "$(trino "SELECT count(*) FROM iceberg.gold_staging.quarantine_findings WHERE source_id = 'odp148_drift'" | tr -d '"')" -eq 0
  check_total
}

check_all() {
  scenario_growth
  scenario_noop
  scenario_replaced
  scenario_removed
  scenario_parity
  scenario_dropped
  scenario_drift
}

case "${1:-all}" in
  seed) seed ;;
  check) check_all ;;
  all) seed && check_all ;;
  *) echo "usage: $0 seed|check|all" >&2; exit 2 ;;
esac
SCENARIO=summary
log "failures: ${FAILURES}"
[[ "${FAILURES}" -eq 0 ]]

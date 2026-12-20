#!/usr/bin/env bash
# ODP-95 scripted evidence: BioGuardia Bronze on the live stack.
#
#   scripts/odp_95_bronze_check.sh RUN_LABEL
#
# After a Bronze refresh labelled RUN_LABEL (make live-bronze RUN_LABEL=...),
# prints, from Trino and the catalog database:
#
# - per-execution counts: for every (table, execution) the Bronze
#   export_manifest lists, the Bronze rows of that (dt, execution_id)
#   partition against the manifest's rows. Any mismatch fails the script.
# - executions per table, so v1 and v2 of one date are seen side by side.
# - table_io of RUN_LABEL: files scanned and added per Bronze table.
# - storage_bytes of RUN_LABEL (after `medallion_build storage`).
#
# Only counts, names and sizes are printed. Output also goes to
# .local/odp-95/<RUN_LABEL>.tsv.
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.."
LABEL="${1:?usage: $0 RUN_LABEL}"
# The label goes into SQL text and a file path.
if [[ ! "${LABEL}" =~ ^[A-Za-z0-9_.:+-]+$ ]]; then
  echo "RUN_LABEL must match ^[A-Za-z0-9_.:+-]+\$" >&2
  exit 2
fi
OUT=".local/odp-95"
mkdir -p "${OUT}"

set -a
# shellcheck disable=SC1091
[[ -f .env.example ]] && . ./.env.example
# shellcheck disable=SC1091
[[ -f .env ]] && . ./.env
set +a

COMPOSE=(docker compose)
trino() {
  "${COMPOSE[@]}" --profile lakehouse exec -T trino odp-trino --output-format TSV_HEADER --execute "$1"
}
psql_state() {
  "${COMPOSE[@]}" exec -T postgres psql -U "${POSTGRES_USER}" -d iceberg -A -F $'\t' -P footer=off -c "$1"
}

# Every ops and finance table that has a Bronze table. The telemetry stream's
# tables (ODP-98) have no execution_id and no manifest.
TABLES=$(trino "SELECT table_schema || '.' || table_name FROM iceberg.information_schema.tables
  WHERE table_schema = 'bronze' AND table_name LIKE 'bioguardia_%'
    AND NOT starts_with(table_name, 'bioguardia_telemetry__')
    AND table_name NOT LIKE '%__export_manifest' ORDER BY 1" | tail -n +2)

counts=""
for qualified in ${TABLES}; do
  table="${qualified#bronze.}"
  source="${table%%__*}"
  dataset="${table#*__}"
  counts+="${counts:+ UNION ALL }SELECT '${source}' AS source_id, '${dataset}' AS dataset, execution_id, count(*) AS n FROM iceberg.bronze.${table} GROUP BY execution_id"
done

manifests="SELECT 'bioguardia_ops' AS source_id, \"table\" AS dataset, execution_id, CAST(\"rows\" AS bigint) AS expected FROM iceberg.bronze.bioguardia_ops__export_manifest
  UNION ALL SELECT 'bioguardia_finance', \"table\", execution_id, CAST(\"rows\" AS bigint) FROM iceberg.bronze.bioguardia_finance__export_manifest"

{
  echo "== per-execution counts against the manifest"
  trino "WITH m AS (${manifests}), c AS (${counts})
    SELECT count(*) AS executions,
           count_if(coalesce(c.n, 0) <> m.expected) AS mismatched,
           sum(m.expected) AS manifest_rows,
           sum(coalesce(c.n, 0)) AS bronze_rows
    FROM m LEFT JOIN c ON c.source_id = m.source_id AND c.dataset = m.dataset
      AND c.execution_id = m.execution_id"
  echo "== bronze executions without a manifest row"
  trino "WITH m AS (${manifests}), c AS (${counts})
    SELECT count(*) AS orphan_executions FROM c LEFT JOIN m
      ON c.source_id = m.source_id AND c.dataset = m.dataset AND c.execution_id = m.execution_id
    WHERE m.execution_id IS NULL"
  echo "== executions in bronze (ops)"
  trino "SELECT execution_id, count(*) AS tables, sum(CAST(\"rows\" AS bigint)) AS manifest_rows
    FROM iceberg.bronze.bioguardia_ops__export_manifest GROUP BY 1 ORDER BY 1"
  echo "== table_io ${LABEL} (bronze, bioguardia)"
  psql_state "SELECT dataset, scanned_files, added_files, removed_files, added_rows, total_rows
    FROM lakehouse_state.table_io WHERE run_label = '${LABEL}' AND layer = 'bronze'
      AND source_id LIKE 'bioguardia%' ORDER BY added_rows DESC LIMIT 8"
  echo "== storage_bytes ${LABEL}"
  psql_state "SELECT namespace, count(*) AS tables, sum(stored_bytes) AS stored_bytes,
      sum(live_bytes) AS live_bytes, sum(data_files) AS data_files,
      sum(delete_files) AS delete_files, max(snapshots) AS max_snapshots
    FROM lakehouse_state.storage_bytes WHERE run_label = '${LABEL}' GROUP BY 1 ORDER BY 1" \
    || echo "storage not recorded for ${LABEL}"
} | tee "${OUT}/${LABEL}.tsv"

if awk -F'\t' 'f && NF>1 {exit ($2 == 0 ? 0 : 1)} /^executions/ {f=1}' "${OUT}/${LABEL}.tsv"; then
  echo "odp-95 bronze check: ok"
else
  echo "odp-95 bronze check: per-execution count mismatch" >&2
  exit 1
fi

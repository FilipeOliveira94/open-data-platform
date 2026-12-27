#!/usr/bin/env bash
# ODP-227 live evidence: the failure line names the cause when Trino stops
# during dbt-build, and when a raw file is cut short.
#
#   export ENV_FILE=<main checkout>/.env COMPOSE_PROJECT_NAME=odp-227
#   scripts/odp_227_cause_check.sh copy start trino cut
#   docker compose -p odp-227 stop
#
#   copy    New volumes, filled from the ones ODP-54's check left (mounted
#           read-only).
#   start   PostgreSQL, MinIO, Trino and the Spark jars. No Airflow.
#   trino   Bronze and Silver are brought up to date and all of Gold is pending.
#           Trino is stopped while a model of dbt-build runs in it, up to four
#           times, until the first failed node was cut in the middle of its
#           query. Then Trino comes back and dbt-build must succeed.
#   cut     A finance drop with half of fine_payments.csv.gz, and a manifest
#           that matches the half, in the raw bucket of this project. Bronze
#           must fail and register nothing. The drop is then removed and Bronze
#           must succeed.
#
# A Compose override renames the containers with fixed names and publishes no
# port, so no other project is touched. Output is names, counts, states and
# failure lines. Logs go to .local/odp-227/.
set -u
cd "$(dirname "${BASH_SOURCE[0]}")/.." || exit 1
OUT=".local/odp-227"
: "${ENV_FILE:?path of the .env to load}"
[[ "${COMPOSE_PROJECT_NAME:-}" == odp-227 ]] || { echo "COMPOSE_PROJECT_NAME must be odp-227" >&2; exit 2; }
mkdir -p "${OUT}"
# shellcheck source=scripts/lib/live_check.sh
. scripts/lib/live_check.sh
SOURCE=odp-54
STATE=lakehouse_state
CUT_KEYS="raw/bioguardia_finance/%dt=2026-10-03%"

cat > "${OUT}/compose.override.yml" <<YML
services:
  postgres: {container_name: odp-227-postgres, ports: !reset []}
  minio: {container_name: odp-227-minio, ports: !reset []}
  trino: {ports: !reset []}
networks:
  default:
    ipam:
      config: [{subnet: "${SUBNET:-10.54.227.0/24}"}]
YML
COMPOSE=(docker compose -f docker-compose.yml -f "${OUT}/compose.override.yml")
RUN=("${COMPOSE[@]}" --profile lakehouse run --rm -T --no-deps spark)
pgq() { docker exec odp-227-postgres psql -U "${POSTGRES_USER}" -d "$1" -AtF ' ' -c "$2"; }
same() { check "$1: $3" test -n "$2" -a "$2" = "$3"; }  # same <what> <expected> <actual>
need() {  # need <check|same> <its arguments...>: stops the script when it fails
  local before="${FAILURES}"
  "$@"
  (( FAILURES == before )) || { log "stopped: the rest needs this"; exit 1; }
}
until_true() {  # until_true <seconds> <command...>
  local end=$(( $(date +%s) + $1 )); shift
  until "$@"; do (( $(date +%s) < end )) || return 1; sleep 1; done
}
run_id() { echo "odp227-$1-$(cat "${OUT}/stamp")"; }
build() {  # build <name> <step>
  "${RUN[@]}" python -m open_data_platform.lakehouse.medallion_build "$2" \
    --run-label "$(run_id "$1")" > "${OUT}/$1.out" 2> "${OUT}/$1.err"
}
line_is() {  # line_is <name> <step> <error type> <message, regex>
  local line; line="$(tail -n 1 "${OUT}/$1.err")"
  log "    ${line}"
  same "$1: failure lines" 1 "$(cat "${OUT}/$1".{out,err} | grep -c 'event=step_failed')"
  check "$1: the line says $3" grep -qE "^event=step_failed .*step=$2 .*error_type=$3 message=\".*$4\"$" <<< "${line}"
  same "$1: step_runs" "$(sed -E 's/.*error_type=(\w+) message="(.*)"$/\1 \2/' <<< "${line}")" \
    "$(pgq "${CATALOG_DB}" "SELECT error_type, error_message FROM ${STATE}.step_runs WHERE run_label = '$(run_id "$1")' AND step = '$2'")"
}

copy() {
  local volume target files
  need check "/ has 20 GB free or more" test "$(df -BG --output=avail / | tail -n 1 | tr -dc 0-9)" -ge 20
  need same "running containers" 0 "$(docker ps -q | wc -l)"
  need same "volumes of ${COMPOSE_PROJECT_NAME}" 0 "$(docker volume ls -q --filter "name=^${COMPOSE_PROJECT_NAME}_" | wc -l)"
  for volume in lakehouse_work minio_data postgres_data trino_client_auth trino_server_auth; do
    target="${COMPOSE_PROJECT_NAME}_odp_${volume}"
    need check "${SOURCE}_odp_${volume} exists" eval 'docker volume inspect "${SOURCE}_odp_${volume}" > /dev/null 2>&1'
    docker volume create --label "com.docker.compose.project=${COMPOSE_PROJECT_NAME}" \
      --label "com.docker.compose.volume=odp_${volume}" "${target}" > /dev/null
    files="$(docker run --rm --network none -v "${SOURCE}_odp_${volume}:/from:ro" -v "${target}:/to" \
      --entrypoint sh postgres:16.15-bookworm -c 'cp -a /from/. /to/ && diff -rq /from /to > /dev/null && find /to -type f | wc -l')"
    need check "${volume}: ${files:-no} files, equal to the source" test "${files:-0}" -gt 0
  done
}

start() {
  mkdir -p .local/spark-ivy/{cache,jars,local} data/raw && chmod -R a+rwX .local/spark-ivy 2> /dev/null
  need check "services" "${COMPOSE[@]}" --profile lakehouse up -d --wait postgres minio trino 2> "${OUT}/up.err"
  need check "Spark jars" eval '"${RUN[@]}" /opt/odp/spark/warm_ivy.sh > "${OUT}/jars.log" 2>&1'
}

model_runs() { [[ "$(trino "SELECT count(*) FROM system.runtime.queries WHERE state = 'RUNNING' AND query LIKE '/* dbt model.%'")" =~ ^[1-9] ]]; }
gold_pending() { pgq "${CATALOG_DB}" "SELECT count(*) FROM ${STATE}.pending_layers WHERE layer = 'gold'"; }
trino_stops() {
  local try
  # dbt-build does not start over open checks, and ODP-54 left some.
  for try in bronze bronze-checks silver silver-scd2 silver-checks stage-quarantine; do
    need check "${try} as it should run" build "sound-${try}" "${try}"
  done
  pgq "${CATALOG_DB}" "INSERT INTO ${STATE}.pending_layers SELECT DISTINCT 'gold', source_id, dataset, 'odp-227', now() FROM ${STATE}.silver_applied_objects ON CONFLICT DO NOTHING" > /dev/null
  need check "$(gold_pending) datasets are pending for Gold" test "$(gold_pending)" -gt 5
  # Which node fails first is chance, so Trino is stopped until one was cut.
  for try in 1 2 3 4; do
    stop_once "trino-stop-${try}"
    need check "Trino is back" "${COMPOSE[@]}" --profile lakehouse up -d --wait trino 2>> "${OUT}/up.err"
    grep -q '^first=cut ' "${OUT}/trino-stop-${try}.nodes" && break
  done
  check "in one of ${try} stops the first failed node was cut in its query" grep -q '^first=cut ' "${OUT}/trino-stop-${try}.nodes"
  check "dbt-build succeeds" build trino-back dbt-build
  same "datasets pending for Gold" 0 "$(gold_pending)"
}
stop_once() {  # stop_once <name>: Trino stops during dbt-build
  local step status
  build "$1" dbt-build &
  step=$!
  need check "$1: a model runs in Trino" eval \
    "until_true 120 eval 'model_runs || ! kill -0 ${step} 2> /dev/null' && kill -0 ${step}"
  "${COMPOSE[@]}" --profile lakehouse stop -t 2 trino 2> /dev/null
  same "$1: running Trino containers" 0 "$("${COMPOSE[@]}" --profile lakehouse ps --status running --services | grep -c '^trino$')"
  wait "${step}"; status=$?
  same "$1: exit status" 1 "${status}"
  # What dbt itself recorded, read without the code under test.
  "${RUN[@]}" python - "/opt/odp/work/$(run_id "$1")/dbt-target/run_results.json" > "${OUT}/$1.nodes" <<'PY'
import json, sys
def kind(text):
    if "closed pool" in text or "SERVER_SHUTTING_DOWN" in text:
        return "cut"
    return "lost" if "Connection refused" in text or "Failed to resolve 'trino'" in text else "other"
kinds = [kind(r["message"]) for r in json.load(open(sys.argv[1]))["results"] if r["status"] == "error"]
print("first=" + kinds[0], *(f"{k}={kinds.count(k)}" for k in ("cut", "lost", "other")))
PY
  log "    failed nodes: $(cat "${OUT}/$1.nodes")"
  check "$1: nodes lost Trino" grep -qE ' (cut|lost)=[1-9]' "${OUT}/$1.nodes"
  line_is "$1" dbt-build trino_unavailable '(cannot connect to Trino|Trino stopped during the query|Trino SERVER_SHUTTING_DOWN)'
}

drop() {  # drop <put|remove>: the cut finance drop of 2026-10-03, from the one of 2026-10-02
  "${RUN[@]}" python - "$1" 2> "${OUT}/drop.err" <<'PY'
import gzip, hashlib, json, os, sys
from open_data_platform.object_storage import client_from_env
client, bucket = client_from_env(os.environ), os.environ["ODP_RAW_BUCKET"]
OLD, NEW = "2026-10-02", "2026-10-03"
keys = [o["Key"] for name in ("fine_payments", "export_manifest")
        for o in client.list_objects_v2(Bucket=bucket, Prefix=f"raw/bioguardia_finance/{name}/dt={OLD}/")["Contents"]]
assert len(keys) == 4, len(keys)
for key in sorted(keys, key=lambda k: not k.endswith(".gz")):  # the manifest needs the cut file
    if sys.argv[1] == "remove":
        client.delete_object(Bucket=bucket, Key=key.replace(OLD, NEW))
        continue
    head = client.get_object(Bucket=bucket, Key=key)
    body = head["Body"].read()
    if key.endswith(".gz"):
        gzip.decompress(body)  # whole until here
        body = body[: len(body) // 2]
        cut = {"bytes": len(body), "sha256": hashlib.sha256(body).hexdigest()}
    elif key.endswith("manifest.json"):
        manifest = json.loads(body)
        manifest["export_date"] = NEW
        [table] = [t for t in manifest["tables"] if t["file"] == "fine_payments.csv.gz"]
        table.update(cut)
        body = json.dumps(manifest).encode()
    else:
        body = body.replace(OLD.encode(), NEW.encode())
    client.put_object(Bucket=bucket, Key=key.replace(OLD, NEW), Body=body, ContentType=head["ContentType"],
                      Metadata={k: v.replace(OLD, NEW) for k, v in head["Metadata"].items()})
PY
}
payments() { trino "SELECT count(*) FROM iceberg.bronze.bioguardia_finance__fine_payments"; }
registered() { pgq "${CATALOG_DB}" "SELECT count(*) FROM ${STATE}.bronze_promotions WHERE raw_object_key LIKE '${CUT_KEYS}'"; }
cut() {
  local rows; rows="$(payments)"
  need same "promotions of the new drop" 0 "$(registered)"
  need check "the cut drop is in raw" drop put
  build cut-file bronze
  same "cut-file: exit status" 1 "$?"
  check "Spark says that the stream ended" grep -q 'java.io.EOFException: Unexpected end of input stream' "${OUT}/cut-file.err"
  line_is cut-file bronze input_rejected 'a compressed input file is cut short'
  check "cut-file: the line names the dataset" grep -q ' source_id=bioguardia_finance dataset=fine_payments ' <<< "$(tail -n 1 "${OUT}/cut-file.err")"
  same "rows of fine_payments, as before" "${rows}" "$(payments)"
  same "promotions of the cut drop" 0 "$(registered)"
  need check "the cut drop is removed" drop remove
  check "Bronze succeeds" build cut-gone bronze
}

(( $# )) || { sed -n '2,21p' "$0"; exit 2; }
date -u +%Y%m%dT%H%M%S > "${OUT}/stamp"
for step in "$@"; do
  SCENARIO="${step}"
  log "== ${step}"
  case "${step}" in
    copy | start | cut) "${step}" ;;
    trino) trino_stops ;;  # `trino` is the helper that asks it
    *) echo "unknown step: ${step}" >&2; exit 2 ;;
  esac
  log "== ${step}: ${FAILURES} failed checks"
  (( FAILURES == 0 )) || exit 1
done

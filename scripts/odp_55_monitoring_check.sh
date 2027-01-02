#!/usr/bin/env bash
# ODP-55 live evidence: the monitoring profile, through its make targets.
#
#   COMPOSE_PROJECT_NAME=odp-55 scripts/odp_55_monitoring_check.sh
#
# It starts only Prometheus, Grafana and grafana-auth-init, in the project
# odp-55, with its own volumes, ports (13000, 19090) and secrets
# (.local/odp-55). It reads no .env and needs no other service. Grafana gets a
# DNS server that answers nothing, so a call to the outside would show in its
# log. It stops the services at the end and keeps the volumes. Output is names,
# counts, states and times. Wait 5 minutes before running it again: its failed
# logins count toward Grafana's login lockout.
set -u
cd "$(dirname "${BASH_SOURCE[0]}")/.." || exit 1
[[ "${COMPOSE_PROJECT_NAME:-}" == odp-55 ]] || { echo "COMPOSE_PROJECT_NAME must be odp-55" >&2; exit 2; }
[[ ! -e .env ]] || { echo "this check reads no .env; run it in a worktree without one" >&2; exit 2; }
OUT=".local/odp-55"
SECRETS="${PWD}/${OUT}/secrets"
mkdir -p "${OUT}/empty"
export GRAFANA_PORT="${GRAFANA_PORT:-13000}" PROMETHEUS_PORT="${PROMETHEUS_PORT:-19090}"
export ODP_GRAFANA_SECRETS_DIR="${SECRETS}"
GRAFANA="http://127.0.0.1:${GRAFANA_PORT}"
PROM="http://127.0.0.1:${PROMETHEUS_PORT}"
cat > "${OUT}/compose.override.yml" <<'YML'
services:
  grafana: {dns: ["127.0.0.1"]}
YML
COMPOSE=(docker compose -f docker-compose.yml -f "${OUT}/compose.override.yml")
FAILURES=0
log() { echo "[$(date -u +%H:%M:%S)] $*" | tee -a "${OUT}/check.log"; }
check() {  # check <description> <condition...>
  local what="$1"; shift
  if "$@"; then log "PASS ${what}"; else log "FAIL ${what}"; FAILURES=$((FAILURES + 1)); fi
}
same() { check "$1: $3 (expected $2)" test "$2" = "$3"; }
up() { make -s monitoring-up COMPOSE="${COMPOSE[*]}" >> "${OUT}/up.log" 2>&1; }
# The password goes to curl in a config read from a pipe, never in argv.
as() {  # as <password file or -> <curl arguments...>; prints the HTTP status, body in ${OUT}/body
  local file="$1"; shift
  local value="wrong-password"
  [[ "${file}" == - ]] || value="$(< "${file}")"
  curl -s -m 20 -o "${OUT}/body" -w '%{http_code}' -K <(printf 'user = "admin:%s"\n' "${value}") "$@"
}
admin() { as "${SECRETS}/admin.password" "$@"; }
json() { python3 -I -c "import json,sys; d=json.load(open(sys.argv[1])); print($1)" "${OUT}/body"; }
health() { docker inspect -f '{{.State.Health.Status}}' "odp-55-$1-1" 2>/dev/null; }
query_up() {  # query_up <extra query string>: targets that answer, through Grafana's data source
  admin "${GRAFANA}/api/datasources/proxy/uid/prometheus/api/v1/query?query=up$1" > /dev/null
  json "sum(1 for r in d['data']['result'] if r['value'][1] == '1')"
}
leaks() {  # leaks <file>: lines of it that hold a secret
  cat "${SECRETS}/admin.password" "${OUT}/old.password" "${SECRETS}/secret.key" 2>/dev/null \
    | awk 1 | grep -cFf - "$1"
}

: > "${OUT}/check.log"; : > "${OUT}/up.log"; rm -f "${OUT}/old.password"
same "running containers of odp-55" 0 "$(docker ps -q --filter label=com.docker.compose.project=odp-55 | wc -l)"
(( FAILURES == 0 )) || exit 1
# From here an interrupted run leaves no container running; the exit code is
# unchanged. Set after the guard, so a refused run stops nothing.
trap '"${COMPOSE[@]}" --profile monitoring stop > /dev/null 2>&1' EXIT
# Containers of an earlier run would bring their old log lines. Volumes stay.
"${COMPOSE[@]}" --profile monitoring down > /dev/null 2>&1

# A normal target does not start the profile.
same "monitoring services of a plain compose" 0 \
  "$(docker compose config --services | grep -cE 'grafana|prometheus')"
same "monitoring services with every other profile" 0 \
  "$(docker compose --profile lakehouse --profile orchestration --profile streaming --profile cdc --profile telemetry --profile sources config --services | grep -cE 'grafana|prometheus')"
same "monitoring in the commands of make up and airflow-up" 0 \
  "$(make -n up airflow-up 2>/dev/null | grep -cE 'monitoring|grafana|prometheus')"

# Blank password: refused before Grafana runs.
: > "${OUT}/empty/admin.password"; echo k > "${OUT}/empty/secret.key"
check "a blank password stops the profile" eval \
  '! ODP_GRAFANA_SECRETS_DIR="${PWD}/${OUT}/empty" "${COMPOSE[@]}" --profile monitoring up -d --wait grafana > "${OUT}/blank.log" 2>&1'
same "running Grafana containers after it" 0 "$(docker ps -q --filter name=odp-55-grafana-1 | wc -l)"
"${COMPOSE[@]}" --profile monitoring logs --no-color grafana-auth-init >> "${OUT}/blank.log" 2>&1
check "it stopped on the blank password" grep -q 'admin.password is missing or blank' "${OUT}/blank.log"

start=$(date +%s)
check "make monitoring-up" up
(( FAILURES == 0 )) || { tail -n 20 "${OUT}/up.log"; "${COMPOSE[@]}" --profile monitoring stop; exit 1; }
log "up in $(( $(date +%s) - start ))s"
same "Prometheus health" healthy "$(health prometheus)"
same "Grafana health" healthy "$(health grafana)"

# Login.
same "no login" 401 "$(curl -s -o /dev/null -w '%{http_code}' "${GRAFANA}/api/datasources")"
same "wrong password" 401 "$(as - "${GRAFANA}/api/datasources")"
same "admin/admin" 401 "$(curl -s -o /dev/null -w '%{http_code}' -u admin:admin "${GRAFANA}/api/datasources")"
same "the password of the file" 200 "$(admin "${GRAFANA}/api/datasources")"

# The data source answers a query.
for _ in $(seq 20); do [[ "$(query_up '')" == 2 ]] && break; sleep 3; done
same "targets up, asked through Grafana" 2 "$(query_up '')"
same "data source health" 200 "$(admin "${GRAFANA}/api/datasources/uid/prometheus/health")"

# Local only: both ports answer on 127.0.0.1 and on no other address of the PC.
same "Prometheus on 127.0.0.1" 200 "$(curl -s -m 5 -o /dev/null -w '%{http_code}' "${PROM}/-/ready")"
addresses="$(ip -4 -o addr show scope global | awk '{sub("/.*", "", $4); print $4}')"
check "the PC has other addresses" test -n "${addresses}"
for address in ${addresses}; do
  for port in "${GRAFANA_PORT}" "${PROMETHEUS_PORT}"; do
    same "${address}:${port}" 000 "$(curl -s -m 5 -o /dev/null -w '%{http_code}' "http://${address}:${port}/")"
  done
done

# Settings that keep Grafana from calling out, as the running server reports them.
same "settings read" 200 "$(admin "${GRAFANA}/api/admin/settings")"
same "outgoing settings still on" 0 "$(json "sum(d[s].get(k) != v for s, k, v in [
  ('analytics','reporting_enabled','false'), ('analytics','check_for_updates','false'),
  ('analytics','check_for_plugin_updates','false'), ('news','news_feed_enabled','false'),
  ('security','disable_gravatar','true'), ('snapshots','external_enabled','false'),
  ('plugins','preinstall_disabled','true')])")"

# The password file is authoritative: a new password replaces the old one.
cp "${SECRETS}/admin.password" "${OUT}/old.password"
od -An -N24 -tx1 /dev/urandom | tr -d ' \n' > "${SECRETS}/admin.password"
"${COMPOSE[@]}" --profile monitoring logs --no-color > "${OUT}/containers.log" 2>&1
check "make monitoring-up with a new password" up
same "new password" 200 "$(admin "${GRAFANA}/api/datasources")"
same "old password" 401 "$(as "${OUT}/old.password" "${GRAFANA}/api/datasources")"

# Data survives a restart: the containers are removed, the volumes are not.
folder="odp55-$(date +%s)"
same "folder created" 200 "$(admin -H 'Content-Type: application/json' -d "{\"title\":\"${folder}\",\"uid\":\"${folder}\"}" "${GRAFANA}/api/folders")"
sleep 20
before=$(date +%s)
docker inspect odp-55-grafana-1 odp-55-prometheus-1 > "${OUT}/inspect.json"
"${COMPOSE[@]}" --profile monitoring logs --no-color >> "${OUT}/containers.log" 2>&1
check "containers removed" "${COMPOSE[@]}" --profile monitoring down
sleep 5
check "make monitoring-up again" up
same "folder after the restart" 200 "$(admin "${GRAFANA}/api/folders/${folder}")"
same "targets up at a time before the restart" 2 "$(query_up "&time=${before}")"
log "memory: $(docker stats --no-stream --format '{{.Name}} {{.MemUsage}}' odp-55-grafana-1 odp-55-prometheus-1 | tr '\n' ' ')"

# No secret in the logs, the container settings or the make output.
"${COMPOSE[@]}" --profile monitoring logs --no-color >> "${OUT}/containers.log" 2>&1
lines=$(wc -l < "${OUT}/containers.log")
check "container logs read: ${lines} lines" test "${lines}" -gt 50
check "the failed logins are in them" grep -qiE 'invalid (username or )?password|password-auth.failed|status=401' "${OUT}/containers.log"
for file in containers.log inspect.json up.log blank.log; do
  same "lines with a secret in ${file}" 0 "$(leaks "${OUT}/${file}")"
done
# Positive controls: Grafana's lines are found, and the DNS override does block
# a call out. A failed line here may only quote a documentation link: read it.
check "Grafana's log lines are found" grep -qE '^grafana-1 ' "${OUT}/containers.log"
same "Grafana error lines in the log" 0 "$(grep -cE '^grafana-1 .*level=error' "${OUT}/containers.log")"
"${COMPOSE[@]}" --profile monitoring exec -T grafana wget -T 5 -qO /dev/null https://grafana.com > "${OUT}/lookup.log" 2>&1
check "Grafana cannot look an outside name up" grep -q 'bad address' "${OUT}/lookup.log"
same "log lines about an outside host" 0 \
  "$(grep -ciE 'lookup [a-z0-9.-]+\.(com|net|org|io)|grafana\.com' <(grep -E '^grafana-1 ' "${OUT}/containers.log" | grep -E 'level=(warn|error)'))"

check "make monitoring-stop" make -s monitoring-stop COMPOSE="${COMPOSE[*]}"
same "running containers of odp-55" 0 "$(docker ps -q --filter label=com.docker.compose.project=odp-55 | wc -l)"
rm -f "${OUT}/body"
log "${FAILURES} failures; volumes of odp-55 are kept"
exit $(( FAILURES > 0 ))

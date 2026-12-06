#!/usr/bin/env bash
# Debezium CDC operations (ODP-44, docs/architecture/debezium-cdc.md).
#   status: connector and task state, and the replication slot row.
#   drop:   stop the connector, delete its offsets and the connector, and drop
#           the slot, so the next `make cdc-up` takes a new snapshot.
# Prints states and positions only, never the connector config or a task trace.
set -euo pipefail

compose=(docker compose --profile streaming --profile cdc)
connector=olist-synth
slot=odp_cdc_olist_synth
rest=http://localhost:8083/connectors/$connector

set -a
[ -f .env.example ] && . ./.env.example
[ -f .env ] && . ./.env
set +a

worker() {
  "${compose[@]}" exec -T debezium "$@"
}

psql_admin() {
  "${compose[@]}" exec -T postgres psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -v ON_ERROR_STOP=1 "$@"
}

# HTTP status code of a REST call to the worker; the body is discarded.
http() {
  worker curl -s -o /dev/null -w '%{http_code}' -X "$1" "$2" || echo 000
}

require_worker() {
  if ! worker curl -sf -o /dev/null http://localhost:8083/connectors 2>/dev/null; then
    echo "the Debezium worker is not running; start it with: make cdc-up" >&2
    exit 1
  fi
}

status() {
  echo "== connector $connector"
  # The status JSON stays in the pipe: a failed task's trace is neither printed nor kept.
  if ! worker curl -sf "$rest/status" 2>/dev/null | python3 -c '
import json, sys
s = json.load(sys.stdin)
print("connector", s["connector"]["state"])
for t in s.get("tasks", []):
    print("task", t["id"], t["state"])
if not s.get("tasks"):
    print("task none")
' 2>/dev/null; then
    echo "not registered, or the worker is down (docker logs odp-debezium)"
  fi
  echo "== slot $slot"
  psql_admin -c "SELECT slot_name, active, confirmed_flush_lsn, wal_status,
    pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)) AS retained_wal
    FROM pg_replication_slots WHERE slot_name = '$slot'"
}

fail() {
  echo "$1; the slot is kept. Fix it and run make cdc-drop again." >&2
  exit 1
}

drop() {
  require_worker
  if [ "$(http GET "$rest")" = 404 ]; then
    # A connector removed by cdc-drop has no offsets left. One deleted another
    # way keeps them, and they outlive the slot.
    echo "connector $connector is not registered; skipping stop, offsets and delete"
    echo "if it was deleted without make cdc-drop, its offsets remain: run make cdc-up, then make cdc-drop again"
  else
    echo "stopping connector $connector"
    code=$(http PUT "$rest/stop")
    case "$code" in 202 | 204) ;; *) fail "stop failed (HTTP $code)" ;; esac
    stopped=
    for _ in $(seq 1 30); do
      if worker curl -s "$rest/status" | grep -q '"connector":{"state":"STOPPED"'; then
        stopped=1
        break
      fi
      sleep 1
    done
    [ -n "$stopped" ] || fail "connector did not reach STOPPED"
    echo "deleting offsets of $connector"
    code=$(http DELETE "$rest/offsets")
    case "$code" in 200) ;; *) fail "offset reset failed (HTTP $code)" ;; esac
    echo "deleting connector $connector"
    code=$(http DELETE "$rest")
    case "$code" in 204 | 404) ;; *) fail "delete failed (HTTP $code)" ;; esac
  fi
  echo "dropping slot $slot"
  # The slot stays active for a moment after the task stops.
  for _ in $(seq 1 30); do
    if psql_admin -qAt -c "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots
        WHERE slot_name = '$slot' AND NOT active" >/dev/null &&
      [ -z "$(psql_admin -qAt -c "SELECT 1 FROM pg_replication_slots WHERE slot_name = '$slot'")" ]; then
      echo "slot $slot dropped (or absent); the next make cdc-up takes a new snapshot"
      return 0
    fi
    sleep 1
  done
  echo "slot $slot is still active; is another consumer attached?" >&2
  return 1
}

case "${1:-}" in
  status) status ;;
  drop) drop ;;
  *)
    echo "usage: $0 status|drop" >&2
    exit 2
    ;;
esac

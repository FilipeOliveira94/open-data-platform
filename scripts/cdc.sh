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

status() {
  echo "== connector $connector"
  if ! worker curl -sf "$rest/status" -o /tmp/odp-cdc-status.json; then
    echo "not registered, or the worker is down (docker logs odp-debezium)"
  else
    worker python3 -c '
import json
s = json.load(open("/tmp/odp-cdc-status.json"))
print("connector", s["connector"]["state"])
for t in s.get("tasks", []):
    print("task", t["id"], t["state"])
if not s.get("tasks"):
    print("task none")
'
  fi
  echo "== slot $slot"
  psql_admin -c "SELECT slot_name, active, confirmed_flush_lsn, wal_status,
    pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)) AS retained_wal
    FROM pg_replication_slots WHERE slot_name = '$slot'"
}

drop() {
  echo "stopping connector $connector"
  worker curl -s -o /dev/null -X PUT "$rest/stop"
  for _ in $(seq 1 30); do
    state=$(worker curl -s "$rest/status" | grep -o '"state":"[A-Z]*"' | head -1 || true)
    [ "$state" = '"state":"STOPPED"' ] && break
    sleep 1
  done
  echo "deleting offsets of $connector"
  worker curl -sf -o /dev/null -X DELETE "$rest/offsets"
  echo "deleting connector $connector"
  worker curl -sf -o /dev/null -X DELETE "$rest"
  echo "dropping slot $slot"
  # The slot stays active for a moment after the task stops.
  for _ in $(seq 1 30); do
    if psql_admin -qAt -c "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots
        WHERE slot_name = '$slot' AND NOT active" >/dev/null &&
      [ -z "$(psql_admin -qAt -c "SELECT 1 FROM pg_replication_slots WHERE slot_name = '$slot'")" ]; then
      echo "slot $slot dropped (or absent)"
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

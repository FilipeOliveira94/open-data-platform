#!/usr/bin/env bash
# ODP-46: rebuild the CDC stream tables from a new Debezium snapshot
# (docs/architecture/cdc-stream-consumer.md#rebuild).
#
# Order matters: the connector is dropped before the rebuild's start time is
# recorded, so every record the old connector wrote is older than it, and the
# consumer reads only the new snapshot and what follows it.
#   1. make cdc-drop                     connector, offsets and slot gone
#   2. cdc-stream rebuild-start          pending rebuild; tables, floors and checkpoint dropped
#   3. make cdc-up                       new snapshot
#   4. cdc-stream rebuild-finish         drain from the start time, mark finished
# A failure stops the script and leaves the rebuild pending: `run` and `drain`
# refuse to start, and running this script again starts a new rebuild.
set -euo pipefail

if [ -n "$(docker ps -q --filter name='^odp-cdc-stream$')" ]; then
  echo "the CDC consumer is running: make cdc-stream-stop first" >&2
  exit 1
fi

make cdc-drop
make cdc-stream ARGS=rebuild-start
make cdc-up
make cdc-stream ARGS=rebuild-finish

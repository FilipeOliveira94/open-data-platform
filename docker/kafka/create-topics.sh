#!/usr/bin/env bash
# Create the BioGuardia telemetry topics (P11-03, ADR-0028). Idempotent: an
# existing topic keeps its partitions and gets the retention applied again.
set -euo pipefail

bin=/opt/kafka/bin
server=kafka:9092
retention_ms=$((RETENTION_HOURS * 3600 * 1000))
# Kafka starts a new segment after this much message time. A backfill (ODP-199)
# raises it: 1 hour would leave one segment per hour of history and partition.
segment_ms=$((${SEGMENT_HOURS:-1} * 3600 * 1000))

topic() {
  local name=$1 partitions=$2 bytes=$3
  "$bin/kafka-topics.sh" --bootstrap-server "$server" --create --if-not-exists \
    --topic "$name" --partitions "$partitions" --replication-factor 1 \
    --config "retention.ms=$retention_ms" --config "retention.bytes=$bytes" \
    --config "segment.ms=$segment_ms" --config compression.type=producer
  "$bin/kafka-configs.sh" --bootstrap-server "$server" --alter --entity-type topics \
    --entity-name "$name" --add-config "retention.ms=$retention_ms,retention.bytes=$bytes,segment.ms=$segment_ms"
}

# Kafka Connect state (ODP-44): compacted, never time-expired.
compacted() {
  local name=$1 partitions=$2
  "$bin/kafka-topics.sh" --bootstrap-server "$server" --create --if-not-exists \
    --topic "$name" --partitions "$partitions" --replication-factor 1 \
    --config cleanup.policy=compact
}

# retention.bytes is per partition.
topic bioguardia.telemetry.readings.v1 6 4294967296
topic bioguardia.telemetry.health.v1 3 4294967296
topic bioguardia.telemetry.alerts.v1 3 1073741824
topic bioguardia.telemetry.gateway.v1 1 1073741824

# Debezium CDC (ODP-44, docs/architecture/debezium-cdc.md). One partition per
# table keeps the table's change order. Connect's own topic creation is off, so
# a table added to olist_synth needs its topic here first.
compacted odp.cdc.connect.configs 1
compacted odp.cdc.connect.offsets 1
compacted odp.cdc.connect.status 1
topic odp.cdc.olist_synth.sellers 1 1073741824
topic odp.cdc.olist_synth.customers 1 1073741824
topic odp.cdc.olist_synth.orders 1 1073741824
topic odp.cdc.olist_synth.order_items 1 1073741824
topic __debezium-heartbeat.odp.cdc 1 67108864
# Logical decoding messages of the heartbeat query; capturing them is what lets
# Debezium confirm the slot position while olist_synth is quiet.
topic odp.cdc.message 1 67108864
"$bin/kafka-topics.sh" --bootstrap-server "$server" --describe --topic bioguardia.telemetry.readings.v1

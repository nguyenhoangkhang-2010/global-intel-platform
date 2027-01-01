#!/usr/bin/env bash
# Creates all Kafka topics. Idempotent.
# raw.*  : system of record, kept forever (retention.ms=-1) so any consumer can replay history.
# clean.*: normalized + validated + de-duplicated stream (the curated contract for consumers).
set -euo pipefail

BOOTSTRAP="${KAFKA_BOOTSTRAP:-kafka:9092}"
PARTITIONS="${TOPIC_PARTITIONS:-6}"
KT=/opt/kafka/bin/kafka-topics.sh

create() {
  local topic="$1"; shift
  "$KT" --bootstrap-server "$BOOTSTRAP" --create --if-not-exists \
        --topic "$topic" --partitions "$PARTITIONS" --replication-factor 1 "$@"
}

for t in raw.weather raw.air_quality raw.flood raw.quake raw.traffic raw.river_level raw.flood_warning raw.usgs_water raw.tide_level raw.gdacs raw.eonet; do
  create "$t" --config retention.ms=-1 --config compression.type=lz4
done

create clean.observations --config retention.ms=-1 --config compression.type=lz4

# alerts: one message per alert event, keyed by alert_id (a notifier can de-duplicate on the key).
create alerts --config retention.ms=-1 --config compression.type=lz4

# dlq.raw: records that broke their topic's contract (schemas/), with the reason. Kept, not processed.
create dlq.raw --config retention.ms=-1 --config compression.type=lz4

# cdc.*: changes of PostgreSQL tables, published by Debezium. One partition keeps them in commit order,
# and they are kept forever because the history is how a consumer rebuilds the table.
PARTITIONS=1 create cdc.public.monitored_cities --config retention.ms=-1

echo "topics:"
"$KT" --bootstrap-server "$BOOTSTRAP" --list

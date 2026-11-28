#!/usr/bin/env bash
# Prints message counts per topic (end offset - start offset). Run inside the kafka container:
#   Get-Content scripts/topic-counts.sh | docker exec -i gip-kafka-1 bash -s
BOOTSTRAP="${KAFKA_BOOTSTRAP:-localhost:9092}"
GO=/opt/kafka/bin/kafka-get-offsets.sh
for t in raw.weather raw.air_quality raw.flood raw.quake raw.traffic clean.observations; do
  end=$($GO --bootstrap-server "$BOOTSTRAP" --topic "$t" --time latest   2>/dev/null | awk -F: '{s+=$3} END {print s+0}')
  beg=$($GO --bootstrap-server "$BOOTSTRAP" --topic "$t" --time earliest 2>/dev/null | awk -F: '{s+=$3} END {print s+0}')
  printf "%-20s %10d\n" "$t" "$((end - beg))"
done

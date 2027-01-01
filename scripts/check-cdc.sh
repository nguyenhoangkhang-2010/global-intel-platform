#!/usr/bin/env bash
# Does every change reach Kafka, also one made while the connector is down? Needs the stack with
# docker-compose.cdc.yml. Uses a switched-off city of its own, so nothing is polled for it, and
# deletes it again (its changes stay in the topic's history).
#
# The second case is a regression test: with heartbeats by pg_logical_emit_message the connector came
# back, reported RUNNING and skipped the first INSERT made while it was away.
set -euo pipefail

TOPIC=cdc.public.monitored_cities
CONNECTOR="http://localhost:8083/connectors/gip-monitored-cities"
RUN="check-$(date +%s)"

in_service() { MSYS_NO_PATHCONV=1 docker compose exec -T "$@"; }
sql() { in_service postgres psql -U gip -d gip -X -q -t -A -v ON_ERROR_STOP=1 -c "$1"; }
slot_is() {
  for _ in $(seq 60); do
    [ "$(sql "SELECT active FROM pg_replication_slots WHERE slot_name = 'gip_cdc'")" = "$1" ] && return
    sleep 1
  done
  echo "FAIL: the slot did not become active=$1"; exit 1
}
add() { sql "INSERT INTO monitored_cities (id, name, country, lat, lon, active) VALUES ('cdc_check', '$1', 'ZZ', 0, 0, false)"; }
remove() { sql "DELETE FROM monitored_cities WHERE id = 'cdc_check'"; }
expect() {
  for _ in 1 2 3 4 5; do
    if in_service kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
        --topic "$TOPIC" --from-beginning --timeout-ms 4000 2>/dev/null | grep "\"$1\"" >/dev/null; then
      echo "ok   $2"; return
    fi
  done
  echo "FAIL: $2"; exit 1
}
trap 'curl -fsS -X PUT "$CONNECTOR/resume" || true; remove || true' EXIT

slot_is t
remove
add "$RUN-up"
expect "$RUN-up" "a change is published"
# Three rounds: PostgreSQL's background processes sometimes write a record in between, and that round
# then proves nothing.
for round in 1 2 3; do
  remove
  sleep 12      # a heartbeat (10 s) is then the last thing the connector saw, as in a quiet hour

  curl -fsS -X PUT "$CONNECTOR/stop"
  # Insert the moment the slot is released, from one session: the change must be the first WAL record
  # after the last confirmed position, or the bug this guards against does not show.
  in_service postgres psql -U gip -d gip -X -q -t -A -v ON_ERROR_STOP=1 <<SQL
DO \$\$ BEGIN
  FOR i IN 1..30000 LOOP
    EXIT WHEN NOT (SELECT active FROM pg_replication_slots WHERE slot_name = 'gip_cdc');
    PERFORM pg_sleep(0.001);
  END LOOP;
END \$\$;
SELECT 'WAL between the last confirmed change and this one: '
       || pg_wal_lsn_diff(pg_current_wal_insert_lsn(), confirmed_flush_lsn) || ' bytes'
  FROM pg_replication_slots WHERE slot_name = 'gip_cdc';
INSERT INTO monitored_cities (id, name, country, lat, lon, active) VALUES ('cdc_check', '$RUN-down-$round', 'ZZ', 0, 0, false);
SQL
  curl -fsS -X PUT "$CONNECTOR/resume"
  slot_is t
  expect "$RUN-down-$round" "a change made while the connector was down is published (round $round)"
done
echo "PASS"

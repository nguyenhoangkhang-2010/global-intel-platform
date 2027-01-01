#!/usr/bin/env bash
# Prepares change data capture and registers the connector. Idempotent: runs on every start.
set -euo pipefail

CONNECTOR=gip-monitored-cities
CONNECT="${CONNECT_URL:-http://debezium:8083}"
: "${CDC_PASSWORD:?CDC_PASSWORD is required}"

# A database created before this feature has no such table: docker-entrypoint only runs db/init once.
psql -X -q -v ON_ERROR_STOP=1 -f /db/init/04_monitored_cities.sql

# The connector logs in with a role of its own that can replicate and read this one table.
# Heartbeats are rows of a table, not pg_logical_emit_message: see docs/runbook.md, Change data capture.
psql -X -q -v ON_ERROR_STOP=1 -v password="$CDC_PASSWORD" <<'SQL'
SELECT 'CREATE ROLE gip_cdc' WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'gip_cdc') \gexec
ALTER ROLE gip_cdc WITH LOGIN REPLICATION PASSWORD :'password';
GRANT USAGE ON SCHEMA public TO gip_cdc;
GRANT SELECT ON monitored_cities TO gip_cdc;
GRANT SELECT, INSERT, UPDATE ON cdc_heartbeat TO gip_cdc;
SELECT 'CREATE PUBLICATION gip_cdc' WHERE NOT EXISTS (SELECT FROM pg_publication WHERE pubname = 'gip_cdc') \gexec
ALTER PUBLICATION gip_cdc SET TABLE monitored_cities, cdc_heartbeat;
SQL
echo "table, role and publication are in place"

curl -fsS -X PUT -H 'Content-Type: application/json' --data @/cdc/connector.json \
  "$CONNECT/connectors/$CONNECTOR/config" >/dev/null
for _ in $(seq 30); do
  status="$(curl -fsS "$CONNECT/connectors/$CONNECTOR/status" || true)"
  # Two RUNNING: the connector and its task.
  [ "$(grep -o '"state":"RUNNING"' <<<"$status" | wc -l)" -ge 2 ] && { echo "$CONNECTOR is running"; exit 0; }
  sleep 2
done
echo "$CONNECTOR did not start: ${status:0:2000}"
exit 1

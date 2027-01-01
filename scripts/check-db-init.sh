#!/usr/bin/env bash
# Applies db/init/*.sql to an empty TimescaleDB/PostGIS database and checks the schema contract
# the streaming jobs rely on. Used by CI and runnable locally:
#
#   PGHOST=localhost PGUSER=gip PGPASSWORD=... PGDATABASE=gip_ci ./scripts/check-db-init.sh
#
# The target database must exist and be EMPTY: the script inserts test rows (and removes them).
set -euo pipefail

cd "$(dirname "$0")/.."
command -v psql >/dev/null || { echo "psql not found"; exit 2; }

sql() { psql -v ON_ERROR_STOP=1 -X -q -t -A "$@"; }
fail() { echo "FAIL: $*"; exit 1; }

# Run the init scripts twice: they must be idempotent (docker re-runs them on a fresh volume only,
# but a developer can re-apply them by hand).
for pass in 1 2; do
  for f in db/init/*.sql; do
    sql -f "$f" >/dev/null
  done
  echo "ok   init scripts applied (pass $pass)"
done

for t in observations obs_1h anomalies dq_rejects alerts monitored_cities cdc_heartbeat; do
  [ "$(sql -c "SELECT to_regclass('public.$t') IS NOT NULL")" = "t" ] || fail "table $t missing"
done
echo "ok   tables present"

hypertables=$(sql -c "SELECT string_agg(hypertable_name, ',' ORDER BY hypertable_name) FROM timescaledb_information.hypertables")
[ "$hypertables" = "obs_1h,observations" ] || fail "unexpected hypertables: '$hypertables'"
echo "ok   hypertables: $hypertables"

[ "$(sql -c "SELECT count(*) FROM timescaledb_information.continuous_aggregates WHERE view_name = 'obs_hourly'")" = "1" ] \
  || fail "continuous aggregate obs_hourly missing"
echo "ok   continuous aggregate obs_hourly"

# The Flink JDBC sink upserts on (obs_id, event_time): the same key twice must stay one row,
# and the trigger must derive the PostGIS geometry from lon/lat.
upsert() {
  sql -c "INSERT INTO observations (obs_id, source, domain, station_id, metric, value, event_time, lat, lon)
          VALUES ('ci|probe', 'ci', 'weather', 'probe', 'temperature', $1, '2026-01-01T00:00:00Z', 10.8, 106.6)
          ON CONFLICT (obs_id, event_time) DO UPDATE SET value = EXCLUDED.value" >/dev/null
}
upsert 1.0
upsert 2.0
[ "$(sql -c "SELECT count(*) FROM observations WHERE obs_id = 'ci|probe'")" = "1" ] || fail "upsert created a duplicate row"
[ "$(sql -c "SELECT value FROM observations WHERE obs_id = 'ci|probe'")" = "2" ] || fail "upsert did not update the value"
[ "$(sql -c "SELECT geom IS NOT NULL AND round(ST_Y(geom::geometry)::numeric, 1) = 10.8 FROM observations WHERE obs_id = 'ci|probe'")" = "t" ] \
  || fail "geom trigger did not set a geometry from lon/lat"
echo "ok   upsert is idempotent and geom is derived"

sql -c "DELETE FROM observations WHERE obs_id = 'ci|probe'" >/dev/null

# Alerts: the Flink sink upserts on alert_id, the severity is constrained, the geometry is derived,
# and the alerts_active view keeps only the latest alert per rule and station.
alert() {
  sql -c "INSERT INTO alerts (alert_id, rule_id, severity, severity_rank, domain, station_id, metric, value, threshold,
                              lat, lon, event_time, detected_at, message)
          VALUES ('$1', 'ci_rule', '$2', $3, 'flood', 'ci_station', 'm', 1.0, 0.5, 51.5, -0.1,
                  now() - interval '$4 minutes', now(), 'ci') ON CONFLICT (alert_id) DO UPDATE SET severity = EXCLUDED.severity" >/dev/null
}
alert 'ci|a|warning' warning 2 30
alert 'ci|a|warning' warning 2 30
[ "$(sql -c "SELECT count(*) FROM alerts WHERE alert_id = 'ci|a|warning'")" = "1" ] || fail "alert upsert created a duplicate"
alert 'ci|a|critical' critical 3 5
[ "$(sql -c "SELECT geom IS NOT NULL FROM alerts WHERE alert_id = 'ci|a|critical'")" = "t" ] || fail "alerts geom trigger did not run"
[ "$(sql -c "SELECT alert_id FROM alerts_active WHERE rule_id = 'ci_rule'")" = "ci|a|critical" ] \
  || fail "alerts_active must show only the most recent alert per rule and station"
if sql -c "INSERT INTO alerts (alert_id, rule_id, severity, severity_rank, domain, station_id, metric, value, threshold, lat, lon, event_time, detected_at, message)
           VALUES ('ci|bad', 'r', 'fatal', 1, 'd', 's', 'm', 1, 1, 0, 0, now(), now(), 'm')" >/dev/null 2>&1; then
  fail "an unknown severity was accepted"
fi
sql -c "DELETE FROM alerts WHERE rule_id = 'ci_rule'" >/dev/null
echo "ok   alerts: idempotent upsert, derived geometry, severity constraint, active view"

# river_alert_review: three scenarios placed far apart so their neighbours cannot mix.
#   A  a lone spike (10x) among 3 calm neighbours               -> uncorroborated
#   B  a high reading with 3 neighbours that are also high      -> real, corroborated
#   C  a spike with only 2 neighbours (too little evidence)      -> never flagged
#   D  a calm neighbour 200 km away must not count for A
for spec in 'A 51.0 3 0.5' 'B 52.0 3 2.0' 'C 53.0 2 0.5'; do
  read -r name lat count level <<< "$spec"
  sql -c "INSERT INTO alerts (alert_id, rule_id, severity, severity_rank, domain, station_id, metric, value, threshold, lat, lon, event_time, detected_at, message)
          VALUES ('ci|rv|$name', 'river_level_high', 'critical', 3, 'flood', 'ci:$name', 'river_level_relative', 10.0, 2.0, $lat, 0.0, now(), now(), 'ci')" >/dev/null
  sql -c "INSERT INTO observations (obs_id, source, domain, station_id, metric, value, event_time, lat, lon)
          SELECT 'ci|n|$name|' || i, 'uk-ea', 'flood', 'ci:$name:n' || i, 'river_level_relative', $level, now(), $lat + i * 0.01, 0.0
          FROM generate_series(1, $count) i" >/dev/null
done
sql -c "INSERT INTO observations (obs_id, source, domain, station_id, metric, value, event_time, lat, lon)
        VALUES ('ci|n|D', 'uk-ea', 'flood', 'ci:D', 'river_level_relative', 3.0, now(), 49.0, 0.0)" >/dev/null
review=$(sql -F ' ' -c "SELECT right(alert_id, 1), neighbours_checked, neighbours_corroborating, uncorroborated
                        FROM river_alert_review WHERE alert_id LIKE 'ci|rv|%' ORDER BY alert_id")
expected=$'A 3 0 t\nB 3 3 f\nC 2 0 f'
[ "$review" = "$expected" ] || fail "river_alert_review gave: $(echo "$review" | tr '\n' ';') expected: $(echo "$expected" | tr '\n' ';')"
sql -c "DELETE FROM alerts WHERE alert_id LIKE 'ci|rv|%'" >/dev/null
sql -c "DELETE FROM observations WHERE obs_id LIKE 'ci|n|%'" >/dev/null
echo "ok   river_alert_review: isolated alert flagged, corroborated alert and thin evidence not flagged"
# monitored_cities: what would break the connector is refused, and a change says when it was made.
city() { sql -c "INSERT INTO monitored_cities (id, name, country, lat, lon) VALUES ('$1', 'CI', '$2', $3, 0)" >/dev/null 2>&1; }
for bad in "ci_probe VN 91" "ci_probe vn 10" "CI|probe VN 10"; do
  # shellcheck disable=SC2086
  if city $bad; then fail "monitored_cities accepted: $bad"; fi
done
city ci_probe VN 10 || fail "monitored_cities refused a valid city"
sql -c "UPDATE monitored_cities SET updated_at = 'epoch', active = false WHERE id = 'ci_probe'" >/dev/null
[ "$(sql -c "SELECT updated_at > now() - interval '1 hour' FROM monitored_cities WHERE id = 'ci_probe'")" = "t" ] \
  || fail "monitored_cities.updated_at is not maintained"
sql -c "DELETE FROM monitored_cities WHERE id = 'ci_probe'" >/dev/null
echo "ok   monitored_cities: constraints and change time"
echo "PASS"

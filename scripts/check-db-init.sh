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

for t in observations obs_1h anomalies dq_rejects; do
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
echo "PASS"

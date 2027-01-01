-- Alerts raised by the streaming job `gip-alerts` (flink/sql/40_alerts.sql).
--
-- One row is one alert EVENT: a rule fired for a station at a severity. alert_id is deterministic
-- (rule | station | severity | cool-down bucket), so the sink is an idempotent upsert: replaying
-- history or a Flink restart cannot create duplicates, and a condition that persists raises one
-- alert per cool-down period instead of one per observation.
CREATE TABLE IF NOT EXISTS alerts (
    alert_id      text             PRIMARY KEY,
    rule_id       text             NOT NULL,
    severity      text             NOT NULL CHECK (severity IN ('info', 'warning', 'critical')),
    severity_rank smallint         NOT NULL CHECK (severity_rank BETWEEN 1 AND 3),
    domain        text             NOT NULL,
    station_id    text             NOT NULL,
    metric        text             NOT NULL,
    value         double precision NOT NULL,
    threshold     double precision NOT NULL,
    lat           double precision NOT NULL,
    lon           double precision NOT NULL,
    geom          geography(Point, 4326),
    event_time    timestamptz      NOT NULL,   -- when the observation happened
    ingest_time   timestamptz,                 -- when the connector fetched it
    detected_at   timestamptz      NOT NULL,   -- when the streaming job raised the alert
    message       text             NOT NULL
);

CREATE INDEX IF NOT EXISTS alerts_event_time ON alerts (event_time DESC);
CREATE INDEX IF NOT EXISTS alerts_rule_station ON alerts (rule_id, station_id, event_time DESC);
CREATE INDEX IF NOT EXISTS alerts_geom ON alerts USING GIST (geom);

-- Same lon/lat -> geography trigger the observations table uses.
DROP TRIGGER IF EXISTS alerts_set_geom ON alerts;
CREATE TRIGGER alerts_set_geom
    BEFORE INSERT OR UPDATE ON alerts
    FOR EACH ROW EXECUTE FUNCTION set_observation_geom();

-- Spatial corroboration of river alerts. A regional flood lifts neighbouring gauges too.
--
-- Found on real data: of 69 river-level alerts only 2 had a neighbour within 15 km that also
-- reached the warning level. 27 came from one gauge that jumped from 0.66 to 10.4 in one hour,
-- stayed flat for 21 hours and dropped back in one step while its 20 neighbours stayed normal:
-- that pattern is a sensor fault. For the other isolated alerts the cause is NOT known: many are
-- lock and weir gauges whose "typical range" is only a few centimetres, where river regulation
-- or very local runoff can move the relative level without any flood.
--
-- So the view claims only what the data shows. An alert is `uncorroborated` when at least 3 other
-- gauges within 15 km reported in the 3 hours either side and NONE reached the warning level
-- (1.5 relative). With fewer than 3 neighbours there is too little evidence, so it is not flagged.
CREATE OR REPLACE VIEW river_alert_review AS
SELECT
    a.alert_id,
    a.station_id,
    a.severity,
    a.value,
    a.event_time,
    n.neighbours_checked,
    n.neighbours_corroborating,
    (n.neighbours_checked >= 3 AND n.neighbours_corroborating = 0) AS uncorroborated
FROM alerts a
CROSS JOIN LATERAL (
    SELECT
        count(DISTINCT o.station_id)                               AS neighbours_checked,
        count(DISTINCT o.station_id) FILTER (WHERE o.value >= 1.5) AS neighbours_corroborating
    FROM observations o
    WHERE o.metric = 'river_level_relative'
      AND o.source = 'uk-ea'
      AND o.station_id <> a.station_id
      AND o.event_time BETWEEN a.event_time - interval '3 hours' AND a.event_time + interval '3 hours'
      AND ST_DWithin(o.geom, a.geom, 15000)
) n
WHERE a.rule_id = 'river_level_high';

-- The most recent alert per rule and station over the last 24 hours: "what is wrong right now".
CREATE OR REPLACE VIEW alerts_active AS
SELECT DISTINCT ON (rule_id, station_id) *
FROM alerts
WHERE event_time > now() - interval '24 hours'
ORDER BY rule_id, station_id, event_time DESC, severity_rank DESC;

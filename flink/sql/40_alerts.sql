-- =====================================================================================
-- Job 4: gip-alerts
--   clean.observations -> threshold rules -> cool-down de-duplication
--     -> PostgreSQL `alerts` (idempotent upsert)  +  Kafka topic `alerts` (for notifiers)
--
-- Reading history from the beginning of the log re-evaluates every rule over past data, which is
-- how a NEW rule is back-tested: start the job with GROUP_SUFFIX=-new and STARTUP_MODE=earliest-offset.
-- =====================================================================================
SET 'pipeline.name' = 'gip-alerts';
SET 'table.exec.state.ttl' = '48 h';
-- Light job (it filters ~9 million observations down to a few thousand alerts): one slot is enough,
-- and a fourth job at the default parallelism of 2 used the last free slots, which hung every
-- ad-hoc batch query (the rule test, lake queries) until a slot was freed.
SET 'parallelism.default' = '1';

CREATE TABLE clean_alert_src (
  obs_id STRING, source STRING, domain STRING, station_id STRING, metric STRING,
  `value` DOUBLE, unit STRING, event_time TIMESTAMP(3), lat DOUBLE, lon DOUBLE,
  ingest_time TIMESTAMP(3)
) WITH (
  'connector' = 'kafka', 'topic' = 'clean.observations',
  'properties.bootstrap.servers' = 'kafka:9092',
  'properties.group.id' = 'gip-alerts${GROUP_SUFFIX}',
  'scan.startup.mode' = '${STARTUP_MODE}', 'properties.auto.offset.reset' = 'earliest',
  'format' = 'json', 'json.timestamp-format.standard' = 'ISO-8601',
  'json.ignore-parse-errors' = 'true'
);

CREATE TABLE pg_alerts (
  alert_id STRING, rule_id STRING, severity STRING, severity_rank INT,
  domain STRING, station_id STRING, metric STRING, `value` DOUBLE, threshold DOUBLE,
  lat DOUBLE, lon DOUBLE,
  event_time TIMESTAMP(3), ingest_time TIMESTAMP(3), detected_at TIMESTAMP(3),
  message STRING,
  PRIMARY KEY (alert_id) NOT ENFORCED
) WITH (
  'connector' = 'jdbc',
  'url' = 'jdbc:postgresql://postgres:5432/gip?reWriteBatchedInserts=true',
  'table-name' = 'public.alerts', 'username' = 'gip', 'password' = '${POSTGRES_PASSWORD}',
  'sink.buffer-flush.max-rows' = '500', 'sink.buffer-flush.interval' = '1 s',
  'sink.max-retries' = '5'
);

CREATE TABLE kafka_alerts (
  alert_id STRING, rule_id STRING, severity STRING, severity_rank INT,
  domain STRING, station_id STRING, metric STRING, `value` DOUBLE, threshold DOUBLE,
  lat DOUBLE, lon DOUBLE,
  event_time TIMESTAMP(3), ingest_time TIMESTAMP(3), detected_at TIMESTAMP(3),
  message STRING
) WITH (
  'connector' = 'kafka', 'topic' = 'alerts',
  'properties.bootstrap.servers' = 'kafka:9092',
  'key.format' = 'raw', 'key.fields' = 'alert_id',
  'value.format' = 'json', 'value.json.timestamp-format.standard' = 'ISO-8601'
);

-- BEGIN RULES (scripts/test-alert-rules.ps1 extracts everything up to END RULES and runs it on
-- test data, so keep this block self-contained: it may only read `clean_alert_src`.)
--
-- Every rule is a threshold on one canonical metric. Thresholds were set against 60 days of real
-- data so that a rule fires on something worth reading, not on chronic conditions:
--   * earthquakes: M >= 6.0 (33 in 60 days) rather than M >= 5.0 (368)
--   * air quality: US AQI >= 201 with a 24-hour cool-down (182) rather than >= 151 (1,516);
--     Mumbai alone is above 201 on 53 of 60 days, so a shorter cool-down would only repeat itself
--   * river levels: relative to the station's own typical range (see 10_normalize.sql)
-- There is deliberately NO tide rule. tide_level_relative (level / tidal range) is above 1.0 at
-- most times on micro-tidal Gulf coast stations (Galveston median 1.45), where wind and season,
-- not the tide, move the water. NOAA's official flood-stage thresholds are the right basis.
CREATE TEMPORARY VIEW alert_candidates AS

SELECT s.obs_id, s.source, s.domain, s.station_id, s.metric, s.`value`, s.event_time, s.ingest_time, s.lat, s.lon,
  CAST('river_level_high' AS STRING) AS rule_id,
  CAST('River level above its typical range' AS STRING) AS title,
  CASE WHEN s.`value` >= 2.0 THEN 'critical' ELSE 'warning' END AS severity,
  CASE WHEN s.`value` >= 2.0 THEN 3 ELSE 2 END AS severity_rank,
  CAST(CASE WHEN s.`value` >= 2.0 THEN 2.0 ELSE 1.5 END AS DOUBLE) AS threshold,
  6 AS cooldown_h
FROM clean_alert_src AS s
WHERE s.metric = 'river_level_relative' AND s.`value` >= 1.5

UNION ALL
SELECT s.obs_id, s.source, s.domain, s.station_id, s.metric, s.`value`, s.event_time, s.ingest_time, s.lat, s.lon,
  CAST('river_discharge_high' AS STRING),
  CAST('River discharge above its 90th percentile' AS STRING),
  CASE WHEN s.`value` >= 2.0 THEN 'critical' ELSE 'warning' END,
  CASE WHEN s.`value` >= 2.0 THEN 3 ELSE 2 END,
  CAST(CASE WHEN s.`value` >= 2.0 THEN 2.0 ELSE 1.5 END AS DOUBLE),
  6
FROM clean_alert_src AS s
WHERE s.metric = 'river_discharge_relative' AND s.`value` >= 1.5

UNION ALL
-- Platform scale: 1 no longer in force, 2 alert, 3 warning, 4 severe warning.
SELECT s.obs_id, s.source, s.domain, s.station_id, s.metric, s.`value`, s.event_time, s.ingest_time, s.lat, s.lon,
  CAST('flood_warning_official' AS STRING),
  CAST('Official flood warning in force' AS STRING),
  CASE WHEN s.`value` >= 4 THEN 'critical' WHEN s.`value` >= 3 THEN 'warning' ELSE 'info' END,
  CASE WHEN s.`value` >= 4 THEN 3 WHEN s.`value` >= 3 THEN 2 ELSE 1 END,
  CAST(CASE WHEN s.`value` >= 4 THEN 4 WHEN s.`value` >= 3 THEN 3 ELSE 2 END AS DOUBLE),
  6
FROM clean_alert_src AS s
WHERE s.metric = 'flood_warning_level' AND s.`value` >= 2

UNION ALL
SELECT s.obs_id, s.source, s.domain, s.station_id, s.metric, s.`value`, s.event_time, s.ingest_time, s.lat, s.lon,
  CAST('earthquake_major' AS STRING),
  CAST('Major earthquake' AS STRING),
  CASE WHEN s.`value` >= 7.0 THEN 'critical' ELSE 'warning' END,
  CASE WHEN s.`value` >= 7.0 THEN 3 ELSE 2 END,
  CAST(CASE WHEN s.`value` >= 7.0 THEN 7.0 ELSE 6.0 END AS DOUBLE),
  6
FROM clean_alert_src AS s
WHERE s.metric = 'quake_magnitude' AND s.source = 'usgs' AND s.`value` >= 6.0

UNION ALL
-- GDACS alert level: 1 Green, 2 Orange, 3 Red.
SELECT s.obs_id, s.source, s.domain, s.station_id, s.metric, s.`value`, s.event_time, s.ingest_time, s.lat, s.lon,
  CAST('disaster_alert' AS STRING),
  CAST('GDACS disaster alert' AS STRING),
  CASE WHEN s.`value` >= 3 THEN 'critical' ELSE 'warning' END,
  CASE WHEN s.`value` >= 3 THEN 3 ELSE 2 END,
  CAST(CASE WHEN s.`value` >= 3 THEN 3 ELSE 2 END AS DOUBLE),
  6
FROM clean_alert_src AS s
WHERE s.metric = 'disaster_alert_level' AND s.`value` >= 2

UNION ALL
SELECT s.obs_id, s.source, s.domain, s.station_id, s.metric, s.`value`, s.event_time, s.ingest_time, s.lat, s.lon,
  CAST('air_quality_unhealthy' AS STRING),
  CAST('Very unhealthy air quality' AS STRING),
  CASE WHEN s.`value` >= 301 THEN 'critical' ELSE 'warning' END,
  CASE WHEN s.`value` >= 301 THEN 3 ELSE 2 END,
  CAST(CASE WHEN s.`value` >= 301 THEN 301 ELSE 201 END AS DOUBLE),
  24
FROM clean_alert_src AS s
WHERE s.metric = 'aqi_us' AND s.`value` >= 201

UNION ALL
SELECT s.obs_id, s.source, s.domain, s.station_id, s.metric, s.`value`, s.event_time, s.ingest_time, s.lat, s.lon,
  CAST('wildfire_large' AS STRING),
  CAST('Large wildfire (hectares)' AS STRING),
  CASE WHEN s.`value` >= 50000 THEN 'critical' ELSE 'warning' END,
  CASE WHEN s.`value` >= 50000 THEN 3 ELSE 2 END,
  CAST(CASE WHEN s.`value` >= 50000 THEN 50000 ELSE 10000 END AS DOUBLE),
  6
FROM clean_alert_src AS s
WHERE s.metric = 'wildfire_area' AND s.`value` >= 10000

UNION ALL
SELECT s.obs_id, s.source, s.domain, s.station_id, s.metric, s.`value`, s.event_time, s.ingest_time, s.lat, s.lon,
  CAST('storm_severe' AS STRING),
  CAST('Severe storm winds (m/s)' AS STRING),
  CASE WHEN s.`value` >= 50 THEN 'critical' ELSE 'warning' END,
  CASE WHEN s.`value` >= 50 THEN 3 ELSE 2 END,
  CAST(CASE WHEN s.`value` >= 50 THEN 50 ELSE 33 END AS DOUBLE),
  6
FROM clean_alert_src AS s
WHERE s.metric = 'storm_wind_speed' AND s.`value` >= 33;

-- The cool-down bucket: the calendar day split into windows of `cooldown_h` hours. Within one
-- bucket a (rule, station, severity) raises one alert however many observations violate it; a
-- change of severity inside the bucket is a different alert_id, so an escalation is never swallowed.
CREATE TEMPORARY VIEW alert_events AS
SELECT
  CONCAT(rule_id, '|', station_id, '|', severity, '|',
         DATE_FORMAT(event_time, 'yyyyMMdd'), '-', CAST(CAST(HOUR(event_time) / cooldown_h AS INT) AS STRING)) AS alert_id,
  rule_id, title, severity, severity_rank, domain, station_id, metric, `value`, threshold,
  lat, lon, event_time, ingest_time
FROM alert_candidates;
-- END RULES

-- First arrival wins per alert_id (keyed state, bounded by the 48 h TTL above).
CREATE TEMPORARY VIEW alerts_out AS
SELECT
  alert_id, rule_id, severity, severity_rank, domain, station_id, metric, `value`, threshold,
  lat, lon, event_time, ingest_time,
  CAST(LOCALTIMESTAMP AS TIMESTAMP(3)) AS detected_at,
  CONCAT(title, ': ', metric, ' ', CAST(ROUND(`value`, 2) AS STRING), ' (threshold ',
         CAST(threshold AS STRING), ') at ', station_id) AS message
FROM (
  SELECT *, ROW_NUMBER() OVER (PARTITION BY alert_id ORDER BY proc ASC) AS rn
  FROM (SELECT *, PROCTIME() AS proc FROM alert_events)
)
WHERE rn = 1;

EXECUTE STATEMENT SET
BEGIN
  INSERT INTO pg_alerts SELECT * FROM alerts_out;
  INSERT INTO kafka_alerts SELECT * FROM alerts_out;
END;

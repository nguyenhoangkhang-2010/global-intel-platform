-- =====================================================================================
-- Job 1: gip-normalize
--   raw.*  (5 heterogeneous source formats)
--     -> canonical long-format observations (unit + time + schema normalization)
--     -> data-quality rules (rejects are kept, with a reason)
--     -> de-duplication on a deterministic obs_id (keyed state, TTL-bounded)
--     -> clean.observations (Kafka)  +  dq_rejects (PostgreSQL)
-- =====================================================================================
SET 'pipeline.name' = 'gip-normalize';
SET 'table.exec.state.ttl' = '24 h';
SET 'table.exec.source.idle-timeout' = '30 s';

-- ---------------------------------------------------------------- raw sources
CREATE TABLE raw_weather (
  `_source` STRING, `_ingested_at` BIGINT,
  loc_id STRING, latitude DOUBLE, longitude DOUBLE,
  `time` STRING, `interval` INT,
  temperature_2m DOUBLE, relative_humidity_2m DOUBLE, precipitation DOUBLE,
  wind_speed_10m DOUBLE, surface_pressure DOUBLE
) WITH (
  'connector' = 'kafka', 'topic' = 'raw.weather',
  'properties.bootstrap.servers' = 'kafka:9092',
  'properties.group.id' = 'gip-normalize-weather${GROUP_SUFFIX}',
  'scan.startup.mode' = '${STARTUP_MODE}', 'properties.auto.offset.reset' = 'earliest',
  'format' = 'json', 'json.ignore-parse-errors' = 'true'
);

CREATE TABLE raw_air_quality (
  `_source` STRING, `_ingested_at` BIGINT,
  loc_id STRING, latitude DOUBLE, longitude DOUBLE,
  `time` STRING, `interval` INT,
  pm10 DOUBLE, pm2_5 DOUBLE, nitrogen_dioxide DOUBLE, ozone DOUBLE, us_aqi DOUBLE
) WITH (
  'connector' = 'kafka', 'topic' = 'raw.air_quality',
  'properties.bootstrap.servers' = 'kafka:9092',
  'properties.group.id' = 'gip-normalize-air${GROUP_SUFFIX}',
  'scan.startup.mode' = '${STARTUP_MODE}', 'properties.auto.offset.reset' = 'earliest',
  'format' = 'json', 'json.ignore-parse-errors' = 'true'
);

CREATE TABLE raw_flood (
  `_source` STRING, `_ingested_at` BIGINT,
  loc_id STRING, latitude DOUBLE, longitude DOUBLE,
  `time` STRING, `interval` INT,
  river_discharge DOUBLE
) WITH (
  'connector' = 'kafka', 'topic' = 'raw.flood',
  'properties.bootstrap.servers' = 'kafka:9092',
  'properties.group.id' = 'gip-normalize-flood${GROUP_SUFFIX}',
  'scan.startup.mode' = '${STARTUP_MODE}', 'properties.auto.offset.reset' = 'earliest',
  'format' = 'json', 'json.ignore-parse-errors' = 'true'
);

CREATE TABLE raw_quake (
  `_source` STRING, `_ingested_at` BIGINT,
  id STRING, mag DOUBLE, place STRING, `time` BIGINT, updated BIGINT,
  status STRING, tsunami INT, sig INT, depth DOUBLE, lon DOUBLE, lat DOUBLE
) WITH (
  'connector' = 'kafka', 'topic' = 'raw.quake',
  'properties.bootstrap.servers' = 'kafka:9092',
  'properties.group.id' = 'gip-normalize-quake${GROUP_SUFFIX}',
  'scan.startup.mode' = '${STARTUP_MODE}', 'properties.auto.offset.reset' = 'earliest',
  'format' = 'json', 'json.ignore-parse-errors' = 'true'
);

CREATE TABLE raw_traffic (
  `_source` STRING, `_ingested_at` BIGINT,
  id STRING, category STRING, severity STRING, status STRING, location STRING,
  lat DOUBLE, lon DOUBLE,
  startDateTime STRING, endDateTime STRING, lastModifiedTime STRING
) WITH (
  'connector' = 'kafka', 'topic' = 'raw.traffic',
  'properties.bootstrap.servers' = 'kafka:9092',
  'properties.group.id' = 'gip-normalize-traffic${GROUP_SUFFIX}',
  'scan.startup.mode' = '${STARTUP_MODE}', 'properties.auto.offset.reset' = 'earliest',
  'format' = 'json', 'json.ignore-parse-errors' = 'true'
);

-- UK Environment Agency river gauges: one JSON record per gauge reading.
CREATE TABLE raw_river_level (
  `_source` STRING, `_ingested_at` BIGINT,
  station_ref STRING, label STRING, river STRING, town STRING,
  lat DOUBLE, lon DOUBLE,
  `dateTime` STRING, `value` DOUBLE, unit STRING, measure STRING
) WITH (
  'connector' = 'kafka', 'topic' = 'raw.river_level',
  'properties.bootstrap.servers' = 'kafka:9092',
  'properties.group.id' = 'gip-normalize-river-level${GROUP_SUFFIX}',
  'scan.startup.mode' = '${STARTUP_MODE}', 'properties.auto.offset.reset' = 'earliest',
  'format' = 'json', 'json.ignore-parse-errors' = 'true'
);

-- UK Environment Agency official flood warnings (severityLevel 1 = severe ... 4 = no longer in force).
CREATE TABLE raw_flood_warning (
  `_source` STRING, `_ingested_at` BIGINT,
  floodAreaID STRING, description STRING, severity STRING, severityLevel INT,
  riverOrSea STRING, county STRING, isTidal BOOLEAN,
  timeSeverityChanged STRING, timeRaised STRING,
  lat DOUBLE, lon DOUBLE
) WITH (
  'connector' = 'kafka', 'topic' = 'raw.flood_warning',
  'properties.bootstrap.servers' = 'kafka:9092',
  'properties.group.id' = 'gip-normalize-flood-warning${GROUP_SUFFIX}',
  'scan.startup.mode' = '${STARTUP_MODE}', 'properties.auto.offset.reset' = 'earliest',
  'format' = 'json', 'json.ignore-parse-errors' = 'true'
);

-- ---------------------------------------------------------------- sinks
CREATE TABLE clean_observations (
  obs_id STRING, source STRING, domain STRING, station_id STRING, metric STRING,
  `value` DOUBLE, unit STRING, event_time TIMESTAMP(3), lat DOUBLE, lon DOUBLE,
  ingest_time TIMESTAMP(3)
) WITH (
  'connector' = 'kafka', 'topic' = 'clean.observations',
  'properties.bootstrap.servers' = 'kafka:9092',
  'key.format' = 'raw', 'key.fields' = 'station_id',
  'value.format' = 'json', 'value.json.timestamp-format.standard' = 'ISO-8601',
  'properties.compression.type' = 'lz4', 'properties.linger.ms' = '50',
  'properties.batch.size' = '262144'
);

CREATE TABLE pg_dq_rejects (
  obs_id STRING, source STRING, domain STRING, station_id STRING, metric STRING,
  `value` DOUBLE, event_time TIMESTAMP(3), reason STRING,
  PRIMARY KEY (obs_id, reason) NOT ENFORCED
) WITH (
  'connector' = 'jdbc',
  'url' = 'jdbc:postgresql://postgres:5432/gip?reWriteBatchedInserts=true',
  'table-name' = 'public.dq_rejects', 'username' = 'gip', 'password' = '${POSTGRES_PASSWORD}',
  'sink.buffer-flush.max-rows' = '2000', 'sink.buffer-flush.interval' = '1 s',
  'sink.max-retries' = '5'
);

-- ---------------------------------------------------------------- normalization
-- Every source speaks a different dialect (columnar arrays, GeoJSON, ISO strings with/without
-- zone, epoch millis, km/h vs m/s, ordinal severities). Each view maps one dialect onto the
-- canonical long format: (source, domain, station_id, lat, lon, metric, value, unit, event_time).

CREATE TEMPORARY VIEW weather_long AS
SELECT
  CAST('open-meteo' AS STRING) AS source, CAST('weather' AS STRING) AS domain,
  w.loc_id AS station_id, w.latitude AS lat, w.longitude AS lon,
  m.metric, m.val AS `value`, m.unit,
  TO_TIMESTAMP(REPLACE(w.`time`, 'T', ' ') || ':00') AS event_time,
  CAST(TO_TIMESTAMP_LTZ(w.`_ingested_at`, 3) AS TIMESTAMP(3)) AS ingest_time
FROM raw_weather AS w
CROSS JOIN UNNEST(ARRAY[
  ROW(CAST('temperature'   AS STRING), w.temperature_2m,        CAST('degC' AS STRING)),
  ROW(CAST('humidity'      AS STRING), w.relative_humidity_2m,  CAST('%'    AS STRING)),
  ROW(CAST('precipitation' AS STRING), w.precipitation,         CAST('mm'   AS STRING)),
  ROW(CAST('wind_speed'    AS STRING), w.wind_speed_10m / 3.6,  CAST('m/s'  AS STRING)),
  ROW(CAST('pressure'      AS STRING), w.surface_pressure,      CAST('hPa'  AS STRING))
]) AS m(metric, val, unit);

CREATE TEMPORARY VIEW air_long AS
SELECT
  CAST('open-meteo' AS STRING) AS source, CAST('air_quality' AS STRING) AS domain,
  a.loc_id AS station_id, a.latitude AS lat, a.longitude AS lon,
  m.metric, m.val AS `value`, m.unit,
  TO_TIMESTAMP(REPLACE(a.`time`, 'T', ' ') || ':00') AS event_time,
  CAST(TO_TIMESTAMP_LTZ(a.`_ingested_at`, 3) AS TIMESTAMP(3)) AS ingest_time
FROM raw_air_quality AS a
CROSS JOIN UNNEST(ARRAY[
  ROW(CAST('pm10'   AS STRING), a.pm10,             CAST('ug/m3' AS STRING)),
  ROW(CAST('pm2_5'  AS STRING), a.pm2_5,            CAST('ug/m3' AS STRING)),
  ROW(CAST('no2'    AS STRING), a.nitrogen_dioxide, CAST('ug/m3' AS STRING)),
  ROW(CAST('o3'     AS STRING), a.ozone,            CAST('ug/m3' AS STRING)),
  ROW(CAST('aqi_us' AS STRING), a.us_aqi,           CAST('index' AS STRING))
]) AS m(metric, val, unit);

CREATE TEMPORARY VIEW flood_long AS
SELECT
  CAST('open-meteo' AS STRING) AS source, CAST('flood' AS STRING) AS domain,
  f.loc_id AS station_id, f.latitude AS lat, f.longitude AS lon,
  CAST('river_discharge' AS STRING) AS metric, f.river_discharge AS `value`,
  CAST('m3/s' AS STRING) AS unit,
  TO_TIMESTAMP(f.`time` || ' 00:00:00') AS event_time,
  CAST(TO_TIMESTAMP_LTZ(f.`_ingested_at`, 3) AS TIMESTAMP(3)) AS ingest_time
FROM raw_flood AS f;

CREATE TEMPORARY VIEW quake_long AS
SELECT
  CAST('usgs' AS STRING) AS source, CAST('hazard' AS STRING) AS domain,
  q.id AS station_id, q.lat AS lat, q.lon AS lon,
  m.metric, m.val AS `value`, m.unit,
  -- Floored to the second so event_time always agrees with the second-resolution obs_id. USGS
  -- revises origin times by fractions of a second; without this, a revision produced two rows with
  -- the same obs_id but different event_time (found by scripts/verify-consistency.ps1).
  FLOOR(CAST(TO_TIMESTAMP_LTZ(q.`time`, 3) AS TIMESTAMP(3)) TO SECOND) AS event_time,
  CAST(TO_TIMESTAMP_LTZ(q.`_ingested_at`, 3) AS TIMESTAMP(3)) AS ingest_time
FROM raw_quake AS q
CROSS JOIN UNNEST(ARRAY[
  ROW(CAST('quake_magnitude' AS STRING), q.mag,   CAST('Mw' AS STRING)),
  ROW(CAST('quake_depth'     AS STRING), q.depth, CAST('km' AS STRING))
]) AS m(metric, val, unit);

CREATE TEMPORARY VIEW traffic_long AS
SELECT
  CAST('tfl' AS STRING) AS source, CAST('traffic' AS STRING) AS domain,
  t.id AS station_id, t.lat AS lat, t.lon AS lon,
  CAST('road_disruption_severity' AS STRING) AS metric,
  CASE t.severity
    WHEN 'Minimal'  THEN 1.0
    WHEN 'Moderate' THEN 2.0
    WHEN 'Serious'  THEN 3.0
    WHEN 'Severe'   THEN 4.0
    ELSE CAST(NULL AS DOUBLE)
  END AS `value`,
  CAST('ordinal' AS STRING) AS unit,
  TO_TIMESTAMP(REPLACE(REPLACE(t.lastModifiedTime, 'T', ' '), 'Z', '')) AS event_time,
  CAST(TO_TIMESTAMP_LTZ(t.`_ingested_at`, 3) AS TIMESTAMP(3)) AS ingest_time
FROM raw_traffic AS t;

-- Real gauge readings. station_id gets an 'ea:' prefix so it can never collide with a city id.
CREATE TEMPORARY VIEW river_level_long AS
SELECT
  CAST('uk-ea' AS STRING) AS source, CAST('flood' AS STRING) AS domain,
  CONCAT('ea:', r.station_ref) AS station_id, r.lat AS lat, r.lon AS lon,
  CAST('river_level' AS STRING) AS metric, r.`value` AS `value`, r.unit AS unit,
  TO_TIMESTAMP(REPLACE(REPLACE(r.`dateTime`, 'T', ' '), 'Z', '')) AS event_time,
  CAST(TO_TIMESTAMP_LTZ(r.`_ingested_at`, 3) AS TIMESTAMP(3)) AS ingest_time
FROM raw_river_level AS r;

-- Warning severity on a 1..4 scale where a HIGHER number is WORSE (the API's own levels run the
-- other way round: 1 = severe). 1 = warning no longer in force. event_time is when the severity
-- last changed, so a warning that persists is deduplicated and a change in severity is a new row.
CREATE TEMPORARY VIEW flood_warning_long AS
SELECT
  CAST('uk-ea' AS STRING) AS source, CAST('flood' AS STRING) AS domain,
  CONCAT('ea:', w.floodAreaID) AS station_id, w.lat AS lat, w.lon AS lon,
  CAST('flood_warning_level' AS STRING) AS metric,
  CASE w.severityLevel
    WHEN 1 THEN 4.0
    WHEN 2 THEN 3.0
    WHEN 3 THEN 2.0
    WHEN 4 THEN 1.0
    ELSE CAST(NULL AS DOUBLE)
  END AS `value`,
  CAST('ordinal' AS STRING) AS unit,
  TO_TIMESTAMP(REPLACE(REPLACE(w.timeSeverityChanged, 'T', ' '), 'Z', '')) AS event_time,
  CAST(TO_TIMESTAMP_LTZ(w.`_ingested_at`, 3) AS TIMESTAMP(3)) AS ingest_time
FROM raw_flood_warning AS w;

CREATE TEMPORARY VIEW obs_union AS
SELECT source, domain, station_id, lat, lon, metric, `value`, unit, event_time, ingest_time FROM weather_long
UNION ALL
SELECT source, domain, station_id, lat, lon, metric, `value`, unit, event_time, ingest_time FROM air_long
UNION ALL
SELECT source, domain, station_id, lat, lon, metric, `value`, unit, event_time, ingest_time FROM flood_long
UNION ALL
SELECT source, domain, station_id, lat, lon, metric, `value`, unit, event_time, ingest_time FROM quake_long
UNION ALL
SELECT source, domain, station_id, lat, lon, metric, `value`, unit, event_time, ingest_time FROM traffic_long
UNION ALL
SELECT source, domain, station_id, lat, lon, metric, `value`, unit, event_time, ingest_time FROM river_level_long
UNION ALL
SELECT source, domain, station_id, lat, lon, metric, `value`, unit, event_time, ingest_time FROM flood_warning_long;

-- ---------------------------------------------------------------- data quality
-- A record is either clean (reason IS NULL) or rejected with the FIRST rule it violates.
-- obs_id is deterministic, so the same real-world observation always collapses to one key.
CREATE TEMPORARY VIEW obs_checked AS
SELECT
  CONCAT_WS('|', source, station_id, metric, DATE_FORMAT(event_time, 'yyyyMMddHHmmss')) AS obs_id,
  source, domain, station_id, metric, `value`, unit, event_time, lat, lon, ingest_time,
  CASE
    WHEN station_id IS NULL OR station_id = ''                            THEN 'missing_station'
    WHEN event_time IS NULL                                               THEN 'bad_timestamp'
    WHEN event_time < TIMESTAMP '2000-01-01 00:00:00'                     THEN 'ancient_timestamp'
    WHEN event_time > LOCALTIMESTAMP + INTERVAL '1' DAY                   THEN 'future_timestamp'
    WHEN `value` IS NULL                                                  THEN 'null_value'
    WHEN lat IS NULL OR lon IS NULL
         OR lat < -90 OR lat > 90 OR lon < -180 OR lon > 180              THEN 'bad_geo'
    WHEN (metric = 'temperature'     AND (`value` < -90 OR `value` > 60))
      OR (metric = 'humidity'        AND (`value` < 0   OR `value` > 100))
      OR (metric = 'precipitation'   AND (`value` < 0   OR `value` > 300))
      OR (metric = 'wind_speed'      AND (`value` < 0   OR `value` > 120))
      OR (metric = 'pressure'        AND (`value` < 300 OR `value` > 1100))
      OR (metric IN ('pm10', 'pm2_5', 'no2', 'o3')
                                     AND (`value` < 0   OR `value` > 2000))
      OR (metric = 'aqi_us'          AND (`value` < 0   OR `value` > 1000))
      OR (metric = 'river_discharge' AND (`value` < 0   OR `value` > 1000000))
      OR (metric = 'river_level'     AND (`value` < -100 OR `value` > 1500))
      OR (metric = 'flood_warning_level'
                                     AND (`value` < 1   OR `value` > 4))
      OR (metric = 'quake_magnitude' AND (`value` < -2  OR `value` > 10))
      OR (metric = 'quake_depth'     AND (`value` < -5  OR `value` > 800))
      OR (metric = 'road_disruption_severity'
                                     AND (`value` < 1   OR `value` > 4))  THEN 'out_of_range'
    ELSE CAST(NULL AS STRING)
  END AS reason
FROM obs_union;

-- ---------------------------------------------------------------- de-duplication
-- Pollers re-read overlapping windows (USGS rolling feed, TfL full snapshots, Open-Meteo
-- hourly refreshes), so duplicates are the norm. Keep the first arrival per obs_id.
CREATE TEMPORARY VIEW obs_valid AS
SELECT obs_id, source, domain, station_id, metric, `value`, unit, event_time, lat, lon, ingest_time
FROM (
  SELECT *, ROW_NUMBER() OVER (PARTITION BY obs_id ORDER BY proc ASC) AS rn
  FROM (SELECT *, PROCTIME() AS proc FROM obs_checked WHERE reason IS NULL)
)
WHERE rn = 1;

EXECUTE STATEMENT SET
BEGIN
  INSERT INTO clean_observations
  SELECT obs_id, source, domain, station_id, metric, `value`, unit, event_time, lat, lon, ingest_time
  FROM obs_valid;

  INSERT INTO pg_dq_rejects
  SELECT obs_id, source, domain, station_id, metric, `value`, event_time, reason
  FROM obs_checked
  WHERE reason IS NOT NULL;
END;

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
  `dateTime` STRING, `value` DOUBLE, unit STRING, measure STRING,
  datum DOUBLE, typicalRangeLow DOUBLE, typicalRangeHigh DOUBLE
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

-- USGS stream gauges: one record per (site, parameter, reading). Units are US customary, stamps
-- are local time; dateTimeUtc is added at ingestion because the local stamps carry a UTC offset.
-- p10/p90 are the site's 10th/90th percentile discharge for that calendar day (USGS statistics).
CREATE TABLE raw_usgs_water (
  `_source` STRING, `_ingested_at` BIGINT,
  site_no STRING, site_name STRING, lat DOUBLE, lon DOUBLE,
  parameter_cd STRING, unit STRING,
  `dateTime` STRING, dateTimeUtc STRING, `value` DOUBLE, qualifiers STRING,
  p10 DOUBLE, p90 DOUBLE
) WITH (
  'connector' = 'kafka', 'topic' = 'raw.usgs_water',
  'properties.bootstrap.servers' = 'kafka:9092',
  'properties.group.id' = 'gip-normalize-usgs-water${GROUP_SUFFIX}',
  'scan.startup.mode' = '${STARTUP_MODE}', 'properties.auto.offset.reset' = 'earliest',
  'format' = 'json', 'json.ignore-parse-errors' = 'true'
);

-- NOAA CO-OPS tide gauges. Note the source's dialect: `v` is a JSON string ("1.613"), the stamp is
-- 'yyyy-MM-dd HH:mm' in GMT, and tidal_range (MHHW - MLLW, metres) comes from the metadata API.
CREATE TABLE raw_tide_level (
  `_source` STRING, `_ingested_at` BIGINT,
  station STRING, name STRING, lat DOUBLE, lon DOUBLE,
  t STRING, v DOUBLE, q STRING, datum STRING, unit STRING, tidal_range DOUBLE
) WITH (
  'connector' = 'kafka', 'topic' = 'raw.tide_level',
  'properties.bootstrap.servers' = 'kafka:9092',
  'properties.group.id' = 'gip-normalize-tide-level${GROUP_SUFFIX}',
  'scan.startup.mode' = '${STARTUP_MODE}', 'properties.auto.offset.reset' = 'earliest',
  'format' = 'json', 'json.ignore-parse-errors' = 'true'
);

-- GDACS (UN / European Commission) disaster events. One record per event update. Note the dialect:
-- `iscurrent` is the string "true"/"false", the severity unit changes with the event type
-- (magnitude for earthquakes, km/h for cyclones, ...), stamps are ISO without a zone.
CREATE TABLE raw_gdacs (
  `_source` STRING, `_ingested_at` BIGINT,
  eventtype STRING, eventid BIGINT, episodeid BIGINT, name STRING,
  alertlevel STRING, alertscore DOUBLE, iscurrent STRING, country STRING, iso3 STRING,
  fromdate STRING, todate STRING, datemodified STRING,
  severity DOUBLE, severitytext STRING, severityunit STRING,
  lat DOUBLE, lon DOUBLE
) WITH (
  'connector' = 'kafka', 'topic' = 'raw.gdacs',
  'properties.bootstrap.servers' = 'kafka:9092',
  'properties.group.id' = 'gip-normalize-gdacs${GROUP_SUFFIX}',
  'scan.startup.mode' = '${STARTUP_MODE}', 'properties.auto.offset.reset' = 'earliest',
  'format' = 'json', 'json.ignore-parse-errors' = 'true'
);

-- NASA EONET natural events: one record per (event, geometry), plus a closing record (active = 0)
-- for events that ended. Magnitude units differ by category (hectare or acres for wildfires,
-- knots for storms, square nautical miles for sea ice).
CREATE TABLE raw_eonet (
  `_source` STRING, `_ingested_at` BIGINT,
  id STRING, title STRING, category STRING, `date` STRING, geometryType STRING,
  lat DOUBLE, lon DOUBLE, magnitudeValue DOUBLE, magnitudeUnit STRING,
  active INT, closed STRING
) WITH (
  'connector' = 'kafka', 'topic' = 'raw.eonet',
  'properties.bootstrap.servers' = 'kafka:9092',
  'properties.group.id' = 'gip-normalize-eonet${GROUP_SUFFIX}',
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

-- COMMON SCALES for water levels. Every gauge measures against its own datum, so raw levels are
-- not comparable between stations (Sacramento reads 103 ft, Potomac 4 ft). Each reading is therefore
-- emitted as up to three metrics:
--   river_level            the reading as reported (unit says which datum), converted to metres
--   river_level_relative   (level - typical low) / (typical high - typical low): 0 = bottom of the
--                          station's normal range, 1 = top of it, > 1 = above normal. Unit-free, so
--                          it compares any station with any other and supports one alert threshold.
--   river_level_aod        height above ordnance datum (UK stations only): mASD reading + the
--                          gauge-zero offset. Checked on 56 Thames stations: mAOD falls steadily
--                          downstream (Spearman -0.998 against longitude; the raw reading: 0.11).
-- A derived metric that cannot be computed (no reference data) is dropped, not rejected: it is not
-- a data-quality failure. A missing primary reading is still rejected as null_value.

-- Real gauge readings. station_id gets an 'ea:' prefix so it can never collide with a city id.
CREATE TEMPORARY VIEW river_level_long AS
SELECT
  CAST('uk-ea' AS STRING) AS source, CAST('flood' AS STRING) AS domain,
  CONCAT('ea:', r.station_ref) AS station_id, r.lat AS lat, r.lon AS lon,
  m.metric, m.val AS `value`, m.unit,
  TO_TIMESTAMP(REPLACE(REPLACE(r.`dateTime`, 'T', ' '), 'Z', '')) AS event_time,
  CAST(TO_TIMESTAMP_LTZ(r.`_ingested_at`, 3) AS TIMESTAMP(3)) AS ingest_time
FROM raw_river_level AS r
CROSS JOIN UNNEST(ARRAY[
  ROW(CAST('river_level' AS STRING), r.`value`, r.unit),
  ROW(CAST('river_level_relative' AS STRING),
      CASE WHEN r.typicalRangeHigh > r.typicalRangeLow
           THEN (r.`value` - r.typicalRangeLow) / (r.typicalRangeHigh - r.typicalRangeLow) END,
      CAST('ratio' AS STRING)),
  ROW(CAST('river_level_aod' AS STRING),
      CASE WHEN r.unit = 'mASD' AND r.datum IS NOT NULL THEN r.`value` + r.datum
           WHEN r.unit = 'mAOD' THEN r.`value` END,
      CAST('mAOD' AS STRING))
]) AS m(metric, val, unit)
WHERE m.metric = 'river_level' OR m.val IS NOT NULL;

-- USGS gauges. Discharge is converted ft3/s -> m3/s (same unit as the Open-Meteo river_discharge);
-- gage height ft -> m, still against the site's own datum. The relative scale uses discharge,
-- because USGS publishes percentiles for discharge only.
CREATE TEMPORARY VIEW usgs_water_long AS
SELECT
  CAST('usgs-nwis' AS STRING) AS source, CAST('flood' AS STRING) AS domain,
  CONCAT('usgs:', u.site_no) AS station_id, u.lat AS lat, u.lon AS lon,
  m.metric, m.val AS `value`, m.unit,
  TO_TIMESTAMP(REPLACE(REPLACE(u.dateTimeUtc, 'T', ' '), 'Z', '')) AS event_time,
  CAST(TO_TIMESTAMP_LTZ(u.`_ingested_at`, 3) AS TIMESTAMP(3)) AS ingest_time
FROM raw_usgs_water AS u
CROSS JOIN UNNEST(ARRAY[
  ROW(CAST('river_discharge' AS STRING),
      CASE WHEN u.parameter_cd = '00060' THEN u.`value` * 0.028316847 END,
      CAST('m3/s' AS STRING)),
  ROW(CAST('river_discharge_relative' AS STRING),
      CASE WHEN u.parameter_cd = '00060' AND u.p90 > u.p10
           THEN (u.`value` - u.p10) / (u.p90 - u.p10) END,
      CAST('ratio' AS STRING)),
  ROW(CAST('river_level' AS STRING),
      CASE WHEN u.parameter_cd = '00065' THEN u.`value` * 0.3048 END,
      CAST('m' AS STRING))
]) AS m(metric, val, unit)
WHERE (u.parameter_cd = '00060'
       AND (m.metric = 'river_discharge' OR (m.metric = 'river_discharge_relative' AND m.val IS NOT NULL)))
   OR (u.parameter_cd = '00065' AND m.metric = 'river_level');

-- NOAA tide gauges, against MLLW. tide_level_relative = level / tidal range (MHHW - MLLW):
-- 0 = average lowest tide of the day, 1 = average highest tide of the day, > 1 = above it.
CREATE TEMPORARY VIEW tide_level_long AS
SELECT
  CAST('noaa' AS STRING) AS source, CAST('flood' AS STRING) AS domain,
  CONCAT('noaa:', n.station) AS station_id, n.lat AS lat, n.lon AS lon,
  m.metric, m.val AS `value`, m.unit,
  TO_TIMESTAMP(n.t || ':00') AS event_time,
  CAST(TO_TIMESTAMP_LTZ(n.`_ingested_at`, 3) AS TIMESTAMP(3)) AS ingest_time
FROM raw_tide_level AS n
CROSS JOIN UNNEST(ARRAY[
  ROW(CAST('tide_level' AS STRING), n.v, CAST('m' AS STRING)),
  ROW(CAST('tide_level_relative' AS STRING),
      CASE WHEN n.tidal_range > 0 THEN n.v / n.tidal_range END,
      CAST('ratio' AS STRING))
]) AS m(metric, val, unit)
WHERE m.metric = 'tide_level' OR m.val IS NOT NULL;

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

-- GDACS: alert level on a 1..3 ordinal scale (higher is worse) that is comparable across event
-- types, and the event's own severity in the unit GDACS reports for that type. event_time is when
-- GDACS last updated the event, so an escalation (Green to Orange) is a new observation.
CREATE TEMPORARY VIEW gdacs_long AS
SELECT
  CAST('gdacs' AS STRING) AS source, CAST('hazard' AS STRING) AS domain,
  CONCAT('gdacs:', g.eventtype, ':', CAST(g.eventid AS STRING)) AS station_id,
  g.lat AS lat, g.lon AS lon,
  m.metric, m.val AS `value`, m.unit,
  TO_TIMESTAMP(REPLACE(g.datemodified, 'T', ' ')) AS event_time,
  CAST(TO_TIMESTAMP_LTZ(g.`_ingested_at`, 3) AS TIMESTAMP(3)) AS ingest_time
FROM raw_gdacs AS g
CROSS JOIN UNNEST(ARRAY[
  ROW(CAST('disaster_alert_level' AS STRING),
      CASE g.alertlevel WHEN 'Green' THEN 1.0 WHEN 'Orange' THEN 2.0 WHEN 'Red' THEN 3.0 END,
      CAST('ordinal' AS STRING)),
  ROW(CAST('disaster_severity' AS STRING), g.severity, g.severityunit)
]) AS m(metric, val, unit)
WHERE m.metric = 'disaster_alert_level' OR m.val IS NOT NULL;

-- EONET: units are brought to hectares (wildfires, sea ice) and metres per second (storms), and
-- each physical quantity gets its own metric because they cannot be compared. natural_event_active
-- is 1 while the event is tracked and 0 on its closing record. An event whose magnitude has an
-- unknown unit simply has no magnitude row.
CREATE TEMPORARY VIEW eonet_long AS
SELECT
  CAST('eonet' AS STRING) AS source, CAST('hazard' AS STRING) AS domain,
  CONCAT('eonet:', e.category, ':', e.id) AS station_id, e.lat AS lat, e.lon AS lon,
  m.metric, m.val AS `value`, m.unit,
  TO_TIMESTAMP(REPLACE(REPLACE(e.`date`, 'T', ' '), 'Z', '')) AS event_time,
  CAST(TO_TIMESTAMP_LTZ(e.`_ingested_at`, 3) AS TIMESTAMP(3)) AS ingest_time
FROM raw_eonet AS e
CROSS JOIN UNNEST(ARRAY[
  ROW(CAST('natural_event_active' AS STRING), CAST(e.active AS DOUBLE), CAST('flag' AS STRING)),
  ROW(CAST('wildfire_area' AS STRING),
      CASE e.magnitudeUnit WHEN 'hectare' THEN e.magnitudeValue
                           WHEN 'acres'   THEN e.magnitudeValue * 0.40468564224 END,
      CAST('ha' AS STRING)),
  ROW(CAST('storm_wind_speed' AS STRING),
      CASE e.magnitudeUnit WHEN 'kts' THEN e.magnitudeValue * 0.514444 END,
      CAST('m/s' AS STRING)),
  ROW(CAST('ice_area' AS STRING),
      CASE e.magnitudeUnit WHEN 'NM^2' THEN e.magnitudeValue * 342.9904 END,
      CAST('ha' AS STRING))
]) AS m(metric, val, unit)
WHERE m.metric = 'natural_event_active' OR m.val IS NOT NULL;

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
SELECT source, domain, station_id, lat, lon, metric, `value`, unit, event_time, ingest_time FROM flood_warning_long
UNION ALL
SELECT source, domain, station_id, lat, lon, metric, `value`, unit, event_time, ingest_time FROM usgs_water_long
UNION ALL
SELECT source, domain, station_id, lat, lon, metric, `value`, unit, event_time, ingest_time FROM tide_level_long
UNION ALL
SELECT source, domain, station_id, lat, lon, metric, `value`, unit, event_time, ingest_time FROM gdacs_long
UNION ALL
SELECT source, domain, station_id, lat, lon, metric, `value`, unit, event_time, ingest_time FROM eonet_long;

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
      -- Negative discharge is physical at tidal gauges: the flow reverses when the tide comes in
      -- (Sacramento at Freeport reads down to -23 m3/s). A rule requiring >= 0 rejected real data.
      OR (metric = 'river_discharge' AND (`value` < -50000 OR `value` > 1000000))
      OR (metric = 'river_level'     AND (`value` < -100 OR `value` > 1500))
      OR (metric = 'river_level_aod' AND (`value` < -100 OR `value` > 1500))
      OR (metric = 'tide_level'      AND (`value` < -20  OR `value` > 20))
      OR (metric = 'disaster_alert_level'
                                     AND (`value` < 1   OR `value` > 3))
      OR (metric = 'disaster_severity'
                                     AND (`value` < -1  OR `value` > 10000000))
      OR (metric = 'natural_event_active'
                                     AND (`value` < 0   OR `value` > 1))
      OR (metric = 'wildfire_area'   AND (`value` < 0   OR `value` > 100000000))
      OR (metric = 'ice_area'        AND (`value` < 0   OR `value` > 10000000000))
      OR (metric = 'storm_wind_speed'
                                     AND (`value` < 0   OR `value` > 150))
      OR (metric IN ('river_level_relative', 'river_discharge_relative', 'tide_level_relative')
                                     AND (`value` < -100 OR `value` > 1000))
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

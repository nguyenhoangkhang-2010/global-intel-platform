-- Test fixture for the alert rules. scripts/test-alert-rules.ps1 concatenates:
--     this file  +  the BEGIN RULES..END RULES block of 40_alerts.sql  +  alert_rules_test_tail.sql
-- so the test exercises the production rule SQL itself, not a copy of it.
SET 'execution.runtime-mode' = 'batch';
SET 'sql-client.execution.result-mode' = 'tableau';

-- Every row sits on a threshold boundary on purpose (1.49 vs 1.5, 5.9 vs 6.0, 200 vs 201 ...).
-- Station ids name the case. event_time is 10:00, which is bucket 1 of a 6-hour cool-down and
-- bucket 0 of a 24-hour one.
CREATE TEMPORARY VIEW fixture AS
SELECT * FROM (VALUES
  -- river level (relative to the station's typical range): warning >= 1.5, critical >= 2.0
  ('o1',  'uk-ea', 'flood', 'rl_149', 'river_level_relative', 1.49, 'ratio', TIMESTAMP '2026-11-28 10:00:00', 51.0, 0.0, TIMESTAMP '2026-11-28 10:00:01'),
  ('o2',  'uk-ea', 'flood', 'rl_150', 'river_level_relative', 1.5,  'ratio', TIMESTAMP '2026-11-28 10:00:00', 51.0, 0.0, TIMESTAMP '2026-11-28 10:00:01'),
  ('o3',  'uk-ea', 'flood', 'rl_199', 'river_level_relative', 1.99, 'ratio', TIMESTAMP '2026-11-28 10:00:00', 51.0, 0.0, TIMESTAMP '2026-11-28 10:00:01'),
  ('o4',  'uk-ea', 'flood', 'rl_200', 'river_level_relative', 2.0,  'ratio', TIMESTAMP '2026-11-28 10:00:00', 51.0, 0.0, TIMESTAMP '2026-11-28 10:00:01'),
  -- river discharge (USGS, relative to p10..p90)
  ('o5',  'usgs-nwis', 'flood', 'rd_149', 'river_discharge_relative', 1.49, 'ratio', TIMESTAMP '2026-11-28 10:00:00', 38.0, -77.0, TIMESTAMP '2026-11-28 10:00:01'),
  ('o6',  'usgs-nwis', 'flood', 'rd_150', 'river_discharge_relative', 1.5,  'ratio', TIMESTAMP '2026-11-28 10:00:00', 38.0, -77.0, TIMESTAMP '2026-11-28 10:00:01'),
  ('o7',  'usgs-nwis', 'flood', 'rd_200', 'river_discharge_relative', 2.0,  'ratio', TIMESTAMP '2026-11-28 10:00:00', 38.0, -77.0, TIMESTAMP '2026-11-28 10:00:01'),
  -- official flood warnings: 1 no longer in force (silent), 2 alert = info, 3 warning, 4 severe = critical
  ('o8',  'uk-ea', 'flood', 'fw_1', 'flood_warning_level', 1.0, 'ordinal', TIMESTAMP '2026-11-28 10:00:00', 51.0, 0.0, TIMESTAMP '2026-11-28 10:00:01'),
  ('o9',  'uk-ea', 'flood', 'fw_2', 'flood_warning_level', 2.0, 'ordinal', TIMESTAMP '2026-11-28 10:00:00', 51.0, 0.0, TIMESTAMP '2026-11-28 10:00:01'),
  ('o10', 'uk-ea', 'flood', 'fw_3', 'flood_warning_level', 3.0, 'ordinal', TIMESTAMP '2026-11-28 10:00:00', 51.0, 0.0, TIMESTAMP '2026-11-28 10:00:01'),
  ('o11', 'uk-ea', 'flood', 'fw_4', 'flood_warning_level', 4.0, 'ordinal', TIMESTAMP '2026-11-28 10:00:00', 51.0, 0.0, TIMESTAMP '2026-11-28 10:00:01'),
  -- earthquakes (USGS only): warning >= 6.0, critical >= 7.0
  ('o12', 'usgs',  'hazard', 'eq_59',    'quake_magnitude', 5.9, 'Mw', TIMESTAMP '2026-11-28 10:00:00', 10.0, 10.0, TIMESTAMP '2026-11-28 10:00:01'),
  ('o13', 'usgs',  'hazard', 'eq_60',    'quake_magnitude', 6.0, 'Mw', TIMESTAMP '2026-11-28 10:00:00', 10.0, 10.0, TIMESTAMP '2026-11-28 10:00:01'),
  ('o14', 'usgs',  'hazard', 'eq_69',    'quake_magnitude', 6.9, 'Mw', TIMESTAMP '2026-11-28 10:00:00', 10.0, 10.0, TIMESTAMP '2026-11-28 10:00:01'),
  ('o15', 'usgs',  'hazard', 'eq_70',    'quake_magnitude', 7.0, 'Mw', TIMESTAMP '2026-11-28 10:00:00', 10.0, 10.0, TIMESTAMP '2026-11-28 10:00:01'),
  ('o16', 'other', 'hazard', 'eq_other', 'quake_magnitude', 8.0, 'Mw', TIMESTAMP '2026-11-28 10:00:00', 10.0, 10.0, TIMESTAMP '2026-11-28 10:00:01'),
  -- GDACS: 1 Green silent, 2 Orange warning, 3 Red critical
  ('o17', 'gdacs', 'hazard', 'da_1', 'disaster_alert_level', 1.0, 'ordinal', TIMESTAMP '2026-11-28 10:00:00', 0.0, 0.0, TIMESTAMP '2026-11-28 10:00:01'),
  ('o18', 'gdacs', 'hazard', 'da_2', 'disaster_alert_level', 2.0, 'ordinal', TIMESTAMP '2026-11-28 10:00:00', 0.0, 0.0, TIMESTAMP '2026-11-28 10:00:01'),
  ('o19', 'gdacs', 'hazard', 'da_3', 'disaster_alert_level', 3.0, 'ordinal', TIMESTAMP '2026-11-28 10:00:00', 0.0, 0.0, TIMESTAMP '2026-11-28 10:00:01'),
  -- US AQI: warning >= 201, critical >= 301, 24-hour cool-down
  ('o20', 'open-meteo', 'air_quality', 'aq_200', 'aqi_us', 200.0, 'index', TIMESTAMP '2026-11-28 10:00:00', 19.0, 72.0, TIMESTAMP '2026-11-28 10:00:01'),
  ('o21', 'open-meteo', 'air_quality', 'aq_201', 'aqi_us', 201.0, 'index', TIMESTAMP '2026-11-28 10:00:00', 19.0, 72.0, TIMESTAMP '2026-11-28 10:00:01'),
  ('o22', 'open-meteo', 'air_quality', 'aq_300', 'aqi_us', 300.0, 'index', TIMESTAMP '2026-11-28 10:00:00', 19.0, 72.0, TIMESTAMP '2026-11-28 10:00:01'),
  ('o23', 'open-meteo', 'air_quality', 'aq_301', 'aqi_us', 301.0, 'index', TIMESTAMP '2026-11-28 10:00:00', 19.0, 72.0, TIMESTAMP '2026-11-28 10:00:01'),
  -- wildfires (hectares): warning >= 10,000, critical >= 50,000
  ('o24', 'eonet', 'hazard', 'wf_9999',  'wildfire_area',  9999.0, 'ha', TIMESTAMP '2026-11-28 10:00:00', 40.0, -120.0, TIMESTAMP '2026-11-28 10:00:01'),
  ('o25', 'eonet', 'hazard', 'wf_10000', 'wildfire_area', 10000.0, 'ha', TIMESTAMP '2026-11-28 10:00:00', 40.0, -120.0, TIMESTAMP '2026-11-28 10:00:01'),
  ('o26', 'eonet', 'hazard', 'wf_49999', 'wildfire_area', 49999.0, 'ha', TIMESTAMP '2026-11-28 10:00:00', 40.0, -120.0, TIMESTAMP '2026-11-28 10:00:01'),
  ('o27', 'eonet', 'hazard', 'wf_50000', 'wildfire_area', 50000.0, 'ha', TIMESTAMP '2026-11-28 10:00:00', 40.0, -120.0, TIMESTAMP '2026-11-28 10:00:01'),
  -- storm winds (m/s): warning >= 33, critical >= 50
  ('o28', 'eonet', 'hazard', 'st_329', 'storm_wind_speed', 32.9, 'm/s', TIMESTAMP '2026-11-28 10:00:00', 15.0, 120.0, TIMESTAMP '2026-11-28 10:00:01'),
  ('o29', 'eonet', 'hazard', 'st_33',  'storm_wind_speed', 33.0, 'm/s', TIMESTAMP '2026-11-28 10:00:00', 15.0, 120.0, TIMESTAMP '2026-11-28 10:00:01'),
  ('o30', 'eonet', 'hazard', 'st_499', 'storm_wind_speed', 49.9, 'm/s', TIMESTAMP '2026-11-28 10:00:00', 15.0, 120.0, TIMESTAMP '2026-11-28 10:00:01'),
  ('o31', 'eonet', 'hazard', 'st_50',  'storm_wind_speed', 50.0, 'm/s', TIMESTAMP '2026-11-28 10:00:00', 15.0, 120.0, TIMESTAMP '2026-11-28 10:00:01'),
  -- metrics that must NEVER alert: no tide rule (see 40_alerts.sql), and unrelated metrics
  ('o32', 'noaa',       'flood',       'tide_x', 'tide_level_relative', 3.0,   'ratio', TIMESTAMP '2026-11-28 10:00:00', 29.0, -94.0, TIMESTAMP '2026-11-28 10:00:01'),
  ('o33', 'open-meteo', 'weather',     'temp_x', 'temperature',         99.0,  'degC',  TIMESTAMP '2026-11-28 10:00:00', 10.0, 10.0,  TIMESTAMP '2026-11-28 10:00:01'),
  ('o34', 'open-meteo', 'air_quality', 'pm_x',   'pm2_5',               500.0, 'ug/m3', TIMESTAMP '2026-11-28 10:00:00', 10.0, 10.0,  TIMESTAMP '2026-11-28 10:00:01'),
  -- cool-down buckets (6 h): hour 5 -> bucket 0, hours 6 and 11 -> the SAME bucket 1, and an
  -- escalation to critical inside bucket 1 must be its own alert
  ('o35', 'uk-ea', 'flood', 'cb', 'river_level_relative', 1.6, 'ratio', TIMESTAMP '2026-11-28 05:00:00', 51.0, 0.0, TIMESTAMP '2026-11-28 05:00:01'),
  ('o36', 'uk-ea', 'flood', 'cb', 'river_level_relative', 1.6, 'ratio', TIMESTAMP '2026-11-28 06:00:00', 51.0, 0.0, TIMESTAMP '2026-11-28 06:00:01'),
  ('o37', 'uk-ea', 'flood', 'cb', 'river_level_relative', 1.7, 'ratio', TIMESTAMP '2026-11-28 11:00:00', 51.0, 0.0, TIMESTAMP '2026-11-28 11:00:01'),
  ('o38', 'uk-ea', 'flood', 'cb', 'river_level_relative', 2.1, 'ratio', TIMESTAMP '2026-11-28 07:00:00', 51.0, 0.0, TIMESTAMP '2026-11-28 07:00:01'),
  -- cool-down (24 h): hour 0 and hour 23 share a bucket, the next calendar day does not
  ('o39', 'open-meteo', 'air_quality', 'aqd', 'aqi_us', 250.0, 'index', TIMESTAMP '2026-11-28 00:00:00', 19.0, 72.0, TIMESTAMP '2026-11-28 00:00:01'),
  ('o40', 'open-meteo', 'air_quality', 'aqd', 'aqi_us', 260.0, 'index', TIMESTAMP '2026-11-28 23:00:00', 19.0, 72.0, TIMESTAMP '2026-11-28 23:00:01'),
  ('o41', 'open-meteo', 'air_quality', 'aqd', 'aqi_us', 250.0, 'index', TIMESTAMP '2026-11-29 01:00:00', 19.0, 72.0, TIMESTAMP '2026-11-29 01:00:01')
) AS t(obs_id, source, domain, station_id, metric, `value`, unit, event_time, lat, lon, ingest_time);

-- VALUES pads shorter strings to the longest one's length (CHAR semantics) and unifies the numbers
-- to DECIMAL; RTRIM and CAST restore the STRING / DOUBLE columns the real Kafka source has.
CREATE TEMPORARY VIEW clean_alert_src AS
SELECT RTRIM(obs_id) AS obs_id, RTRIM(source) AS source, RTRIM(domain) AS domain,
       RTRIM(station_id) AS station_id, RTRIM(metric) AS metric,
       CAST(`value` AS DOUBLE) AS `value`, RTRIM(unit) AS unit,
       CAST(event_time AS TIMESTAMP(3)) AS event_time,
       CAST(lat AS DOUBLE) AS lat, CAST(lon AS DOUBLE) AS lon,
       CAST(ingest_time AS TIMESTAMP(3)) AS ingest_time
FROM fixture;


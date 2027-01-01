
-- Every alert id the rules must produce for the fixture, and no other. The id encodes the rule,
-- the station, the severity and the cool-down bucket, so one comparison checks all four.
CREATE TEMPORARY VIEW expected_raw AS
SELECT * FROM (VALUES
  ('river_level_high|rl_150|warning|20261128-1'),
  ('river_level_high|rl_199|warning|20261128-1'),
  ('river_level_high|rl_200|critical|20261128-1'),
  ('river_discharge_high|rd_150|warning|20261128-1'),
  ('river_discharge_high|rd_200|critical|20261128-1'),
  ('flood_warning_official|fw_2|info|20261128-1'),
  ('flood_warning_official|fw_3|warning|20261128-1'),
  ('flood_warning_official|fw_4|critical|20261128-1'),
  ('earthquake_major|eq_60|warning|20261128-1'),
  ('earthquake_major|eq_69|warning|20261128-1'),
  ('earthquake_major|eq_70|critical|20261128-1'),
  ('disaster_alert|da_2|warning|20261128-1'),
  ('disaster_alert|da_3|critical|20261128-1'),
  ('air_quality_unhealthy|aq_201|warning|20261128-0'),
  ('air_quality_unhealthy|aq_300|warning|20261128-0'),
  ('air_quality_unhealthy|aq_301|critical|20261128-0'),
  ('wildfire_large|wf_10000|warning|20261128-1'),
  ('wildfire_large|wf_49999|warning|20261128-1'),
  ('wildfire_large|wf_50000|critical|20261128-1'),
  ('storm_severe|st_33|warning|20261128-1'),
  ('storm_severe|st_499|warning|20261128-1'),
  ('storm_severe|st_50|critical|20261128-1'),
  ('river_level_high|cb|warning|20261128-0'),
  ('river_level_high|cb|warning|20261128-1'),
  ('river_level_high|cb|critical|20261128-1'),
  ('air_quality_unhealthy|aqd|warning|20261128-0'),
  ('air_quality_unhealthy|aqd|warning|20261129-0')
) AS t(alert_id);

CREATE TEMPORARY VIEW expected AS SELECT RTRIM(alert_id) AS alert_id FROM expected_raw;

-- Empty result = every threshold boundary and cool-down bucket behaves as specified.
SELECT CAST('MISSING (rule did not fire)' AS STRING) AS problem, alert_id
FROM (SELECT alert_id FROM expected EXCEPT SELECT alert_id FROM alert_events)
UNION ALL
SELECT CAST('UNEXPECTED (rule fired but should not have)' AS STRING), alert_id
FROM (SELECT alert_id FROM alert_events EXCEPT SELECT alert_id FROM expected);

SELECT CAST('alert ids checked' AS STRING) AS what, COUNT(*) AS n FROM expected;

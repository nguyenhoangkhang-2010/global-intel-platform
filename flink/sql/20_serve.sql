-- =====================================================================================
-- Job 2: gip-serve
--   clean.observations (event-time, watermarked)
--     -> Timescale/PostGIS `observations`  (idempotent upsert, effectively-once)
--     -> hourly event-time tumbling aggregates -> obs_1h
--     -> rolling z-score anomaly detection      -> anomalies
-- =====================================================================================
SET 'pipeline.name' = 'gip-serve';
SET 'table.exec.source.idle-timeout' = '30 s';

CREATE TABLE clean_src (
  obs_id STRING, source STRING, domain STRING, station_id STRING, metric STRING,
  `value` DOUBLE, unit STRING, event_time TIMESTAMP(3), lat DOUBLE, lon DOUBLE,
  ingest_time TIMESTAMP(3),
  proc AS PROCTIME(),
  -- Live traffic tolerates ~2h of disorder. For bulk backfills run with WATERMARK_DELAY_HOURS=720
  -- (see docs/runbook.md) because replay interleaves partitions at very different event times.
  WATERMARK FOR event_time AS event_time - INTERVAL '${WATERMARK_DELAY_HOURS}' HOUR
) WITH (
  'connector' = 'kafka', 'topic' = 'clean.observations',
  'properties.bootstrap.servers' = 'kafka:9092',
  'properties.group.id' = 'gip-serve${GROUP_SUFFIX}',
  'scan.startup.mode' = '${STARTUP_MODE}', 'properties.auto.offset.reset' = 'earliest',
  'format' = 'json', 'json.timestamp-format.standard' = 'ISO-8601',
  'json.ignore-parse-errors' = 'true'
);

CREATE TABLE pg_observations (
  obs_id STRING, source STRING, domain STRING, station_id STRING, metric STRING,
  `value` DOUBLE, unit STRING, event_time TIMESTAMP(3), lat DOUBLE, lon DOUBLE,
  ingest_time TIMESTAMP(3),
  PRIMARY KEY (obs_id, event_time) NOT ENFORCED
) WITH (
  'connector' = 'jdbc',
  'url' = 'jdbc:postgresql://postgres:5432/gip?reWriteBatchedInserts=true',
  'table-name' = 'public.observations', 'username' = 'gip', 'password' = '${POSTGRES_PASSWORD}',
  'sink.buffer-flush.max-rows' = '5000', 'sink.buffer-flush.interval' = '1 s',
  'sink.max-retries' = '5'
);

CREATE TABLE pg_obs_1h (
  station_id STRING, metric STRING, window_start TIMESTAMP(3), window_end TIMESTAMP(3),
  avg_value DOUBLE, min_value DOUBLE, max_value DOUBLE, n BIGINT,
  PRIMARY KEY (station_id, metric, window_start) NOT ENFORCED
) WITH (
  'connector' = 'jdbc',
  'url' = 'jdbc:postgresql://postgres:5432/gip?reWriteBatchedInserts=true',
  'table-name' = 'public.obs_1h', 'username' = 'gip', 'password' = '${POSTGRES_PASSWORD}',
  'sink.buffer-flush.max-rows' = '2000', 'sink.buffer-flush.interval' = '1 s',
  'sink.max-retries' = '5'
);

CREATE TABLE pg_anomalies (
  obs_id STRING, domain STRING, station_id STRING, metric STRING, `value` DOUBLE,
  event_time TIMESTAMP(3), window_mean DOUBLE, window_std DOUBLE, z_score DOUBLE,
  PRIMARY KEY (obs_id) NOT ENFORCED
) WITH (
  'connector' = 'jdbc',
  'url' = 'jdbc:postgresql://postgres:5432/gip?reWriteBatchedInserts=true',
  'table-name' = 'public.anomalies', 'username' = 'gip', 'password' = '${POSTGRES_PASSWORD}',
  'sink.buffer-flush.max-rows' = '500', 'sink.buffer-flush.interval' = '1 s',
  'sink.max-retries' = '5'
);

-- Rolling z-score over the last 48 readings (arrival order) of the same station+metric, current
-- row included, which is the only upper bound Flink streaming OVER supports. Arrival order is used
-- instead of event time on purpose: an event-time OVER silently drops late rows, and an anomaly
-- detector must never lose data. Zero-inflated metrics such as precipitation are excluded because
-- z-scores are meaningless there.
CREATE TEMPORARY VIEW scored AS
SELECT
  obs_id, domain, station_id, metric, `value`, event_time,
  AVG(`value`)         OVER w AS window_mean,
  STDDEV_SAMP(`value`) OVER w AS window_std,
  COUNT(*)             OVER w AS n
FROM clean_src
WHERE metric IN ('temperature', 'pressure', 'pm10', 'pm2_5', 'no2', 'o3', 'river_discharge', 'river_level')
WINDOW w AS (
  PARTITION BY station_id, metric
  ORDER BY proc
  ROWS BETWEEN 48 PRECEDING AND CURRENT ROW
);

EXECUTE STATEMENT SET
BEGIN
  INSERT INTO pg_observations
  SELECT obs_id, source, domain, station_id, metric, `value`, unit, event_time, lat, lon, ingest_time
  FROM clean_src;

  INSERT INTO pg_obs_1h
  SELECT station_id, metric, window_start, window_end,
         AVG(`value`), MIN(`value`), MAX(`value`), COUNT(*)
  FROM TABLE(TUMBLE(TABLE clean_src, DESCRIPTOR(event_time), INTERVAL '1' HOUR))
  WHERE domain IN ('weather', 'air_quality', 'flood')
  GROUP BY window_start, window_end, station_id, metric;

  INSERT INTO pg_anomalies
  SELECT obs_id, domain, station_id, metric, `value`, event_time,
         window_mean, window_std, (`value` - window_mean) / window_std
  FROM scored
  WHERE n >= 24 AND window_std > 0
    AND ABS(`value` - window_mean) / window_std > 3.5;
END;

-- Authoritative hourly rollup, maintained by TimescaleDB itself.
--
-- Why both this and Flink's obs_1h? Flink's event-time windows are low-latency but drop events
-- that arrive behind the watermark. That is fine for live traffic and wrong for bulk replays
-- (measured: a 30-day replay produced 60 Flink windows vs ~30,000 expected). A continuous
-- aggregate recomputes affected buckets whenever late rows arrive, so it is always complete.
CREATE MATERIALIZED VIEW IF NOT EXISTS obs_hourly
WITH (timescaledb.continuous, timescaledb.materialized_only = false) AS
SELECT
    time_bucket(INTERVAL '1 hour', event_time) AS bucket,
    station_id,
    metric,
    avg(value) AS avg_value,
    min(value) AS min_value,
    max(value) AS max_value,
    count(*)   AS n
FROM observations
WHERE domain IN ('weather', 'air_quality', 'flood')
GROUP BY 1, 2, 3
WITH NO DATA;

SELECT add_continuous_aggregate_policy('obs_hourly',
    start_offset      => NULL,
    end_offset        => INTERVAL '1 hour',
    schedule_interval => INTERVAL '1 minute',
    if_not_exists     => TRUE);

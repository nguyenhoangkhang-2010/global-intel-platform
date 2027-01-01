-- Scale-out benchmark, workload "aggregate" (scripts/bench_scaleout.py).
--   Kafka (bounded: earliest -> the end offsets at start) -> hourly tumbling-window aggregate per
--   (station, metric) -> blackhole sink.
-- It reads and parses every record and shuffles by key into event-time windows, like gip-serve's
-- hourly rollup, but holds little state and writes nothing, so it shows how far compute and the
-- network shuffle scale. The job finishes when it has read the whole topic.
SET 'pipeline.name' = 'bench-aggregate-p${PARALLELISM}';
SET 'parallelism.default' = '${PARALLELISM}';
SET 'table.dml-sync' = 'true';
SET 'execution.checkpointing.interval' = '${CHECKPOINT_INTERVAL}';
-- Checkpoints run during the job like in production, but the job does not wait for one more after the
-- last record: that wait (an upload to S3) varied from run to run and was not what is being measured.
SET 'execution.checkpointing.checkpoints-after-tasks-finish.enabled' = 'false';
-- One phase: no local pre-aggregation before the shuffle. Local aggregation merges whatever it happens
-- to buffer, so how many records reach the sink would depend on the worker count; one phase makes the
-- sink's record count exactly the number of windows, which scripts/bench_scaleout.py compares across runs.
SET 'table.optimizer.agg-phase-strategy' = 'ONE_PHASE';
-- the bench cluster's checkpoints live apart from the live jobs' and can be deleted freely
SET 'state.checkpoints.dir' = 's3://lakehouse/bench/checkpoints';

CREATE TABLE bench_src (
  obs_id STRING, source STRING, domain STRING, station_id STRING, metric STRING,
  `value` DOUBLE, unit STRING, event_time TIMESTAMP(3), lat DOUBLE, lon DOUBLE,
  ingest_time TIMESTAMP(3),
  WATERMARK FOR event_time AS event_time - INTERVAL '5' MINUTE
) WITH (
  'connector' = 'kafka', 'topic' = '${BENCH_TOPIC}',
  'properties.bootstrap.servers' = 'kafka:9092',
  'properties.group.id' = 'bench-scaleout', 'properties.enable.auto.commit' = 'false',
  'scan.startup.mode' = 'earliest-offset', 'scan.bounded.mode' = 'latest-offset',
  'format' = 'json', 'json.timestamp-format.standard' = 'ISO-8601',
  'json.ignore-parse-errors' = 'true'
);

CREATE TABLE bench_sink (
  window_start TIMESTAMP(3), station_id STRING, metric STRING,
  n BIGINT, avg_value DOUBLE, min_value DOUBLE, max_value DOUBLE
) WITH ('connector' = 'blackhole');

INSERT INTO bench_sink
SELECT window_start, station_id, metric, COUNT(*), AVG(`value`), MIN(`value`), MAX(`value`)
FROM TABLE(TUMBLE(TABLE bench_src, DESCRIPTOR(event_time), INTERVAL '1' HOUR))
GROUP BY window_start, window_end, station_id, metric;

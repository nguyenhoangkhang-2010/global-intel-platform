-- Scale-out benchmark, workload "aggregate_aligned": the "aggregate" workload with Flink's watermark
-- alignment turned on for the Kafka source (scripts/bench_scaleout.py).
-- With the source split over several readers, a reader that runs ahead leaves the event-time windows
-- waiting for the slowest one, so windows stay open and their state grows. Alignment pauses a reader
-- that gets more than max-drift ahead of the others in event time.
-- EXPERIMENT, NOT A RECOMMENDATION: on this setup it made the job several times slower (workers at ~24%
-- CPU) and in one of five runs the job reported FINISHED after only 139,559 of 1,749,902 records, which is
-- the failure the benchmark's record-count check exists to catch. See docs/results.md.
SET 'pipeline.name' = 'bench-aggregate_aligned-p${PARALLELISM}';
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
  'json.ignore-parse-errors' = 'true',
  'scan.watermark.alignment.group' = 'bench-align',
  'scan.watermark.alignment.max-drift' = '1 h',
  'scan.watermark.alignment.update-interval' = '1 s'
);

CREATE TABLE bench_sink (
  window_start TIMESTAMP(3), station_id STRING, metric STRING,
  n BIGINT, avg_value DOUBLE, min_value DOUBLE, max_value DOUBLE
) WITH ('connector' = 'blackhole');

INSERT INTO bench_sink
SELECT window_start, station_id, metric, COUNT(*), AVG(`value`), MIN(`value`), MAX(`value`)
FROM TABLE(TUMBLE(TABLE bench_src, DESCRIPTOR(event_time), INTERVAL '1' HOUR))
GROUP BY window_start, window_end, station_id, metric;

-- Scale-out benchmark, workload "dedup" (scripts/bench_scaleout.py).
--   Kafka (bounded) -> de-duplicate on obs_id (keyed state, like gip-normalize) -> running count and
--   sum per (station, metric) -> blackhole sink.
-- The state path: one key per observation (millions) in RocksDB, a hash shuffle on obs_id and a second
-- one on (station, metric). It shows whether keyed state scales across workers, which compute-only
-- work cannot. No state TTL: the topic is bounded and the job ends.
SET 'pipeline.name' = 'bench-dedup-p${PARALLELISM}';
SET 'parallelism.default' = '${PARALLELISM}';
SET 'table.dml-sync' = 'true';
SET 'execution.checkpointing.interval' = '${CHECKPOINT_INTERVAL}';
-- Checkpoints run during the job like in production, but the job does not wait for one more after the
-- last record: that wait (an upload to S3) varied from run to run and was not what is being measured.
SET 'execution.checkpointing.checkpoints-after-tasks-finish.enabled' = 'false';
-- the bench cluster's checkpoints live apart from the live jobs' and can be deleted freely
SET 'state.checkpoints.dir' = 's3://lakehouse/bench/checkpoints';

CREATE TABLE bench_src (
  obs_id STRING, source STRING, domain STRING, station_id STRING, metric STRING,
  `value` DOUBLE, unit STRING, event_time TIMESTAMP(3), lat DOUBLE, lon DOUBLE,
  ingest_time TIMESTAMP(3),
  proc AS PROCTIME()
) WITH (
  'connector' = 'kafka', 'topic' = '${BENCH_TOPIC}',
  'properties.bootstrap.servers' = 'kafka:9092',
  'properties.group.id' = 'bench-scaleout', 'properties.enable.auto.commit' = 'false',
  'scan.startup.mode' = 'earliest-offset', 'scan.bounded.mode' = 'latest-offset',
  'format' = 'json', 'json.timestamp-format.standard' = 'ISO-8601',
  'json.ignore-parse-errors' = 'true'
);

CREATE TABLE bench_sink (
  station_id STRING, metric STRING, n BIGINT, total DOUBLE
) WITH ('connector' = 'blackhole');

CREATE TEMPORARY VIEW unique_obs AS
SELECT obs_id, station_id, metric, `value`
FROM (
  SELECT *, ROW_NUMBER() OVER (PARTITION BY obs_id ORDER BY proc ASC) AS rn
  FROM bench_src
)
WHERE rn = 1;

INSERT INTO bench_sink
SELECT station_id, metric, COUNT(*), SUM(`value`)
FROM unique_obs
GROUP BY station_id, metric;

-- =====================================================================================
-- Job 3: gip-lake
--   clean.observations -> Apache Iceberg (format v2) on S3, via the REST catalog.
--   The lake is the long-term system of record for analytics, time travel and model evaluation.
--   Upsert mode (equality deletes) makes replays idempotent: re-running history overwrites rows
--   with the same key instead of duplicating them.
-- =====================================================================================
SET 'pipeline.name' = 'gip-lake';
SET 'parallelism.default' = '2';

CREATE TABLE clean_for_lake (
  obs_id STRING, source STRING, domain STRING, station_id STRING, metric STRING,
  `value` DOUBLE, unit STRING, event_time TIMESTAMP(3), lat DOUBLE, lon DOUBLE,
  ingest_time TIMESTAMP(3)
) WITH (
  'connector' = 'kafka', 'topic' = 'clean.observations',
  'properties.bootstrap.servers' = 'kafka:9092',
  -- "-v2": consumer group created when the table was rebuilt with monthly partitions.
  'properties.group.id' = 'gip-lake-v2${GROUP_SUFFIX}',
  'scan.startup.mode' = '${STARTUP_MODE}', 'properties.auto.offset.reset' = 'earliest',
  'format' = 'json', 'json.timestamp-format.standard' = 'ISO-8601',
  'json.ignore-parse-errors' = 'true'
);

CREATE CATALOG lake WITH (
  'type' = 'iceberg',
  'catalog-impl' = 'org.apache.iceberg.rest.RESTCatalog',
  'uri' = 'http://iceberg-rest:8181',
  'warehouse' = 's3://lakehouse/warehouse',
  'io-impl' = 'org.apache.iceberg.aws.s3.S3FileIO',
  's3.endpoint' = 'http://s3:8333',
  's3.path-style-access' = 'true',
  's3.access-key-id' = '${S3_ACCESS_KEY}',
  's3.secret-access-key' = '${S3_SECRET_KEY}',
  'client.region' = 'us-east-1'
);

CREATE DATABASE IF NOT EXISTS lake.gip;

CREATE TABLE IF NOT EXISTS lake.gip.observations (
  obs_id STRING, source STRING, domain STRING, station_id STRING, metric STRING,
  `value` DOUBLE, unit STRING, event_time TIMESTAMP(3), lat DOUBLE, lon DOUBLE,
  ingest_time TIMESTAMP(3), event_month STRING,
  PRIMARY KEY (obs_id, domain, event_month) NOT ENFORCED
) PARTITIONED BY (domain, event_month) WITH (
  'format-version' = '2',
  'write.upsert.enabled' = 'true',
  'write.parquet.compression-codec' = 'zstd',
  -- Small row groups + monthly partitions keep per-writer memory bounded. Daily partitions with the
  -- default 128 MB row groups OOM'd a 1-year backfill (hundreds of concurrently open writers).
  'write.parquet.row-group-size-bytes' = '4194304',
  -- Every commit writes a new metadata.json that lists all live snapshots. Without these two the
  -- catalog never deletes the old ones: 881 of them took 402 MB beside 178 MB of data. (The
  -- lake-maintenance service also sets them on a table created before they were here.)
  'write.metadata.delete-after-commit.enabled' = 'true',
  'write.metadata.previous-versions-max' = '20'
);

INSERT INTO lake.gip.observations
SELECT obs_id, source, domain, station_id, metric, `value`, unit, event_time, lat, lon,
       ingest_time, DATE_FORMAT(event_time, 'yyyy-MM')
FROM clean_for_lake;

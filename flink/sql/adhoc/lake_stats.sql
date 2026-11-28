-- Ad-hoc batch query against the Iceberg lake. Run with:  scripts/lake.ps1 lake_stats
SET 'execution.runtime-mode' = 'batch';
-- By default the Iceberg source infers one task per data file (100 of them on this lake), which ran
-- the shared TaskManager out of heap and starved the streaming jobs. Use the fixed parallelism.
SET 'table.exec.iceberg.infer-source-parallelism' = 'false';
SET 'parallelism.default' = '2';
SET 'sql-client.execution.result-mode' = 'tableau';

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

SELECT domain, COUNT(*) AS n, MIN(event_month) AS first_month, MAX(event_month) AS last_month
FROM lake.gip.observations
GROUP BY domain
ORDER BY domain;

# Roadmap

What the original brief asked for versus what is built. Nothing below is claimed as done unless it
runs in `docker-compose.yml` today.

| Layer / goal | Status | Notes |
|---|---|---|
| Ingestion: Kafka | **done** | KRaft single broker, 6 partitions, infinite retention on `raw.*` and `clean.*` |
| Ingestion: MQTT | dropped | on purpose: every source here is read from a public HTTP API, so an MQTT broker would only carry simulated devices |
| Ingestion: Debezium CDC | **done** | `docker-compose.cdc.yml`: the table `monitored_cities` is published to Kafka and the live connector follows it; restart, lost slot and missed deletes tested, regression check in CI ([runbook](runbook.md#change-data-capture)) |
| Streaming: Flink | **done** | 3 SQL jobs, RocksDB incremental checkpoints on S3, exactly-once barriers |
| Streaming: Spark Streaming | skipped | one engine chosen on purpose; Flink gives event time + exactly-once state |
| Storage: S3 + Iceberg | **done** | Iceberg v2 upsert tables via REST catalog (SeaweedFS instead of MinIO, see README) |
| Database: Postgres, PostGIS, TimescaleDB | **done** | hypertable, GiST on geography, continuous aggregate |
| Orchestration: Airflow | **done, partly** | four DAGs in `airflow/dags` (`dbt_refresh`, `lake_maintenance`, `consistency_check`, `backfill`) run by `docker-compose.airflow.yml` in place of the two timer loops; failures go to the alert sink ([runbook](runbook.md#orchestration-with-airflow)) |
| Airflow: production shape | not built | `standalone` with the LocalExecutor, no login, a fixed JWT secret and the Docker socket mounted: development only. Next: separate scheduler and API server, real authentication, a worker that does not need the socket (DockerOperator or Kubernetes), cancelling a task that really stops its process |
| Airflow: more DAGs | not built | a pipeline-health DAG (the four Flink jobs RUNNING, consumer lag, rows arriving) to alert on a dead job: none fired while `gip-lake` was missing for four days; scheduled `dbt test`; a Flink resubmit DAG that uses the right consumer groups |
| Per-job consumer group suffix | not built | `GROUP_SUFFIX` applies to all four Flink jobs, so after a restart with it still set every job replays the log (it added 5.4 M duplicate messages to `clean.observations` on 2026-12-18). Needs one variable per job, and the lake's rebuilt group (`gip-lake-v2-rebuild-20261216`) written down where a restart finds it |
| `verify-consistency.ps1` counts rows | not built | it reports a MISMATCH for `hazard` (PostgreSQL keys on `(obs_id, event_time)`, the lake on `(obs_id, domain, event_month)`); the Airflow check compares distinct `obs_id` and the script should too |
| Transformation: dbt | **done** | `mart_flood_risk` (+ hourly history), `mart_city_exposure`, `dim_station`; 14 models, 33 data tests, 9 unit tests; PostGIS joins across gauges, warnings, rainfall, roads, quakes, disasters and wildfires |
| Governance: data quality | **partly** | in-stream rules + `dq_rejects`, plus dbt tests and source freshness on the marts; no tests on the raw observations beyond key checks |
| Weather gap-fill | not built | the Open-Meteo archive lags 6 days and live data only exists while the connector runs, so rainfall is missing for 2026-11-22..27; fix by backfilling recent days from the forecast API (`past_days`). Until then the rain part of the flood index is silent for recent data |
| Warning history | not available | the EA feed has no history endpoint, so warnings can only be replayed from when the connector first ran (2026-11-28) |
| Disruption end time | not built | canonical metrics keep a disruption's last update, not its planned end, so "currently disrupted" is "updated within a week"; emitting an end-time metric would fix it |
| Station names | not built | the canonical schema drops gauge labels and river names (they stay in `raw.*`); marts show station ids only |
| Data quality: reading-level quarantine | not built | when a derived metric is implausible (relative level 1,338), reject every metric of that reading, not only the derived one; add a stale-sensor freshness rule |
| Alerting | **done** | `gip-alerts` (8 rules, tested at every boundary, back-testable on history), `alerts` table + Kafka topic, Grafana notification rules, webhook stand-in |
| Coastal flood alerts | not built | no tide rule today because level over tidal range is unusable on micro-tidal coasts; add NOAA's official flood-stage thresholds per station and alert on those |
| Alert latency | not measured | fetch-to-alert delay on a live alert (none occurred after catch-up); needs one organic live event or a labelled probe |
| Sensor faults | partly | uncorroborated river alerts are filtered from notifications, but a plateau/step detector in the stream (with the stale-gauge rule) would stop them at the source |
| Real notifier | not built | the webhook sink stands in for Slack / PagerDuty / e-mail; only the contact point URL changes |
| Governance: lineage | **done, partly** | Marquez with `docker-compose.lineage.yml`: dbt and Airflow through their OpenLineage integrations, Flink jobs, connectors, views and dashboards through `lineage/gip_lineage.py`; `impact` lists what depends on a dataset ([runbook](runbook.md#lineage)) |
| Lineage: columns and Spark | not built | column-level lineage for the Flink SQL; the OpenLineage Spark listener for lake maintenance and replay; Grafana's alert rules |
| Visualization: Grafana | **done** | overview + one dashboard per use case (flood, air, traffic, disasters, urban infrastructure), generated from `scripts/build_dashboards.py`; every query run against the live stack by `scripts/check_dashboards.py` |
| Traffic beyond London | not built | the only open keyless road feed integrated is TfL; the traffic dashboard says so. NYC and Chicago open data were unreachable from the dev machine |
| Backfill after downtime | not built | nothing was ingested 2026-11-28 ~12:00 to 2026-12-01 04:00 UTC (stack not running). Sources that publish only their latest value (EA, TfL, GDACS) leave a permanent gap; Open-Meteo, USGS and NOAA could be back-filled from their history endpoints on startup |
| EONET | stalled upstream | its API returned no events from 2026-11-28; the connector is correct and the dashboards show the source as stale. Revisit when it recovers, or replace with NASA FIRMS if reachable |
| HTTP API | **done** | `api/`: read-only FastAPI over the serving database, own database role, cursor paging, Prometheus metrics, every endpoint tested against the real schema in CI ([runbook](runbook.md#http-api)) |
| Web page | **done** | `web/`: React and TypeScript on the API, chart of cities and alerts, city detail with 14 days of history, river gauges; types checked against the API in CI ([runbook](runbook.md#web-page)) |
| API: public shape | not built | login, rate limit and TLS (a gateway); pushing new alerts to clients instead of polling |
| Visualization: Superset | not built | exploration over the Iceberg lake (Trino or DuckDB) |
| Schema management | **done, partly** | one JSON Schema per topic (`schemas/`), Confluent Schema Registry with BACKWARD compatibility plus a no-widening rule, producer-side check with a `dlq.raw` topic, CI gate ([runbook](runbook.md#data-contracts)) |
| Contracts: in the stream | not built | Flink reads JSON without the registry, so `clean.observations` is validated after the fact; a registry-aware format (Avro) would need new topics for the kept history |
| Lake maintenance | **done** | `lake-maintenance` service (Spark + Iceberg procedures): compacts small files and folds equality deletes, expires snapshots, removes orphans, every hour; `--verify` proves no row lost. 4,391 live files became 95, metadata 420 MB became 22 MB, a full scan 17x faster ([results](results.md#lake-maintenance)) |
| Lake partition granularity | not built | `(domain, month)` gives 94 partitions (5 domains over up to 26 months) for ~65 MB of live data, so even compacted files average 0.7 MB. Coarser partitions (domain only, or month only for closed history) would give fewer, larger files |
| Flink checkpoint retention | not built | `RETAIN_ON_CANCELLATION` keeps every cancelled job's last checkpoint under `s3://lakehouse/flink/checkpoints` (238 objects, 130 MB when measured) and nothing ever deletes them; needs an S3 lifecycle rule or a cleanup that keeps the newest per running job |
| Lake health in Grafana | not built | `lake-maintenance report` prints file counts and metadata size, but they are not stored as a time series, so there is no dashboard of small-file growth or maintenance duration |
| Maintenance vs. Iceberg 1.9 limits | known | the SQL `remove_orphan_files` cannot list `s3://` (no Hadoop filesystem) and the REST fixture rejects metadata-table paths (`$files`); both are worked around in `lake-maintenance/maintain.py`. Revisit when moving to Iceberg 1.10 / a production REST catalog |
| Replay from the lake | **done** | `lake-maintenance replay` re-emits the lake at a chosen snapshot (`--as-of`, `--snapshot-id`) into a scratch Kafka topic, in event-time order; 6.67 M rows in 230 s, read back with an identical checksum, and a second replay of the same snapshot matched ([results](results.md#replay-from-the-lake)) |
| Replay: consume it | not built | nothing yet consumes a replay topic: a Flink job variant that reads `replay.*` into scratch sinks (to back-test a rule or score a model on a past snapshot) and a measured run with `--speed` |
| Replay: longer time travel | not built | reach is the 7-day snapshot retention; keeping tagged snapshots (Iceberg tags/branches) for chosen dates would allow evaluating against fixed historical states |
| Scale-out benchmark | **done, partly** | `scripts/bench_scaleout.py` on a throw-away Flink cluster: state-heavy work scales 1.8x on 2 workers and 2.3x on 3 (87 % CPU) ([results](results.md#scale-out)) |
| Scale-out: window workload | open | the hourly-window aggregate does not use its workers beyond 1 (40-60 % CPU, 2-4x run-to-run spread); five hypotheses ruled out, cause unknown. Next: look at RocksDB state I/O and per-operator busy time in the Flink UI during a run |
| Scale-out: more than 3 workers | not built | needs more memory than the 12 GB Docker VM has next to the live stack, or another machine; also several Kafka partitions per broker and a second broker |
| Inconsistent Iceberg reads | open | five reads of one pinned snapshot returned extra rows on 2026-12-12 (18 later repeats were clean); `replay` now detects it, the cause (Iceberg 1.9.2 equality-delete read, or the S3 store under load) is not known |
| Cost of processing | **done, partly** | `scripts/cost_model.py`: about 411 CPU-s and 462 B (serving DB) per million observations; a $271/month compute floor of five small instances up to 1,000 obs/s, $0.125 per million there ([results](results.md#cost-of-processing)) |
| Cost model: confidence | open | one bulk window; serving-db marginal CPU is 43-75 CPU-s per million depending on whether a dbt refresh fell inside it. Repeat with the dbt loop paused, split the four Flink jobs (a TaskManager each, or Flink's per-operator busy time), verify the EBS and S3 storage prices, price managed services (MSK, RDS) |
| Kafka durability | not built | one broker, no replica, no fsync: hard Docker stops lost the end of `clean.observations` (about 70 s on 2026-12-14, about six minutes on 2026-12-11) that PostgreSQL had already read. Options: replication, `log.flush.interval.messages`, or accept and document; ties to Multi-broker HA |
| Object-store durability | not built | the same stop lost the newest Iceberg metadata file in SeaweedFS and the lake silently stopped for four days. Options: a startup check that the catalog's current metadata file exists, a longer `stop_grace_period` for `s3` and `iceberg-rest` |
| Alert on a dead lake job | not built | no alert fired while `gip-lake` was missing and maintenance failed hourly; alert on a missing RUNNING job and on consecutive maintenance failures |
| Multi-broker HA | not built | single broker, single TaskManager, no JobManager HA |

## Data sources

| Source | Covers | Status |
|---|---|---|
| Open-Meteo (weather, air quality, flood model) | weather, pollution | done |
| USGS earthquakes | disaster | done |
| TfL road disruptions | traffic, urban infrastructure (London only) | done |
| UK Environment Agency (river levels, flood warnings) | flood, real sensors, official warnings | **done** |
| USGS Water Services, NOAA CO-OPS | flood, real gauges and tide gauges, common water-level scale | **done** |
| GDACS, NASA EONET | disaster alerts, satellite-derived events | **done** |
| OpenAQ | real air-quality sensors | optional, needs a free API key |
| NASA FIRMS, NYC and Chicago open data, OSM Overpass | fires, traffic, infrastructure | could not be reached from the dev machine; unverified |

## Suggested order

1. Replay-from-Iceberg, lake maintenance and the dbt marts are done.
2. Done: the cost model and the scale-out benchmark.
3. Done: Airflow around the maintenance and dbt loops.
4. Done: data contracts and lineage (OpenLineage). Next: Superset.
5. Done: Debezium CDC.

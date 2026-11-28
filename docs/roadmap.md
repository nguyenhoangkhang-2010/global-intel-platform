# Roadmap

What the original brief asked for versus what is built. Nothing below is claimed as done unless it
runs in `docker-compose.yml` today.

| Layer / goal | Status | Notes |
|---|---|---|
| Ingestion: Kafka | **done** | KRaft single broker, 6 partitions, infinite retention on `raw.*` and `clean.*` |
| Ingestion: MQTT | not built | Add Mosquitto + an MQTT→Kafka bridge connector for sensor-style sources |
| Ingestion: Debezium CDC | not built | Natural demo: stream `dq_rejects` or a reference table (`stations`) out of Postgres |
| Streaming: Flink | **done** | 3 SQL jobs, RocksDB incremental checkpoints on S3, exactly-once barriers |
| Streaming: Spark Streaming | skipped | one engine chosen on purpose; Flink gives event time + exactly-once state |
| Storage: S3 + Iceberg | **done** | Iceberg v2 upsert tables via REST catalog (SeaweedFS instead of MinIO, see README) |
| Database: Postgres, PostGIS, TimescaleDB | **done** | hypertable, GiST on geography, continuous aggregate |
| Orchestration: Airflow | not built | DAGs for: backfill windows, lake compaction + snapshot expiry, dbt runs, consistency check |
| Transformation: dbt | not built | `mart_flood_risk` (24 h rain + discharge anomaly + nearby TfL disruptions via `ST_DWithin`), `dim_station` |
| Governance: data quality | **partly** | in-stream rules + `dq_rejects`; no declarative suite (Great Expectations / dbt tests) yet |
| Data quality: reading-level quarantine | not built | when a derived metric is implausible (relative level 1,338), reject every metric of that reading, not only the derived one; add a stale-sensor freshness rule |
| Governance: lineage | not built | OpenLineage emitters for Flink and Airflow, Marquez UI |
| Visualization: Grafana | **done** | maps, time series, DQ, Flink throughput and lag |
| Visualization: Superset | not built | exploration over the Iceberg lake (Trino or DuckDB) |
| Schema management | not built | Schema Registry + contract tests on `raw.*` and `clean.observations` |
| Lake maintenance | not built | small files accumulate (one commit per 15 s checkpoint); needs compaction + orphan cleanup |
| Replay from the lake | **partly** | rebuild any sink from Kafka works and is exercised; replay *from Iceberg* with snapshot time-travel for model evaluation is not built |
| Cost of processing | not built | measure CPU-seconds and bytes per million observations, extrapolate to cloud pricing |
| Multi-broker HA | not built | single broker, single TaskManager, no JobManager HA |

## Data sources

| Source | Covers | Status |
|---|---|---|
| Open-Meteo (weather, air quality, flood model) | weather, pollution | done |
| USGS earthquakes | disaster | done |
| TfL road disruptions | traffic, urban infrastructure (London only) | done |
| UK Environment Agency (river levels, flood warnings) | flood, real sensors, official warnings | **done** |
| USGS Water Services, NOAA CO-OPS | flood, real gauges and tide gauges, common water-level scale | **done** |
| GDACS, NASA EONET | disaster alerts, satellite-derived events | planned (`feat/source-disasters`) |
| OpenAQ | real air-quality sensors | optional, needs a free API key |
| NASA FIRMS, NYC and Chicago open data, OSM Overpass | fires, traffic, infrastructure | could not be reached from the dev machine; unverified |

## Suggested order

1. Lake maintenance + replay-from-Iceberg (completes "replayability" and "cost").
2. dbt marts with spatial joins and dbt tests (completes "data quality" and the analytical story).
3. Airflow orchestration around 1 and 2.
4. Lineage (OpenLineage) and Superset.
5. MQTT and Debezium if the narrative needs them.

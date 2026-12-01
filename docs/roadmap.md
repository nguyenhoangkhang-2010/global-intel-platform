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
| Orchestration: Airflow | not built | DAGs for: backfill windows, lake compaction + snapshot expiry, dbt runs, consistency check. Until then a 5-minute `dbt-refresh` loop in docker compose keeps the marts current |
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
| Governance: lineage | not built | OpenLineage emitters for Flink and Airflow, Marquez UI |
| Visualization: Grafana | **done** | overview + one dashboard per use case (flood, air, traffic, disasters, urban infrastructure), generated from `scripts/build_dashboards.py`; every query run against the live stack by `scripts/check_dashboards.py` |
| Traffic beyond London | not built | the only open keyless road feed integrated is TfL; the traffic dashboard says so. NYC and Chicago open data were unreachable from the dev machine |
| Backfill after downtime | not built | nothing was ingested 2026-11-28 ~12:00 to 2026-12-01 04:00 UTC (stack not running). Sources that publish only their latest value (EA, TfL, GDACS) leave a permanent gap; Open-Meteo, USGS and NOAA could be back-filled from their history endpoints on startup |
| EONET | stalled upstream | its API returned no events from 2026-11-28; the connector is correct and the dashboards show the source as stale. Revisit when it recovers, or replace with NASA FIRMS if reachable |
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
| GDACS, NASA EONET | disaster alerts, satellite-derived events | **done** |
| OpenAQ | real air-quality sensors | optional, needs a free API key |
| NASA FIRMS, NYC and Chicago open data, OSM Overpass | fires, traffic, infrastructure | could not be reached from the dev machine; unverified |

## Suggested order

1. Lake maintenance + replay-from-Iceberg (completes "replayability" and "cost").
2. dbt marts with spatial joins and dbt tests (completes "data quality" and the analytical story).
3. Airflow orchestration around 1 and 2.
4. Lineage (OpenLineage) and Superset.
5. MQTT and Debezium if the narrative needs them.

# Global Real-time Intelligence Data Platform (GIP)

[![CI](https://github.com/nguyenhoangkhang-2010/global-intel-platform/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/nguyenhoangkhang-2010/global-intel-platform/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

A streaming data platform that takes **eleven real public feeds** (weather, air quality, rivers and
tides, flood warnings, earthquakes, disasters, road disruptions), normalizes them into one schema,
validates and de-duplicates them, serves them in space and time, raises alerts, keeps everything in a
lakehouse and can **replay history** from it. It runs on one machine with Docker Compose.

The goal is to show data engineering at the distributed-systems level: throughput, latency, fault
tolerance, consistency, replay and cost are **measured**, including where the numbers are weak.

```
 Open-Meteo, USGS, NOAA, UK Environment Agency, TfL, GDACS, NASA EONET
                               │  Python connectors: live pollers + historical backfill
                               ▼
              Kafka raw.*  (one topic per feed, kept forever = system of record)
                               │
                               ▼
              Flink gip-normalize   one canonical schema, units and time, data-quality
                │              │    rules, keyed de-duplication
                │              └──► PostgreSQL dq_rejects (every rejected record, with the reason)
                ▼
              Kafka clean.observations
        ┌───────────────┼──────────────────────────────┐
        ▼               ▼                              ▼
  Flink gip-serve   Flink gip-lake               Flink gip-alerts
  TimescaleDB +     Apache Iceberg on S3         eight threshold rules
  PostGIS           (REST catalog)                     │
        │               │                              ▼
        │               ├─ Spark: compaction,     PostgreSQL alerts + Kafka alerts
        │               │  expiry, replay with         │
        ▼               │  time travel                 ▼
  dbt flood-risk        ▼                         Grafana alert rules ──► webhook
  and exposure marts   replay.* topics
        │
        ▼
  Grafana (a dashboard per use case) · Prometheus · Airflow (optional orchestration)
```

![Flood dashboard: gauges around London by risk score, with official warnings](docs/images/flood-dashboard.png)

![Web page: a chart of the monitored cities with their air quality index and the alerts of the week](docs/images/web.png)

<details>
<summary>More screenshots: platform overview and the Flink jobs</summary>

![Overview dashboard: volume, rejects, anomalies, latency and air quality](docs/images/overview-dashboard.png)

![Flink UI: the four streaming jobs running](docs/images/flink-jobs.png)

</details>

## Measured, in short

One machine (Docker VM with 12 GB, one Kafka broker, one TaskManager), real data. Method, tables and
limits for every line are in [docs/results.md](docs/results.md).

| | Result |
|---|---|
| Latency, source response to row in TimescaleDB | 0.48 s median (live weather, idle pipeline) |
| Serving throughput | about 10,000 observations/s sustained into TimescaleDB, the bottleneck |
| Lake throughput | 120,000 observations/s peak into Iceberg |
| TaskManager killed mid-stream | jobs running again in 14.1 s, nothing lost or duplicated |
| PostgreSQL against the lake | 7,679,348 distinct observations, equal in all five domains |
| Lake maintenance | full scan 17x faster, metadata 420 MB to 22 MB, no row lost |
| Replay from the lake | 6.67 M observations in 230 s, identical checksum on read-back |
| Scale-out (de-duplication job) | 1.8x on 2 workers, 2.3x on 3 |
| Cost model | about 411 CPU-s per million observations; $271/month compute floor |

Not solved: a hard stop of the Docker engine has cost the single Kafka broker the end of its log, the
window workload does not scale and I do not know why, and there is no high availability anywhere.

## Quick start

Requirements: Docker Desktop (≥ 10 GB memory for the VM), PowerShell 5.1+ for the helper scripts,
Python 3.10+ for the demo.

```powershell
docker compose up -d --build        # ~3 min on first run (pulls images, downloads connector jars)
```

| What | Where |
|---|---|
| Grafana dashboard (anonymous viewer, admin/admin to edit) | http://localhost:3001 |
| **Web page**: what is dangerous near a city now | http://localhost:3000 |
| HTTP API (documentation, try it in the browser) | http://localhost:8000/docs |
| Flink UI (jobs, checkpoints, backpressure) | http://localhost:8081 |
| Kafka UI | http://localhost:8085 |
| Schema Registry | http://localhost:8086/subjects |
| Prometheus | http://localhost:9095 |
| Iceberg REST catalog | http://localhost:8181 |
| S3 API (SeaweedFS) | http://localhost:8333 (keys in `config/s3.json`) |
| PostgreSQL / TimescaleDB / PostGIS | `localhost:5432`, db `gip`, user `gip` |

Live data starts flowing immediately (the `ingest` service polls every source on its own cadence).
Load a year of **real history** for 30 cities (≈ 5 M observations, ~2 minutes):

```powershell
docker compose run --rm ingest backfill --sources weather,air,flood,quake --days 365 --cities 30
```

## Demo: one river reading, end to end

```powershell
python scripts/demo.py --up --pause    # start the stack if needed, stop between the steps
```

The script takes one recent reading from a real river gauge and follows it through the platform,
then shows what the platform concludes from it (about a minute, Python 3.10+, standard library only):

1. the four streaming jobs are running, and what arrived from each source;
2. the reading as the source sent it, normalized on `clean.observations`, and stored in PostGIS;
3. rejected records with their reasons (`--redeliver` sends the reading again: the row count stays);
4. flood risk per gauge from the dbt mart, and the alerts raised in the last 7 days;
5. the same reading replayed from the Iceberg lake and checked against what was sent;
6. where to look in Grafana and the Flink UI.

It invents no data, deletes the scratch topic it replays into, and exits non-zero if a step does not
find what it should, so it doubles as a smoke test. `--up` uses the base compose file and leaves a
stack whose jobs are already running as it is.

## Checks

Everything the demo claims can be re-run:

```powershell
./scripts/verify-consistency.ps1        # Postgres vs Iceberg row counts and duplicate keys (see below)
./scripts/chaos-kill-taskmanager.ps1    # SIGKILL a TaskManager mid-stream, measure recovery
./scripts/lake.ps1 lake_stats           # Flink batch SQL over the Iceberg lake
docker compose run --rm --no-deps lake-maintenance report   # lake file counts and metadata size
```

`verify-consistency.ps1` counts rows, so today it reports a mismatch for `hazard`, where the two
stores key a revised event differently. The Airflow `consistency_check` compares distinct
observations, which is the comparison that holds ([roadmap](docs/roadmap.md)).

## Analytics layer (dbt)

`dbt/` turns the canonical observations into a flood-risk mart that joins five sources in time and
space with PostGIS: Environment Agency river gauges (real sensors), official flood warnings,
Open-Meteo rainfall and Transport for London road disruptions.

```powershell
docker compose run --rm dbt build      # 14 models, 33 data tests, 9 unit tests
```

| Model | Purpose |
|---|---|
| `mart_flood_risk` | current risk per gauge around London: `risk_level`, `risk_score`, and `drivers` naming the signals that scored |
| `mart_flood_risk_hourly` | the same index per gauge and hour, to replay history and evaluate the index |
| `dim_station` | fixed stations with the position of their latest reading |
| `mart_city_exposure` | per monitored city: latest AQI and how many earthquakes, GDACS alerts, wildfires, flood warnings and road disruptions are near it (PostGIS distance) |

The marts are rebuilt every 5 minutes by the `dbt-refresh` service, so the dashboards that read
them follow the live data (tests run on demand and in CI).

The index is a transparent additive score (no trained model); its thresholds are dbt vars and its
rules have unit tests. See [docs/runbook.md](docs/runbook.md) for what it measured on real data,
including which parts are silent because the underlying data has gaps.

## Alerting

The streaming job `gip-alerts` evaluates eight threshold rules on the clean stream (river level and
discharge relative to the station's normal range, official flood warnings, major earthquakes,
GDACS alerts, very unhealthy air, large wildfires, severe storms). It raises one alert per rule,
station and severity per cool-down period, into PostgreSQL (`alerts`, idempotent upsert) and a Kafka
topic (`alerts`) for notifiers. Grafana alert rules route notifications and also watch the platform
itself (pipeline stalled, data-quality reject burst).

- Thresholds were set against 60 days of real data, not guessed (see the runbook for the numbers).
- Rules are tested at every threshold boundary with Flink itself: `./scripts/test-alert-rules.ps1`.
- A rule can be back-tested by replaying history through it: the first run of the job re-evaluated
  9 million observations (8,969,611 messages).
- River alerts are cross-checked against neighbouring gauges (`river_alert_review`): on real data
  67 of 69 had no neighbour agreeing, which is why notifications skip them.

## Web page

For people who do not read dashboards: http://localhost:3000, part of `docker compose up`. Pick a city
and read in plain words what is near it. It is drawn like a nautical chart, with the air quality index
where a chart has depths and magenta kept for alerts; rivers stand as the gauge boards they are.

React and TypeScript on the [HTTP API](#http-api), served by nginx, no map tiles and no outside
requests. Hours without data are drawn as gaps. When the API is away the last data stays, with its
time. The types come from the API's own description, and CI fails when the two differ.

## HTTP API

Read-only, for applications that want the data rather than a dashboard (FastAPI, part of
`docker compose up`):

```powershell
curl.exe "http://127.0.0.1:8000/v1/cities/hanoi"
curl.exe "http://127.0.0.1:8000/v1/stations?near=51.5,-0.12&radius_km=10"
curl.exe "http://127.0.0.1:8000/v1/flood-risk?min_level=watch"
```

| Endpoint | Answers |
|---|---|
| `/v1/cities`, `/v1/cities/{city}` | air quality and the hazards near each monitored city |
| `/v1/stations` | gauges, grid cells and warning areas, by kind, source or distance from a point |
| `/v1/observations`, `/v1/observations/hourly` | readings of a station and metric; hourly means for charts |
| `/v1/flood-risk` | current risk per gauge around London, and what drives it |
| `/v1/alerts`, `/v1/sources` | what the streaming rules raised; how fresh each feed is |

- **Measured** on the live stack, 7.7 M rows: 4 to 7 ms at the median for every endpoint but a year of
  hourly means (109 ms, 711 KB); 305 requests a second with 32 clients, no errors.
- **Paged by cursor.** Page 21 of a 20,000-row history took 19 ms, the first one 26 ms.
- **Cannot write.** It logs in with a role that may read what it serves and nothing else, with a 5 s
  limit per query.
- **The documentation cannot drift.** The query's columns are taken from the response model, and CI
  calls every endpoint against the real schema.

No login and no rate limit: it listens on localhost only ([runbook](docs/runbook.md#http-api)).

## Dashboards

One dashboard per use case, all in Grafana (http://localhost:3001, tag `gip`), all reading the
serving database and the dbt marts. Every SQL panel is executed against the live stack by
`python scripts/check_dashboards.py` (80 panels at the time of writing: 0 errors, none slower than
2 s).

| Dashboard | Answers | Built from |
|---|---|---|
| `GIP - Flood` | which London-area gauges are at risk, which official warnings are active, how tides and US rivers look | `mart_flood_risk`, `mart_flood_risk_hourly`, EA warnings, NOAA, USGS, alerts |
| `GIP - Air quality` | how bad is the air in each of 30 cities, how is it changing, which cities trigger alerts | `mart_city_exposure`, `obs_hourly`, alerts |
| `GIP - Traffic (London)` | which road disruptions are open, how severe, and where they coincide with flood-risk gauges | TfL disruptions, `mart_flood_risk`, London weather |
| `GIP - Natural disasters` | earthquakes, GDACS Orange/Red events and wildfires, and whether their sources are still alive | USGS, GDACS, EONET, alerts, source freshness |
| `GIP - Urban infrastructure and exposure` | which cities have several hazards within reach at once; which stations and sources exist | `mart_city_exposure`, `dim_station`, source freshness |
| `GIP - Global Intelligence Overview` | the platform itself: volume, latency, throughput, lag, data quality, alerts | Postgres and Prometheus |

Each dashboard states its own limits in a text panel. The honest ones: traffic exists for London
only and carries severity but no category; "urban infrastructure" is roads, rivers and exposure,
not power or water networks (no open feed exists); air quality is a model, not a sensor; EONET has
stalled upstream, which the freshness tables show instead of hiding.

The five use-case dashboards are generated, not hand-edited: change `scripts/build_dashboards.py`,
run it, commit the JSON. CI fails if the files drift from the script.

## Data contracts

Every raw topic and `clean.observations` has a JSON Schema in `schemas/`, closed to unannounced
fields, and it is enforced in three places:

| Where | What happens |
|---|---|
| Producer | a record that breaks its contract goes to `dlq.raw` with the reason, not into the immutable raw log |
| Schema Registry | `schema-init` registers the files on every start; a change that cannot read the history is refused |
| CI | the same check of a pull request's schemas against the base branch's |

Renaming or removing a field, changing a type, letting a field take one more type or adding a
required one is refused; adding an optional field is allowed. The contracts were checked against
everything on the topics, about 18 million messages with no violation. Messages stay plain JSON, so
the registry is the catalogue and the gate, not a serializer ([runbook](docs/runbook.md#data-contracts)).

## Change data capture

Adding a city used to mean editing a file and restarting the connector. With an optional compose file
it is an `INSERT`: Debezium reads the change from PostgreSQL's log and publishes it to Kafka, and the
live connector follows that topic.

```powershell
docker compose -f docker-compose.yml -f docker-compose.cdc.yml up -d
docker compose exec postgres psql -U gip -d gip -c "INSERT INTO monitored_cities (id, name, country, lat, lon) VALUES ('danang', 'Da Nang', 'VN', 16.0544, 108.2022)"
```

Measured with that row: the connector knew it after about 0.2 s, its first readings were in the
database after 16 s, and the next dbt refresh put it on the air-quality dashboard. An update, a delete
and switching off a configured city work the same way, and the topic keeps the whole history of who
changed what.

Breaking it on purpose found a silent loss: with the heartbeat query first used here, the
connector came back from a stop, reported RUNNING, and skipped the first row inserted while it was
away (5 of 5 times in a quiet log). Heartbeats through a table fixed it (0 of 5), and
`scripts/check-cdc.sh` guards it in CI ([runbook](docs/runbook.md#change-data-capture)).

## Lineage

Which dashboards break if a river feed changes? An optional compose file adds Marquez, where
everything reports through OpenLineage: public API, topic, Flink job, table, dbt model, dashboard.

```powershell
docker compose -f docker-compose.yml -f docker-compose.lineage.yml up -d    # UI: http://localhost:3002
python lineage/gip_lineage.py impact raw.river_level                        # what depends on it
python lineage/gip_lineage.py impact --upstream grafana.gip-traffic         # what it depends on
```

![Lineage in Marquez: from the public feeds on the left to the dashboards on the right](docs/images/lineage.png)

| Part | Reported by |
|---|---|
| dbt models, Airflow tasks | their own OpenLineage integrations, with a run each time |
| Flink jobs | `lineage/gip_lineage.py`: inputs and outputs read from `flink/sql`, runs from the Flink cluster |
| Connectors, database views, dashboards | `lineage/gip_lineage.py`, read from the files that define them |

CI fails if a job, view, dashboard or the API reads something that nothing writes. Nothing waits for Marquez:
with it stopped, the dbt refresh still succeeds. Lineage is by dataset, not by column
([runbook](docs/runbook.md#lineage)).

## Lake maintenance

A streaming upsert into Iceberg leaves a trail: every checkpoint commit adds a data file, an
equality-delete file and a `metadata.json` that lists every snapshot. Eight hundred and eighty
commits in, the real lake held 4,391 files averaging 41 KB and 402 MB of metadata beside 178 MB of
data. The `lake-maintenance`
service (Spark with Iceberg's own procedures, hourly, part of `docker compose up`) compacts the
files and folds the deletes in, expires snapshots older than 7 days and removes orphaned files.

```powershell
docker compose run --rm --no-deps lake-maintenance report         # file counts, metadata size
docker compose run --rm --no-deps lake-maintenance run --verify   # maintain, then prove no row was lost
```

| Measured on the real lake | Before | After |
|---|---|---|
| Files in the table (data + delete) | 4,391 | 95 |
| Metadata | 420 MB | 22 MB |
| Full scan of 6.6 M rows | 60 s | 3.5 s |
| Rows lost, damaged or duplicated | | 0 of 6,609,596 |

Compaction first makes the lake *larger*: the old files stay until the snapshots that reference them
expire. Details, the limits, and what `--verify` does on a lake that is being written to:
[docs/results.md](docs/results.md#lake-maintenance) and [docs/runbook.md](docs/runbook.md#lake-maintenance).

## Replay from the lake

Kafka's log is the system of record here, but retention is a policy and the lake is the long-term
copy. `lake-maintenance replay` reads `lake.gip.observations` back through Iceberg and re-emits it
into a scratch Kafka topic in event-time order, keyed by station like `clean.observations`, so any
consumer (a Flink job, a model, a rule under test) can be pointed at it.

```powershell
# the whole lake as it is now, read back and checked against what was sent
docker compose run --rm --no-deps lake-maintenance replay --topic replay.try1 --verify
# the lake as it was at a point in time (snapshot time travel), one domain, paced at 1 h of data per second
docker compose run --rm --no-deps lake-maintenance replay --topic replay.try2 --as-of 2026-12-09T08:00 --domain flood --speed 3600
```

Measured on the real lake: 6,666,168 observations replayed in 230 s (29,000 per second), read back
from the topic with the same count and content checksum; a second replay of the same snapshot gave
the same checksum. Time travel reaches back as far as the retained snapshots (7 days).
[docs/results.md](docs/results.md#replay-from-the-lake) has the numbers and the limits.

## Scale-out benchmark

Does adding workers add throughput? `scripts/bench_scaleout.py` starts a separate, throw-away Flink
cluster (compose profile `bench`) of identical 1-vCPU workers, points a bounded job at a fixed Kafka
topic holding 1.75 M observations replayed from the lake, and times it at 1, 2 and 3 workers.

```powershell
docker compose run --rm --no-deps lake-maintenance replay --topic bench.even --key obs_id --from 2026-10-01 --partitions 12 --verify
python scripts/bench_scaleout.py --workers 1,2,3 --workloads aggregate,dedup --reps 5 --duplicates 32
```

| Workload (median of 5 runs) | 1 worker | 2 workers | 3 workers |
|---|---|---|---|
| `dedup` (keyed state in RocksDB, two shuffles) | 43 k rows/s | 76 k (1.8x) | 99 k (2.3x) |
| `aggregate` (hourly event-time windows) | 30 k rows/s | 65 k | 57 k, range 26-92 k |

The state-heavy workload scales sub-linearly but cleanly (workers stay at 87-98 % CPU). The window
workload does not: its workers sit at 40-60 % CPU from 2 workers on and the runs vary two- to
threefold, and I could not find out why (checkpointing, key skew, Kafka and watermark alignment were
tested and ruled out). Single machine, live stack running alongside, 3 workers at most:
[docs/results.md](docs/results.md#scale-out) has the full tables and what they do not show.

## Cost of processing

`scripts/cost_model.py` reads each container's cgroup counters around an idle window and a bulk
backfill, then prices the result for self-managed Graviton instances (inputs in
`docs/cost/prices.json`). Measured on 446 k first-seen observations:

| | |
|---|---|
| CPU for the whole pipeline | about 411 CPU-s per million observations (Flink 59 %, serving DB 18 %, Kafka 13 %) |
| Bytes per observation | serving DB 462 B, Kafka 45 B, lake 15 B |
| Cost floor | $271 a month of compute (five small instances), unchanged up to 1,000 observations a second |
| At 1,000 obs/s | $328 a month, $0.125 per million observations |
| At the live rate (0.9 obs/s) | about $100 per million: the price of an idle pipeline |

One bulk window only, and the storage prices are unverified: see
[docs/results.md](docs/results.md#cost-of-processing). While measuring it, a hard stop of the Docker
engine turned out to have killed the lake job for four days and cost Kafka the end of its log (70 seconds on one stop, about six minutes on another)
([what happened](docs/results.md#hard-stop-of-the-docker-engine-found-2026-12-16)).

## Orchestration (Airflow)

A second compose file puts Airflow in place of the two timer loops and adds a backfill and a
consistency check as DAGs. Opt-in:

```powershell
docker compose -f docker-compose.yml -f docker-compose.airflow.yml up -d     # UI: http://localhost:8090
```

| DAG | When | |
|---|---|---|
| `dbt_refresh` | every 5 min | `dbt run`, as the `dbt-refresh` loop did |
| `lake_maintenance` | hourly | compact, expire, remove orphans, report |
| `consistency_check` | hourly | distinct observations per domain in PostgreSQL against the lake; a difference is sent to the alert sink |
| `backfill` | by hand | `ingest backfill` with the window as parameters (dates required) |

Tasks run `docker exec` inside the services that already hold the right mounts and credentials. A
failed task becomes an `airflow_<dag>_failed` alert. Development setup (one container, no login, the
Docker socket mounted); details and limits in [docs/runbook.md](docs/runbook.md#orchestration-with-airflow).

## Data sources (all free, no API key)

| Source | Format quirks the pipeline has to absorb |
|---|---|
| Open-Meteo forecast / ERA5 archive | columnar arrays (live: a `current` object), ISO time without zone, wind in km/h |
| Open-Meteo air quality (CAMS model) | hourly, µg/m³, US AQI index, nulls over some grid cells |
| Open-Meteo flood (GloFAS model) | daily date strings, river discharge m³/s |
| USGS earthquakes | GeoJSON, epoch **milliseconds**, rolling feed ⇒ every poll repeats events |
| TfL road disruptions | nested JSON, ordinal severity as strings, ISO time with `Z`, full snapshot each poll |
| UK Environment Agency river levels | **real gauges**, 15-min readings, JSON-LD (one-element lists collapse to objects), several measures per station on different datums (mAOD, mASD, downstream), some measures publish nothing, value sometimes a list |
| UK Environment Agency flood warnings | official warnings, severity scale runs backwards (1 = severe), position needs a second lookup per flood area |
| USGS stream gauges (NWIS) | **real gauges**, ft3/s and ft in US customary units, local-time stamps with a UTC offset, `-999999` marks a gap, daily percentile statistics from a second service |
| NOAA CO-OPS tide gauges | **real sensors**, 6-minute water level, numbers sent as JSON *strings*, stamps already in GMT, tidal range from a metadata API |
| GDACS (UN / European Commission) | official disaster alert levels (Green, Orange, Red) for earthquakes, cyclones, floods, volcanoes, droughts and wildfires; slow and unreliable (timeouts, HTTP 400, empty bodies), 100 events per page, the severity unit changes with the event type, `iscurrent` is a string |
| NASA EONET | events tracked from satellites and agencies: a geometry time series per event, polygons for floods, mixed units (hectare and acres, knots, square nautical miles), ~7,300 open events so live polls use a 2-day window |

Note: air quality and Open-Meteo river discharge are **model analyses** (CAMS / GloFAS) sampled at
city coordinates, not ground sensors. The Environment Agency gauges are real measurements; they
cover 10 London-area rivers (126 gauges) by default and all of England with `GIP_UKEA_SCOPE=all`.
Data © Open-Meteo (CC BY 4.0), USGS (public domain), Transport for London and Environment Agency
(Open Government Licence v3.0), NOAA (public domain), GDACS and NASA EONET.

## Design decisions worth reading

- **Raw is immutable and infinite.** `raw.*` topics keep source field names/units/time formats and
  never expire, so history can be re-processed with new logic. Bugs in normalization are fixed by
  replaying, not by repairing data.
- **Canonical long schema** `(source, domain, station_id, lat, lon, metric, value, unit, event_time)`
  makes very different feeds queryable together; PostGIS adds the spatial dimension.
- **Water levels share a common scale.** Every gauge measures against its own datum (Sacramento
  reads 31.6 m, the Potomac 1.2 m), so raw levels cannot be compared and no single global datum
  exists (the UK uses mAOD, the US NAVD88). Each reading is therefore also emitted as a unit-free
  `*_relative` metric, its position within the station's own normal range: `river_level_relative`
  (UK Environment Agency typical range), `river_discharge_relative` (USGS 10th to 90th daily
  percentile), `tide_level_relative` (level over the tidal range). 0 is the bottom of normal, 1 the
  top, above 1 is abnormally high. UK stations also get `river_level_aod`, height above ordnance datum.
- **Deterministic `obs_id`** (`source|station|metric|event_time`) makes every sink an idempotent
  upsert. Duplicates are absorbed twice (Flink keyed state, then the primary key) and replays
  converge to the same state: effectively-once without paying for transactional Kafka sinks.
- **Every rejected record is kept** in `dq_rejects` with the first rule it violated.
- **Event-time windows vs. completeness** is an explicit trade-off, measured in
  [docs/results.md](docs/results.md): Flink windows are low-latency but drop late events; the
  authoritative hourly rollup is a TimescaleDB continuous aggregate that heals itself.

## Repository layout

```
config/            cities.yaml (monitored locations), s3.json (object-store credentials, dev only)
ingestion/         Python connectors: live pollers + historical backfill, idempotent Kafka producer
flink/             Dockerfile (connectors), config.yaml (checkpointing, RocksDB, S3), sql/ (4 jobs),
                   sql/bench/ (the scale-out benchmark's workloads)
db/init/           TimescaleDB hypertables, PostGIS geometry trigger, continuous aggregate
dbt/               analytics layer: staging, intermediate models, flood-risk marts, tests
schemas/           one JSON Schema per topic: the data contracts
web/               the web page (React, TypeScript) and the nginx that serves it
api/               read-only HTTP API (FastAPI), its database role and tests
cdc/               Debezium connector and its setup; run by docker-compose.cdc.yml
lineage/           OpenLineage emitter for what has no integration, Marquez settings, tests;
                   run by docker-compose.lineage.yml
grafana/           provisioned datasources, the overview dashboard, and the five use-case dashboards
                   (generated: scripts/build_dashboards.py + grafana/dashboardlib.py)
airflow/           DAGs (dbt refresh, lake maintenance, consistency check, backfill), the code they
                   share (include/) and its tests; run by docker-compose.airflow.yml
lake-maintenance/  Spark + Iceberg image: compaction, snapshot expiry, orphan removal, verification,
                   replay from the lake with time travel, tests
observability/     Prometheus scrape config
scripts/           topic creation, chaos experiment, consistency check, lake queries,
                   end-to-end demo (demo.py), scale-out benchmark (bench_scaleout.py), cost model
                   (cost_model.py), their tests in scripts/tests
docs/              runbook, measured results, roadmap; benchmarks/ and cost/ hold every run as JSON
.gitattributes     keeps shell scripts LF so they run inside Linux containers
```

## Development and CI

Branches: `main` is always runnable, `develop` integrates, work happens on short-lived `feat/`,
`fix/`, `docs/` and `chore/` branches merged through pull requests.

GitHub Actions (`.github/workflows/ci.yml`) runs on every pull request:

| Job | Checks |
|---|---|
| Static checks | `docker compose config`, shellcheck, SQL template placeholders (`scripts/check-sql-templates.sh`), dashboard JSON, generated dashboards up to date (`scripts/build_dashboards.py --check`), YAML, the demo's, the scale-out runner's and the cost model's tests (`scripts/tests`), the Airflow and lineage overrides, the DAGs' logic tests, lineage that resolves end to end (`lineage/`) |
| Ingestion unit tests | `pytest` over the connectors' parsing logic (no network, no Kafka) |
| Data contracts | registers the base branch's schemas in an empty registry and checks that the new ones may follow them; a removed contract fails too |
| Change data capture | starts PostgreSQL, Kafka and Debezium and checks that no change is lost across a stop of the connector (`scripts/check-cdc.sh`) |
| Web page | its types against this commit's API, its tests, the build |
| Lake maintenance | builds the `lake-maintenance` image and runs its 71 tests inside it: planning logic, plus compaction, snapshot expiry, orphan removal, the damage check and replay (time travel, windows, filters, one pinned snapshot) on a throwaway Iceberg table |
| Airflow DAGs | loads the four DAGs in the Airflow image the stack runs (version read from `docker-compose.airflow.yml`) and checks their schedules, parameters and failure callback |
| Database schema | runs the API's tests, every endpoint against the schema and the dbt models; applies `db/init` twice to an empty TimescaleDB + PostGIS and asserts hypertables, the continuous aggregate, idempotent upserts and the geometry trigger (`scripts/check-db-init.sh`) |

Run the same checks locally:

```powershell
docker run --rm -v "${PWD}:/mnt:ro" -w /mnt koalaman/shellcheck:stable -x scripts/*.sh flink/submit.sh lake-maintenance/entrypoint.sh
& "C:\Program Files\Git\bin\bash.exe" scripts/check-sql-templates.sh
cd ingestion; pip install -r requirements-dev.txt; python -m pytest -q
```

## Limits and roadmap

- **One of everything.** One broker, one TaskManager, one PostgreSQL, no replication: this
  demonstrates recovery and idempotency, not availability.
- **Development security.** Fixed passwords and keys in the compose files, no TLS, and the optional
  Airflow runs without a login and with the Docker socket mounted. Do not expose it to a network.
- **Data coverage.** Road disruptions exist for London only, air quality and Open-Meteo river
  discharge are model output, and sources that publish only their latest value leave a permanent gap
  for the time the stack was off.
- **Not built:** Superset, MQTT ingestion.

Everything built, partly built and missing, with the reason, is in [docs/roadmap.md](docs/roadmap.md);
how to operate it and what went wrong while building it is in [docs/runbook.md](docs/runbook.md).

Deviation from the original brief: MinIO's community images can no longer be pulled (Docker Hub and
Quay both denied access), so the S3-compatible store is SeaweedFS. All components speak plain S3, so
swapping it back is a configuration change.

## License

[MIT](LICENSE)

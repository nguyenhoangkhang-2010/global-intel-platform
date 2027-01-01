# Runbook

All commands are PowerShell, run from the repository root.

## Start / stop

```powershell
docker compose up -d --build          # everything
docker compose down                   # stop, keep data (named volumes)
docker compose down -v                # stop and DELETE all data
```

The Flink jobs are submitted by the one-shot `flink-submit` container. A session cluster without
HA forgets its jobs when the JobManager restarts, so after any JobManager restart (or a Docker
restart) run:

```powershell
docker compose up -d --force-recreate flink-submit
```

`submit.sh` skips jobs that are already running, so this is always safe. Consumer groups remember
their offsets, so a resubmitted job resumes where it stopped.

## Load real history (backfill)

```powershell
# 30 cities x 365 days, ~5 M observations, ~2 minutes (API-bound, ~5 k raw records/s)
docker compose run --rm ingest backfill --sources weather,air,flood,quake --days 365 --cities 30
# a specific window
docker compose run --rm ingest backfill --start 2025-01-01 --end 2025-03-31 --cities 10
```

Notes:
- Open-Meteo's free tier throttles (HTTP 429). The client backs off automatically; a one-year,
  30-city load uses roughly 1.6 k weighted calls of the 5 k/hour budget.
- The ERA5 weather archive lags real time by ~5 days, so the newest days are skipped for `weather`.
- Backfill is idempotent: loading a window twice changes nothing (deterministic `obs_id`, upserts).
- Events are emitted in event-time order across all cities in each 30-day window so consumers see
  realistic ordering.

## UK Environment Agency source

Live: the `ingest` service polls river levels every 15 minutes and flood warnings every 5 minutes.
Scope is `config/uk_flood.yaml` (10 London-area rivers, 126 gauges); set `GIP_UKEA_SCOPE=all` for
every English gauge (~4,100 measures, ~400 k readings/day) and restart `ingest`.

```powershell
# the API keeps only ~30 days of readings, so that is the longest backfill
docker compose run --rm ingest backfill --sources river_level --days 28 --end 2026-11-27
```

Things to know when reading this data:
- **Levels are not comparable across stations.** Each gauge reports against its own datum (`mASD`
  is relative to a local stage datum, `mAOD` to ordnance datum). Compare a station with its own
  history, never against another station's absolute value. The z-score anomaly detector already
  works per station.
- **Offline gauges keep reappearing.** The "latest" feed returns the last reading of every gauge,
  including ones silent for days: 2 of the 126 London-area gauges were (the oldest had not reported
  since 2026-10-30). Deduplication keeps them from being stored twice, but a freshness check is
  still missing (a stale-sensor data-quality rule).
- **Warning severity is re-scaled** to `flood_warning_level`: 4 = severe warning, 3 = warning,
  2 = alert, 1 = no longer in force. The API's own `severityLevel` runs the other way.

## USGS and NOAA gauges

Live: `usgs_water` every 15 minutes (18 sites in `config/us_gauges.yaml`), `tide_level` every
6 minutes (10 stations in `config/tide_gauges.yaml`).

```powershell
docker compose run --rm ingest backfill --sources usgs_water,tide_level --days 28 --end 2026-11-27
```

- USGS serves up to 120 days of history per request, NOAA at most 31 days of 6-minute data
  (keep `--window-days` at 31 or less).
- The USGS statistics service rejects more than 10 sites per request with HTTP 400; the connector
  batches them.
- USGS marks gaps with `-999999`. The connector turns that into a null, so the reading is rejected
  visibly as `null_value`, not stored as a river 304 km deep.
- Water-level metrics: `river_level` (metres, each gauge's own datum), `river_discharge` (m3/s),
  `tide_level` (m above MLLW) and the unit-free `*_relative` family (position within the station's
  normal range). USGS publishes percentiles for discharge only, so gage height has no relative form.
- **Discharge can be negative.** At tidal gauges the flow reverses when the tide comes in:
  Sacramento at Freeport reads down to -23 m3/s. A data-quality rule requiring discharge >= 0
  rejected those 11 real readings; the lower bound is now -50,000 m3/s.
- **Sensors glitch.** UK station 2609TH, normally about 0.27 m, once reported -21.8 m and then
  305.1 m. The raw spike passes the loose absolute range check for `river_level`; it was caught
  indirectly because its relative value (1,338) fell outside the `*_relative` bounds, and the
  z-score detector flagged the +305 m reading (z = 6.9) but not the -21.8 m one. The unflagged
  raw readings stay in `observations`. Quarantining every metric of a reading whose derived value
  is implausible is a known gap (see roadmap).
- Changing a SQL file does not affect a running job: cancel `gip-normalize` and rerun
  `docker compose up -d --force-recreate flink-submit`. Readings already in Kafka that predate a new
  field simply lack the derived metric; rerun the backfill to add it for history.

## GDACS and NASA EONET

Live: `gdacs` every 30 minutes (events updated in the last 3 days), `eonet` every 15 minutes
(2-day window). Neither needs configuration or a key.

```powershell
docker compose run --rm ingest backfill --sources eonet,gdacs --days 28 --end 2026-11-27
```

Metrics (domain `hazard`):

| Metric | Source | Meaning |
|---|---|---|
| `disaster_alert_level` | GDACS | 1 Green, 2 Orange, 3 Red; comparable across event types |
| `disaster_severity` | GDACS | the event's own severity, in the unit GDACS gives for that type |
| `natural_event_active` | EONET | 1 while the event is tracked, 0 on its closing record |
| `wildfire_area`, `ice_area` | EONET | hectares (acres and square nautical miles are converted) |
| `storm_wind_speed` | EONET | m/s (knots are converted) |

What to know:
- **GDACS answers HTTP 204 with an empty body when no event matches**, not an empty list. The
  first version of the connector treated that as a broken response and retried it six times;
  "no events" is now a normal result (`Http.get_json` returns `None` for any 204).
- **GDACS is slow and unreliable.** In practice a request takes anywhere from 1 s to over 2 minutes,
  and fails with HTTP 400 or a read timeout. Each event type is requested separately,
  so one failure keeps the rest. The live poll gives up fast (2 tries, 45 s) because it repeats in
  30 minutes; a backfill is patient (6 tries, 120 s) because a gap in history is worse than a slow
  run. Expect some live polls to bring back only part of the types.
- **A slow source cannot block the others.** Each source polls in its own thread, and a source that
  is still running is never started twice (`gip_ingest/scheduler.py`). During a 4-minute GDACS
  failure run, earthquakes were still polled every minute.
- **EONET keeps an event's whole history**, including icebergs tracked since 2011. Both live and
  backfill therefore keep only geometries inside the requested window, otherwise every poll would
  re-send years of old positions.
- **Polygons are placed at the mean of their vertices**, an approximation of the true centroid.
  Floods arrive as polygons without a magnitude, so they only have `natural_event_active`.

## dbt marts

dbt builds the analytics layer in the `analytics` schema of the serving database. It is a tool
container, not part of `docker compose up`:

```powershell
docker compose run --rm dbt build               # run all models, data tests and unit tests
docker compose run --rm dbt source freshness    # is the pipeline still delivering?
docker compose run --rm dbt build --select mart_flood_risk+   # one mart and what depends on it
docker compose run --rm dbt build --empty --exclude tag:needs_data   # what CI runs
```

The project is mounted, so edits need no rebuild. Marts are tables and reflect the data as of
their `computed_at`. The `dbt-refresh` service (part of `docker compose up`) rebuilds every model
every 5 minutes (`DBT_REFRESH_SECONDS` to change it; a run takes about 10 s):

```powershell
docker compose logs dbt-refresh --tail 5     # last refresh and its result
docker compose stop dbt-refresh              # freeze the marts, e.g. while editing a model
```

It runs `dbt run`, not `dbt build`: with `build`, one failing data test skips the marts downstream
of it and they would go stale without anyone noticing. Tests stay deliberate (`dbt build`, CI).
With [Airflow](#orchestration-with-airflow) the `dbt_refresh` DAG does this instead of the loop.

| Model | What it is |
|---|---|
| `dim_station` | fixed stations seen in the last 3 days, at the position of their latest reading |
| `mart_flood_risk` | CURRENT risk per London-area river gauge (85 gauges): level, official warnings, rain, roads |
| `mart_flood_risk_hourly` | the same index per gauge and hour for the last 14 days, for replaying and evaluating it |
| `mart_city_exposure` | per monitored city: latest AQI plus counts of nearby quakes (M5+, 300 km), GDACS Orange/Red (500 km), wildfires (100 km), flood warnings (50 km) and road disruptions (5 km). A screening table: it counts what is near, not what is harmed |

The index is additive, not a trained model: water (0-3) + warning (0-4) + rain (0-3) points. Every
threshold is a dbt var in `dbt/dbt_project.yml`, the rules live in `dbt/macros/risk.sql`, and the
nine unit tests in `dbt/models/intermediate/unit_tests.yml` pin their behaviour. `risk_level` is
`no_data` (not `normal`) when a gauge has no reading in 24 hours, and `drivers` says which signals
scored.

Measured on the real data when it was built:
- The area is chosen by PostGIS distance (60 km from central London), not by river name: the
  name-based ingestion scope also pulled in four gauges at Huddersfield, West Yorkshire (a second
  "River Colne"), 270 km from London. `config/uk_flood.yaml` still ingests them; the marts filter.
- 85 gauges: 66 normal, 18 watch, 1 no_data; 12 have an official alert within 25 km, 27 have a road
  disruption within 3 km.
- **Rainfall scored for none of them.** It needs 18 of the last 24 hours observed, and recent
  precipitation only exists while the connector ran (see the roadmap: weather gap-fill). The mart
  reports this honestly in `rain_data_ok` instead of scoring a sum that is too low.
- Replaying history: the index rose above normal on 2026-11-17 (105 gauge-hours elevated or high)
  with no warning, because warnings were only captured from 2026-11-28. The hourly mart's warning
  state is strictly as-of each hour (checked: no warning points before a warning existed).
- `no_data` gauge-hours on 2026-11-28 (1,717) are the hours the pipeline was down.

Gotchas:
- **Aliasing a `ref()`** (`from {{ ref('x') }} g`) breaks `dbt build --empty`, because dbt rewrites
  the `ref()` into a subquery with its own alias. Write `from (select * from {{ ref('x') }}) g`.
- **Geometry columns cannot be mocked in unit tests**, so `int_gauge_components` carries no PostGIS
  column; the mart joins it back at the end.
- **Pin `dbt-core`.** `dbt-postgres` requires `dbt-core>=1.8.0rc1`, and because that bound names a
  release candidate pip installs the newest pre-release (1.13.0b1 was installed at first).
- Generic tests take their parameters under `arguments:` in current dbt; the old flat form still
  parses but prints a deprecation warning.

### What the city exposure mart taught

- **`dim_station` split one city into two stations.** It classified an Open-Meteo city by the domain
  of its LATEST reading, so the same city was `weather_grid` or `air_grid` depending on which feed
  polled last (16 + 14 instead of 30), and the weather cell chosen for a gauge shifted with it.
  Open-Meteo cities are now one kind, `city_grid`.
- Radii and windows are dbt vars (`exposure_*` in `dbt/dbt_project.yml`). The EPA category edges
  (50/100/150/200/300) are pinned by `assert_aqi_categories_match_epa_boundaries`.
- A zero is only as good as the source: EONET stopped on 2026-11-28, so its wildfire count is
  frozen. The dashboards carry a per-source freshness table for exactly this reason.

## Dashboards

Five use-case dashboards plus the overview, provisioned from `grafana/dashboards/`. The five are
GENERATED so shared colours, thresholds and SQL fragments stay consistent:

```powershell
python scripts/build_dashboards.py            # rewrite grafana/dashboards/gip-*.json
python scripts/build_dashboards.py --check    # what CI runs: files up to date, ids unique, no overlap
python scripts/check_dashboards.py            # run every panel query through the live Grafana
docker compose restart grafana                # not needed: Grafana re-reads the folder every 10 s
```

Edit `scripts/build_dashboards.py` (panels) or `grafana/dashboardlib.py` (panel builders, colours,
validation), never the JSON. `check_dashboards.py` fills each dashboard variable from its own query,
executes every SQL panel through Grafana's `/api/ds/query`, and reports errors, empty panels and
panels slower than 2 s.

Found while building them:
- **A text column named `time` breaks a table panel** ("unable to convert data to a time field").
  Grafana treats any column called `time` as the time axis; alias it `quake_time`.
- **Grafana's unit `m` is minutes, not metres** (use `lengthm`).
- **Text-valued stat panels show "No data"** unless `reduceOptions.fields` is `/.*/`.
- **The freshness query took 8 s** with an unbounded `max(ingest_time)` over 2.4 M rows; limiting
  the scan to the last 14 days of event time makes it ~70 ms. Sources are listed explicitly so one
  that stops shows as `stale`, not as a missing row.
- Gaps in charts are real: nothing was ingested from about 2026-11-28 12:00 to 2026-12-01 04:00 UTC
  (the stack was not running), and the hourly flood index shows those hours as `no_data`.

## Alerting

Three parts: the rules (`flink/sql/40_alerts.sql`, job `gip-alerts`), the storage (`alerts` table
and view `alerts_active` in PostgreSQL, topic `alerts` in Kafka) and the notifications (Grafana
rules in `grafana/provisioning/alerting`, delivered to the webhook `alert-sink`).

| Rule | Metric | Warning | Critical | Cool-down |
|---|---|---|---|---|
| `river_level_high` | river_level_relative | >= 1.5 | >= 2.0 | 6 h |
| `river_discharge_high` | river_discharge_relative | >= 1.5 | >= 2.0 | 6 h |
| `flood_warning_official` | flood_warning_level | 3 (info at 2) | 4 | 6 h |
| `earthquake_major` (USGS) | quake_magnitude | >= 6.0 | >= 7.0 | 6 h |
| `disaster_alert` (GDACS) | disaster_alert_level | 2 (Orange) | 3 (Red) | 6 h |
| `air_quality_unhealthy` | aqi_us | >= 201 | >= 301 | 24 h |
| `wildfire_large` | wildfire_area (ha) | >= 10,000 | >= 50,000 | 6 h |
| `storm_severe` | storm_wind_speed (m/s) | >= 33 | >= 50 | 6 h |

`alert_id` is `rule|station|severity|day-bucket`, so the sink is an idempotent upsert, a condition
that persists raises one alert per cool-down period, and an escalation (warning to critical) inside
a period is a different alert and is never swallowed.

```powershell
./scripts/test-alert-rules.ps1                      # rule logic, on hand-made data, with Flink in batch mode
docker exec -it gip-postgres-1 psql -U gip -d gip -c "select * from alerts_active"
Invoke-RestMethod http://localhost:8088/received    # what the notification sink received
```

**Changing or adding a rule:** edit the block between `BEGIN RULES` and `END RULES` in
`40_alerts.sql`, add boundary rows to `flink/sql/adhoc/alert_rules_test_head.sql` and their expected
ids to `alert_rules_test_tail.sql`, run the test, then restart the job (cancel `gip-alerts`, then
`docker compose up -d --force-recreate flink-submit`). To **back-test** a rule over history without
touching the live alerts, run the job under a new consumer group from the start of the log:
`$env:GROUP_SUFFIX='-trial'; $env:STARTUP_MODE='earliest-offset'`.

How the thresholds were chosen, measured on real data before writing the rules:
- Earthquakes: M >= 5.0 would have been 368 alerts in 60 days, M >= 6.0 is 33.
- Air quality: US AQI >= 151 is 1,516 alerts, >= 201 with a 24 h cool-down is 182. Mumbai alone is
  above 201 on 53 of 60 days, so a shorter cool-down would only repeat itself.
- **There is no tide rule, on purpose.** `tide_level_relative` is level over tidal range, and at
  micro-tidal Gulf stations it sits above 1.0 most of the time (Galveston median 1.45, Grand Isle
  1.29): wind and season move the water there, not the tide, so a threshold on it would alarm
  constantly. NOAA publishes official flood-stage levels per station; they are the right basis
  (roadmap).

What the first run found (the job replayed all 8,969,611 observations in the log):
- 1,876 alerts. An independent recomputation in plain SQL over `observations` produced exactly the
  same 1,876 ids, with no difference in either direction, and the Kafka topic holds the same 1,876.
- **Most river alerts are not floods.** Of 69 river-level alerts, 67 had no neighbouring gauge
  within 15 km reaching the warning level (`river_alert_review`). 27 came from one gauge (2609TH)
  that jumped from 0.66 to 10.4 in one hour, stayed flat for 21 hours and fell back in one step while
  its 20 neighbours peaked at 1.04: that is a sensor fault. For the rest the cause is unknown; many
  are lock and weir gauges whose typical range is a few centimetres, where regulation can move the
  relative level. The Grafana critical-alert rule therefore ignores uncorroborated river alerts.
  Only 2 river alerts (2026-11-25) were corroborated.

Notifications (Grafana): a critical alert, the pipeline stalled (no observation for 15 minutes),
a burst of data-quality rejects. The webhook receiver is a local stand-in; point
`grafana/provisioning/alerting/contact-points.yml` at Slack, PagerDuty or e-mail for real use.
Verified end to end with a clearly labelled synthetic critical row: Grafana fired 45 s after it was
inserted and sent "resolved" 60 s after it was deleted. The synthetic row is not left behind.

Not measured: the delay from a live observation to its alert row. No alert-worthy observation
arrived after the job had caught up, and the alerts that looked live were a backlog replay (they
waited 78 minutes because the job had just started), so no figure is claimed. The path is the same
as `gip-serve`, whose measured latency is about 0.5 s.

## Lake maintenance

`gip-lake` commits to Iceberg on every Flink checkpoint, and in upsert mode each commit adds a data
file and an equality-delete file. Measured on this lake (a day the stack ran): about 40 commits and
150 new files an hour, roughly 3,600 files a day, each commit also writing a new `metadata.json`
that lists every snapshot (450 KB and growing). Left alone, reads slow down (every file has to be
opened and every delete applied) and metadata outgrows the data (402 MB against 178 MB).

The `lake-maintenance` service (part of `docker compose up`) runs once an hour. Its steps, in this
order because each releases what the next can remove:

| Step | What it does |
|---|---|
| properties | sets `write.metadata.delete-after-commit.enabled` and `previous-versions-max=20`, so the catalog deletes old `metadata.json` itself (only if the table lacks them) |
| compact | `rewrite_data_files` (bin-pack, 128 MB target): merges small files, applies equality and position deletes, drops delete files nothing refers to, commits in several steps so a conflict with the writer loses one group, not all; then `rewrite_manifests` |
| expire | `expire_snapshots`: removes snapshots older than 7 days (keeps at least 10), which also frees the manifests they alone used. Time travel therefore reaches back 7 days |
| orphans | removes files no snapshot refers to and that are older than 72 h (leftovers of failed commits, old `metadata.json`). Never younger: a checkpoint's files look orphaned until its commit lands, so ages under 1 h are refused |

```powershell
docker compose run --rm --no-deps lake-maintenance report            # file counts and metadata size, no Spark
docker compose run --rm --no-deps lake-maintenance orphans --dry-run # what would be deleted
docker compose run --rm --no-deps lake-maintenance run --verify      # everything, then prove no row was lost
docker compose run --rm --no-deps lake-maintenance compare --snapshot-id <id>
docker compose run --rm --no-deps lake-maintenance bench             # same scan before vs after compaction
docker compose run --rm --no-deps lake-maintenance test              # 31 tests in the image
docker compose logs lake-maintenance --tail 40                       # the last scheduled run
docker compose stop lake-maintenance                                 # pause it
```

Knobs (environment, see `docker-compose.yml`): `LAKE_MAINTENANCE_SECONDS` (3600), `LAKE_RETAIN_DAYS` (7),
`LAKE_RETAIN_LAST` (10), `LAKE_ORPHAN_AGE_HOURS` (72), `LAKE_TARGET_FILE_MB` (128). The one-off
commands also take `--retain-days`, `--retain-last`, `--orphan-age-hours`, `--where`.

How `--verify` decides nothing was lost. A checksum of the whole table is the obvious check and it is
wrong on a live lake: a source re-delivers a record, the upsert replaces the row (new `ingest_time`,
sometimes a revised value) and the checksum moves, even in months that are closed. So rows are
matched by primary key against the snapshot taken when the run started and sorted into *unchanged*,
*updated since* (its current version was ingested after the baseline: a writer did it), *added
since*, and the three that mean damage: *corrupted* (changed, yet not newer than the baseline),
*lost* and *invented*. Plus duplicate keys, which would mean an equality delete was missed. The run
exits 2 on any damage. This was found the hard way: the first benchmark compared checksums and
reported a mismatch that turned out to be one row re-ingested after the baseline.

Expect the space used to rise at first. Compaction writes new files, but the old ones stay
referenced by the snapshots kept for time travel and are deleted only when those expire (7 days).
The metadata shrinks at once; the data shrinks a week later.

After a compaction pass a few delete files can remain: the ones from the newest commit cannot be
proven dead until the data they refer to is rewritten again, which happens at the next pass that
finds more than one file in that partition. They apply to nothing.

What it did on the real lake: see [results.md](results.md#lake-maintenance).

## Data contracts

One JSON Schema per topic in `schemas/` (`ingestion/gip_ingest/contracts.py` uses them).

```powershell
docker compose run --rm --no-deps schema-init schemas check       # may the files follow what is registered?
docker compose run --rm --no-deps schema-init schemas register    # check, then register (all or nothing)
docker compose run --rm --no-deps -e KAFKA_BOOTSTRAP=kafka:9092 ingest schemas validate   # read every topic (~5 min)
docker compose run --rm --no-deps -e KAFKA_BOOTSTRAP=kafka:9092 ingest schemas validate --limit 1000
```

**A record lands in `dlq.raw`.** The message holds `topic`, `error` and the `record`; the ingest log
says `contract broken`. A source changed its format, or the connector did. Nothing replays `dlq.raw`
automatically: fix the connector or the contract, then backfill the window.

**Changing a contract.** Edit the file, run `check`, then recreate `ingest` (it reads the schemas when
it starts). Add a field as optional. For a change that is refused (rename, new type), publish it as a
new field beside the old one, or as a new topic, and move the consumers first.

Limits: Flink does not consult the registry, so `clean.observations` is checked by `validate`, not
as it is written; and `schema-init` failing does not stop the other services.

## Web page

Service `web` (http://localhost:3000). nginx serves the built page and passes `/api` on to the API,
reading only; the API's metrics and documentation are not reachable through it.

```powershell
cd web; npm install; npm run dev     # http://localhost:5173, uses the API of the running stack
npm run types                        # after changing the API: refresh src/api-types.ts
npm test; npm run build
```

- **"The data service cannot be reached"**: `docker compose ps api`, then the API section below. The
  page asks again every minute and recovers by itself.
- **A city has an odd name**: the API knows ids only. Names that the id does not give away are in
  `NAMES` in `web/src/data.ts`.
- **River gauges have numbers, not names**: the canonical schema drops the gauges' labels (roadmap,
  Station names).

## HTTP API

Service `api` (http://localhost:8000/docs), built from `api/`. `api-init` creates its database role
`gip_api` on every start, also on a database older than the API.

- **503 "the database is not available"** after 3 s: PostgreSQL is down or all 8 connections
  (`API_POOL_SIZE`) are busy. `/health` stays 200, `/ready` says 503; it recovers by itself.
- **503 "not built yet"**: dbt has not made the marts; wait for the first refresh.
- **504**: the query passed the role's 5 s limit (`api/init.sql`). Ask for a shorter window.
- **Permission denied after adding a table to the API**: grant it in `api/init.sql`. Tables dbt makes
  are covered by default privileges, which outlive the rebuild every five minutes.
- **Use 127.0.0.1, not localhost, when timing it on Windows.** `localhost` tries IPv6 first, where
  nothing listens, and that alone costs about 200 ms.
- **Metrics**: `gip_api_requests_total` and `gip_api_request_seconds` in Prometheus, by route.
- **A new field**: add it to the model in `api/gip_api/models.py`; the query follows.

Before putting it on a network it needs a login, a rate limit and TLS, normally from a gateway in front.

```powershell
docker run --rm --network gip_default --user root --entrypoint sh -v "${PWD}/api:/src:ro" -w /src -e PGHOST=postgres -e PGUSER=gip_api -e PGPASSWORD=gip_api_dev_password -e PGDATABASE=gip gip-api -c "pip install -q pytest httpx; python -m pytest -q -p no:cacheprovider"
```

## Change data capture

`docker-compose.cdc.yml` adds Debezium (Kafka Connect, http://localhost:8083, about 600 MB) and
publishes the table `monitored_cities` to `cdc.public.monitored_cities`. The table lies over
`config/cities.yaml`: an active row adds or replaces a city, `active = false` switches one off, no row
means what the file says.

```powershell
docker compose -f docker-compose.yml -f docker-compose.cdc.yml up -d
docker compose exec postgres psql -U gip -d gip -c "UPDATE monitored_cities SET active = false WHERE id = 'danang'"
docker compose exec ingest python -m gip_ingest backfill --sources weather,air --city danang --days 30   # a new city has no history
docker compose logs ingest | Select-String "cities:"
& "C:\Program Files\Git\bin\bash.exe" scripts/check-cdc.sh      # is every change delivered? (about a minute)
```

- **PostgreSQL restarts once** on a stack from before this feature: `wal_level=logical` is set in
  `docker-compose.yml` for good, because PostgreSQL refuses to start at a lower level while a
  replication slot exists.
- **Leaving it for good.** An abandoned slot keeps WAL, up to `max_slot_wal_keep_size` (2 GB). Stop
  `debezium`, then `SELECT pg_drop_replication_slot('gip_cdc')`. How far behind it is:
  `SELECT active, wal_status, pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn) FROM pg_replication_slots`.
- **The slot was dropped or ran past the limit.** The connector takes a new snapshot by itself
  (`snapshot.mode=when_needed`), and the live connector replaces its rows with it, so deletes made in
  between are noticed. One exception: if the table is empty by then, the snapshot has no event to
  send and the old rows stay in effect. `TRUNCATE monitored_cities` sends one.
- **Heartbeats are rows of `cdc_heartbeat`, not `pg_logical_emit_message`.** They let the slot advance
  while the cities do not change. With logical messages (Debezium 3.4.1) the stored position after a
  quiet stop is exactly where the next WAL record starts; if that is an INSERT, the connector takes it
  for the message it has already handled and drops it. Seen once by accident, then 5 of 5 times with
  0 bytes of WAL in between, never when something else had been written first; with the table, 0 of 5.
- The connector logs in as `gip_cdc`: replication, reading that one table, writing the heartbeat.
  The password comes from `CDC_PASSWORD`; the connector's configuration only names the variable.

## Lineage

Marquez (API http://localhost:5005, UI http://localhost:3002) with `docker-compose.lineage.yml`; about
560 MB measured, limited to 1.5 GB. With Airflow, its tasks report too:

```powershell
$env:GIP_LINEAGE = "1"
docker compose -f docker-compose.yml -f docker-compose.airflow.yml -f docker-compose.lineage.yml up -d
python lineage/gip_lineage.py graph                    # what the files define, no services needed
docker compose -f docker-compose.yml -f docker-compose.lineage.yml logs lineage   # what was sent
```

- **Open a dataset in the UI** from the Datasets page: pick its namespace (`kafka://kafka:9092`,
  `postgres://postgres:5432`, `s3://lakehouse`). Jobs are in `gip`. Full-text search is off (it needs
  OpenSearch).
- **Lineage must not hold up data.** Left to itself, `dbt-ol` retried each event for 32 to 39 s while
  the server was away, and a run has 30 of them, which would have failed every refresh. `dbt/run.sh`
  asks the server first and runs plain `dbt` if it does not answer. With Marquez stopped the
  `dbt_refresh` DAG succeeded in 24 s.
- **A Flink job's run ends when Flink says so.** After a JobManager restart the old jobs are unknown
  to the cluster; their runs are closed as aborted at the next poll (30 s).
- **A new connector** needs a line in `SOURCES` (`lineage/gip_lineage.py`); a test fails until it has one.
- **A renamed job or dashboard** stays in Marquez under its old name until the 7-day retention removes it.

Limits: no column-level lineage for Flink; the lake maintenance and replay show as Airflow tasks
without their tables; Grafana's alert rules are not in the graph.

## Replay / rebuild a sink from Kafka

`raw.*` and `clean.observations` have infinite retention, so any sink can be rebuilt from the log:

```powershell
# Example: rebuild the Iceberg lake with a new table layout
$jid = ((Invoke-RestMethod http://localhost:8081/jobs/overview).jobs | ? name -eq 'gip-lake').jid
Invoke-RestMethod -Method Patch "http://localhost:8081/jobs/$jid?mode=cancel"
./scripts/lake.ps1 drop_lake_table
# remove the orphaned data files from object storage (DROP TABLE does not purge)
docker run --rm --network gip_default -e AWS_ACCESS_KEY_ID=gipaccess -e AWS_SECRET_ACCESS_KEY=gipsecret `
  -e AWS_DEFAULT_REGION=us-east-1 amazon/aws-cli --endpoint-url http://s3:8333 `
  s3 rm s3://lakehouse/warehouse/gip/observations --recursive
# a NEW consumer group reads from the beginning of the log
$env:GROUP_SUFFIX = '-rebuild1'; $env:STARTUP_MODE = 'earliest-offset'
docker compose up -d --force-recreate flink-submit
Remove-Item Env:GROUP_SUFFIX, Env:STARTUP_MODE
```

**`GROUP_SUFFIX` and `STARTUP_MODE` apply to every job `flink-submit` submits,** not only the one being
rebuilt. It skips jobs that are running, so rebuilding one job is safe. But after Flink itself restarts
(all four jobs missing) the same variables, still set in the shell, start all four from a new group at
the earliest offset: on 2026-12-18 that replayed the raw topics through `gip-normalize` and added about
5.4 M duplicate messages to `clean.observations` (8.4 M to 13.85 M; estimated from the old serving
group's lag) before it was noticed. The sinks upsert, so no data was wrong, but the log keeps the
duplicates for good. Clear the variables in the same command line you set them in, and after a restart
check `kafka-consumer-groups --list` for groups you did not mean to create.

To re-run the whole pipeline from raw (for example after fixing a normalization rule), cancel
`gip-normalize` and `gip-serve`, resubmit with a new `GROUP_SUFFIX` and `earliest-offset`. Sinks are
idempotent, so previously written rows are overwritten, not duplicated.

## Replay from the lake (Iceberg, with time travel)

Use this to evaluate a model or rule on history, or on the lake as it was at an earlier time, without
touching the live jobs or sinks. It writes to a scratch topic (created with 7 days of retention):

```powershell
docker compose run --rm --no-deps lake-maintenance replay --topic replay.try1 --dry-run     # count only
docker compose run --rm --no-deps lake-maintenance replay --topic replay.try1 --verify      # send, read back, compare
```

| Option | Meaning |
|---|---|
| `--as-of 2026-12-09T08:00` | the table as of the latest snapshot committed at or before that time (UTC) |
| `--snapshot-id N` | exactly that snapshot (the id is in every `RESULT` line; use it to repeat a replay) |
| `--from` / `--to` | event-time window, start inclusive, end exclusive |
| `--domain a,b` / `--metric x,y` | filters; domain and month prune partitions |
| `--speed 3600` | seconds of event time per wall second (default `max`) |
| `--verify` | afterwards read exactly the offsets written and compare count and content checksum |

The whole replay reads one snapshot, so it is consistent even while `gip-lake` keeps committing.
Messages carry the lake's original `event_time` and `ingest_time`, plus `replay-id` and `snapshot-id`
headers. `clean.observations`, `alerts` and `raw.*` are refused as targets: sending history into them
would hand it to the running jobs (`--allow-live-topic` overrides, on purpose a long flag).

To run a job over a replay, copy its source table, point `topic` at the replay topic, give it its
own `properties.group.id` and write to a scratch sink; do not reuse a live group.

Limits: time travel reaches back only as far as the oldest retained snapshot (7 days, set by
`LAKE_RETAIN_DAYS`); asking for an older time fails and prints that snapshot's time. A timestamp
between commits resolves to the latest earlier snapshot, so a quiet period returns the same snapshot
for different `--as-of` values. Delete a replay topic when done:
`docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic replay.try1`.

## Orchestration with Airflow

Airflow schedules what two timer loops did (the dbt refresh and the lake maintenance) and adds the
backfill and a consistency check. It is opt-in: a second compose file adds it and idles the loops.

```powershell
docker compose -f docker-compose.yml -f docker-compose.airflow.yml up -d
```

UI: <http://localhost:8090>, no login (bound to localhost; development only). About 1.1 GB of RAM
for Airflow plus a small PostgreSQL of its own for its bookkeeping.

| DAG | When | What it runs, and where |
|---|---|---|
| `dbt_refresh` | every 5 minutes | `dbt run` in the `dbt-refresh` container (replaces its loop) |
| `lake_maintenance` | hourly | `run`, then `report`, in the `lake-maintenance` container (replaces its loop); parameter `verify` adds the before/after fingerprint |
| `consistency_check` | hourly at :30 | distinct `obs_id` per domain in PostgreSQL and in the lake (one pinned snapshot), for rows ingested more than 15 minutes ago; fails with the domains that differ |
| `backfill` | by hand | `ingest backfill` in the `ingest` container; sources, dates (required) and cities are parameters |

```powershell
# a backfill from the command line (the UI's Trigger form takes the same fields)
docker compose exec airflow airflow dags trigger backfill --conf '{"sources": "weather,air", "start": "2024-05-27", "end": "2024-07-26", "cities": 30}'
docker compose exec airflow airflow dags list-runs consistency_check     # recent runs and their state
curl http://localhost:8088/received                                      # what the alert sink was told
```

Go back to the loops:

```powershell
docker compose -f docker-compose.yml -f docker-compose.airflow.yml stop airflow airflow-db
docker compose up -d --force-recreate dbt-refresh lake-maintenance
```

How it works, and what to know:
- **Tasks run with `docker exec` inside the existing services** (`airflow/include/gip_exec.py`), through
  the Docker socket, because those containers already have the right image, mounts and credentials.
  The socket is root on the host: fine for a development machine, not for a shared one.
- **Cancelling a task does not stop its process.** A client of `docker exec` that goes away leaves the
  command running in the container, so every command runs under `timeout` inside it and ends there at
  its limit (dbt 200 s, maintenance 40 min, backfill 6 h). To stop one now:
  `docker compose exec <service> pkill -f <command>`.
- **Spark runs queue.** Maintenance and the lake count are each a 2 GB JVM and the container has 3 GB,
  so they wait for each other on a file lock instead of overlapping.
- **A failed task is reported to the alert sink** as `airflow_<dag>_failed` (`ALERT_SINK_URL`), in the
  same shape as a Grafana alert, so replacing the sink with a real receiver covers both.
- **`catchup` is off,** but on first start Airflow still runs the most recent missed interval once.
- Never run the loops and the DAGs together: two `dbt run` on the same tables race.
- Not production: one container (`standalone`), the LocalExecutor, no login, a fixed JWT secret.

## Scale-out benchmark

Measures throughput against the number of Flink workers, in a separate cluster so it never touches
the live jobs (`docker compose --profile bench`: `bench-jobmanager`, REST on `localhost:8082`, and
`bench-taskmanager` replicas, each 1 slot, 1 vCPU, 1.25 GB).

```powershell
# once: the input, a fixed topic of 12 equal partitions (about 1 minute for 1.75 M rows)
docker compose run --rm --no-deps lake-maintenance replay --topic bench.even --key obs_id --from 2026-10-01 --partitions 12 --verify
python scripts/bench_scaleout.py --dry-run                        # check the topic and print the plan
python scripts/bench_scaleout.py --workers 1,2,3 --workloads aggregate,dedup --reps 5 --duplicates 32
```

Each run reads the topic from the start to the end offsets it had when the job began, then ends, so
`rows / (RUNNING to FINISHED)` is the throughput. `--duplicates 32` is the number of messages in
this particular topic that repeat an earlier `obs_id` (see results.md); the dedup workload must drop
exactly that many. The runner prints a table, writes every run to `docs/benchmarks/*.json`
(rewritten after each run, so a crash keeps what was done) and removes the bench cluster at the end
(`--keep` leaves it up). Other options: `--checkpoint-interval "24 h"` (checkpointing effectively
off), `--topic bench.skew` (a copy keyed by station, whose heaviest partition holds 1.5x the mean).

Things that went wrong, so they are not repeated:
- **Memory.** 3 workers + the bench JobManager need about 5 GB on top of the live stack. The Docker
  engine restarted three times while this was run, twice just as the third worker started, taking
  every container without a restart policy with it (`docker compose up -d` restores them). Do not
  go past 3 workers on a 12 GB VM, and expect the live jobs to take a few minutes to catch up
  afterwards: wait until the live TaskManager is quiet before measuring.
- **`jobmanager.sh` takes a host name as its first argument**, so `-D` options cannot be appended to
  the JobManager's command; they go in `FLINK_PROPERTIES` (the TaskManager accepts `-D`).
- **A bounded job waits for one more checkpoint after its last record** unless
  `execution.checkpointing.checkpoints-after-tasks-finish.enabled` is false. That wait is an upload
  to S3 and varied from 1 s to 60 s, so the benchmark switches it off.
- **Results are noisy**: the same configuration varied up to 3x on a machine that also runs the live
  stack. Use medians and look at the range; five runs is the minimum.

## Cost model

Measures CPU, memory, disk and network per container over a window and prices the result
(`scripts/cost_model.py`, standard library only; results in `docs/cost`, see
[results.md](results.md#cost-of-processing)). About 25 minutes in all:

```powershell
python scripts/cost_model.py measure --label idle --seconds 600
python scripts/cost_model.py measure --label bulk --command "docker compose exec -T ingest python -m gip_ingest backfill --sources weather,air --start 2024-05-27 --end 2024-07-26 --cities 30"
python scripts/cost_model.py measure --label maintenance-bulk --command "docker compose exec -T lake-maintenance bash /app/entrypoint.sh run"
python scripts/cost_model.py measure --label maintenance --command "docker compose exec -T lake-maintenance bash /app/entrypoint.sh run"
python scripts/cost_model.py model > docs/cost/report.md
```

- **The bulk window must be data the store has never seen,** or the sinks only see re-deliveries.
  Check `select domain, min(event_time) from observations group by 1` and pick dates before it.
  Every bulk window adds about 446 k rows to PostgreSQL, Kafka and the lake for good.
- **Run the backfill with `exec` in the live `ingest` container,** not `docker compose run`: a run
  container is not in `docker compose ps`, so its CPU would not be counted.
- **Let the stack settle first** (a few minutes after any restart, or the JVMs are still catching
  up) and do not overlap a dbt refresh (every 5 minutes) or the hourly maintenance loop; a dbt
  refresh inside the bulk window raised serving-db's marginal CPU from 43 to 75 CPU-s per million.
- **Check all four jobs run** (`curl localhost:8081/jobs/overview`): a missing `gip-lake` silently
  removes its cost from the numbers.
- Prices are inputs, in `docs/cost/prices.json`. Options of `model`: `--rates`, `--utilisation`,
  `--retention-months`, `--breakdown-rate`.

## Bulk loads and event-time windows

Flink's hourly windows (`obs_1h`) drop events that arrive behind the watermark. A bulk replay
interleaves Kafka partitions that are months apart in event time, so most events are "late":
a 30-day replay produced 60 windows instead of ~30,000. Use the continuous aggregate `obs_hourly`
(always complete) for analysis. If `obs_1h` must be complete after a replay, resubmit `gip-serve`
with `WATERMARK_DELAY_HOURS=720`.

## Fault-tolerance experiment

```powershell
./scripts/chaos-kill-taskmanager.ps1       # SIGKILL the TaskManager while data is flowing
./scripts/verify-consistency.ps1           # Postgres and Iceberg must hold identical data
```

`docker kill` does not trigger Docker's restart policy, so the script plays the orchestrator and
restarts the container after `-RestartDelaySeconds` (default 5). Reported recovery time includes it.

## Useful queries

```powershell
docker exec -it gip-postgres-1 psql -U gip -d gip
```

```sql
-- Why were records rejected?
SELECT reason, count(*) FROM dq_rejects GROUP BY 1 ORDER BY 2 DESC;
-- Everything within 300 km of Dhaka in the last 24h, any domain (PostGIS)
SELECT domain, metric, count(*) FROM observations
WHERE event_time > now() - interval '24 hours'
  AND ST_DWithin(geom, ST_SetSRID(ST_MakePoint(90.41, 23.81), 4326)::geography, 300000)
GROUP BY 1, 2;
-- Source-to-database latency for live data
SELECT percentile_cont(ARRAY[0.5, 0.95]) WITHIN GROUP (ORDER BY extract(epoch FROM processed_at - ingest_time))
FROM observations WHERE processed_at > now() - interval '30 minutes';
```

## Troubleshooting (all of these happened while building this)

| Symptom | Cause | Fix |
|---|---|---|
| Job stuck `INITIALIZING` / TaskManager "could not resolve ResourceManager" | the official entrypoint rewrites `jobmanager.rpc.address` with the container id | `JOB_MANAGER_RPC_ADDRESS` is set in `docker-compose.yml` |
| `InaccessibleObjectException ... java.util` in Iceberg writer | custom `env.java.opts.all` replaced Flink's Java 17 `--add-opens` list | the list is restored in `flink/config.yaml` |
| `NoResourceAvailableException`, or an ad-hoc batch query hangs | all task slots taken by streaming jobs | `taskmanager.numberOfTaskSlots` is 10 and the four jobs use 7 (alerts runs at parallelism 1). It was 8 slots for 4 jobs at parallelism 2 each until the alerts job arrived and left none free: keep spare slots for queries |
| `OutOfMemoryError: Java heap space` in the Iceberg writer on a long backfill | daily partitions x 128 MB Parquet row groups = hundreds of open writers | monthly partitions + 4 MB row groups (`30_lake.sql`) |
| An ad-hoc Iceberg query kills the TaskManager and every streaming job restarts | the Iceberg source infers one task per data file (100 on this lake), exhausting the heap shared with the streaming jobs | `flink/sql/adhoc` queries set `table.exec.iceberg.infer-source-parallelism` to false; jobs recover from their checkpoints. The real fix is fewer, larger files: the `lake-maintenance` service compacts them hourly |
| Flink SQL on `lake.gip.\`observations$files\`` fails with `Suspicious Path Character` | the REST catalog server (Jetty 12) rejects the `%1F` namespace separator that Iceberg puts in the path when it tries the metadata table as a table of its own | read file and snapshot figures from the catalog's JSON and the bucket listing instead: `lake-maintenance report` |
| `remove_orphan_files` fails with `No FileSystem for scheme "s3"` | Iceberg 1.9.2's SQL procedure lists files through a Hadoop filesystem and the Spark image has none for `s3://` | `maintain.py` lists the bucket with boto3 and hands the list to Iceberg's action (`compareToFileList`); Iceberg still decides what is referenced |
| `docker compose` says the daemon is not running, or every container shows `Exited (137/143)` together | Docker Desktop's engine restarted (it did several times while this was built, with other projects on the same engine) | start Docker Desktop, then `docker compose up -d`. Volumes persist, `flink-submit` resubmits the jobs and they continue from the committed Kafka offsets (sinks are idempotent). Whatever sources published while it was down is missed unless they keep history (see "Backfill after downtime" in the roadmap) |
| A replay stops with `counted N rows but read M` | the lake returned a different number of rows for one pinned snapshot than it counted for the same query (seen 5 times on 2026-12-12 around a Docker restart, extra rows that equality deletes should have hidden; 18 later repeats were clean) | delete the replay topic and run it again; if it repeats, run `lake-maintenance report` and `run --verify` and open an issue with the snapshot id. `--no-count-check` skips the check |
| Catalog answers 404 `NotFoundException: Location does not exist: s3://lakehouse/warehouse/.../NNNNN-....metadata.json`, maintenance fails every hour, no `gip-lake` job | the catalog's current metadata file is gone from S3 (lost in a hard Docker stop; see [results.md](results.md#hard-stop-of-the-docker-engine-found-2026-12-16)) | `DELETE /v1/namespaces/gip/tables/observations?purgeRequested=false` on the REST catalog, remove the warehouse prefix, rebuild from Kafka as in "Replay / rebuild a sink from Kafka" |
| After a lake rebuild `verify-consistency` shows PostgreSQL ahead by a few hundred rows, all from one poll | Kafka lost the last seconds of its log in a hard stop; PostgreSQL had already read them | fetch the source again for that window (`ingest backfill --sources ... --start ... --end ...`, idempotent). A source that only publishes its latest state (GDACS, EONET) cannot be fetched again: republish the rows from PostgreSQL to `clean.observations` (key `station_id`, the same JSON; the sinks upsert) |
| After a restart `gip-serve` and `gip-normalize` show millions of lag, `clean.observations` keeps growing, PostgreSQL trails the lake | `GROUP_SUFFIX` / `STARTUP_MODE` were still set: with every job missing, all four started from a new group at the earliest offset | cancel `gip-normalize`, `gip-serve`, `gip-alerts`; delete the new groups (`kafka-consumer-groups.sh --delete --group ...`); clear the variables; resubmit. See "Replay / rebuild a sink from Kafka" |
| `verify-consistency.ps1` prints `DUPLICATES in hazard` and a row-count MISMATCH for hazard (PostgreSQL ahead by a few hundred) | PostgreSQL's key is `(obs_id, event_time)`, the lake's `(obs_id, domain, event_month)`: a source that moves an observation's `event_time` leaves two rows in one store and one in the other | not a loss. Compare distinct `obs_id`, which is what the `consistency_check` DAG does; a difference that stays after that is real |
| `s3-init` fails on second `up` | `create-bucket` is not idempotent | script checks `head-bucket` first |
| Port already allocated | another project owns 3000/9090 | Grafana is on 3001, Prometheus on 9095 |

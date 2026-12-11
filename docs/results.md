# Measured results

Everything here was measured on one machine: Docker Desktop VM with 12 GB RAM, one Kafka broker,
one Flink TaskManager (8 slots, 4 GB), one PostgreSQL. Data is real (Open-Meteo, USGS, TfL). These
are single-node numbers: they show where the design bottlenecks are, not cloud-scale capacity.
Measured on 2026-11-27/28; commands to reproduce each number are in the last column.

## Volume

| | Value |
|---|---|
| Raw records in Kafka (`raw.*`) | 1.43 M (weather 679 k, air 684 k, flood 29 k, quake 32 k, traffic 1.3 k) |
| Canonical observations stored | 5.32 M distinct (30 cities, 2024-11 → 2026-11) |
| Messages in `clean.observations` | 7.20 M, i.e. **1.88 M (26 %) were re-deliveries** that the sinks collapsed |
| Rejected by data-quality rules | 3 (TfL disruptions with no severity) |
| Anomalies flagged (rolling z > 3.5) | 13,303 |

## Throughput

| Stage | Peak rate | Notes |
|---|---|---|
| Connectors → Kafka | 5.1 k raw rec/s (562,622 records in 110.7 s) | bound by the public APIs, not by Kafka |
| `gip-normalize` (Flink, parallelism 2) | 8.0 k raw rec/s | each weather/air record fans out to 5 observations, so ≈ 40 k obs/s |
| `gip-serve` → TimescaleDB upserts | 13.0 k obs/s peak, ~10.3 k obs/s sustained (+670 k rows in 65 s) | bound by JDBC upserts + 3 indexes; this is the bottleneck |
| `gip-lake` → Iceberg (parallelism 2) | 120 k obs/s peak | rebuilt the whole lake (7.2 M messages) from the Kafka log in under 2 minutes |

Source: Prometheus `max_over_time(sum by (job_name)(flink_taskmanager_job_task_operator_numRecordsOutPerSecond{operator_name=~"Source.*"})[3h:15s])`
(peak of a per-second metric sampled every 15 s, not an SLO).
The serving database is ~10x slower than the lake path, which is the usual argument for keeping a
columnar lake as the system of record and a row store only for low-latency serving.

## Latency (source API response → row committed in TimescaleDB)

Measured on first-seen rows while the pipeline was idle (no backlog), using `processed_at - ingest_time`:

| Source | Rows | p50 | p95 | max |
|---|---|---|---|---|
| Open-Meteo weather (live poll) | 150 | 0.48 s | 0.50 s | 0.50 s |
| TfL road disruptions | 1 | 0.79 s | 0.79 s | 0.79 s |
| USGS earthquakes | 2 | 0.67 s | 0.67 s | 0.67 s |

Caveats, so the number is not over-read:
- It starts when the connector has the API response. It does **not** include how stale the source is:
  Open-Meteo `current` values can be up to 15 minutes behind the real world.
- Only first-seen rows are comparable. Re-delivered rows are upserted and keep the first
  `processed_at`, which is why naive averages over a busy period were meaningless (and sometimes negative).
- During bulk loads latency is queueing time: rows wait behind the backlog (observed: several minutes).
- Tiny samples for TfL and USGS (they only change when something happens).

## Fault tolerance

`./scripts/chaos-kill-taskmanager.ps1`: SIGKILL the TaskManager while a 30-city, 1-year backfill was
being processed (3.36 M rows already stored).

| | Result |
|---|---|
| Time until all three jobs RUNNING again | **14.1 s** (includes a 5 s delay standing in for the orchestrator) |
| State recovery | all jobs restored from the last S3 checkpoint (`restored=1`, lake `restored=2`) |
| Data loss / duplication afterwards | none: Postgres and Iceberg identical, no duplicate keys |

An earlier, uncontrolled run (nothing restarted the TaskManager for 5 minutes) ended the same way:
once restarted, the jobs caught up from the committed offsets and the two sinks matched exactly.

Limits of this experiment: one TaskManager (no partial failure), one broker, no JobManager HA, no
network partition. It proves checkpoint/offset recovery and sink idempotency, not high availability.

## Consistency

`./scripts/verify-consistency.ps1` compares per-domain row counts of TimescaleDB and Iceberg and
checks for duplicate keys. It **passes** after: a TaskManager SIGKILL, a Docker daemon restart, an
out-of-memory crash of the lake job, and a full rebuild of the lake from Kafka.

It also found a real bug. USGS revises earthquake origin times by fractions of a second (and
sometimes magnitude and depth, e.g. M2.2 vs M1.8 for the same event). `obs_id` is second-resolution but the
Postgres key included millisecond `event_time`, so a revision created two rows in Postgres while
Iceberg (keyed without it) merged them: 6 colliding pairs, 60,068 vs 60,062 rows. Fix: floor the
quake timestamp to the second in the normalization view, so the latest revision wins at every sink.

## Event-time windows vs completeness

| | Rows |
|---|---|
| Flink event-time windows (`obs_1h`) after bulk replays | 704,132 |
| TimescaleDB continuous aggregate (`obs_hourly`) | 5,260,860 |
| First 30-day replay: Flink windows vs expected | 60 vs ~30,000 |

Flink windows drop events that arrive behind the watermark. Replaying history interleaves
partitions that are months apart in event time, so most events are late. This is silent unless you
look at `numLateRecordsDropped`. The continuous aggregate recomputes affected buckets when late rows
arrive, so it is the authoritative rollup. Live traffic (events within minutes of each other) is
unaffected.

## Storage

| Store | Size | Per observation |
|---|---|---|
| TimescaleDB `observations` (5.32 M rows, uncompressed, with indexes + geography) | 2,615 MB | ~490 B |
| Iceberg on S3 (Parquet + zstd, 1,233 objects) | 140 MB | ~26 B |
| Kafka (all topics, lz4) | 326 MB | n/a |

The lake is ~19x smaller than the serving store. Not modeled yet: cloud cost per million
observations (see [roadmap](roadmap.md)). Timescale native compression is not enabled.

## Lake maintenance

Measured on the real lake (`gip.observations`, 2026-12-08, first maintenance run; the streaming jobs
kept writing throughout). Reproduce with `docker compose run --rm --no-deps lake-maintenance report`
before and after, `run --verify`, and `bench`.

Why it is needed: on a day the stack ran, `gip-lake` made about 40 commits and 150 new files an
hour (a data file and an equality-delete file per commit), roughly 3,600 files a day, and each
commit wrote a `metadata.json` of ~450 KB listing every snapshot.

| | Before | After | Change |
|---|---|---|---|
| Snapshots | 880 | 29 | -97 % |
| Data files + delete files in the table | 2,119 + 2,272 = 4,391 | 95 + 0 = 95 | -98 % |
| Rows held in data files | 11.63 M | 6.65 M | 4.99 M superseded versions dropped |
| `metadata.json` files | 881 files, 401.7 MB | 21 files, 17.9 MB | -96 % |
| All metadata (json, manifests, lists) | 420 MB | 22 MB | -95 % |
| Manifests | 1,324 | 306 | -77 % |
| Full scan of 6.6 M rows (closed months) | 60.3 s cold, 37.5 s warm | 3.5 s cold, 2.6 s warm | 17x / 14x faster |
| Data objects in S3 | 4,391 files, 178 MB | 4,486 files, 244 MB | +66 MB for now (see below) |

- Metadata was the bigger cost: 402 MB of `metadata.json` next to 178 MB of data, because the
  catalog never deleted the one it writes per commit. Setting two table properties stops that;
  expiry and orphan removal cleared the backlog (780 old files). After the run the count stays at
  21-22 through further commits.
- The data objects went *up*: compaction wrote 95 new files (66 MB) while the 4,391 old ones stay
  referenced by the snapshots kept for time travel. They are deleted when those snapshots pass the
  7-day retention. The saving in data is therefore a week away; the saving in metadata and reads is
  immediate.
- Run time on the 178 MB lake: compaction 82.5 s (rewrote 2,119 files), expiry 17 s, orphans 3.6 s.
  A later scheduled cycle on the already compacted lake took ~19 s (8 files into 3, 4 delete files
  dropped). The service is capped at 3 GB; both fit.
- Nothing lost: compared by primary key with the snapshot taken before compaction, 6,609,596 rows of
  the closed months were unchanged, and 0 were corrupted, lost or invented, with 0 duplicate keys
  (so every equality delete was applied exactly once). A second run on the compacted lake gave the
  same verdict, 23.5 s to compare. One earlier comparison saw a single row differ: a live writer had
  re-ingested it after the baseline, which the comparison classifies as an update, not damage.

Limits: the 95 live files average 0.7 MB, because `(domain, month)` partitions split 66 MB across
94 partitions (5 domains, up to 26 months); that is a partitioning question, not a maintenance one
(see the [roadmap](roadmap.md)). The
unit tests use position deletes because Spark cannot write equality deletes; folding Flink's
equality deletes is proven by this live run, not by the test suite. Peak memory and the effect of a
compaction conflicting with a busy writer were not measured: no group failed in either run.

## Replay from the lake

`lake-maintenance replay` reads `lake.gip.observations` at one Iceberg snapshot and writes it to a
Kafka topic (2026-12-11, real lake, single local Spark process, one Python producer).

| | Full replay 1 | Full replay 2 (same snapshot) |
|---|---|---|
| Snapshot | 1734683294755141439 (committed 18:33:01Z) | the same |
| Messages sent | 6,666,168 | 6,666,168 |
| Time to send | 229.6 s (29,034 per second) | 202.9 s (32,854 per second) |
| Delivery failures | 0 | 0 |
| Topic read back (count, checksum) | 6,666,168, `4fafb531df949cb8` | 6,666,168, `4fafb531df949cb8` |
| Checksum of what left the lake | `4fafb531df949cb8` | `4fafb531df949cb8` |

The checksum is the sum of a 64-bit hash of every key and value, so it does not depend on order or
partitioning: it catches a lost, duplicated or altered message. Reading 6.7 M messages back took about
50 s. Both topics were deleted afterwards.

Time travel, counted with `--dry-run`:
- `--as-of 2026-12-11T12:00` and `--as-of 2026-12-10T12:00` both resolved to the snapshot committed
  2026-12-09T08:28:05Z: 6,657,888 rows, against 6,666,168 at the replay above. The table had no
  commit in between (I did not look into why), so the replay is the table as it stood then.
- `--as-of 2026-12-06` and earlier are refused: the oldest retained snapshot is 2026-12-08T18:47:34Z,
  because snapshot expiry (7 days, run hourly) removes older ones. Time travel is bounded by that
  setting, not by the lake's content, which reaches back to 2024-11-27.

What was not measured: a replay paced with `--speed` against a running consumer; a Flink job or a
model consuming a replay topic; peak memory (the run fits in the service's 3 GB limit); behaviour of
a replay while `lake-maintenance` expires the snapshot it is reading (not tested; the 7-day expiry
makes it unlikely for a replay that takes minutes, but a very recent snapshot is the safe choice). The replay is in event-time order within each
partition, which should avoid the watermark drops that a Kafka replay causes (see above), but that
is a design intent, not a result.

## Data quality

| Mechanism | Evidence |
|---|---|
| Rules (null, geo bounds, timestamp sanity, per-metric physical ranges) | 3 rejects recorded with reasons in `dq_rejects`, 0 silently dropped |
| De-duplication | 26 % of `clean.observations` were duplicates; sinks hold 0 duplicate keys |
| Anomaly detection | 13,303 flagged; spot check: Bangkok NO2 / PM10 spikes (z 3.7 to 4.5) are plausible pollution events |
| Not covered | malformed JSON is dropped by the parser (`json.ignore-parse-errors`) without a reject row; no declarative test suite yet |

## Problems hit and fixed while measuring

A real run is the best test. These are in the runbook's troubleshooting table: JobManager advertised
the container id as its address; custom JVM options removed Flink's Java 17 `--add-opens`; streaming
jobs consumed every task slot so a batch query hung; the Iceberg writer ran out of memory on a
1-year backfill with daily partitions (fixed with monthly partitions and 4 MB row groups);
MinIO's images could not be pulled so the S3 store is SeaweedFS.

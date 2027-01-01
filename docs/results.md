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

### Hard stop of the Docker engine (found 2026-12-16)

The experiment above kills one TaskManager. The engine itself stopped uncleanly several times
between 2026-12-12 and 2026-12-14 (three times while the scale-out benchmark pushed the VM's memory
to its limit, and once, on 12-14, for a reason I do not know), which kills every container at once.
It cost two things:

| What was lost | What it looked like | Fix |
|---|---|---|
| The newest Iceberg metadata file in S3 | the catalog pointed to `01326-....metadata.json` but S3 ended at `01325` (2026-12-12 19:20). The table returned 404, `gip-lake` could not be submitted and the hourly maintenance failed every cycle: **the lake had been dead for four days and nothing alerted** | dropped the table from the catalog (REST `DELETE`, no purge), removed the warehouse prefix (7,302 objects, 323 MB), resubmitted `gip-lake` with a new consumer group from the earliest offset. It read the whole log and caught up in under two minutes |
| The end of the Kafka log, twice | on 2026-12-14 one UK EA poll (17:28:59 UTC, 125 stations, 366 rows) is in PostgreSQL but not in Kafka: the last message of every partition is 17:27:40-17:27:50, about 70 s earlier. On 2026-12-11 the last message of partition 0 is 19:32:47 although PostgreSQL has rows processed until 19:38:46 (about six minutes), among them one GDACS cyclone update (two rows). One broker, no replica, no fsync; the serving job had read them from the page cache before each stop | a lake rebuilt from Kafka cannot have them. The EA gap had closed by the next check (probably because the accidental replay of the raw topics through `gip-normalize` regenerated them; not verified). The two GDACS rows, which no source can serve again (GDACS publishes only its latest state), were republished from PostgreSQL as two messages in the format and with the key of `clean.observations` |

After the rebuild `air_quality` (2,854,950), `weather` (2,852,850) and `traffic` (2,078) matched
PostgreSQL exactly, including the 446 k rows backfilled while the lake job was down. After the two
GDACS rows were republished, the Airflow `consistency_check` (distinct `obs_id` per domain) agreed on
7,679,348 observations in all five domains. The causes are inferred from timing and from what was
missing, not observed. Roadmap: Kafka and object-store durability, and an alert on a dead lake job.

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

The lake is ~19x smaller than the serving store. Cloud cost per million observations is in
[Cost of processing](#cost-of-processing). Timescale native compression is not enabled.

## Cost of processing

Measured on 2026-12-16 with `scripts/cost_model.py`; the raw windows are `docs/cost/*.json` and the
generated tables `docs/cost/report.md`. For each container it reads the cgroup counters (CPU,
memory, disk and network bytes) before and after a window. One observation is one message on
`clean.observations`.

| Window | What ran | Result |
|---|---|---|
| idle | nothing extra, 601 s | 552 observations (0.9 per second, the live rate) |
| bulk | `ingest backfill` of weather and air quality, 30 cities, 2024-07-27 to 2024-09-26, run inside the live `ingest` container, then wait until the sinks stop growing | 446,421 observations, all first-seen, in 145 s |
| maintenance | one Spark run right after the bulk load (70 s) and one on a quiet lake (64 s) | 55 and 49 CPU-s |

Fixed cost is the idle CPU per second plus one quiet maintenance run per hour. Marginal cost is the
bulk window's CPU above the idle rate, per million observations (plus, for the lake, what the
maintenance run needed beyond a quiet one).

| Component | Fixed vCPU | Marginal CPU-s per M obs | Disk written per M obs |
|---|---|---|---|
| ingest | 0.001 | 4.0 | 0.5 MB |
| kafka | 0.234 | 54.4 | 50 MB |
| flink (all four jobs, one container each for JobManager and TaskManager) | 0.129 | 242.4 | 1.1 GB |
| serving-db (TimescaleDB) | 0.060 | 75.1 | 3.7 GB |
| lake-storage (S3 store and REST catalog) | 0.060 | 14.6 | 12 MB |
| lake-maintenance (Spark) | 0.014 | 15.1 | none |
| transform (dbt) | 0.013 | 4.6 | 2 MB |
| observability | 0.012 | 0.4 | 5 MB |

In total about 411 CPU-seconds per million observations: one fully used vCPU moves about 2,400
observations per second end to end. Growth per new row: serving DB 462 B, Kafka 45 B (all topics),
lake 15 B (the table's bytes in S3, measured before the compaction run).

Priced as self-managed Graviton instances, on demand, sized for 60 % CPU utilisation, keeping 12
months in all three stores (inputs in `docs/cost/prices.json`, change them and run
`python scripts/cost_model.py model`):

| Sustained rate | Monthly total | per million obs | Compute | Storage |
|---|---|---|---|---|
| 1 obs/s | $271 | $103.24 | $271 | $0 |
| 10 obs/s | $272 | $10.34 | $271 | $1 |
| 100 obs/s | $277 | $1.05 | $271 | $6 |
| 1,000 obs/s | $328 | $0.125 | $271 | $57 |
| 10,000 obs/s | $949 | $0.036 | $377 | $572 |

At 1,000 obs/s the bill is five small instances (Kafka, Flink, TimescaleDB, S3 and catalog, and one
shared host for ingest, dbt, maintenance and monitoring) plus storage.

Reading it:
- **The floor dominates up to about a thousand observations per second.** Five instances cost $271 a
  month, and the compute bill does not move, whether 1 or 1,000 observations a second arrive. This stack's live rate is about 0.9 a second,
  so today it pays about $100 per million observations: the price of an idle pipeline, not of data.
  Kafka alone idles at 0.23 vCPU.
- **Flink is 59 % of the marginal CPU** (242 of 411 CPU-s per million). That is ten times the 23
  CPU-s per million of the scale-out benchmark's `dedup` job, because four jobs each parse JSON and
  two write to external stores (JDBC upserts, Parquet with equality deletes). The cgroup is per
  container, so the four jobs cannot be separated here.
- **Storage is mostly the serving database.** A row costs 462 B there against 15 B in the lake (31x),
  and TimescaleDB writes 3.7 GB per million observations (about 8x the row size: WAL and three
  indexes). At 10,000 obs/s storage is 60 % of the bill. That rate is also the serving database's
  measured ceiling (about 10 k rows/s, see Throughput), so the last row is the edge of one node.

What the numbers do not say:
- **One bulk window.** An earlier window, before the lake job existed (so without it), gave Kafka 52
  and serving-db 43 CPU-s per million against 54 and 75 here. The later window had a dbt refresh
  inside it, and dbt runs in the database. Treat serving-db as 43-75; at 10,000 obs/s that is 0.4
  to 0.8 vCPU, which moves the monthly total by a few dollars.
- **RAM is what was resident at 6.7 M rows.** TimescaleDB's working set and Flink's state grow with
  the data, so a real deployment needs more than this model buys.
- **Linear extrapolation, one node per role.** No sharding, no extra brokers, no cross-zone traffic.
- **Retention is 12 months everywhere,** including Kafka, whose retention here is infinite by design.
- **Prices.** EC2 hourly prices are from instances.vantage.sh on 2026-12-16; the page does not state
  its region (the values match us-east-1 list prices). The storage prices (EBS gp3 $0.08, S3
  $0.023 per GB-month) were not read from a price page and are **unverified**. Not priced: data
  transfer, requests, IOPS above baseline, backups, support, people, and managed services (MSK,
  RDS, EMR).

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

## Scale-out

Does throughput grow when workers are added? Measured on 2026-12-12 with `scripts/bench_scaleout.py`;
every run is in `docs/benchmarks/*.json`.

**Setup.** A separate Flink cluster of identical workers (1 slot, 1 vCPU via a container CPU limit,
1.25 GB), added one at a time. Input: topic `bench.even`, 12 partitions, 1,749,902 messages (the lake
from 2026-10-01, replayed at snapshot 7655423126606667605, keyed by `obs_id` so the partitions are
equal: heaviest 1.004x the mean). Each job reads the whole topic and ends. The Docker VM has 20 vCPUs
and 12 GB, shared with the live stack, which kept running (a quiet TaskManager, Kafka busy with live
ingestion), and with other projects. Checkpoints every 15 s, as in production. Workers: 1, 2, 3. Five
runs per cell; the table shows the median and the range.

| Workload | Workers | rows/s median (range) | Speed-up | Efficiency | CPU per worker |
|---|---|---|---|---|---|
| `dedup`: de-duplicate on `obs_id` (6.7 M-key state), running count per station | 1 | 43,154 (18,025-46,714) | 1.0x | | 98 % |
| | 2 | 76,282 (61,834-85,570) | 1.77x | 0.88 | 94 % |
| | 3 | 99,483 (88,692-106,312) | 2.31x | 0.77 | 87 % |
| `aggregate`: hourly tumbling windows per (station, metric) | 1 | 30,129 (23,279-39,192) | 1.0x | | 98 % |
| | 2 | 64,763 (24,814-68,382) | 2.15x | 1.07 | 57 % |
| | 3 | 56,963 (26,204-92,149) | 1.89x | 0.63 | 52 % |

Reading it:
- **`dedup` is the trustworthy result.** Throughput rises with workers, a little under linear (two
  hash shuffles and one shared Kafka broker), and the workers stay busy. Efficiency 0.77 at 3 workers.
  Its single-worker runs split into fast (37-41 s) and slow (89-97 s) ones at the same 98 % CPU, which
  I attribute to the shared host, not the job.
- **`aggregate` is not a scaling result.** From 2 workers on its workers use only 40-60 % CPU, so
  something other than the workers limits it, and its runs spread 2-4x (3 workers: 19 s to 67 s).
  The medians (2.15x, 1.89x) are as much noise as signal; the best runs are 1.74x and 2.35x.
- Every run's final stage received the expected number of records (30 of 30 runs), so none of this
  throughput was bought with lost messages.

**What I tried to explain the `aggregate` result, and what each test said:**

| Hypothesis | Test | Result |
|---|---|---|
| Checkpoint uploads to S3 steal the single vCPU | same runs with checkpointing effectively off (`scaleout-even-nocheckpoints.json`) | no change: median 22.9 k / 46.1 k / 40.1 k rows/s at 1 / 2 / 3 workers, same spread, 41 % CPU at 3 workers |
| Skewed keys overload one subtask | records received by each subtask of the last stage (`scaleout-even-imbalance.json`) | even: busiest subtask 1.05x the mean at 2 workers, for both workloads (3 workers: the engine restarted before it ran) |
| Skewed Kafka partitions | the same workloads on `bench.skew` (keyed by station, heaviest partition 1.54x the mean) | no penalty at 3 workers: `dedup` 121 k rows/s there against 99 k on the even topic; `aggregate` as noisy as before |
| Kafka cannot deliver faster | `dedup` reads the same topic at 99-124 k rows/s | no, the source can |
| Readers drift apart in event time, so windows stay open and their state grows | Flink watermark alignment, max drift 1 h (`scaleout-even-alignment.json`, 2 workers) | worse: 17.8 k rows/s median, 24 % CPU; and one of five runs ended FINISHED with 139,559 of 1,749,902 records |

None explains it. I do not know why the window workload does not use its workers; the open
candidates are RocksDB state I/O in the window operator and CPU contention on the host.

**Key skew, from the numbers I have.** Keying the topic by station (the production key) puts 1.54x the
mean load on the heaviest of 12 partitions (`bench.skew`). With 12 partitions over 1-3 workers each
worker holds several partitions and the imbalance averages out; it would cap a 12-worker deployment at
about 12 / 1.54 = 7.8x, but that is arithmetic, not a measurement.

**Not shown.** Anything above 3 workers (the 12 GB VM cannot hold more next to the live stack; the
engine restarted three times trying). A sink that is not `blackhole`: the serving database was
already measured as the bottleneck (about 10 k rows/s into TimescaleDB, see Throughput above), so
adding Flink workers would not speed `gip-serve`. More Kafka brokers or partitions. Cloud workers:
all the "workers" here share one CPU package, one memory bus and one disk. A full-lake run: one
earlier run of the full 6.67 M-message topic at one worker took 575.7 s (11,580 rows/s, 98 % CPU)
with a different aggregation plan and a final-checkpoint wait, so it is not comparable with the table.

**A finding about the input.** `bench.even` holds 1,749,902 messages but the lake has 1,749,870 rows
in that window: 32 messages are stale copies of other rows (same `obs_id`), which the dedup workload
dropped identically at every worker count (30 of 30 runs received 1,749,870). Reading the same pinned
snapshot gave 1,749,870 rows in 18 later repeats and 1,749,902, 1,750,139 or 1,750,679 in five
earlier ones (around a Docker restart, while the maintenance service was catching up). I could not
reproduce it or find the cause; the table's whole-snapshot count was stable throughout. `replay` now
counts each month and stops if the rows it reads disagree (`--no-count-check` turns this off).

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

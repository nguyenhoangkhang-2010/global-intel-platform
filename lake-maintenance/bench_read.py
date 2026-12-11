#!/usr/bin/env python3
"""Does compaction make reads faster? Same query, same rows, before and after.

    entrypoint.sh bench [--snapshot-id N]

Iceberg time travel keeps the snapshot from before the oldest retained compaction readable, so the
identical full scan can be run against the fragmented layout and against the current one, in one
Spark session, twice each (the second run is warm).

Row counts normally match. A checksum can differ by a few rows on a live lake, because the streaming
job re-ingests records after the older snapshot was taken; `entrypoint.sh compare --snapshot-id N`
sorts such updates from damage. This command measures speed, `compare` proves correctness.
"""
from __future__ import annotations

import argparse
import sys
import time

sys.path.insert(0, "/app")
import maintain  # noqa: E402


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--snapshot-id", type=int, help="fragmented snapshot to compare with (default: just before the oldest retained compaction)")
    ap.add_argument("--before-month", default=maintain.now_utc().strftime("%Y-%m"),
                    help="only months before this are scanned: closed partitions, so both snapshots hold identical rows")
    args = ap.parse_args()
    s = maintain.Settings.from_env()
    meta = maintain.fetch_table_metadata(s)["metadata"]
    snaps = sorted(meta["snapshots"], key=lambda x: x["timestamp-ms"])
    old_id = args.snapshot_id
    if old_id is None:
        replaced = next((i for i, x in enumerate(snaps) if x["summary"].get("operation") == "replace" and i > 0), None)
        if replaced is None:
            print("no retained compaction snapshot to compare with; pass --snapshot-id", file=sys.stderr)
            return 1
        old_id = snaps[replaced - 1]["snapshot-id"]
    spark = maintain.start_spark(maintain.catalog_conf(s))
    cols = ", ".join(f"`{c}`" for c in maintain.FINGERPRINT_COLUMNS)
    query = (f"SELECT count(*) AS n, sum(CAST(xxhash64({cols}) AS DECIMAL(38,0))) AS checksum "
             f"FROM {s.ident} {{as_of}} WHERE event_month < '{args.before_month}'")
    results = {}
    for label, as_of in (("fragmented", f"VERSION AS OF {old_id}"), ("compacted", ""),
                         ("fragmented", f"VERSION AS OF {old_id}"), ("compacted", "")):
        started = time.time()
        row = spark.sql(query.format(as_of=as_of)).first()
        took = time.time() - started
        run = len([k for k in results if k[0] == label]) + 1
        results[(label, run)] = (took, row["n"], str(row["checksum"]))
        print(f"{label:<10} run {run}: {took:6.1f} s   rows={row['n']:,}   checksum={row['checksum']}", flush=True)
    fast = {k: v[0] for k, v in results.items()}
    for run in (1, 2):
        print(f"run {run}: compacted is {fast[('fragmented', run)] / max(fast[('compacted', run)], 0.1):.1f}x faster")
    print(f"snapshot compared against: {old_id} (use it with `compare --snapshot-id`)")
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())

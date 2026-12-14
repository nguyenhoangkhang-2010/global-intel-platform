#!/usr/bin/env python3
"""Scale-out benchmark: how does throughput change as Flink workers are added?

    python scripts/bench_scaleout.py --workers 1,2,3 --reps 3 --workloads aggregate,dedup

What it does, for each worker count N (ascending):
  1. starts N identical workers (1 slot, 1 vCPU, ~1.2 GB each) in the throw-away `bench` cluster
     (docker compose profile "bench", REST on :8082), never touching the live Flink cluster;
  2. runs each workload `--reps` times at parallelism N. A workload reads a FIXED, bounded Kafka topic
     (default `bench.even`, 12 partitions, the whole lake replayed into it by `lake-maintenance replay`)
     from the first message to the end offsets it had when the job started, then finishes;
  3. takes the job's time from RUNNING to FINISHED and divides the topic's message count by it.
It prints a table (median of the runs, speed-up against the smallest N, efficiency) and writes every
run, with Flink's own per-operator record counts and sampled container CPU, to a JSON file.

Create the topic first (about 4 minutes, once):
    docker compose run --rm --no-deps lake-maintenance replay --topic bench.even --key obs_id --partitions 12 --verify
  (keyed by obs_id so the 12 partitions hold equal shares; `--key station_id` gives the skewed topic
  bench.skew, which only a few busy stations dominate: see docs/results.md)

The numbers describe THIS machine with the live stack running beside the benchmark: see docs/results.md
for what they do and do not show.
"""
from __future__ import annotations

import argparse
import json
import statistics
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

REST = "http://localhost:8082"
WORKLOADS = {"aggregate": "scaleout_aggregate.sql", "dedup": "scaleout_dedup.sql",
             "aggregate_aligned": "scaleout_aggregate_aligned.sql"}
ROOT = Path(__file__).resolve().parent.parent


# ----------------------------------------------------------------------------- pure helpers
def parse_workers(text: str) -> list[int]:
    counts = sorted({int(p) for p in text.split(",") if p.strip()})
    if not counts or counts[0] < 1:
        raise ValueError("--workers needs positive integers, e.g. 1,2,3")
    return counts


def parse_workloads(text: str) -> list[str]:
    names = [p.strip() for p in text.split(",") if p.strip()]
    unknown = [n for n in names if n not in WORKLOADS]
    if unknown or not names:
        raise ValueError(f"unknown workload(s) {unknown}; choose from {sorted(WORKLOADS)}")
    return names


def sum_offsets(output: str) -> tuple[int, int]:
    """(partitions, total messages) from `kafka-get-offsets.sh` lines 'topic:partition:offset'."""
    rows = [line.strip().split(":") for line in output.splitlines() if line.count(":") == 2]
    return len(rows), sum(int(r[2]) for r in rows)


def job_seconds(job: dict) -> float:
    """Seconds from RUNNING to FINISHED, in the job's own timestamps."""
    if job.get("state") != "FINISHED":
        raise RuntimeError(f"job ended as {job.get('state')}, not FINISHED")
    stamps = job["timestamps"]
    return (stamps["FINISHED"] - stamps["RUNNING"]) / 1000.0


def vertex_records(job: dict) -> list[dict]:
    """Flink's own per-vertex record counts, in topological order."""
    out = []
    for v in job.get("vertices", []):
        m = v.get("metrics", {})
        out.append({"name": v["name"][:70], "parallelism": v.get("parallelism"),
                    "read": m.get("read-records", 0), "write": m.get("write-records", 0),
                    "seconds": round(max(v.get("duration", 0), 0) / 1000.0, 1)})
    return out


def checkpoint_summary(cp: dict) -> dict:
    """What checkpointing cost during a run, from /jobs/<id>/checkpoints."""
    counts = cp.get("counts", {})
    e2e = cp.get("summary", {}).get("end_to_end_duration", {})
    return {"completed": counts.get("completed", 0), "failed": counts.get("failed", 0),
            "avg_ms": e2e.get("avg"), "max_ms": e2e.get("max")}


def imbalance(counts: list[int]) -> float | None:
    """Busiest subtask's share relative to an even split (1.0 = perfectly even)."""
    total = sum(counts)
    return round(max(counts) / (total / len(counts)), 2) if counts and total else None


def parse_cpu(text: str) -> float:
    return float(text.strip().rstrip("%") or 0)


def summarize(runs: list[dict], rows: int) -> list[dict]:
    """One line per (workload, workers): median/min/max throughput, speed-up and efficiency against the
    smallest worker count of that workload."""
    out = []
    for workload in sorted({r["workload"] for r in runs}):
        mine = [r for r in runs if r["workload"] == workload]
        base_n = min(r["workers"] for r in mine)
        by_n = {n: [r for r in mine if r["workers"] == n] for n in sorted({r["workers"] for r in mine})}
        base = statistics.median(rows / r["seconds"] for r in by_n[base_n])
        base_best = max(rows / r["seconds"] for r in by_n[base_n])
        for n, rs in by_n.items():
            rates = [rows / r["seconds"] for r in rs]
            median = statistics.median(rates)
            speedup = median / base
            cpu = [c for r in rs for c in r.get("worker_cpu_samples", [])]
            out.append({"workload": workload, "workers": n, "runs": len(rs),
                        "median_rows_per_s": round(median), "min_rows_per_s": round(min(rates)),
                        "max_rows_per_s": round(max(rates)),
                        "median_seconds": round(statistics.median(r["seconds"] for r in rs), 1),
                        "speedup": round(speedup, 2), "efficiency": round(speedup * base_n / n, 2),
                        "best_speedup": round(max(rates) / base_best, 2),
                        "median_worker_cpu_percent": round(statistics.median(cpu)) if cpu else None})
    return out


def invariant_problems(runs: list[dict], rows: int, duplicates: int = 0) -> list[str]:
    """Correctness: in every run the final stage must have received exactly the expected number of
    messages (nothing lost or duplicated in the keyed shuffle), at every worker count: the topic's
    message count, or for the dedup workload that count minus the `duplicates` it is expected to drop.
    This does not check window contents, only that every message got there once."""
    problems = []
    for r in runs:
        want = rows - duplicates if r["workload"] == "dedup" else rows
        got = r["vertices"][-1]["read"]
        if got != want:
            problems.append(f"{r['workload']} N={r['workers']} run {r.get('rep', '?')}: the last stage received "
                            f"{got:,} records, expected {want:,}")
    return problems


def format_table(summary: list[dict], rows: int) -> str:
    head = f"{'workload':<10} {'workers':>7} {'runs':>4} {'rows/s (median)':>16} {'range':>19} {'seconds':>8} {'speed-up':>9} {'effic.':>7} {'best-of-n':>9} {'cpu/worker':>10}"
    lines = [f"messages per run: {rows:,}", head, "-" * len(head)]
    for s in summary:
        cpu = f"{s['median_worker_cpu_percent']}%" if s["median_worker_cpu_percent"] is not None else "-"
        lines.append(f"{s['workload']:<10} {s['workers']:>7} {s['runs']:>4} {s['median_rows_per_s']:>16,} "
                     f"{s['min_rows_per_s']:>8,}-{s['max_rows_per_s']:<9,} {s['median_seconds']:>8} "
                     f"{s['speedup']:>8}x {s['efficiency']:>7} {s['best_speedup']:>8}x {cpu:>10}")
    return "\n".join(lines)


def submit_command(workload: str) -> str:
    """The shell line run inside the bench JobManager: fill the template, submit, wait for the end."""
    return ("envsubst '${PARALLELISM} ${BENCH_TOPIC} ${CHECKPOINT_INTERVAL}' < /opt/flink/sql/bench/%s > /tmp/bench.sql && "
            "/opt/flink/bin/sql-client.sh -D rest.address=bench-jobmanager "
            "-D jobmanager.rpc.address=bench-jobmanager -f /tmp/bench.sql" % WORKLOADS[workload])


# ----------------------------------------------------------------------------- docker and REST
def run(args: list[str], timeout: float = 600, check: bool = True) -> str:
    p = subprocess.run(args, cwd=ROOT, capture_output=True, text=True, timeout=timeout, encoding="utf-8",
                       errors="replace")
    if check and p.returncode != 0:
        raise RuntimeError(f"{' '.join(args[:6])} ... exited {p.returncode}\n{(p.stdout + p.stderr)[-1500:]}")
    return p.stdout + p.stderr


def compose(*args: str, **kw) -> str:
    return run(["docker", "compose", *args], **kw)


def rest(path: str, timeout: float = 10) -> dict:
    with urllib.request.urlopen(REST + path, timeout=timeout) as r:
        return json.load(r)


def topic_rows(topic: str) -> tuple[int, int]:
    out = compose("exec", "-T", "kafka", "/opt/kafka/bin/kafka-get-offsets.sh", "--bootstrap-server",
                  "localhost:9092", "--topic", topic)
    return sum_offsets(out)


def start_workers(n: int, timeout: float = 240) -> None:
    compose("--profile", "bench", "up", "-d", "--no-deps", "--no-recreate", "--scale", f"bench-taskmanager={n}",
            "bench-jobmanager", "bench-taskmanager")
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            o = rest("/overview")
            if o["taskmanagers"] == n and o["slots-total"] == n and o["jobs-running"] == 0:
                return
        except (urllib.error.URLError, OSError, KeyError):
            pass
        time.sleep(2)
    raise RuntimeError(f"the bench cluster did not reach {n} registered worker(s) in {timeout:.0f} s")


def stop_cluster() -> None:
    compose("--profile", "bench", "rm", "-sf", "bench-taskmanager", "bench-jobmanager", check=False)


class Sampler(threading.Thread):
    """Samples `docker stats` while a job runs: CPU of every bench worker, of Kafka and of the live
    TaskManager (background load), so a plateau can be read as 'CPU-bound' or 'something else'."""

    def __init__(self, every: float = 4.0):
        super().__init__(daemon=True)
        self.every, self.stop_flag = every, threading.Event()
        self.workers: list[float] = []
        self.kafka: list[float] = []
        self.live_tm: list[float] = []
        self.worker_mem_mib: list[float] = []

    def run(self) -> None:
        while not self.stop_flag.is_set():
            try:
                out = run(["docker", "stats", "--no-stream", "--format", "{{.Name}}|{{.CPUPerc}}|{{.MemUsage}}"],
                          timeout=60)
                cpu = [parse_cpu(line.split("|")[1]) for line in out.splitlines() if "bench-taskmanager" in line]
                if cpu:
                    self.workers.append(round(sum(cpu) / len(cpu), 1))
                for line in out.splitlines():
                    name, pct, mem = (line.split("|") + ["", ""])[:3]
                    if name == "gip-kafka-1":
                        self.kafka.append(parse_cpu(pct))
                    elif name == "gip-flink-taskmanager-1":
                        self.live_tm.append(parse_cpu(pct))
                    elif "bench-taskmanager" in name and "MiB" in mem.split("/")[0]:
                        self.worker_mem_mib.append(float(mem.split("/")[0].replace("MiB", "").strip()))
            except Exception:  # sampling must never fail a benchmark
                pass
            self.stop_flag.wait(self.every)

    def finish(self) -> dict:
        self.stop_flag.set()
        self.join(timeout=70)
        return {"worker_cpu_samples": self.workers, "kafka_cpu_samples": self.kafka,
                "live_taskmanager_cpu_samples": self.live_tm,
                "worker_mem_mib_max": max(self.worker_mem_mib) if self.worker_mem_mib else None}


def run_job(workload: str, n: int, topic: str, rows: int, timeout: float, checkpoint_interval: str = "15 s") -> dict:
    submitted_ms = int(time.time() * 1000) - 5000
    sampler = Sampler()
    sampler.start()
    try:
        out = compose("exec", "-T", "-e", f"PARALLELISM={n}", "-e", f"BENCH_TOPIC={topic}",
                      "-e", f"CHECKPOINT_INTERVAL={checkpoint_interval}", "bench-jobmanager",
                      "bash", "-c", submit_command(workload), timeout=timeout)
    finally:
        samples = sampler.finish()
    name = f"bench-{workload}-p{n}"
    jobs = [j for j in rest("/jobs/overview")["jobs"] if j["name"] == name and j["start-time"] >= submitted_ms]
    if not jobs:
        raise RuntimeError(f"no job named {name} in the bench cluster after submitting:\n{out[-1200:]}")
    job = rest("/jobs/" + max(jobs, key=lambda j: j["start-time"])["jid"])
    seconds = job_seconds(job)
    try:
        checkpoints = checkpoint_summary(rest(f"/jobs/{job['jid']}/checkpoints"))
    except (urllib.error.URLError, OSError, ValueError):
        checkpoints = {}
    try:   # records received by each parallel subtask of the final stage: is the keyed shuffle even?
        last = rest(f"/jobs/{job['jid']}/vertices/{job['vertices'][-1]['id']}")
        per_subtask = [s.get("metrics", {}).get("read-records", 0) for s in last.get("subtasks", [])]
    except (urllib.error.URLError, OSError, ValueError, KeyError):
        per_subtask = []
    return {"workload": workload, "workers": n, "seconds": round(seconds, 2),
            "rows_per_s": round(rows / seconds), "job_id": job["jid"], "vertices": vertex_records(job),
            "checkpoints": checkpoints, "final_stage_subtask_records": per_subtask,
            "final_stage_imbalance": imbalance(per_subtask), **samples}


# ----------------------------------------------------------------------------- main
def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--workers", default="1,2,3", help="worker counts to test, comma-separated (default 1,2,3)")
    p.add_argument("--workloads", default="aggregate,dedup", help=f"any of {sorted(WORKLOADS)}")
    p.add_argument("--reps", type=int, default=5, help="runs per (workload, workers)")
    p.add_argument("--topic", default="bench.even")
    p.add_argument("--checkpoint-interval", default="15 s",
                   help="Flink checkpoint interval (default 15 s, as in production; '24 h' = effectively none, "
                        "to see what checkpointing costs)")
    p.add_argument("--duplicates", type=int, default=0,
                   help="messages in the topic the dedup workload is expected to drop (repeated obs_id)")
    p.add_argument("--timeout", type=float, default=1800, help="seconds allowed for one job")
    p.add_argument("--out", default=None, help="JSON result file (default docs/benchmarks/scaleout-<time>.json)")
    p.add_argument("--keep", action="store_true", help="leave the bench cluster running afterwards")
    p.add_argument("--dry-run", action="store_true", help="print the plan and check the topic; run nothing")
    args = p.parse_args(argv)
    counts, workloads = parse_workers(args.workers), parse_workloads(args.workloads)

    partitions, rows = topic_rows(args.topic)
    if rows == 0:
        sys.exit(f"topic {args.topic} is empty or missing; create it with `lake-maintenance replay --topic "
                 f"{args.topic} --key obs_id --partitions 12` (see the header of this script)")
    print(f"topic {args.topic}: {partitions} partitions, {rows:,} messages", flush=True)
    odd = [n for n in counts if partitions % n]
    if odd:
        print(f"note: {partitions} partitions do not divide evenly over {odd} workers; the busiest reader "
              "then holds more partitions and sets the pace", flush=True)
    plan = [(n, w, r) for n in counts for w in workloads for r in range(args.reps)]
    print(f"plan: {len(plan)} runs ({counts} workers x {workloads} x {args.reps})", flush=True)
    if args.dry_run:
        return 0

    started = datetime.now(timezone.utc)
    info = compose("version", "--short", check=False).strip()
    runs: list[dict] = []
    out = Path(args.out) if args.out else ROOT / "docs" / "benchmarks" / f"scaleout-{started:%Y%m%d-%H%M}.json"
    out.parent.mkdir(parents=True, exist_ok=True)

    def save(final: bool) -> None:
        """Written after every run: an engine restart in the middle of a long benchmark must not lose it."""
        summary = summarize(runs, rows) if runs else []
        out.write_text(json.dumps({
            "started_at": started.isoformat(timespec="seconds"), "complete": final, "topic": args.topic,
            "checkpoint_interval": args.checkpoint_interval,
            "partitions": partitions, "messages": rows, "docker_compose": info,
            "worker": {"slots": 1, "cpus": 1, "memory_limit": "1280m", "flink_process_memory": "1100m"},
            "summary": summary, "problems": invariant_problems(runs, rows, args.duplicates) if runs else [], "runs": runs},
            indent=1), encoding="utf-8")
    try:
        for n in counts:
            print(f"== {n} worker(s): starting", flush=True)
            start_workers(n)
            for workload in workloads:
                for rep in range(args.reps):
                    result = run_job(workload, n, args.topic, rows, args.timeout, args.checkpoint_interval)
                    result["rep"] = rep + 1
                    runs.append(result)
                    save(False)
                    print(f"   {workload:<9} N={n} run {rep + 1}/{args.reps}: {result['seconds']:>7.1f} s  "
                          f"{result['rows_per_s']:>9,} rows/s", flush=True)
    finally:
        if not args.keep:
            stop_cluster()

    summary = summarize(runs, rows)
    problems = invariant_problems(runs, rows, args.duplicates)
    print()
    print(format_table(summary, rows))
    for problem in problems:
        print("CHECK FAILED:", problem)
    save(True)
    print(f"\nwritten: {out}")
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())

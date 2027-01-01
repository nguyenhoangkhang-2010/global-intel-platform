#!/usr/bin/env python3
"""Cost of processing: CPU-seconds, bytes and cloud price per million observations.

Two measured windows, then arithmetic:

  idle  the live stack with nothing extra running for N seconds. Its CPU is the FIXED cost: what the
        stack burns whether or not data flows (JVMs, polling, hourly maintenance).
  bulk  the same stack while a known workload runs (a backfill of a window not yet in the store). Its
        CPU minus the idle rate over the same seconds is the MARGINAL cost of the observations it moved.

Per container the script reads the cgroup counters (CPU microseconds, memory, disk and network bytes)
before and after, and per run it reads three counts: messages on clean.observations (what the sinks
consume), new rows in TimescaleDB, and the bytes the three stores grew by. Prices are NOT in this file:
they are inputs in docs/cost/prices.json, with their source and date.

    python scripts/cost_model.py measure --label idle --seconds 600
    python scripts/cost_model.py measure --label bulk --command "docker compose exec -T ingest python -m gip_ingest backfill ..."
    python scripts/cost_model.py measure --label maintenance-bulk --command "...entrypoint.sh run"   # right after bulk
    python scripts/cost_model.py measure --label maintenance --command "docker compose exec -T lake-maintenance bash /app/entrypoint.sh run"
    python scripts/cost_model.py model

(Run a backfill with `exec` in the live ingest container, not `docker compose run`: a run container is
not in `docker compose ps`, so its CPU would not be counted.)

Standard library only; the arithmetic is in pure functions (tests in scripts/tests).
"""
from __future__ import annotations

import argparse
import json
import math
import shlex
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path

import bench_scaleout as bs

ROOT = bs.ROOT
COST_DIR = ROOT / "docs" / "cost"
PRICES = COST_DIR / "prices.json"
HOURS_PER_MONTH = 730
GB = 1024 ** 3

# Containers are grouped into the parts of a deployment that would be sized and priced separately.
COMPONENTS = {
    "ingest": ["ingest"],
    "kafka": ["kafka"],
    "flink": ["flink-jobmanager", "flink-taskmanager"],
    "serving-db": ["postgres"],
    "lake-storage": ["s3", "iceberg-rest"],
    "lake-maintenance": ["lake-maintenance"],
    "transform": ["dbt-refresh"],
    "observability": ["prometheus", "grafana", "kafka-ui", "alert-sink"],
}
LAKE_COMPONENTS = ("lake-maintenance", "lake-storage")

# What is bought: one fleet per line. The small supporting components share a host instead of each
# getting an instance of its own (a Grafana or a dbt loop does not justify a VM).
FLEETS = {
    "kafka": ["kafka"],
    "flink": ["flink"],
    "serving-db": ["serving-db"],
    "lake-storage": ["lake-storage"],
    "ops": ["ingest", "lake-maintenance", "transform", "observability"],
}

# Peak RAM where the idle reading is not it: the maintenance container is ~8 MB between runs, but a
# run is a Spark JVM (--driver-memory 2g inside the compose limit mem_limit: 3g).
MEM_OVERRIDE_GB = {"lake-maintenance": 3.0}

PROBE = (
    "echo cpu_usec=$(sed -n 's/^usage_usec //p' /sys/fs/cgroup/cpu.stat);"
    "echo mem=$(cat /sys/fs/cgroup/memory.current);"
    "sed 's/^/io /' /sys/fs/cgroup/io.stat 2>/dev/null;"
    "grep -E '^ *eth0:' /proc/net/dev | sed 's/^/net /'"
)


# ----------------------------------------------------------------------------- pure helpers
def parse_counters(text: str) -> dict:
    """cgroup + network counters from the probe's output. Disk and network are summed over devices."""
    c = {"cpu_s": 0.0, "mem": 0, "disk_read": 0, "disk_write": 0, "net_rx": 0, "net_tx": 0}
    for line in text.splitlines():
        line = line.strip()
        if line.startswith("cpu_usec="):
            c["cpu_s"] = int(line.split("=")[1] or 0) / 1e6
        elif line.startswith("mem="):
            c["mem"] = int(line.split("=")[1] or 0)
        elif line.startswith("io "):
            for part in line.split()[2:]:
                key, _, val = part.partition("=")
                if key == "rbytes":
                    c["disk_read"] += int(val)
                elif key == "wbytes":
                    c["disk_write"] += int(val)
        elif line.startswith("net "):
            fields = line.split(":", 1)[1].split()
            c["net_rx"] += int(fields[0])
            c["net_tx"] += int(fields[8])
    return c


def delta(before: dict, after: dict) -> dict:
    """What one container did between two reads. Memory is the later reading (a level, not a counter)."""
    out = {k: max(0, after[k] - before[k]) for k in ("disk_read", "disk_write", "net_rx", "net_tx")}
    out["cpu_s"] = max(0.0, after["cpu_s"] - before["cpu_s"])
    out["mem"] = max(before["mem"], after["mem"])
    return out


def per_million(value: float, observations: float) -> float | None:
    return None if observations <= 0 else value / (observations / 1e6)


def component_totals(containers: dict) -> dict:
    """Sum the per-container deltas into the components of COMPONENTS (missing containers count as 0)."""
    totals = {}
    for comp, members in COMPONENTS.items():
        t = {"cpu_s": 0.0, "mem": 0, "disk_read": 0, "disk_write": 0, "net_rx": 0, "net_tx": 0}
        for m in members:
            for k, v in (containers.get(m) or {}).items():
                t[k] += v
        totals[comp] = t
    return totals


def fixed_vcpu(idle: dict, maintenance: dict | None = None, interval_s: float = 3600) -> dict:
    """Standing CPU per component in vCPUs: CPU-seconds burnt per wall-clock second while idle.

    The hourly lake maintenance (Spark) rarely falls inside an idle window, so one measured run is added
    as its CPU-seconds spread over the interval between runs."""
    totals = component_totals(idle["containers"])
    out = {c: t["cpu_s"] / idle["seconds"] for c, t in totals.items()}
    if maintenance:
        for c, t in component_totals(maintenance["containers"]).items():
            out[c] += t["cpu_s"] / interval_s
    return out


def marginal_cpu(bulk: dict, idle: dict) -> dict:
    """CPU-seconds per million observations beyond the idle rate, per component. Never negative: a
    component whose bulk CPU is below its idle rate (noise) has no measurable marginal cost.
    The maintenance run is not subtracted: it is not part of the idle windows' rate."""
    rate = fixed_vcpu(idle)
    totals = component_totals(bulk["containers"])
    obs = bulk["observations"]
    return {c: per_million(max(0.0, t["cpu_s"] - rate[c] * bulk["seconds"]), obs) or 0.0
            for c, t in totals.items()}


def compaction_cpu(after_bulk: dict, quiet: dict, observations: float) -> dict:
    """CPU-seconds per million observations that folding the new data into the lake costs: the maintenance
    run after the bulk load minus a quiet run (which is the fixed hourly cost, counted elsewhere)."""
    a, q = component_totals(after_bulk["containers"]), component_totals(quiet["containers"])
    # Only the lake's own components: the other containers differ between the two runs by noise (a dbt
    # refresh landing in one of them), not because of the compaction.
    return {c: (per_million(max(0.0, a[c]["cpu_s"] - q[c]["cpu_s"]), observations) or 0.0)
            if c in LAKE_COMPONENTS else 0.0 for c in COMPONENTS}


def total_marginal(bulk: dict, idle: dict, after_bulk: dict | None = None, quiet: dict | None = None) -> dict:
    """Marginal CPU-seconds per million observations: the pipeline's, plus the lake compaction when both
    maintenance runs were recorded."""
    marg = marginal_cpu(bulk, idle)
    if after_bulk and quiet:
        for c, v in compaction_cpu(after_bulk, quiet, bulk["observations"]).items():
            marg[c] += v
    return marg


def bytes_per_million(bulk: dict, idle: dict) -> dict:
    """Network and disk bytes per million observations beyond the idle rate, per component."""
    rate = {c: {k: v / idle["seconds"] for k, v in t.items()} for c, t in
            component_totals(idle["containers"]).items()}
    out = {}
    for c, t in component_totals(bulk["containers"]).items():
        out[c] = {k: per_million(max(0.0, t[k] - rate[c][k] * bulk["seconds"]), bulk["observations"]) or 0.0
                  for k in ("net_rx", "net_tx", "disk_read", "disk_write")}
    return out


def storage_per_row(bulk: dict) -> dict:
    """Bytes each store grew by per NEW row (a re-delivered row adds nothing to the serving table)."""
    rows = bulk["new_rows"]
    return {k: (None if rows <= 0 else v / rows) for k, v in bulk["storage_growth"].items()}


def cheapest_fleet(vcpu: float, ram_gb: float, catalog: list[dict]) -> dict:
    """Cheapest number of identical instances of one type that covers vcpu and ram_gb (min 1)."""
    best = None
    for inst in catalog:
        n = max(1, math.ceil(vcpu / inst["vcpu"]), math.ceil(ram_gb / inst["ram_gb"]))
        cost = n * inst["usd_hour"]
        if best is None or cost < best["usd_hour"]:
            best = {"type": inst["name"], "count": n, "usd_hour": cost}
    return best


def monthly_cost(rate: float, fixed: dict, marg: dict, mem_gb: dict, prices: dict, util: float = 0.6,
                 storage_bytes_per_obs: dict | None = None, retention_months: float = 12) -> dict:
    """USD per month to run every fleet at `rate` observations/s sustained.

    A fleet's vCPUs = sum over its components of (fixed + marginal CPU-seconds per observation * rate),
    divided by the target utilisation; its RAM is the sum of the measured RAM. The cheapest whole
    instances that cover both are bought. Storage is the cumulative bytes kept for `retention_months`
    of that rate, priced at the steady-state average (half of the final size) over the period.
    """
    out = {}
    for fleet, members in FLEETS.items():
        vcpu = sum(fixed[c] + marg[c] / 1e6 * rate for c in members) / util
        fit = cheapest_fleet(vcpu, sum(mem_gb[c] for c in members), prices["instances"])
        out[fleet] = {"vcpu": vcpu, **fit, "usd_month": fit["usd_hour"] * HOURS_PER_MONTH}
    store = 0.0
    for kind, per_obs in (storage_bytes_per_obs or {}).items():
        gb_final = per_obs * rate * 3600 * 24 * 30 * retention_months / GB
        store += gb_final / 2 * prices["storage_usd_gb_month"][kind]
    out["_storage"] = {"usd_month": store}
    out["_total"] = {"usd_month": sum(v["usd_month"] for v in out.values())}
    return out


def usd_per_million(total_month: float, rate: float) -> float:
    return total_month / (rate * 3600 * HOURS_PER_MONTH / 1e6)


# ----------------------------------------------------------------------------- measurement
def service_containers() -> dict:
    """{compose service: container name} for the running stack."""
    out = bs.compose("ps", "--format", "{{.Service}} {{.Name}}", check=False)
    return dict(line.split(" ", 1) for line in out.splitlines() if " " in line)


def read_one(item: tuple[str, str]) -> tuple[str, dict | None]:
    service, name = item
    try:
        out = bs.run(["docker", "exec", name, "sh", "-c", PROBE], timeout=30, check=False)
        c = parse_counters(out)
        return service, c if c["cpu_s"] > 0 else None
    except Exception:
        return service, None


def read_containers() -> dict:
    with ThreadPoolExecutor(max_workers=8) as pool:
        return dict(pool.map(read_one, service_containers().items()))


def psql(sql: str) -> list[str]:
    out = bs.compose("exec", "-T", "postgres", "psql", "-U", "gip", "-d", "gip", "-At", "-F", "|", "-c", sql)
    return out.strip().split("|")


def dir_bytes(service: str, path: str) -> int:
    out = bs.compose("exec", "-T", service, "du", "-sb", path, check=False)
    try:
        return int(out.split()[0])
    except (IndexError, ValueError):
        return 0


def warehouse_bytes() -> int:
    """Bytes of the Iceberg table (data, deletes and metadata) in S3. Not the whole bucket: the Flink
    checkpoints live in it too and are not the lake."""
    out = bs.compose("run", "--rm", "--no-deps", "--entrypoint", "aws", "s3-init", "--endpoint-url",
                     "http://s3:8333", "s3", "ls", "s3://lakehouse/warehouse/gip/observations", "--recursive",
                     "--summarize", check=False)
    for line in out.splitlines():
        if line.strip().startswith("Total Size:"):
            return int(line.split(":")[1])
    return 0


def read_workload() -> dict:
    """The counts a window is divided by, and the sizes of the three stores."""
    _, messages = bs.topic_rows("clean.observations")
    rows, pg_bytes = psql("select count(*), hypertable_size('observations') from observations")
    return {"messages": messages, "rows": int(rows),
            "storage": {"serving_db": int(pg_bytes), "kafka": dir_bytes("kafka", "/var/lib/kafka/data"),
                        "lake": warehouse_bytes()}}


def settle(timeout: float = 600, quiet_rows: int = 300) -> None:
    """Wait until the sinks stop growing (three polls 5 s apart with at most `quiet_rows` new rows)."""
    last, calm = None, 0
    t0 = time.time()
    while time.time() - t0 < timeout and calm < 3:
        time.sleep(5)
        now = read_workload()["rows"]
        calm = calm + 1 if last is not None and now - last <= quiet_rows else 0
        last = now


def measure(label: str, seconds: float, command: str | None) -> dict:
    # Counts and sizes are read outside the window: listing S3 or counting rows costs CPU, and that is not
    # the workload's. Before: sizes, then counters. After: counters, then sizes.
    before_w = read_workload()
    before_c = read_containers()
    t0 = time.time()
    started = datetime.now(timezone.utc).isoformat(timespec="seconds")
    if command:
        print(f"running: {command}", flush=True)
        rc = subprocess.run(command, shell=True, cwd=ROOT).returncode
        if rc != 0:
            raise SystemExit(f"workload exited {rc}; nothing recorded")
        settle()
    else:
        print(f"idle for {seconds:.0f} s ...", flush=True)
        time.sleep(seconds)
    after_c = read_containers()
    elapsed = time.time() - t0
    after_w = read_workload()
    containers = {s: delta(before_c[s], after_c[s]) for s in after_c if before_c.get(s) and after_c.get(s)}
    missing = sorted(set(service_containers()) - set(containers))
    return {
        "label": label, "started_at": started, "seconds": round(elapsed, 1), "command": command,
        "observations": after_w["messages"] - before_w["messages"],
        "new_rows": after_w["rows"] - before_w["rows"],
        "storage_growth": {k: after_w["storage"][k] - before_w["storage"][k] for k in after_w["storage"]},
        "containers": containers, "unread_containers": missing,
    }


# ----------------------------------------------------------------------------- report
def fmt_bytes(n: float | None) -> str:
    if n is None:
        return "n/a"
    for unit in ("B", "KB", "MB", "GB"):
        if abs(n) < 1024 or unit == "GB":
            return f"{n:,.0f} {unit}" if unit == "B" else f"{n:,.1f} {unit}"
        n /= 1024
    return "n/a"


def report(idle: dict, bulk: dict, maintenance: dict | None = None, after_bulk: dict | None = None) -> str:
    fixed, bpm = fixed_vcpu(idle, maintenance), bytes_per_million(bulk, idle)
    marg = total_marginal(bulk, idle, after_bulk, maintenance)
    lines = [f"idle: {idle['seconds']:.0f} s, {idle['observations']:,} messages, {idle['new_rows']:,} new rows",
             f"bulk: {bulk['seconds']:.0f} s, {bulk['observations']:,} messages, {bulk['new_rows']:,} new rows "
             f"({bulk['observations'] / bulk['seconds']:,.0f} messages/s)", "",
             "| Component | Idle vCPU (fixed) | Marginal CPU-s per M obs | Net out per M obs | Disk write per M obs |",
             "|---|---|---|---|---|"]
    for c in COMPONENTS:
        lines.append(f"| {c} | {fixed[c]:.3f} | {marg[c]:.1f} | {fmt_bytes(bpm[c]['net_tx'])} "
                     f"| {fmt_bytes(bpm[c]['disk_write'])} |")
    lines += ["", "| Store | Bytes per new row |", "|---|---|"]
    for k, v in storage_per_row(bulk).items():
        lines.append(f"| {k} | {fmt_bytes(v)} |")
    return "\n".join(lines)


def memory_gb(idle: dict) -> dict:
    """RAM per component: the level read at the end of the idle window, except where that is not the
    peak (Spark exists only while a maintenance run does)."""
    mem = {c: max(0.25, t["mem"] / GB) for c, t in component_totals(idle["containers"]).items()}
    return {**mem, **MEM_OVERRIDE_GB}


def cost_report(idle: dict, bulk: dict, prices: dict, rates: list[float], util: float, retention: float,
                maintenance: dict | None = None, after_bulk: dict | None = None,
                breakdown_rate: float = 1000) -> str:
    fixed, marg = fixed_vcpu(idle, maintenance), total_marginal(bulk, idle, after_bulk, maintenance)
    mem_gb = memory_gb(idle)
    per_obs = {k: v for k, v in storage_per_row(bulk).items() if v}
    kinds = {"serving_db": "block", "kafka": "block", "lake": "object"}
    stored = {kinds[k]: v for k, v in per_obs.items() if k in kinds}
    lines = ["| Sustained rate | Monthly total | per million obs | Compute | Storage |", "|---|---|---|---|---|"]
    for r in rates:
        m = monthly_cost(r, fixed, marg, mem_gb, prices, util, stored, retention)
        compute = m["_total"]["usd_month"] - m["_storage"]["usd_month"]
        lines.append(f"| {r:,.0f} obs/s | ${m['_total']['usd_month']:,.0f} | "
                     f"${usd_per_million(m['_total']['usd_month'], r):,.4f} | ${compute:,.0f} | "
                     f"${m['_storage']['usd_month']:,.0f} |")
    lines += ["", f"Where it goes at {breakdown_rate:,.0f} obs/s:", "",
              "| Fleet | vCPU needed | Instances | USD/month |", "|---|---|---|---|"]
    m = monthly_cost(breakdown_rate, fixed, marg, mem_gb, prices, util, stored, retention)
    for fleet in FLEETS:
        f = m[fleet]
        lines.append(f"| {fleet} | {f['vcpu']:.2f} | {f['count']} x {f['type']} | ${f['usd_month']:,.0f} |")
    lines.append(f"| storage ({retention:g} months kept) | | | ${m['_storage']['usd_month']:,.0f} |")
    return "\n".join(lines)


def load(path: str) -> dict:
    return json.loads(Path(path).read_text(encoding="utf-8"))


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    m = sub.add_parser("measure", help="record one window to docs/cost/<label>.json")
    m.add_argument("--label", required=True)
    m.add_argument("--seconds", type=float, default=600, help="idle window length (ignored with --command)")
    m.add_argument("--command", help="workload to run inside the window, e.g. an ingest backfill")
    r = sub.add_parser("model", help="print the cost tables from two recorded windows")
    r.add_argument("--idle", default=str(COST_DIR / "idle.json"))
    r.add_argument("--bulk", default=str(COST_DIR / "bulk.json"))
    r.add_argument("--maintenance", default=str(COST_DIR / "maintenance.json"),
                   help="one recorded maintenance run, added to the fixed cost as once per hour")
    r.add_argument("--maintenance-bulk", default=str(COST_DIR / "maintenance-bulk.json"),
                   help="the maintenance run right after the bulk load (its CPU above a quiet run is the compaction cost)")
    r.add_argument("--prices", default=str(PRICES))
    r.add_argument("--rates", default="1,10,100,1000,10000", help="sustained observations/s to price")
    r.add_argument("--breakdown-rate", type=float, default=1000, help="rate for the per-fleet table")
    r.add_argument("--utilisation", type=float, default=0.6)
    r.add_argument("--retention-months", type=float, default=12)
    a = ap.parse_args(argv)
    if a.cmd == "measure":
        result = measure(a.label, a.seconds, a.command)
        COST_DIR.mkdir(parents=True, exist_ok=True)
        path = COST_DIR / f"{a.label}.json"
        path.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8", newline="\n")
        print(f"wrote {path.relative_to(ROOT)}: {result['observations']:,} messages, {result['new_rows']:,} new rows "
              f"in {result['seconds']:.0f} s; unread containers: {result['unread_containers'] or 'none'}")
        return 0
    idle, bulk = load(a.idle), load(a.bulk)
    maint = load(a.maintenance) if Path(a.maintenance).exists() else None
    after = load(a.maintenance_bulk) if Path(a.maintenance_bulk).exists() else None
    print(report(idle, bulk, maint, after))
    if Path(a.prices).exists():
        print()
        print(cost_report(idle, bulk, load(a.prices), [float(x) for x in a.rates.split(",")],
                          a.utilisation, a.retention_months, maint, after, a.breakdown_rate))
    return 0


if __name__ == "__main__":
    sys.exit(main())

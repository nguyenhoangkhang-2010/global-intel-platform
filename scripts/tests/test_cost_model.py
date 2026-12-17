"""Tests of the cost model's arithmetic (no Docker, no Kafka)."""
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import cost_model as c  # noqa: E402

PROBE_OUTPUT = """cpu_usec=2500000
mem=1073741824
io 254:0 rbytes=100 wbytes=200 rios=1 wios=2 dbytes=0 dios=0
io 254:16 rbytes=1 wbytes=2 rios=1 wios=2 dbytes=0 dios=0
net   eth0: 1000 10 0 0 0 0 0 0 5000 20 0 0 0 0 0 0
"""


def counters(cpu=0.0, mem=0, rx=0, tx=0, r=0, w=0):
    return {"cpu_s": cpu, "mem": mem, "net_rx": rx, "net_tx": tx, "disk_read": r, "disk_write": w}


def test_probe_output_is_parsed_and_devices_are_summed():
    p = c.parse_counters(PROBE_OUTPUT)
    assert p == {"cpu_s": 2.5, "mem": 1073741824, "disk_read": 101, "disk_write": 202,
                 "net_rx": 1000, "net_tx": 5000}


def test_probe_output_without_io_or_network_is_zero_not_an_error():
    p = c.parse_counters("cpu_usec=10\nmem=5\n")
    assert p["disk_read"] == p["net_tx"] == 0 and p["cpu_s"] == pytest.approx(1e-5)


def test_delta_is_the_difference_and_never_negative_after_a_counter_reset():
    d = c.delta(counters(cpu=1, mem=10, tx=100), counters(cpu=4, mem=7, tx=40))
    assert d["cpu_s"] == 3 and d["mem"] == 10 and d["net_tx"] == 0


def test_per_million_refuses_to_divide_by_nothing():
    assert c.per_million(10, 0) is None
    assert c.per_million(10, 2_000_000) == 5


def window(seconds, observations, cpu_by_service, new_rows=0):
    return {"seconds": seconds, "observations": observations, "new_rows": new_rows,
            "containers": {s: counters(cpu=v, mem=2 * c.GB) for s, v in cpu_by_service.items()},
            "storage_growth": {}}


def test_fixed_cost_is_idle_cpu_per_second_summed_over_a_component():
    idle = window(100, 0, {"flink-jobmanager": 10, "flink-taskmanager": 40, "kafka": 5})
    f = c.fixed_vcpu(idle)
    assert f["flink"] == pytest.approx(0.5) and f["kafka"] == pytest.approx(0.05)
    assert f["ingest"] == 0  # a container that was not running counts as nothing


def test_one_maintenance_run_is_spread_over_the_hour_and_added_to_its_components():
    idle = window(100, 0, {"kafka": 5})
    maint = window(120, 0, {"lake-maintenance": 360, "s3": 36})   # a two-minute Spark run
    f = c.fixed_vcpu(idle, maint)
    assert f["lake-maintenance"] == pytest.approx(0.1)            # 360 CPU-s once an hour
    assert f["lake-storage"] == pytest.approx(0.01)
    assert f["kafka"] == pytest.approx(0.05)                      # untouched
    assert c.fixed_vcpu(idle)["lake-maintenance"] == 0            # without a run: nothing


def test_compaction_cost_is_the_run_after_the_bulk_load_minus_a_quiet_run_per_million():
    quiet = window(100, 0, {"lake-maintenance": 100, "s3": 10, "postgres": 5})
    after = window(300, 0, {"lake-maintenance": 400, "s3": 70, "postgres": 25})
    assert c.compaction_cpu(after, quiet, 2_000_000)["lake-maintenance"] == pytest.approx(150)
    assert c.compaction_cpu(after, quiet, 2_000_000)["lake-storage"] == pytest.approx(30)
    assert c.compaction_cpu(after, quiet, 2_000_000)["serving-db"] == 0       # not the lake: noise, ignored
    bulk = window(60, 2_000_000, {"flink-taskmanager": 60})
    idle = window(100, 0, {})
    assert c.total_marginal(bulk, idle, after, quiet)["flink"] == pytest.approx(30)
    assert c.total_marginal(bulk, idle, after, quiet)["lake-maintenance"] == pytest.approx(150)
    assert c.total_marginal(bulk, idle)["lake-maintenance"] == 0          # without the runs: none


def test_spark_ram_is_the_peak_not_the_idle_reading():
    idle = window(100, 0, {"lake-maintenance": 1})
    idle["containers"]["lake-maintenance"]["mem"] = 8 * 1024 ** 2
    assert c.memory_gb(idle)["lake-maintenance"] == 3.0
    assert c.memory_gb(idle)["kafka"] == 0.25                     # floor for a stopped container


def test_marginal_cost_is_bulk_cpu_minus_idle_rate_per_million_observations():
    idle = window(100, 0, {"flink-taskmanager": 50})          # 0.5 vCPU standing
    bulk = window(60, 2_000_000, {"flink-taskmanager": 90})   # 30 s of that is standing: 60 left
    m = c.marginal_cpu(bulk, idle)
    assert m["flink"] == pytest.approx(30.0)                  # 60 CPU-s over 2 M observations
    assert m["kafka"] == 0


def test_marginal_cost_is_zero_not_negative_when_bulk_is_quieter_than_idle():
    idle = window(100, 0, {"kafka": 50})
    bulk = window(100, 1_000_000, {"kafka": 40})
    assert c.marginal_cpu(bulk, idle)["kafka"] == 0


def test_storage_per_row_uses_new_rows_only():
    bulk = {"new_rows": 1000, "storage_growth": {"serving_db": 500_000, "lake": 26_000}}
    assert c.storage_per_row(bulk) == {"serving_db": 500, "lake": 26}
    assert c.storage_per_row({"new_rows": 0, "storage_growth": {"lake": 5}}) == {"lake": None}


CATALOG = [{"name": "small", "vcpu": 2, "ram_gb": 4, "usd_hour": 0.05},
           {"name": "big", "vcpu": 8, "ram_gb": 32, "usd_hour": 0.30}]


def test_cheapest_fleet_buys_the_cheapest_cover_and_at_least_one_instance():
    assert c.cheapest_fleet(0.1, 0.5, CATALOG) == {"type": "small", "count": 1, "usd_hour": 0.05}
    f = c.cheapest_fleet(6, 3, CATALOG)       # 3 small = 0.15 beats 1 big = 0.30
    assert (f["type"], f["count"]) == ("small", 3)
    f = c.cheapest_fleet(2, 20, CATALOG)      # memory-bound: 5 small = 0.25 beats 1 big = 0.30
    assert (f["type"], f["count"]) == ("small", 5)


PRICES = {"instances": CATALOG, "storage_usd_gb_month": {"block": 0.10, "object": 0.02}}
FIXED = {k: 0.0 for k in c.COMPONENTS}
MARG = {k: 0.0 for k in c.COMPONENTS}
MEM = {k: 1.0 for k in c.COMPONENTS}


def test_idle_cost_is_one_instance_per_component_and_does_not_depend_on_rate():
    lo = c.monthly_cost(1, FIXED, MARG, MEM, PRICES)
    hi = c.monthly_cost(1000, FIXED, MARG, MEM, PRICES)
    assert lo["_total"]["usd_month"] == pytest.approx(len(c.FLEETS) * 0.05 * c.HOURS_PER_MONTH)
    assert lo["_total"] == hi["_total"]


def test_marginal_cpu_grows_the_fleet_with_the_rate():
    marg = dict(MARG, flink=100.0)   # 100 CPU-s per million observations
    # 1000 obs/s = 1e-4 CPU-s per obs * 1000 = 0.1 vCPU /0.6 util: still one small instance
    assert c.monthly_cost(1000, FIXED, marg, MEM, PRICES)["flink"]["count"] == 1
    # 100,000 obs/s = 10 vCPU / 0.6 = 16.7 vCPU: 9 small instances (0.45) beat 3 big (0.90)
    m = c.monthly_cost(100_000, FIXED, marg, MEM, PRICES)["flink"]
    assert (m["type"], m["count"]) == ("small", 9)


def test_storage_is_priced_at_half_the_final_size_over_the_retention():
    # 100 bytes/obs at 1000 obs/s for 12 months, block storage at $0.10/GB-month
    s = c.monthly_cost(1000, FIXED, MARG, MEM, PRICES, storage_bytes_per_obs={"block": 100})["_storage"]
    final_gb = 100 * 1000 * 3600 * 24 * 30 * 12 / c.GB
    assert s["usd_month"] == pytest.approx(final_gb / 2 * 0.10)


def test_price_per_million_is_the_monthly_total_over_the_monthly_volume():
    # 1 obs/s for a 730 h month is 2.628 M observations
    assert c.usd_per_million(2.628, 1) == pytest.approx(1.0)


def test_small_components_share_one_host_and_their_ram_adds_up():
    assert {m for ms in c.FLEETS.values() for m in ms} == set(c.COMPONENTS)   # every component is bought once
    mem = dict(MEM, **{k: 3.0 for k in c.FLEETS["ops"]})                      # 4 x 3 GB = 12 GB together
    ops = c.monthly_cost(1, FIXED, MARG, mem, PRICES)["ops"]
    assert (ops["type"], ops["count"]) == ("small", 3)                        # 3 x 4 GB = 0.15 beats 1 big = 0.30

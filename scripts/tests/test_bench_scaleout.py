"""Tests of the scale-out benchmark's arithmetic and checks (no Docker, no Kafka)."""
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import bench_scaleout as b  # noqa: E402


def test_workers_and_workloads_are_parsed_and_validated():
    assert b.parse_workers("3,1, 2,2") == [1, 2, 3]
    for bad in ("", "0", "-1,2"):
        with pytest.raises(ValueError):
            b.parse_workers(bad)
    assert b.parse_workloads("aggregate, dedup") == ["aggregate", "dedup"]
    with pytest.raises(ValueError):
        b.parse_workloads("aggregate,nope")


def test_offsets_are_summed_per_topic():
    out = "bench.obs:0:100\nbench.obs:1:250\nbench.obs:2:0\nwarning: something\n"
    assert b.sum_offsets(out) == (3, 350)
    assert b.sum_offsets("") == (0, 0)


def job(state="FINISHED", running=1_000, finished=21_000):
    return {"state": state, "timestamps": {"RUNNING": running, "FINISHED": finished}}


def test_job_seconds_counts_running_to_finished_only():
    assert b.job_seconds(job()) == 20.0
    with pytest.raises(RuntimeError, match="FAILED"):
        b.job_seconds(job(state="FAILED"))


def test_vertex_records_keep_flinks_own_counts():
    v = b.vertex_records({"vertices": [
        {"name": "Source: bench_src -> Calc", "parallelism": 3, "duration": 12500,
         "metrics": {"read-records": 0, "write-records": 90}},
        {"name": "Sink", "parallelism": 3, "duration": -1, "metrics": {"read-records": 90}}]})
    assert v == [{"name": "Source: bench_src -> Calc", "parallelism": 3, "read": 0, "write": 90, "seconds": 12.5},
                 {"name": "Sink", "parallelism": 3, "read": 90, "write": 0, "seconds": 0.0}]


def run(workload, workers, seconds, cpu=(), last=100):
    return {"workload": workload, "workers": workers, "seconds": seconds, "worker_cpu_samples": list(cpu),
            "vertices": [{"name": "x", "read": 0, "write": 1}, {"name": "sink", "read": last, "write": 0}]}


def test_summary_computes_median_speedup_and_efficiency():
    runs = [run("aggregate", 1, 100), run("aggregate", 1, 120), run("aggregate", 1, 110),
            run("aggregate", 2, 60, cpu=[95, 99]), run("aggregate", 2, 50), run("aggregate", 2, 55),
            run("aggregate", 4, 40)]
    s = {(x["workload"], x["workers"]): x for x in b.summarize(runs, rows=1000)}
    one, two, four = s[("aggregate", 1)], s[("aggregate", 2)], s[("aggregate", 4)]
    assert one["median_rows_per_s"] == round(1000 / 110) and one["speedup"] == 1.0 and one["efficiency"] == 1.0
    assert two["median_rows_per_s"] == 18 and two["runs"] == 3          # median of 1000/50, /55, /60
    assert two["speedup"] == round((1000 / 55) / (1000 / 110), 2) == 2.0 and two["efficiency"] == 1.0
    assert four["speedup"] == round((1000 / 40) / (1000 / 110), 2) and four["efficiency"] == round(four["speedup"] / 4, 2)
    assert two["median_worker_cpu_percent"] == 97 and one["median_worker_cpu_percent"] is None
    assert one["min_rows_per_s"] <= one["median_rows_per_s"] <= one["max_rows_per_s"]


def test_efficiency_is_relative_to_the_smallest_worker_count_tested():
    s = b.summarize([run("w", 2, 100), run("w", 4, 50)], rows=1000)
    four = next(x for x in s if x["workers"] == 4)
    assert four["speedup"] == 2.0 and four["efficiency"] == 1.0          # 2 -> 4 workers doubled the rate


def test_workloads_are_summarized_separately():
    s = b.summarize([run("a", 1, 10), run("b", 1, 40), run("a", 2, 5)], rows=100)
    assert {x["workload"] for x in s} == {"a", "b"}
    assert next(x for x in s if x["workload"] == "b")["speedup"] == 1.0


def test_invariants_flag_a_run_whose_last_stage_missed_or_doubled_records():
    assert b.invariant_problems([run("a", 1, 10, last=100), run("a", 2, 6, last=100)], rows=100) == []
    problems = b.invariant_problems([run("a", 1, 10, last=100), run("a", 2, 6, last=99),
                                     run("b", 3, 6, last=101)], rows=100)
    assert len(problems) == 2 and "99" in problems[0] and "101" in problems[1]


def test_the_dedup_workload_is_expected_to_drop_the_declared_duplicates_only():
    runs = [run("dedup", 1, 10, last=97), run("dedup", 2, 6, last=97), run("aggregate", 1, 10, last=100)]
    assert b.invariant_problems(runs, rows=100, duplicates=3) == []
    assert len(b.invariant_problems(runs, rows=100, duplicates=0)) == 2      # undeclared drops are flagged


def test_table_is_readable_and_names_the_message_count():
    text = b.format_table(b.summarize([run("aggregate", 1, 10), run("aggregate", 2, 6, cpu=[88])], rows=6666168),
                          6666168)
    assert "6,666,168" in text and "aggregate" in text and "88%" in text and "speed-up" in text and "best-of-n" in text


def test_the_submit_line_fills_the_template_and_targets_the_bench_cluster():
    line = b.submit_command("dedup")
    assert "/opt/flink/sql/bench/scaleout_dedup.sql" in line
    assert "-D rest.address=bench-jobmanager" in line                  # never the live JobManager
    assert "${PARALLELISM} ${BENCH_TOPIC} ${CHECKPOINT_INTERVAL}" in line


def test_cpu_percent_parsing():
    assert b.parse_cpu("97.31%") == 97.31 and b.parse_cpu("0.00%") == 0.0 and b.parse_cpu("") == 0.0


def test_checkpoint_summary_reads_flinks_counts_and_durations():
    cp = {"counts": {"completed": 7, "failed": 1}, "summary": {"end_to_end_duration": {"avg": 410, "max": 1900}}}
    assert b.checkpoint_summary(cp) == {"completed": 7, "failed": 1, "avg_ms": 410, "max_ms": 1900}
    assert b.checkpoint_summary({}) == {"completed": 0, "failed": 0, "avg_ms": None, "max_ms": None}


def test_imbalance_is_the_busiest_subtask_against_an_even_split():
    assert b.imbalance([100, 100, 100]) == 1.0
    assert b.imbalance([200, 50, 50]) == 2.0            # one subtask got twice its fair share
    assert b.imbalance([]) is None and b.imbalance([0, 0]) is None

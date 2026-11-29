from gip_ingest.scheduler import Scheduler


def test_everything_is_due_at_start():
    s = Scheduler({"a": 60, "b": 300})
    assert sorted(s.due(0.0, set())) == ["a", "b"]


def test_a_started_source_waits_for_its_interval():
    s = Scheduler({"a": 60})
    s.started("a", 100.0)
    assert s.due(159.0, set()) == []
    assert s.due(160.0, set()) == ["a"]


def test_a_source_still_running_is_never_started_twice():
    s = Scheduler({"slow": 60})
    s.started("slow", 0.0)
    assert s.due(500.0, running={"slow"}) == []  # long overdue but still busy
    assert s.due(500.0, running=set()) == ["slow"]


def test_cadence_is_measured_from_the_start_of_a_poll():
    s = Scheduler({"a": 900})
    s.started("a", 1000.0)  # the poll then takes 200 s; the next one is still due at 1900, not 2100
    assert s.due(1900.0, set()) == ["a"]


def test_failure_retries_sooner_but_never_later_than_the_interval():
    s = Scheduler({"slow_source": 1800, "fast_source": 30}, retry_s=60.0)
    s.failed("slow_source", 0.0)
    s.failed("fast_source", 0.0)
    assert s.due(59.0, set()) == ["fast_source"]  # 30 s interval is shorter than the 60 s retry
    assert sorted(s.due(60.0, set())) == ["fast_source", "slow_source"]

"""Tests of running a command in a compose service, with a fake Docker client."""
import pytest

import gip_exec as e


class FakeContainers:
    def __init__(self, found):
        self.found, self.filters = found, None

    def list(self, filters=None):
        self.filters = filters
        return self.found


class FakeApi:
    def __init__(self, chunks, code):
        self.chunks, self.code, self.created = chunks, code, None

    def exec_create(self, container_id, cmd, **kw):
        self.created = (container_id, cmd, kw)
        return {"Id": "exec1"}

    def exec_start(self, exec_id, stream=False):
        assert exec_id == "exec1" and stream
        yield from self.chunks

    def exec_inspect(self, exec_id):
        return {"ExitCode": self.code}


class FakeClient:
    def __init__(self, chunks=(), code=0, found=True):
        self.containers = FakeContainers([type("C", (), {"id": "abc123"})()] if found else [])
        self.api = FakeApi(list(chunks), code)


def test_the_command_runs_under_timeout_in_the_right_container():
    c = FakeClient([b"hello\n"])
    e.run_in_service("dbt-refresh", ["dbt", "run"], timeout_s=200, client=c, emit=lambda _l: None)
    assert c.containers.filters == {"label": ["com.docker.compose.project=gip",
                                              "com.docker.compose.service=dbt-refresh"], "status": "running"}
    cid, cmd, _ = c.api.created
    assert cid == "abc123" and cmd == ["timeout", "-k", "30", "200", "dbt", "run"]


def test_output_is_reassembled_into_lines_however_the_chunks_fall():
    c, seen = FakeClient([b"first li", b"ne\nsecond\r\nthi", b"rd (no newline at the end)"]), []
    out = e.run_in_service("s", ["x"], 10, client=c, emit=seen.append)
    assert out == ["first line", "second", "third (no newline at the end)"] == seen


def test_a_non_zero_exit_raises_with_the_tail_of_the_output():
    c = FakeClient([("line %d\n" % i).encode() for i in range(40)], code=3)
    with pytest.raises(e.ExecError) as err:
        e.run_in_service("lake-maintenance", ["bash", "run"], 10, client=c, emit=lambda _l: None)
    text = str(err.value)
    assert "exited 3" in text and "lake-maintenance" in text and "line 39" in text and "line 0\n" not in text


def test_exit_124_is_reported_as_a_timeout():
    c = FakeClient([b"working\n"], code=124)
    with pytest.raises(e.ExecError, match="timed out after 90 s"):
        e.run_in_service("ingest", ["python"], 90, client=c, emit=lambda _l: None)


def test_a_service_that_is_not_running_is_an_error_naming_it():
    with pytest.raises(e.ExecError, match="no running container for service 'kafka'"):
        e.run_in_service("kafka", ["true"], 5, client=FakeClient(found=False))


def test_commands_that_share_a_lock_name_queue_on_a_file_lock_inside_the_timeout():
    assert e.inner_command(["a", "b"], 60, lock="spark") == ["timeout", "-k", "30", "60", "flock",
                                                             "/tmp/spark.lock", "a", "b"]
    c = FakeClient([b"ok\n"])
    e.run_in_service("lake-maintenance", ["count"], 900, client=c, emit=lambda _l: None, lock="spark")
    assert c.api.created[1][4:6] == ["flock", "/tmp/spark.lock"]


def test_the_timeout_is_whole_seconds():
    assert e.inner_command(["a"], 12.9) == ["timeout", "-k", "30", "12", "a"]

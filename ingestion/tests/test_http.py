"""The HTTP client's retry and status handling, against httpx's mock transport. No network."""
import httpx
import pytest

from gip_ingest.common import Http


def make_http(handler, monkeypatch):
    http = Http()
    http._c = httpx.Client(transport=httpx.MockTransport(handler))
    monkeypatch.setattr("gip_ingest.common.time.sleep", lambda seconds: None)  # no real backoff in tests
    return http


def test_json_response_is_parsed(monkeypatch):
    http = make_http(lambda request: httpx.Response(200, json={"a": 1}), monkeypatch)
    assert http.get_json("https://example.test/x") == {"a": 1}


def test_204_no_content_returns_none_without_retrying(monkeypatch):
    calls = []

    def handler(request):
        calls.append(1)
        return httpx.Response(204)

    http = make_http(handler, monkeypatch)
    assert http.get_json("https://example.test/x") is None
    assert len(calls) == 1


def test_server_errors_are_retried_until_one_succeeds(monkeypatch):
    responses = iter([httpx.Response(500), httpx.Response(503), httpx.Response(200, json={"ok": True})])
    http = make_http(lambda request: next(responses), monkeypatch)
    assert http.get_json("https://example.test/x") == {"ok": True}


def test_gives_up_after_the_requested_number_of_retries(monkeypatch):
    calls = []

    def handler(request):
        calls.append(1)
        return httpx.Response(400)

    http = make_http(handler, monkeypatch)
    with pytest.raises(httpx.HTTPStatusError):
        http.get_json("https://example.test/x", retries=2)
    assert len(calls) == 2


def test_a_malformed_body_is_retried_like_any_other_failure(monkeypatch):
    responses = iter([httpx.Response(200, text="<html>oops</html>"), httpx.Response(200, json={"ok": 1})])
    http = make_http(lambda request: next(responses), monkeypatch)
    assert http.get_json("https://example.test/x") == {"ok": 1}


def test_a_per_call_timeout_reaches_the_request(monkeypatch):
    seen = {}

    def handler(request):
        seen["timeout"] = request.extensions.get("timeout")
        return httpx.Response(200, json={})

    http = make_http(handler, monkeypatch)
    http.get_json("https://example.test/x", timeout=7.0)
    assert seen["timeout"]["read"] == 7.0

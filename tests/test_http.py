"""Retry rules: retry what waiting can fix, fail fast on everything else."""

import httpx
import pytest

from ingestion.http import MAX_ATTEMPTS, get_json

URL = "https://example.test/data"


def counting_handler(responses):
    """Return the given responses in order and count the calls."""
    calls = {"n": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        calls["n"] += 1
        item = responses[min(calls["n"], len(responses)) - 1]
        if isinstance(item, Exception):
            raise item
        return item

    return handler, calls


def test_retries_a_server_error_then_succeeds(make_client):
    handler, calls = counting_handler([httpx.Response(503), httpx.Response(200, json={"ok": True})])

    assert get_json(make_client(handler), URL) == {"ok": True}
    assert calls["n"] == 2


def test_retries_a_timeout_then_succeeds(make_client):
    handler, calls = counting_handler(
        [httpx.ConnectTimeout("slow"), httpx.Response(200, json={"ok": True})]
    )

    assert get_json(make_client(handler), URL) == {"ok": True}
    assert calls["n"] == 2


def test_retries_when_rate_limited(make_client):
    handler, calls = counting_handler([httpx.Response(429), httpx.Response(200, json={"ok": True})])

    assert get_json(make_client(handler), URL) == {"ok": True}
    assert calls["n"] == 2


def test_gives_up_after_max_attempts(make_client):
    handler, calls = counting_handler([httpx.Response(500)])

    with pytest.raises(httpx.HTTPStatusError):
        get_json(make_client(handler), URL)
    assert calls["n"] == MAX_ATTEMPTS


def test_does_not_retry_a_bad_request(make_client):
    handler, calls = counting_handler([httpx.Response(400, json={"error": True})])

    with pytest.raises(httpx.HTTPStatusError):
        get_json(make_client(handler), URL)
    assert calls["n"] == 1

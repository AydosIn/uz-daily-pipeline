"""Telegram alerts: what is sent, when it is quiet, and that the token never leaks."""

import json

import dagster as dg
import httpx

from orchestration.alerts import (
    AlertSettings,
    CheckFailure,
    format_check_failures,
    format_run_failure,
    send_telegram,
)

SETTINGS = AlertSettings(bot_token="123:SECRET-TOKEN", chat_id="42")
RUN = dg.DagsterRun(job_name="cbu_daily_job", run_id="abc123", tags={"dagster/partition": "2026-12-03"})


def capture(make_client, status=200):
    sent = []

    def handler(request: httpx.Request) -> httpx.Response:
        sent.append(request)
        return httpx.Response(status, json={"ok": status == 200, "description": "chat not found"})

    return make_client(handler), sent


def test_sends_to_the_bot_api(make_client):
    client, sent = capture(make_client)

    assert send_telegram("hello", settings=SETTINGS, client=client)

    assert str(sent[0].url) == "https://api.telegram.org/bot123:SECRET-TOKEN/sendMessage"
    body = json.loads(sent[0].content)
    assert body["chat_id"] == "42"
    assert body["text"] == "hello"
    assert body["disable_notification"] is False


def test_quiet_messages_arrive_without_sound(make_client):
    client, sent = capture(make_client)

    send_telegram("fyi", quiet=True, settings=SETTINGS, client=client)

    assert json.loads(sent[0].content)["disable_notification"] is True


def test_without_settings_it_only_logs(make_client):
    client, sent = capture(make_client)
    logged = []

    ok = send_telegram("hello", settings=AlertSettings(bot_token=None, chat_id=None), client=client, log=logged.append)

    assert not ok
    assert sent == []
    assert "hello" in logged[0]


def test_errors_never_log_the_token(make_client):
    logged = []

    def broken(request):
        raise httpx.ConnectError("cannot reach https://api.telegram.org/bot123:SECRET-TOKEN/sendMessage")

    ok = send_telegram("hello", settings=SETTINGS, client=make_client(broken), log=logged.append)
    send_telegram("hello", settings=SETTINGS, client=capture(make_client, status=400)[0], log=logged.append)

    assert not ok
    assert len(logged) == 2
    assert all("SECRET-TOKEN" not in line for line in logged)


def test_failure_message_names_job_partition_error_and_link():
    text = format_run_failure(RUN, "httpx.ConnectTimeout:\n  timed out" + " x" * 500, [])

    assert "FAILED" in text
    assert "cbu_daily_job" in text
    assert "2026-12-03" in text
    assert "error: httpx.ConnectTimeout: timed out x" in text  # one line
    assert len(text.splitlines()[3]) <= len("error: ") + 300  # and short
    assert text.endswith("/runs/abc123")


def test_only_warnings_are_quiet():
    warn = CheckFailure("raw/cbu_rates", "fresh", "WARN", "1 day(s) behind")
    error = CheckFailure("marts/fct_weather_daily", "no_missing_days", "ERROR", "3 failing row(s)")

    text, quiet = format_check_failures(RUN, [warn])
    assert quiet
    assert "[WARN] raw/cbu_rates · fresh: 1 day(s) behind" in text

    _, quiet = format_check_failures(RUN, [warn, error])
    assert not quiet

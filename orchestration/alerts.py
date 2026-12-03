"""Telegram alerts.

Two sensors watch every run in this code location:
  - telegram_on_run_failure: a run failed (API down, dbt test with severity error, ...)
  - telegram_on_failed_checks: a run succeeded but some checks failed
    (freshness, dbt tests with severity warn). All-WARN messages arrive silently.

Without TELEGRAM_BOT_TOKEN and TELEGRAM_CHAT_ID the message is written to the
Dagster log instead, so the pipeline works without Telegram.
"""

import logging
import os
from collections.abc import Callable
from dataclasses import dataclass

import dagster as dg
import httpx
from dagster._core.events import DagsterEventType
from pydantic_settings import BaseSettings, SettingsConfigDict

from ingestion.settings import ROOT

# The bot token is part of Telegram's URL. httpx logs every request URL at INFO level,
# so keep its logger quiet: the token must never end up in a log.
logging.getLogger("httpx").setLevel(logging.WARNING)

TELEGRAM_MAX_CHARS = 4000  # Telegram's limit is 4096


class AlertSettings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="TELEGRAM_", env_file=ROOT / ".env", extra="ignore")

    bot_token: str | None = None
    chat_id: str | None = None


def dagster_url() -> str:
    return os.environ.get("DAGSTER_PUBLIC_URL", "http://localhost:3001")


def send_telegram(
    text: str,
    *,
    quiet: bool = False,
    settings: AlertSettings | None = None,
    client: httpx.Client | None = None,
    log: Callable[[str], None] = print,
) -> bool:
    """Send a message. Returns True if Telegram accepted it. Never raises: an alert
    that crashes would hide the problem it was reporting."""
    settings = settings or AlertSettings()
    if not (settings.bot_token and settings.chat_id):
        log(f"Telegram not configured (TELEGRAM_BOT_TOKEN, TELEGRAM_CHAT_ID). Alert:\n{text}")
        return False

    url = f"https://api.telegram.org/bot{settings.bot_token}/sendMessage"
    body = {
        "chat_id": settings.chat_id,
        "text": text[:TELEGRAM_MAX_CHARS],
        "disable_notification": quiet,  # quiet = arrives without sound
        "link_preview_options": {"is_disabled": True},
    }
    own_client = client is None
    client = client or httpx.Client(timeout=10)
    try:
        response = client.post(url, json=body)
    except httpx.HTTPError as exc:
        # Only the error type: the exception text contains the URL, and the URL contains the token.
        log(f"Telegram send failed: {type(exc).__name__}")
        return False
    finally:
        if own_client:
            client.close()
    if response.status_code != 200:
        # Telegram's error body (e.g. "chat not found") never contains the token.
        log(f"Telegram send failed: HTTP {response.status_code} {response.text[:200]}")
        return False
    return True


@dataclass(frozen=True)
class CheckFailure:
    asset: str
    check: str
    severity: str  # "WARN" or "ERROR"
    detail: str


def failed_checks(instance: dg.DagsterInstance, run_id: str) -> list[CheckFailure]:
    """Every check that failed in one run, read from the run's event log."""
    failures = []
    for record in instance.all_logs(run_id, of_type=DagsterEventType.ASSET_CHECK_EVALUATION):
        evaluation = record.get_dagster_event().event_specific_data
        if evaluation.passed:
            continue
        detail = evaluation.description or ""
        failed_rows = evaluation.metadata.get("dagster_dbt/failed_row_count")
        if failed_rows is not None:  # dbt tests report how many rows broke the rule
            detail = f"{failed_rows.value} failing row(s)"
        failures.append(
            CheckFailure(
                asset=evaluation.asset_key.to_user_string(),
                check=evaluation.check_name,
                severity=evaluation.severity.value,
                detail=detail,
            )
        )
    return failures


def _partition(run: dg.DagsterRun) -> str:
    tags = run.tags
    if "dagster/partition" in tags:
        return tags["dagster/partition"]
    start, end = tags.get("dagster/asset_partition_range_start"), tags.get("dagster/asset_partition_range_end")
    return f"{start}..{end}" if start else "-"


def _check_lines(failures: list[CheckFailure]) -> list[str]:
    return [f"- [{f.severity}] {f.asset} · {f.check}: {f.detail}".rstrip(": ") for f in failures]


def format_run_failure(run: dg.DagsterRun, error: str, failures: list[CheckFailure]) -> str:
    lines = [
        "🔴 uz-daily-pipeline: run FAILED",
        f"job: {run.job_name}",
        f"partition: {_partition(run)}",
        f"error: {' '.join(error.split())[:300] or 'unknown'}",  # one line, at most 300 chars
    ]
    if failures:
        lines += ["failed checks:", *_check_lines(failures)]
    lines.append(f"{dagster_url()}/runs/{run.run_id}")
    return "\n".join(lines)


def format_check_failures(run: dg.DagsterRun, failures: list[CheckFailure]) -> tuple[str, bool]:
    """Returns (text, quiet). Quiet when every failure is only a warning."""
    quiet = all(f.severity == "WARN" for f in failures)
    icon = "🟡" if quiet else "🔴"
    lines = [
        f"{icon} uz-daily-pipeline: {len(failures)} check(s) failed",
        f"job: {run.job_name}  partition: {_partition(run)}",
        *_check_lines(failures),
        f"{dagster_url()}/runs/{run.run_id}",
    ]
    return "\n".join(lines), quiet


@dg.run_failure_sensor(name="telegram_on_run_failure", default_status=dg.DefaultSensorStatus.RUNNING)
def telegram_on_run_failure(context: dg.RunFailureSensorContext) -> None:
    run = context.dagster_run
    # The step error says what broke; the run error only says "a step failed".
    step_failures = context.get_step_failure_events()
    error = context.failure_event.message or ""
    if step_failures and step_failures[0].step_failure_data.error:
        error = step_failures[0].step_failure_data.error.message
    text = format_run_failure(run, error, failed_checks(context.instance, run.run_id))
    send_telegram(text, log=context.log.info)


@dg.run_status_sensor(
    run_status=dg.DagsterRunStatus.SUCCESS,
    name="telegram_on_failed_checks",
    default_status=dg.DefaultSensorStatus.RUNNING,
)
def telegram_on_failed_checks(context: dg.RunStatusSensorContext) -> None:
    failures = failed_checks(context.instance, context.dagster_run.run_id)
    if failures:
        text, quiet = format_check_failures(context.dagster_run, failures)
        send_telegram(text, quiet=quiet, log=context.log.info)

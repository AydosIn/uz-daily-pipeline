"""Freshness checks: is the newest data as new as it should be?

These run on a clock (11:00 Tashkent, one hour after the loads), not after the
loads. If a load never happens, nothing "after the load" would ever run, so
freshness must be checked by something that does not depend on the load.

Each check is a plain function (easy to test) plus a small Dagster wrapper.
"""

from dataclasses import dataclass
from datetime import date, timedelta

import dagster as dg
import psycopg

from ingestion.db import connect
from ingestion.partitions import today_in_tashkent
from orchestration.raw_assets import raw_cbu_rates, raw_open_meteo_daily

# Longest real gap between two CBU rates is 6 days (New Year 2025). More than 7
# days without a new rate means the API is probably stuck, not on holiday.
MAX_DAYS_WITHOUT_NEW_RATE = 7


@dataclass(frozen=True)
class CheckOutcome:
    passed: bool
    severity: dg.AssetCheckSeverity
    description: str
    metadata: dict


def days_behind_outcome(latest: date | None, expected: date) -> CheckOutcome:
    """0 days behind: pass. 1 day: WARN (maybe just late). 2+ days or empty: ERROR."""
    if latest is None:
        return CheckOutcome(False, dg.AssetCheckSeverity.ERROR, "table is empty", {"expected": str(expected)})
    behind = (expected - latest).days
    metadata = {"latest": str(latest), "expected": str(expected), "days_behind": behind}
    if behind <= 0:
        return CheckOutcome(True, dg.AssetCheckSeverity.WARN, "up to date", metadata)
    severity = dg.AssetCheckSeverity.WARN if behind == 1 else dg.AssetCheckSeverity.ERROR
    return CheckOutcome(False, severity, f"{behind} day(s) behind: newest is {latest}, expected {expected}", metadata)


def cbu_freshness(conn: psycopg.Connection, today: date) -> CheckOutcome:
    """CBU should have today's partition (loaded at 10:00)."""
    latest = conn.execute("SELECT max(requested_date) FROM raw.cbu_rates").fetchone()[0]
    return days_behind_outcome(latest, expected=today)


def weather_freshness(conn: psycopg.Connection, today: date) -> CheckOutcome:
    """Weather should reach yesterday (today is not finished, rule 3)."""
    latest = conn.execute("SELECT max(weather_date) FROM raw.open_meteo_daily").fetchone()[0]
    return days_behind_outcome(latest, expected=today - timedelta(days=1))


def cbu_rate_not_stuck(conn: psycopg.Connection) -> CheckOutcome:
    """The newest partition's rate should have been set within the last 7 days."""
    row = conn.execute(
        """
        SELECT r.requested_date, max(to_date(x ->> 'Date', 'DD.MM.YYYY'))
        FROM raw.cbu_rates r, jsonb_array_elements(r.payload) AS x
        WHERE r.requested_date = (SELECT max(requested_date) FROM raw.cbu_rates)
        GROUP BY r.requested_date
        """
    ).fetchone()
    if row is None:
        return CheckOutcome(False, dg.AssetCheckSeverity.ERROR, "table is empty", {})
    requested, rate_set_on = row
    gap = (requested - rate_set_on).days
    metadata = {"newest_partition": str(requested), "rate_set_on": str(rate_set_on), "days_without_new_rate": gap}
    if gap > MAX_DAYS_WITHOUT_NEW_RATE:
        return CheckOutcome(
            False,
            dg.AssetCheckSeverity.WARN,
            f"no new CBU rate for {gap} days (last set {rate_set_on}); the API may be stuck",
            metadata,
        )
    return CheckOutcome(True, dg.AssetCheckSeverity.WARN, f"last rate set {gap} day(s) ago", metadata)


def _result(outcome: CheckOutcome) -> dg.AssetCheckResult:
    return dg.AssetCheckResult(
        passed=outcome.passed,
        severity=outcome.severity,
        description=outcome.description,
        metadata=outcome.metadata,
    )


@dg.asset_check(asset=raw_cbu_rates, name="fresh", description="Today's CBU rates are loaded.")
def cbu_rates_fresh() -> dg.AssetCheckResult:
    with connect() as conn:
        return _result(cbu_freshness(conn, today_in_tashkent()))


@dg.asset_check(asset=raw_cbu_rates, name="rate_not_stuck", description="CBU set a new rate within 7 days.")
def cbu_rates_not_stuck() -> dg.AssetCheckResult:
    with connect() as conn:
        return _result(cbu_rate_not_stuck(conn))


@dg.asset_check(asset=raw_open_meteo_daily, name="fresh", description="Weather is loaded up to yesterday.")
def open_meteo_fresh() -> dg.AssetCheckResult:
    with connect() as conn:
        return _result(weather_freshness(conn, today_in_tashkent()))


freshness_checks = [cbu_rates_fresh, cbu_rates_not_stuck, open_meteo_fresh]

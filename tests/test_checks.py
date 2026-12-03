"""Freshness rules, tested on the test database."""

from datetime import UTC, date, datetime

import dagster as dg
from psycopg.types.json import Jsonb

from orchestration.checks import (
    cbu_freshness,
    cbu_rate_not_stuck,
    days_behind_outcome,
    weather_freshness,
)

TODAY = date(2026, 12, 3)
ERROR, WARN = dg.AssetCheckSeverity.ERROR, dg.AssetCheckSeverity.WARN


def add_cbu(db, requested: date, rate_set_on: date) -> None:
    payload = [{"Ccy": "USD", "Date": rate_set_on.strftime("%d.%m.%Y")}]
    db.execute(
        "INSERT INTO raw.cbu_rates VALUES (%s, %s, %s, 'test')",
        (requested, Jsonb(payload), datetime.now(UTC)),
    )


def add_weather(db, day: date) -> None:
    db.execute(
        "INSERT INTO raw.open_meteo_daily VALUES ('nukus', %s, '{}', %s, 'test')",
        (day, datetime.now(UTC)),
    )


def test_days_behind_rules():
    assert days_behind_outcome(TODAY, TODAY).passed
    assert days_behind_outcome(date(2026, 12, 2), TODAY).severity == WARN
    assert days_behind_outcome(date(2026, 12, 1), TODAY).severity == ERROR
    assert days_behind_outcome(None, TODAY).severity == ERROR


def test_cbu_is_fresh_when_today_is_loaded(db):
    add_cbu(db, TODAY, TODAY)

    assert cbu_freshness(db, TODAY).passed


def test_cbu_missing_today_is_a_warning(db):
    add_cbu(db, date(2026, 12, 2), date(2026, 12, 2))

    outcome = cbu_freshness(db, TODAY)

    assert not outcome.passed
    assert outcome.severity == WARN
    assert outcome.metadata["days_behind"] == 1


def test_empty_table_is_an_error(db):
    outcome = weather_freshness(db, TODAY)

    assert not outcome.passed
    assert outcome.severity == ERROR


def test_weather_is_fresh_up_to_yesterday(db):
    add_weather(db, date(2026, 12, 2))

    assert weather_freshness(db, TODAY).passed


def test_weather_two_days_behind_is_an_error(db):
    add_weather(db, date(2026, 11, 30))

    assert weather_freshness(db, TODAY).severity == ERROR


def test_a_6_day_holiday_is_not_stuck(db):
    # New Year 2025: the 27 Dec rate was valid until 2 Jan.
    add_cbu(db, date(2025, 1, 2), date(2024, 12, 27))

    assert cbu_rate_not_stuck(db).passed


def test_8_days_without_a_new_rate_warns(db):
    add_cbu(db, date(2026, 12, 3), date(2026, 11, 25))

    outcome = cbu_rate_not_stuck(db)

    assert not outcome.passed
    assert outcome.severity == WARN
    assert outcome.metadata["days_without_new_rate"] == 8

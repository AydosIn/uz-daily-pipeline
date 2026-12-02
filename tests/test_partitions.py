from datetime import date, datetime, timezone

import pytest

from ingestion.partitions import (
    FIRST_DATE,
    PartitionError,
    cbu_partitions,
    check_weather_range,
    days_between,
    today_in_tashkent,
    weather_window,
)

TODAY = date(2026, 12, 2)


def test_today_follows_tashkent_not_utc():
    # 20:00 UTC on Dec 1 is already 01:00 on Dec 2 in Tashkent.
    late_evening_utc = datetime(2026, 12, 1, 20, 0, tzinfo=timezone.utc)

    assert today_in_tashkent(late_evening_utc) == date(2026, 12, 2)


def test_days_between_includes_both_ends():
    assert days_between(date(2025, 1, 1), date(2025, 1, 3)) == [
        date(2025, 1, 1),
        date(2025, 1, 2),
        date(2025, 1, 3),
    ]


def test_cbu_loads_every_calendar_day_including_weekends():
    # Fri 2025-01-03 to Mon 2025-01-06: 4 partitions, Saturday and Sunday included.
    assert len(cbu_partitions(date(2025, 1, 3), date(2025, 1, 6), TODAY)) == 4


def test_cbu_refuses_future_dates():
    with pytest.raises(PartitionError, match="future"):
        cbu_partitions(TODAY, date(2026, 12, 3), TODAY)


def test_cbu_allows_today():
    assert cbu_partitions(TODAY, TODAY, TODAY) == [TODAY]


def test_cbu_refuses_dates_before_history_starts():
    with pytest.raises(PartitionError, match="first date"):
        cbu_partitions(date(2023, 12, 31), date(2024, 1, 2), TODAY)


def test_weather_window_is_the_last_7_complete_days():
    assert weather_window(TODAY) == (date(2026, 11, 25), date(2026, 12, 1))


def test_weather_window_never_starts_before_history():
    assert weather_window(date(2024, 1, 3)) == (FIRST_DATE, date(2024, 1, 2))


def test_weather_refuses_today_because_it_is_not_finished():
    with pytest.raises(PartitionError, match="not finished"):
        check_weather_range(date(2026, 11, 30), TODAY, TODAY)


def test_weather_allows_yesterday():
    check_weather_range(date(2026, 11, 30), date(2026, 12, 1), TODAY)

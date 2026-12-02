"""Which dates the pipeline is allowed to load, and which it must reload.

Every unit of work is "one source + one date" (a partition). These functions
decide the valid partitions. They never call an API or a database, so they
are easy to test. See docs/decisions.md for the reasoning.
"""

from datetime import date, datetime, timedelta
from zoneinfo import ZoneInfo

# "Today" means today in Uzbekistan (UTC+5, no daylight saving), not on the
# server's clock. A server in UTC would think it is still yesterday until 05:00.
TASHKENT = ZoneInfo("Asia/Tashkent")

# The first day of history we keep.
FIRST_DATE = date(2024, 1, 1)

# Open-Meteo's best data (ERA5) arrives about 5 days late, and recent days are
# revised until then. Reloading 7 days covers that with a 2-day margin.
WEATHER_LOOKBACK_DAYS = 7

# Be polite to CBU: at most one request per second during backfills.
# (We saw failed requests when calling it faster.)
CBU_MIN_SECONDS_BETWEEN_CALLS = 1.0


class PartitionError(ValueError):
    """A date the pipeline must not load."""


def today_in_tashkent(now: datetime | None = None) -> date:
    """Today's date in Tashkent. Pass `now` in tests to freeze the clock."""
    now = now or datetime.now(tz=TASHKENT)
    return now.astimezone(TASHKENT).date()


def days_between(start: date, end: date) -> list[date]:
    """Every date from start to end, both included."""
    if end < start:
        raise PartitionError(f"end {end} is before start {start}")
    return [start + timedelta(days=i) for i in range((end - start).days + 1)]


def check_cbu_date(day: date, today: date) -> None:
    """A CBU partition must be between FIRST_DATE and today.

    Future dates are refused because CBU does not fail on them: it silently
    returns its latest rate, which would be stored as a fake future rate.
    """
    if day < FIRST_DATE:
        raise PartitionError(f"{day} is before the first date {FIRST_DATE}")
    if day > today:
        raise PartitionError(f"{day} is in the future (today in Tashkent is {today})")


def cbu_partitions(start: date, end: date, today: date) -> list[date]:
    """The CBU dates to load for a range: one partition per calendar day.

    Every day is fetched, weekends and holidays included, because the calendar
    is not fixed (some Saturdays are working days). CBU's answer for a day is
    the rate valid on that day, so it is the source of truth for the calendar.
    """
    days = days_between(start, end)
    check_cbu_date(days[0], today)
    check_cbu_date(days[-1], today)
    return days


def check_weather_range(start: date, end: date, today: date) -> None:
    """Weather is only loaded for complete days: today is still happening."""
    if end < start:
        raise PartitionError(f"end {end} is before start {start}")
    if start < FIRST_DATE:
        raise PartitionError(f"{start} is before the first date {FIRST_DATE}")
    if end >= today:
        raise PartitionError(f"{end} is not finished yet (today in Tashkent is {today})")


def weather_window(today: date, lookback_days: int = WEATHER_LOOKBACK_DAYS) -> tuple[date, date]:
    """The days a daily weather run reloads: the last `lookback_days` complete days.

    Reloading recent days (not just yesterday) picks up Open-Meteo's revisions.
    Because loads overwrite (Part 4), reloading the same day twice is safe.
    """
    end = today - timedelta(days=1)
    start = max(end - timedelta(days=lookback_days - 1), FIRST_DATE)
    return start, end

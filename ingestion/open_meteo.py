"""Fetch daily weather from the Open-Meteo historical (archive) API.

Run it:  uv run python -m ingestion.open_meteo --city nukus --start 2025-01-01 --end 2025-01-07
Weather data by Open-Meteo.com, CC BY 4.0.
"""

import argparse
from dataclasses import dataclass
from datetime import date, timedelta
from typing import Any

import httpx

from ingestion.cities import City, load_cities
from ingestion.http import get_json, make_client
from ingestion.partitions import check_weather_range, today_in_tashkent, weather_window
from ingestion.schemas import OpenMeteoResponse, WeatherDay

ARCHIVE_URL = "https://archive-api.open-meteo.com/v1/archive"
DAILY_VARIABLES = ("temperature_2m_max", "temperature_2m_min", "precipitation_sum")
# Days are cut at midnight Tashkent time, not UTC.
TIMEZONE = "Asia/Tashkent"


class OpenMeteoResponseError(ValueError):
    """The API answered, but not with the days we asked for."""


@dataclass(frozen=True)
class WeatherFetch:
    city_id: str
    start_date: date
    end_date: date
    # Exactly what the API sent. The raw layer stores this (Part 4).
    payload: dict[str, Any]
    # One validated row per day.
    days: list[WeatherDay]


def build_params(city: City, start: date, end: date) -> dict[str, str]:
    return {
        "latitude": str(city.latitude),
        "longitude": str(city.longitude),
        "start_date": start.isoformat(),
        "end_date": end.isoformat(),
        "daily": ",".join(DAILY_VARIABLES),
        "timezone": TIMEZONE,
    }


def parse_open_meteo_payload(payload: Any, city_id: str, start: date, end: date) -> list[WeatherDay]:
    """Validate a response and turn its columns into one row per day."""
    response = OpenMeteoResponse.model_validate(payload)
    daily = response.daily

    expected = [start + timedelta(days=i) for i in range((end - start).days + 1)]
    if daily.time != expected:
        raise OpenMeteoResponseError(
            f"asked for {len(expected)} days {start}..{end}, got {len(daily.time)} days"
        )

    return [
        WeatherDay(
            city_id=city_id,
            weather_date=day,
            temp_max_c=t_max,
            temp_min_c=t_min,
            precipitation_mm=rain,
        )
        for day, t_max, t_min, rain in zip(
            daily.time,
            daily.temperature_2m_max,
            daily.temperature_2m_min,
            daily.precipitation_sum,
            strict=True,
        )
    ]


def fetch_weather(city: City, start: date, end: date, client: httpx.Client) -> WeatherFetch:
    """One call returns the whole date range for one city."""
    if end < start:
        raise ValueError(f"end {end} is before start {start}")
    payload = get_json(client, ARCHIVE_URL, params=build_params(city, start, end))
    days = parse_open_meteo_payload(payload, city.city_id, start, end)
    return WeatherFetch(city_id=city.city_id, start_date=start, end_date=end, payload=payload, days=days)


def main(argv: list[str] | None = None) -> None:
    cities = load_cities()
    today = today_in_tashkent()
    # Default: the same window the daily run reloads (last 7 complete days).
    default_start, default_end = weather_window(today)
    parser = argparse.ArgumentParser(description="Fetch daily weather for one city and a date range.")
    parser.add_argument("--city", choices=sorted(cities), default="nukus")
    parser.add_argument("--start", type=date.fromisoformat, default=default_start, help="YYYY-MM-DD")
    parser.add_argument("--end", type=date.fromisoformat, default=default_end, help="YYYY-MM-DD")
    args = parser.parse_args(argv)
    check_weather_range(args.start, args.end, today)

    with make_client() as client:
        result = fetch_weather(cities[args.city], args.start, args.end, client)

    print(f"{cities[args.city].name}: {len(result.days)} days, {args.start} to {args.end}")
    for d in result.days:
        # !s prints None as "None" instead of crashing on a missing value.
        print(
            f"  {d.weather_date}  max {d.temp_max_c!s:>5} °C  "
            f"min {d.temp_min_c!s:>5} °C  rain {d.precipitation_mm!s:>4} mm"
        )


if __name__ == "__main__":
    main()

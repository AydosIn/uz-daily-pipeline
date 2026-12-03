"""Fetch from the APIs and load into the raw layer.

    uv run python -m ingestion.load setup                                  # create raw tables
    uv run python -m ingestion.load cbu --date 2025-01-14                  # one day
    uv run python -m ingestion.load cbu --start 2025-01-01 --end 2025-01-31
    uv run python -m ingestion.load weather --city nukus                   # last 7 finished days
    uv run python -m ingestion.load weather --city all --start 2025-01-01 --end 2025-01-31
    uv run python -m ingestion.load status                                 # row counts

Each partition is its own transaction. If one day fails, the days before it
stay loaded, the rest still run, and the command exits with code 1.
"""

import argparse
import sys
import time
import uuid
from collections.abc import Callable
from datetime import UTC, date, datetime

import httpx
import psycopg

from ingestion.cbu import fetch_cbu_rates
from ingestion.cities import City, load_cities
from ingestion.db import connect, raw_status, run_init_sql, write_cbu_partition, write_weather_partition
from ingestion.http import make_client
from ingestion.open_meteo import fetch_weather
from ingestion.partitions import (
    CBU_MIN_SECONDS_BETWEEN_CALLS,
    cbu_partitions,
    check_weather_range,
    today_in_tashkent,
    weather_window,
)


def new_run_id() -> str:
    """Tags every row written by this run. 'manual-' marks runs started by hand (Dagster comes in Part 6)."""
    return f"manual-{uuid.uuid4().hex[:12]}"


def load_cbu(
    conn: psycopg.Connection,
    client: httpx.Client,
    days: list[date],
    run_id: str,
    sleep: Callable[[float], None] = time.sleep,
    log: Callable[[str], None] = print,
) -> list[date]:
    """Load CBU partitions one by one. Returns the days that failed.

    `log` is print on the command line and Dagster's logger inside Dagster.
    """
    failed = []
    for i, day in enumerate(days):
        if i > 0:
            sleep(CBU_MIN_SECONDS_BETWEEN_CALLS)  # be polite to CBU (docs/decisions.md rule 10)
        try:
            fetch = fetch_cbu_rates(day, client)
            result = write_cbu_partition(conn, fetch, run_id, datetime.now(UTC))
        except (httpx.HTTPError, ValueError, psycopg.Error) as exc:
            failed.append(day)
            log(f"cbu {day}: FAILED, nothing written ({type(exc).__name__}: {exc})")
            continue
        log(
            f"cbu {day}: {len(fetch.rates)} rates valid on {fetch.rates[0].rate_date}"
            f"  | replaced {result.deleted} row, inserted {result.inserted}"
        )
    return failed


def load_weather(
    conn: psycopg.Connection,
    client: httpx.Client,
    cities: list[City],
    start: date,
    end: date,
    run_id: str,
    log: Callable[[str], None] = print,
) -> list[str]:
    """Load one date range per city (one API call each). Returns the cities that failed."""
    failed = []
    for city in cities:
        try:
            fetch = fetch_weather(city, start, end, client)
            result = write_weather_partition(conn, fetch, run_id, datetime.now(UTC))
        except (httpx.HTTPError, ValueError, psycopg.Error) as exc:
            failed.append(city.city_id)
            log(f"weather {city.city_id}: FAILED, nothing written ({type(exc).__name__}: {exc})")
            continue
        log(
            f"weather {city.city_id} {start}..{end}: {len(fetch.days)} days"
            f"  | replaced {result.deleted} rows, inserted {result.inserted}"
        )
    return failed


def main(argv: list[str] | None = None) -> int:
    today = today_in_tashkent()
    cities = load_cities()
    weather_start, weather_end = weather_window(today)

    parser = argparse.ArgumentParser(description="Load API data into the raw layer.")
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("setup", help="create raw tables (safe to rerun)")
    sub.add_parser("status", help="row counts per raw table")

    cbu = sub.add_parser("cbu", help="load CBU exchange rates")
    cbu.add_argument("--date", type=date.fromisoformat, help="one day (default today)")
    cbu.add_argument("--start", type=date.fromisoformat, help="range start, use with --end")
    cbu.add_argument("--end", type=date.fromisoformat, help="range end, use with --start")

    weather = sub.add_parser("weather", help="load Open-Meteo weather")
    weather.add_argument("--city", choices=["all", *sorted(cities)], default="all")
    weather.add_argument("--start", type=date.fromisoformat, default=weather_start)
    weather.add_argument("--end", type=date.fromisoformat, default=weather_end)

    args = parser.parse_args(argv)

    with connect() as conn:
        if args.command == "setup":
            for name in run_init_sql(conn):
                print(f"ran sql/init/{name}")
            return 0

        if args.command == "status":
            for row in raw_status(conn):
                print("  ".join(f"{key}={value}" for key, value in row.items()))
            return 0

        run_id = new_run_id()
        print(f"run_id={run_id}")

        with make_client() as client:
            if args.command == "cbu":
                if args.start or args.end:
                    if not (args.start and args.end) or args.date:
                        parser.error("use either --date, or --start and --end together")
                    days = cbu_partitions(args.start, args.end, today)
                else:
                    day = args.date or today
                    days = cbu_partitions(day, day, today)
                failed = load_cbu(conn, client, days, run_id)
            else:
                check_weather_range(args.start, args.end, today)
                chosen = list(cities.values()) if args.city == "all" else [cities[args.city]]
                failed = load_weather(conn, client, chosen, args.start, args.end, run_id)

    if failed:
        print(f"{len(failed)} partition(s) failed: {', '.join(map(str, failed))}")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())

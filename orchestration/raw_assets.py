"""The raw layer as Dagster assets: one daily partition per date.

These are thin wrappers around the Part 4 loaders (ingestion/load.py). Dagster adds
the partitions, scheduling, retries, concurrency limits and history; the loading
logic itself stays plain Python.
"""

from datetime import timedelta

import dagster as dg

from ingestion.cities import load_cities
from ingestion.db import connect
from ingestion.http import make_client
from ingestion.load import load_cbu, load_weather
from ingestion.partitions import (
    FIRST_DATE,
    cbu_partitions,
    check_weather_range,
    today_in_tashkent,
)

# CBU: one partition per calendar day, up to and including today
# (CBU publishes today's rate the day before). end_offset=1 adds today.
cbu_daily = dg.DailyPartitionsDefinition(
    start_date=FIRST_DATE.isoformat(),
    timezone="Asia/Tashkent",
    end_offset=1,
)

# Weather: one partition per finished day, so the newest is yesterday (rule 3).
weather_daily = dg.DailyPartitionsDefinition(
    start_date=FIRST_DATE.isoformat(),
    timezone="Asia/Tashkent",
)

# If a run fails (API down for longer than the HTTP retries cover), try the whole
# run again later. Safe because every load overwrites its partitions.
RETRY = dg.RetryPolicy(max_retries=2, delay=300)


def _days_in_run(context: dg.AssetExecutionContext):
    """The first and last day this run covers. A run can cover one day or a range."""
    window = context.partition_time_window  # [start, end) in Asia/Tashkent
    return window.start.date(), (window.end - timedelta(days=1)).date()


@dg.asset(
    key=["raw", "cbu_rates"],
    group_name="raw",
    kinds={"python", "postgres"},
    description="CBU exchange rates, one row per requested date (raw.cbu_rates).",
    partitions_def=cbu_daily,
    # A backfill is split into runs of at most 31 days, so progress shows month by month
    # and a failure only reruns one month.
    backfill_policy=dg.BackfillPolicy.multi_run(max_partitions_per_run=31),
    # Pool "cbu_api" has limit 1 (dagster.yaml): never two runs calling CBU at once.
    pool="cbu_api",
    retry_policy=RETRY,
)
def raw_cbu_rates(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
    start, end = _days_in_run(context)
    days = cbu_partitions(start, end, today_in_tashkent())

    with connect() as conn, make_client() as client:
        failed = load_cbu(conn, client, days, run_id=context.run_id, log=context.log.info)

    if failed:
        # The other days are already saved; a rerun is safe because loads overwrite.
        raise dg.Failure(
            description=f"{len(failed)} of {len(days)} day(s) failed: {', '.join(map(str, failed))}",
        )
    return dg.MaterializeResult(
        metadata={"days_loaded": len(days), "first_day": str(start), "last_day": str(end)}
    )


@dg.asset(
    key=["raw", "open_meteo_daily"],
    group_name="raw",
    kinds={"python", "postgres"},
    description="Open-Meteo daily weather, one row per city per day (raw.open_meteo_daily).",
    partitions_def=weather_daily,
    # A whole range in ONE run: Open-Meteo returns any date range in one call per city,
    # so 2 years of history is 5 API calls, not 3,650.
    backfill_policy=dg.BackfillPolicy.single_run(),
    pool="open_meteo_api",
    retry_policy=RETRY,
)
def raw_open_meteo_daily(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
    start, end = _days_in_run(context)
    check_weather_range(start, end, today_in_tashkent())
    cities = list(load_cities().values())

    with connect() as conn, make_client() as client:
        failed = load_weather(conn, client, cities, start, end, run_id=context.run_id, log=context.log.info)

    if failed:
        raise dg.Failure(description=f"weather failed for: {', '.join(failed)}")
    return dg.MaterializeResult(
        metadata={
            "cities": len(cities),
            "days": (end - start).days + 1,
            "first_day": str(start),
            "last_day": str(end),
        }
    )

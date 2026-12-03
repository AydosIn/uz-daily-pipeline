"""When things run.

10:00 Tashkent every day:
  - CBU: today's partition (the rate is published the day before).
  - Weather: the last 7 finished days, in one run (late data, rule 6).
Then dbt runs by itself (automation sensor), once the raw loads have finished.
"""

import dagster as dg
from dagster._core.storage.tags import (
    ASSET_PARTITION_RANGE_END_TAG,
    ASSET_PARTITION_RANGE_START_TAG,
)

from ingestion.partitions import today_in_tashkent, weather_window
from orchestration.dbt_assets import warehouse_dbt_assets
from orchestration.raw_assets import raw_cbu_rates, raw_open_meteo_daily

DAILY_AT_10 = "0 10 * * *"
TIMEZONE = "Asia/Tashkent"

cbu_job = dg.define_asset_job("cbu_daily_job", selection=[raw_cbu_rates])
weather_job = dg.define_asset_job("weather_daily_job", selection=[raw_open_meteo_daily])


@dg.schedule(
    job=cbu_job,
    cron_schedule=DAILY_AT_10,
    execution_timezone=TIMEZONE,
    default_status=dg.DefaultScheduleStatus.RUNNING,
)
def cbu_daily_schedule(context: dg.ScheduleEvaluationContext) -> dg.RunRequest:
    today = today_in_tashkent(context.scheduled_execution_time)
    # run_key: if the scheduler ever ticks twice for the same day, Dagster launches only one run.
    return dg.RunRequest(run_key=f"cbu-{today}", partition_key=today.isoformat())


@dg.schedule(
    job=weather_job,
    cron_schedule=DAILY_AT_10,
    execution_timezone=TIMEZONE,
    default_status=dg.DefaultScheduleStatus.RUNNING,
)
def weather_daily_schedule(context: dg.ScheduleEvaluationContext) -> dg.RunRequest:
    today = today_in_tashkent(context.scheduled_execution_time)
    start, end = weather_window(today)
    # A RunRequest takes one partition_key; a range of partitions in one run is asked
    # for with these two tags instead.
    return dg.RunRequest(
        run_key=f"weather-{today}",
        tags={
            ASSET_PARTITION_RANGE_START_TAG: start.isoformat(),
            ASSET_PARTITION_RANGE_END_TAG: end.isoformat(),
        },
    )


# Raw data is checked on a clock, one hour after the loads. If a load silently never
# ran, "check after the load" would never run either.
# Selects every check on the raw assets: the Python freshness checks AND the dbt
# source tests (unique, not_null, no_missing_days on raw.*). The automatic dbt run
# only tests models, not sources, so without this job a deleted raw day goes unnoticed.
data_quality_job = dg.define_asset_job(
    "data_quality_job",
    selection=dg.AssetSelection.checks_for_assets(raw_cbu_rates, raw_open_meteo_daily),
)


@dg.schedule(
    job=data_quality_job,
    cron_schedule="0 11 * * *",
    execution_timezone=TIMEZONE,
    default_status=dg.DefaultScheduleStatus.RUNNING,
)
def data_quality_schedule(context: dg.ScheduleEvaluationContext) -> dg.RunRequest:
    return dg.RunRequest(run_key=f"quality-{today_in_tashkent(context.scheduled_execution_time)}")


# Evaluates the dbt assets' automation conditions every 30 seconds and launches a dbt
# run when raw data was updated. This replaces a fixed "dbt at 10:30" schedule: dbt runs
# right after the loads finish, and also after manual reloads and backfills.
dbt_automation_sensor = dg.AutomationConditionSensorDefinition(
    "dbt_after_raw_loads",
    target=dg.AssetSelection.assets(warehouse_dbt_assets),
    default_status=dg.DefaultSensorStatus.RUNNING,
    minimum_interval_seconds=30,
)

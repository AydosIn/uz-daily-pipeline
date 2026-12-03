"""Everything Dagster loads: `dagster-webserver -m orchestration.definitions`."""

import dagster as dg

from orchestration.alerts import telegram_on_failed_checks, telegram_on_run_failure
from orchestration.checks import freshness_checks
from orchestration.dbt_assets import dbt_resource, warehouse_dbt_assets
from orchestration.raw_assets import raw_cbu_rates, raw_open_meteo_daily
from orchestration.schedules import (
    cbu_daily_schedule,
    cbu_job,
    data_quality_job,
    data_quality_schedule,
    dbt_automation_sensor,
    weather_daily_schedule,
    weather_job,
)

defs = dg.Definitions(
    assets=[raw_cbu_rates, raw_open_meteo_daily, warehouse_dbt_assets],
    asset_checks=freshness_checks,
    jobs=[cbu_job, weather_job, data_quality_job],
    schedules=[cbu_daily_schedule, weather_daily_schedule, data_quality_schedule],
    sensors=[dbt_automation_sensor, telegram_on_run_failure, telegram_on_failed_checks],
    resources={"dbt": dbt_resource},
)

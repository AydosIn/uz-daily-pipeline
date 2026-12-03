"""Everything Dagster loads: `dagster-webserver -m orchestration.definitions`."""

import dagster as dg

from orchestration.dbt_assets import dbt_resource, warehouse_dbt_assets
from orchestration.raw_assets import raw_cbu_rates, raw_open_meteo_daily
from orchestration.schedules import (
    cbu_daily_schedule,
    cbu_job,
    dbt_automation_sensor,
    weather_daily_schedule,
    weather_job,
)

defs = dg.Definitions(
    assets=[raw_cbu_rates, raw_open_meteo_daily, warehouse_dbt_assets],
    jobs=[cbu_job, weather_job],
    schedules=[cbu_daily_schedule, weather_daily_schedule],
    sensors=[dbt_automation_sensor],
    resources={"dbt": dbt_resource},
)

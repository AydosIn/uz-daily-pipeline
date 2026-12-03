-- Grain: one row per calendar day + city.
-- Incremental on load time: the daily run reloads the last 7 days (rule 6), and
-- those reloaded rows replace their old versions here via the unique key.

{{
    config(
        materialized='incremental',
        unique_key=['date_day', 'city_id'],
        incremental_strategy='delete+insert',
        on_schema_change='fail'
    )
}}

select
    weather_date as date_day,
    city_id,
    temp_max_c,
    temp_min_c,
    round((temp_max_c + temp_min_c) / 2, 1) as temp_avg_c,
    precipitation_mm,
    fetched_at
from {{ ref('stg_open_meteo__daily') }}

{% if is_incremental() %}
where fetched_at > (select max(fetched_at) from {{ this }})
{% endif %}

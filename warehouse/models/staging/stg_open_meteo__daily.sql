-- Grain: one row per city_id + weather_date.
-- JSON null stays SQL NULL (docs/decisions.md rule 9): ->> returns NULL, and the cast keeps it.

with source as (

    select * from {{ source('raw', 'open_meteo_daily') }}

)

select
    city_id,
    weather_date,
    (payload -> 'daily' ->> 'temperature_2m_max')::numeric(5, 1) as temp_max_c,
    (payload -> 'daily' ->> 'temperature_2m_min')::numeric(5, 1) as temp_min_c,
    (payload -> 'daily' ->> 'precipitation_sum')::numeric(6, 1)  as precipitation_mm,
    fetched_at,
    run_id
from source

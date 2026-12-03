-- Grain: one row per city. Source: the cities seed (warehouse/seeds/cities.csv),
-- the same file the Python loader reads, so both always agree.

select
    city_id,
    name   as city_name,
    region,
    latitude,
    longitude
from {{ ref('cities') }}

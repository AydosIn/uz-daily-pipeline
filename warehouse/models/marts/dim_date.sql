-- Grain: one row per calendar day, 2024-01-01 to 2030-12-31.
-- Built from a generated series, not from the data, so a day with no data still exists here.
-- It runs ahead into the future on purpose: a fixed range means the table never needs a
-- daily rebuild, and a new day's facts always find their date here.

with days as (

    select day::date as date_day
    from generate_series(
        '2024-01-01'::date,
        '2030-12-31'::date,
        interval '1 day'
    ) as day

)

select
    date_day,
    extract(year from date_day)::integer        as year,
    extract(quarter from date_day)::integer     as quarter,
    extract(month from date_day)::integer       as month,
    to_char(date_day, 'FMMonth')                as month_name,
    extract(day from date_day)::integer         as day_of_month,
    extract(isodow from date_day)::integer      as iso_day_of_week,  -- 1 = Monday ... 7 = Sunday
    to_char(date_day, 'FMDay')                  as day_name,
    extract(isodow from date_day) in (6, 7)     as is_weekend
from days

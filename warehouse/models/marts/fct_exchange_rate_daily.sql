-- Grain: one row per calendar day + currency.
--
-- Every calendar day has its own partition (docs/decisions.md rule 4), and CBU's
-- answer for that day is the rate valid on it. So no calendar logic is needed:
-- a day whose rate was set earlier (weekend, holiday) is flagged as carried forward.
--
-- Incremental: after the first build, only rows loaded since the last build are
-- processed (high-water mark on fetched_at). A reloaded or backfilled old day is
-- picked up too, because the filter is on load time, not on the date.

{{
    config(
        materialized='incremental',
        unique_key=['date_day', 'currency_code'],
        incremental_strategy='delete+insert',
        on_schema_change='fail'
    )
}}

with rates as (

    select
        requested_date    as date_day,
        currency_code,
        rate_date         as rate_set_on,
        rate_per_unit_uzs,
        fetched_at,
        -- Previous calendar day's row for the same currency.
        lag(rate_per_unit_uzs) over by_day as prev_rate_per_unit_uzs,
        lag(requested_date)    over by_day as prev_date_day,
        lag(fetched_at)        over by_day as prev_fetched_at
    from {{ ref('stg_cbu__rates') }}
    window by_day as (partition by currency_code order by requested_date)

)

select
    date_day,
    currency_code,
    rate_set_on,
    rate_per_unit_uzs,
    rate_set_on < date_day as is_carried_forward,
    -- Only compare with the day directly before. If that day is missing, leave it NULL
    -- rather than compare with an older day (a missing day is caught by tests in Part 7).
    case
        when prev_date_day = date_day - 1
            then round((rate_per_unit_uzs / prev_rate_per_unit_uzs - 1) * 100, 4)
    end as change_pct_vs_prev_day,
    fetched_at
from rates

{% if is_incremental() %}
-- New or reloaded days, plus the day after each of them (its change_pct depends on it).
where fetched_at > (select max(fetched_at) from {{ this }})
   or prev_fetched_at > (select max(fetched_at) from {{ this }})
{% endif %}

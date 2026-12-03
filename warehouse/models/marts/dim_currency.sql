-- Grain: one row per currency.
-- Names come from the most recent CBU response that mentioned the currency.

with ranked as (

    select
        currency_code,
        iso_numeric,
        currency_name_en,
        currency_name_uz,
        nominal,
        requested_date,
        row_number() over (partition by currency_code order by requested_date desc) as recency
    from {{ ref('stg_cbu__rates') }}

),

seen as (

    select
        currency_code,
        min(requested_date) as first_seen_date,
        max(requested_date) as last_seen_date
    from {{ ref('stg_cbu__rates') }}
    group by currency_code

)

select
    ranked.currency_code,
    ranked.iso_numeric,
    ranked.currency_name_en,
    ranked.currency_name_uz,
    ranked.nominal as quoted_per_units,
    seen.first_seen_date,
    seen.last_seen_date
from ranked
inner join seen using (currency_code)
where ranked.recency = 1

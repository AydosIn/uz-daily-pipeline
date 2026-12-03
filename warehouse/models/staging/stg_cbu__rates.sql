-- Grain: one row per requested_date + currency_code.
-- Unpacks the JSON list, gives every field a real type and a clear name.
-- No business logic here except the unit conversion (docs/decisions.md rule 5).

with source as (

    select * from {{ source('raw', 'cbu_rates') }}

),

unpacked as (

    select
        source.requested_date,
        -- CBU writes dates as dd.mm.yyyy
        to_date(rate.value ->> 'Date', 'DD.MM.YYYY')   as rate_date,
        rate.value ->> 'Ccy'                            as currency_code,
        rate.value ->> 'Code'                           as iso_numeric,
        rate.value ->> 'CcyNm_EN'                       as currency_name_en,
        rate.value ->> 'CcyNm_UZ'                       as currency_name_uz,
        (rate.value ->> 'Nominal')::integer             as nominal,
        (rate.value ->> 'Rate')::numeric(18, 4)         as rate_quoted,
        (rate.value ->> 'Diff')::numeric(18, 4)         as diff_quoted,
        source.fetched_at,
        source.run_id
    from source
    -- one output row per element of the JSON list
    cross join lateral jsonb_array_elements(source.payload) as rate(value)

)

select
    *,
    -- IDR, IRR and VND are quoted per 10 units. Always store UZS per 1 unit.
    round(rate_quoted / nominal, 6) as rate_per_unit_uzs
from unpacked

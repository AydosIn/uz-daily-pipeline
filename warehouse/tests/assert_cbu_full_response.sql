-- Every CBU response so far had 74 currencies. Fewer than 70 means a partial
-- or broken response: warn, so a human looks at it.
{{ config(severity='warn') }}

select
    requested_date,
    count(*) as currencies
from {{ ref('stg_cbu__rates') }}
group by requested_date
having count(*) < 70

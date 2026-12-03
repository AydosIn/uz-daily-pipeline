-- USD and EUR in UZS per 1 unit, one point per calendar day.
-- "period" below is a Metabase field filter: the dashboard's date filter replaces it
-- with a condition on date_day. (Never write the tag in braces inside a comment:
-- Metabase would substitute it there too.)
select
    date_day,
    currency_code,
    rate_per_unit_uzs
from marts.fct_exchange_rate_daily
where currency_code in ('USD', 'EUR')
    and {{period}}
order by date_day, currency_code

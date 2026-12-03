-- RUB in UZS per 1 unit. Its own chart: at ~150 UZS it would be a flat line next to
-- USD (~12,000), and a second axis makes the lines cross in a misleading way.
select
    date_day,
    rate_per_unit_uzs
from marts.fct_exchange_rate_daily
where currency_code = 'RUB'
    and {{period}}
order by date_day

-- Hours since the stalest source was last loaded. Loads run daily at 10:00, so a
-- healthy value stays under 24. Not filtered by the dashboard's date: freshness is
-- always about now.
select round(extract(epoch from now() - least(rates.loaded_at, weather.loaded_at)) / 3600, 1)
    as hours_since_last_load
from (select max(fetched_at) as loaded_at from marts.fct_exchange_rate_daily) as rates
cross join (select max(fetched_at) as loaded_at from marts.fct_weather_daily) as weather

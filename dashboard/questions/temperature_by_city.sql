-- Weekly average temperature per city. Daily lines for 5 cities are too noisy to read.
select
    date_trunc('week', fct_weather_daily.date_day)::date as week,
    dim_city.city_name,
    round(avg(fct_weather_daily.temp_avg_c), 1) as temp_avg_c
from marts.fct_weather_daily
join marts.dim_city on dim_city.city_id = fct_weather_daily.city_id
where {{period}}
group by 1, 2
order by 1, 2

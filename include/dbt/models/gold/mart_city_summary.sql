-- Full refresh by design: aggregates (avg/sum/count) over the whole history
-- cannot be computed incrementally, and the result is ~2 rows.
select
    city_slug,
    city_name,
    state,
    count(*) as days_observed,
    min(weather_date) as first_day,
    max(weather_date) as last_day,
    round(avg(avgtemp_c), 1) as avg_temp_c,
    max(maxtemp_c) as max_temp_c,
    min(mintemp_c) as min_temp_c,
    round(sum(totalprecip_mm), 1) as total_precip_mm,
    round(avg(avg_humidity), 1) as avg_humidity,
    round(avg(chance_of_rain), 1) as avg_chance_of_rain
from {{ ref('fct_weather_daily') }}
group by 1, 2, 3

{{ config(
    materialized = 'incremental',
    incremental_strategy = 'merge',
    unique_key = 'weather_key'
) }}

select
    d.city_slug,
    d.city_name,
    d.state,
    w.weather_date,
    d.city_slug || '-' || cast(w.weather_date as varchar) as weather_key,
    w.maxtemp_c,
    w.mintemp_c,
    w.avgtemp_c,
    w.totalprecip_mm,
    w.avg_humidity,
    w.chance_of_rain,
    w.maxwind_kph,
    w.uv_index,
    w.condition,
    w.condition_code,
    w.extracted_at
from {{ ref('silver_weather_daily') }} w
join {{ ref('dim_city') }} d on d.city_slug = w.city_slug
{% if is_incremental() %}
where w.weather_date >= (select max(weather_date) - interval '8 days' from {{ this }})
{% endif %}

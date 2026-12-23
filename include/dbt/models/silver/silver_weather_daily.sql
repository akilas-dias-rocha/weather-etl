{{ config(
    materialized = 'incremental',
    incremental_strategy = 'merge',
    unique_key = ['city_slug', 'weather_date']
) }}

with ranked as (

    select
        *,
        row_number() over (
            partition by city_slug, weather_date
            order by extracted_at desc, extract_dt desc
        ) as rn
    from {{ ref('bronze_weather_history') }}
    {% if is_incremental() %}
    where weather_date >= (select max(weather_date) - interval '8 days' from {{ this }})
    {% endif %}

)

select
    city_slug,
    weather_date,
    location_name,
    location_region,
    location_country,
    latitude,
    longitude,
    tz_id,
    maxtemp_c,
    mintemp_c,
    avgtemp_c,
    totalprecip_mm,
    avg_humidity,
    chance_of_rain,
    maxwind_kph,
    uv_index,
    condition,
    condition_code,
    extract_dt,
    extracted_at
from ranked
where rn = 1

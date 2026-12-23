{{ config(
    materialized = 'incremental',
    incremental_strategy = 'merge',
    unique_key = ['city_slug', 'weather_date']
) }}

with raw as (

    select *
    from read_json_auto(
        '../../data/raw/dt=*/*.json',
        union_by_name = true
    )
    {% if is_incremental() %}
    where _dt::date >= (
        select coalesce(max(extract_dt), date '1900-01-01') - interval '8 days'
        from {{ this }}
    )
    {% endif %}

)

select
    _city_slug as city_slug,
    _dt::date as extract_dt,
    _extracted_at::timestamp as extracted_at,
    location.name as location_name,
    location.region as location_region,
    location.country as location_country,
    location.lat as latitude,
    location.lon as longitude,
    location.tz_id as tz_id,
    f.date::date as weather_date,
    f.day.maxtemp_c::double as maxtemp_c,
    f.day.mintemp_c::double as mintemp_c,
    f.day.avgtemp_c::double as avgtemp_c,
    f.day.totalprecip_mm::double as totalprecip_mm,
    f.day.avghumidity::double as avg_humidity,
    f.day.daily_chance_of_rain::double as chance_of_rain,
    f.day.maxwind_kph::double as maxwind_kph,
    f.day.uv::double as uv_index,
    f.day.condition.text as condition,
    f.day.condition.code as condition_code
from (
    select *, unnest(forecast.forecastday) as f
    from raw
)

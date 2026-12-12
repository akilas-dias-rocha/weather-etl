select
    weather_key,
    chance_of_rain,
    mintemp_c,
    avgtemp_c,
    maxtemp_c,
    totalprecip_mm
from {{ ref('fct_weather_daily') }}
where chance_of_rain < 0
   or chance_of_rain > 100
   or totalprecip_mm < 0
   or mintemp_c > avgtemp_c
   or avgtemp_c > maxtemp_c

-- WMO weather code -> description lookup.

select
    cast(weather_code as integer) as weather_code,
    weather_description
from {{ ref('ext_weather_codes') }}

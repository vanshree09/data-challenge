-- Daily overview per location per day.
-- Primary key: (location_id, daily_time)
--   - location_id from dim_location (joined on location name)
--   - weather_description from dim_weather_code
--   - sunrise / sunset / moonrise / moonset cast from 'YYYY-MM-DDTHH:MM' text to TIMESTAMP
--   - daylight and sunshine converted from seconds to hours, visibility from metres to km

with overview as (
    select * from {{ source('loop_weather', 'ext_daily_history_overview_data') }}
),
location as (
    select location_id, location_name from {{ ref('dim_location') }}
),
weather_code as (
    select weather_code, weather_description from {{ ref('dim_weather_code') }}
)
select
    l.location_id,
    l.location_name,
    cast(o.daily_time as date) as daily_time,
    cast(o.weather_code as integer) as weather_code,
    w.weather_description,
    o.temperature_2m_max,
    o.temperature_2m_min,
    o.apparent_temperature_mean,
    o.precipitation_hours,
    strptime(o.sunrise,  '%Y-%m-%dT%H:%M') as sunrise,
    strptime(o.sunset,   '%Y-%m-%dT%H:%M') as sunset,
    round(o.daylight_duration / 3600.0, 2) as daylight_duration_hours,
    round(o.sunshine_duration / 3600.0, 2) as sunshine_duration_hours,
    strptime(o.moonrise, '%Y-%m-%dT%H:%M') as moonrise,
    strptime(o.moonset,  '%Y-%m-%dT%H:%M') as moonset,
    o.moon_phase,
    o.uv_index_max,
    round(o.visibility_mean / 1000.0, 2) as visibility_mean_km
from overview as o
left join location as l
    on o."location name" = l.location_name
left join weather_code as w
    on cast(o.weather_code as integer) = w.weather_code
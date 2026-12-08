-- Daily outdoor suitability per location.
-- Grain: one row per location per day.
-- Primary key: (location_id, date)
-- Foreign keys: location_id -> dim_location, weather_code -> dim_weather_code
-- Descriptive columns (location name, bands, weather description) come from the
-- dimensions, not from staging, so the dimensions stay the single source for them.
--
-- suitability_label rules, checked in order:
--   1. severe weather code (freezing drizzle/rain, heavy rain/snow, violent showers,
--      thunderstorms)                                                  -> 'poor'
--   2. feels-like < 10 or > 35 degC, or UV index > 8                   -> 'poor'
--   3. feels-like >= 18 degC and UV index < 4                          -> 'good'
--   4. feels-like or UV index missing                                  -> 'Unassigned'
--   5. anything else                                                   -> 'moderate'

with overview as (
    select * from {{ ref('stg_daily_overview') }}
),

location as (
    select * from {{ ref('dim_location') }}
),

weather_code as (
    select * from {{ ref('dim_weather_code') }}
)

select
    -- keys
    o.location_id,
    o.daily_time                          as date,
    o.weather_code,
    -- from dimensions
    l.location_name,
    l.latitude_band,
    l.longitude_band,
    w.weather_description,
    -- measures
    o.apparent_temperature_mean           as feels_like_celsius,
    cast(o.sunrise  as time)              as sunrise,
    cast(o.sunset   as time)              as sunset,
    cast(o.moonrise as time)              as moonrise,
    cast(o.moonset  as time)              as moonset,
    o.uv_index_max                        as uv_index,
    o.visibility_mean_km,
    case
        when o.weather_code in (56, 57, 65, 66, 67, 75, 82, 86, 95, 96, 97, 99)
            then 'poor'
        when o.apparent_temperature_mean < 10
          or o.apparent_temperature_mean > 35
          or o.uv_index_max > 8
            then 'poor'
        when o.apparent_temperature_mean >= 18
         and o.uv_index_max < 4
            then 'good'
        when o.apparent_temperature_mean is null or o.uv_index_max is null
            then 'Unassigned'
        else 'moderate'
    end as suitability_label
from overview as o
left join location as l
    on o.location_id = l.location_id
left join weather_code as w
    on o.weather_code = w.weather_code

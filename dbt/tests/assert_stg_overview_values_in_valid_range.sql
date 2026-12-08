-- Sanity checks on the converted values in stg_daily_overview.
-- Returns every row that breaks a rule (= test fails). Nulls are allowed (days the API
-- returned no data), so each rule only applies when the values are present.

select
    location_id,
    daily_time,
    case
        when daylight_duration_hours not between 0 and 24      then 'daylight hours outside 0-24'
        when sunshine_duration_hours not between 0 and 24      then 'sunshine hours outside 0-24'
        when sunshine_duration_hours > daylight_duration_hours + 0.1
                                                               then 'more sunshine than daylight'
        when temperature_2m_min > temperature_2m_max           then 'min temperature above max'
        when uv_index_max < 0                                  then 'negative UV index'
        when visibility_mean_km < 0                            then 'negative visibility'
        when sunrise >= sunset                                 then 'sunrise not before sunset'
    end as failed_rule
from {{ ref('stg_daily_overview') }}
where daylight_duration_hours not between 0 and 24
   or sunshine_duration_hours not between 0 and 24
   or sunshine_duration_hours > daylight_duration_hours + 0.1
   or temperature_2m_min > temperature_2m_max
   or uv_index_max < 0
   or visibility_mean_km < 0
   or sunrise >= sunset
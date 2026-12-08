-- Re-checks the suitability rules from the outside: returns every row whose label
-- contradicts the inputs (= test fails).

select
    location_id,
    date,
    weather_code,
    feels_like_celsius,
    uv_index,
    suitability_label
from {{ ref('fct_daily_outdoor_suitability') }}
where
    -- severe weather is always poor
    (weather_code in (56, 57, 65, 66, 67, 75, 82, 86, 95, 96, 97, 99) and suitability_label <> 'poor')
    -- extreme feels-like or high UV is always poor
    or ((feels_like_celsius < 10 or feels_like_celsius > 35 or uv_index > 8)
        and suitability_label <> 'poor')
    -- a good day needs feels-like >= 18 and UV < 4
    or (suitability_label = 'good' and not (feels_like_celsius >= 18 and uv_index < 4))
    -- Unassigned only when an input is missing
    or (suitability_label = 'Unassigned' and feels_like_celsius is not null and uv_index is not null)

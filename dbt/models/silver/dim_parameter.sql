-- One row per API parameter, with the Y/N flags for each table, from the parameter_sheet seed.
-- parameter_id is an MD5 hash of the API parameter name (the natural key), so it stays
-- the same however the seed file is ordered or reloaded.

select
    md5("API parameter")  as parameter_id,
    "Parameter"           as parameter_name,
    "API parameter"       as api_parameter,
    "Soil"                as soil,
    "Heat"                as heat,
    "Water"               as water,
    "Wind"                as wind,
    "Daily Overview"      as daily_overview,
    "Description"         as description
from {{ ref('parameter_sheet') }}

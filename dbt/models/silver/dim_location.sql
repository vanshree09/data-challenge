-- One row per Victorian location, from the victoria_locations seed.
-- location_id is an MD5 hash of the location name (the natural key), so it stays the
-- same however the seed file is ordered or reloaded.

select
    md5("location name")  as location_id,
    "location name"       as location_name,
    latitude,
    longitude,
    "latitude band"       as latitude_band,
    "longitude band"      as longitude_band
from {{ ref('victoria_locations') }}

-- Gold must not lose or duplicate rows when joining the dimensions: one row in
-- fct_daily_outdoor_suitability per row in stg_daily_overview.
-- Returns a row (= test fails) if the counts differ.

with silver as (
    select count(*) as n from {{ ref('stg_daily_overview') }}
),

gold as (
    select count(*) as n from {{ ref('fct_daily_outdoor_suitability') }}
)

select silver.n as silver_rows, gold.n as gold_rows
from silver, gold
where silver.n <> gold.n

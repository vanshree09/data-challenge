-- Silver must not lose or duplicate rows: stg_daily_overview should have exactly one row
-- per bronze overview row. Returns a row (= test fails) if the counts differ.

with bronze as (
    select count(*) as n from {{ source('loop_weather', 'ext_daily_history_overview_data') }}
),

silver as (
    select count(*) as n from {{ ref('stg_daily_overview') }}
)

select bronze.n as bronze_rows, silver.n as silver_rows
from bronze, silver
where bronze.n <> silver.n

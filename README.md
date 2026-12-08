# Victoria Daily Weather Pipeline

An end-to-end, locally run data pipeline that pulls daily weather history for 20
locations across Victoria, Australia from the [Open-Meteo Weather Forecast API](https://open-meteo.com/en/docs),
stores it in DuckDB, and models it with dbt Core into a medallion architecture
(bronze → silver → gold). The gold layer rates each location and day for outdoor
suitability.

No API key is needed.

---

## Architecture

```
Open-Meteo API
      │   fetch_daily_history.py  (Python, incremental)
      ▼
┌──────────────────────────── loop_weather.duckdb ────────────────────────────┐
│ main_bronze   raw API data + reference data                                 │
│   ext_daily_history_soil_data      ext_daily_history_heat_data              │
│   ext_daily_history_water_data     ext_daily_history_wind_data              │
│   ext_daily_history_overview_data  ext_daily_history_run_log                │
│   ext_parameter_data  ext_victoria_locations  ext_weather_codes  (dbt seed) │
│                                                                             │
│ main_silver   cleaned, typed, keyed (dbt)                                   │
│   dim_location   dim_parameter   dim_weather_code   stg_daily_overview      │
│                                                                             │
│ main_gold     business-ready (dbt)                                          │
│   fct_daily_outdoor_suitability                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

Each layer has its own DuckDB schema. dbt names custom schemas
`<profile schema>_<custom schema>`, and the profile schema is `main`, which gives
`main_bronze`, `main_silver` and `main_gold`. The Python script writes its API tables to
`main_bronze`, alongside the dbt seeds. All schemas are created automatically on the first
run, so nothing needs to be set up by hand.

| Layer | Schema | Built by | Tables |
|---|---|---|---|
| Bronze | `main_bronze` | `fetch_daily_history.py` | One `ext_daily_history_<name>_data` table per parameter group (soil, heat, water, wind, overview), each keyed on (`location name`, `daily_time`), plus `ext_daily_history_run_log` |
| Bronze | `main_bronze` | `dbt seed` | `ext_parameter_data`, `ext_victoria_locations`, `ext_weather_codes` from `dbt/seeds/` |
| Silver | `main_silver` | `dbt build` | `dim_location`, `dim_parameter`, `dim_weather_code`, `stg_daily_overview` |
| Gold | `main_gold` | `dbt build` | `fct_daily_outdoor_suitability` |

**Tech stack:** Python 3.9+, pandas, requests, DuckDB, dbt Core with the dbt-duckdb adapter.

---

## Prerequisites

Before running the pipeline, you need:

| Requirement | Used for | Install |
|---|---|---|
| **Python 3.9 or newer**, on your `PATH` | Running `fetch_daily_history.py` | [python.org](https://www.python.org/downloads/) |
| **DuckDB** (Python package) | The local database the whole pipeline writes to | `pip install duckdb` |
| **dbt Core** with the **dbt-duckdb** adapter | Seeds, silver and gold models, tests | `pip install dbt-core dbt-duckdb` |
| **pandas**, **requests**, **tzdata** (Python packages) | API calls and data handling in the script | `pip install pandas requests tzdata` |
| Internet access to `api.open-meteo.com` | Fetching the weather data (no API key needed) | — |

All the Python packages, at the tested versions, are listed in `requirements.txt` and can
be installed in one go (step 2 below). DuckDB is an embedded database, so there's no server
to install or start. The database file `loop_weather.duckdb` is created in the top-level
folder (next to `fetch_daily_history.py`) on the first run, and the script and dbt share it.

Tested with Python 3.9, DuckDB 1.4.5, dbt Core 1.10.23 and dbt-duckdb 1.10.0 on Windows 10.

---

## Run it locally

The repository has two halves: `fetch_daily_history.py` at the top level does the
ingestion, and the `dbt/` folder holds the dbt project. Python commands run from the
top-level folder, and dbt commands run from inside `dbt/`. Start in the top-level folder.
dbt resolves the database path relative to the folder it's run from, so always run dbt
from inside `dbt/`.

**1. (Optional) Create a virtual environment**

```powershell
python -m venv .venv
.venv\Scripts\Activate.ps1
```

**2. Install dependencies**

```powershell
pip install -r requirements.txt
```

**3. Check the dbt connection**

```powershell
cd dbt
dbt debug
```

dbt uses the `profiles.yml` in `dbt/`, so your global `~/.dbt/profiles.yml` is not touched.

**4. Load the reference data (bronze seeds)**

```powershell
dbt seed
```

Still inside `dbt/`.

**5. Pull weather data from the API (bronze)**

```powershell
cd ..
python fetch_daily_history.py
```

The first run makes 5 API requests, one per table, each covering all 20 locations.
Open-Meteo counts each location against its per-minute limit, so the script usually hits
the limit once, waits about a minute and carries on. A first run takes 1–2 minutes.

**6. Build and test silver and gold**

```powershell
cd dbt
dbt build
```

This builds 5 models and runs 66 data tests across the bronze, silver and gold layers.
Run step 5 successfully first: the bronze source tests fail if the API tables don't exist yet.

**7. Look at the result**

```powershell
cd ..
python -c "import duckdb; con = duckdb.connect('loop_weather.duckdb', read_only=True); print(con.sql('select location_name, date, weather_description, feels_like_celsius, uv_index, suitability_label from main_gold.fct_daily_outdoor_suitability order by date desc limit 10').df().to_string(index=False))"
```

Or open `loop_weather.duckdb` in DBeaver or any other DuckDB client.

> **Only one program can write to a DuckDB file at a time.** Disconnect DBeaver, or any
> other client, from `loop_weather.duckdb` before running steps 4–6. Otherwise you'll get
> *"The process cannot access the file because it is being used by another process"*.

To refresh the data later, repeat steps 5 and 6 (the script from the top-level folder, `dbt build` from `dbt/`).

---

## Ingestion: `fetch_daily_history.py`

- **Configuration-driven:** `dbt/seeds/parameter_sheet.csv` has one Y/N column per table
  (Soil, Heat, Water, Wind, Daily Overview). Every parameter flagged `Y` is requested
  for that table. A new Y/N column becomes a new table automatically.
  `dbt/seeds/victoria_locations.csv` lists the locations. dbt loads the same two files as
  seeds, so the script and dbt always use the same reference data.
- **Batched API calls:** one request per table, with every location's coordinates
  comma-separated, so a full run is 5 HTTP requests instead of 100. The API returns one
  response per location, in request order. The script matches them to locations by
  position and checks each returned grid point is within 0.5° of the requested
  coordinates, so a mix-up is caught before loading.
- **Rate limits:** Open-Meteo still counts each location against its per-minute limit.
  On HTTP 429 the script waits 65 seconds and retries, up to 3 times.
- **Incremental:** each successful run is recorded in `ext_daily_history_run_log`.
  The next run pulls only `today − last run date` days for each table:
  - First run: 90 days.
  - Run the next day: 1 day.
  - Run after 10 days: 10 days.
  - Gap over 90 days: prints a warning listing the dates that can't be recovered, then pulls the last 90 days.
- **Already fetched today:** before calling the API, the script compares today with each
  table's last fetched date. If every table was already fetched today, it prints
  `Data for today has been fetched` and exits without making any API calls.
- **History only:** the API needs `forecast_days ≥ 1`, so today's predicted row is
  dropped before loading.
- **Primary key:** every `ext_daily_history_*_data` table is created with
  `PRIMARY KEY ("location name", daily_time)`. The key is checked in two places:
  - **Before loading,** the API records are checked against the key: no empty
    location or date, and no duplicate (location, date) pairs. A table that fails the
    check is not loaded, and the offending rows are printed.
  - **In DuckDB,** loads use `INSERT OR REPLACE` on the key, so re-pulled days replace
    existing rows and duplicates can't get in.
  - If an existing table is missing the key, the script stops before calling the API
    and asks for the table to be dropped and rebuilt.
- **Failure handling:** each table is all-or-nothing.
  - A failed request is printed with its reason, and the run moves on to the next table.
  - So is a failed location match or primary key check.
  - A failed table isn't loaded or logged, so the next run pulls those days again.
  - A summary of tables with issues is printed at the end.
- **Review output:** each run's raw API responses are written to `ext_daily_history_all_data.json`.

---

## dbt models

### Silver

| Model | Grain / key | Notes |
|---|---|---|
| `dim_location` | `location_id` = `md5(location_name)` | From the locations seed |
| `dim_parameter` | `parameter_id` = `md5(api_parameter)` | From the parameter seed |
| `dim_weather_code` | `weather_code` | WMO code → description |
| `stg_daily_overview` | (`location_id`, `daily_time`) | See below |

The surrogate keys are MD5 hashes of each dimension's natural key. They stay the same
however the seed files are ordered or reloaded, and the same location always gets the same ID.

`stg_daily_overview` is built from the overview bronze table:
- **Joins:** adds `location_id` and `location_name` from `dim_location`, and `weather_description` from `dim_weather_code`.
- **Casting:** sunrise, sunset, moonrise and moonset go from text to `TIMESTAMP`, and `daily_time` to `DATE`.
- **Unit conversions:**
  - daylight and sunshine duration: seconds → hours;
  - visibility: metres → km.

### Gold: `fct_daily_outdoor_suitability`

Grain is one row per location per day, keyed on (`location_id`, `date`). The fact is
built on dimension keys, and its descriptive columns come from the dimensions rather than
from staging.

| Column group | Columns |
|---|---|
| Keys | `location_id` → `dim_location`, `date`, `weather_code` → `dim_weather_code` |
| From dimensions | `location_name`, `latitude_band`, `longitude_band`, `weather_description` |
| Measures | `feels_like_celsius`, `uv_index`, `visibility_mean_km`, `sunrise`, `sunset`, `moonrise`, `moonset` (time of day only) |
| Derived | `suitability_label` |

**Rules,** checked in order:

| # | Condition | Label |
|---|---|---|
| 1 | Weather code in (56, 57, 65, 66, 67, 75, 82, 86, 95, 96, 97, 99): freezing drizzle/rain, heavy rain/snow, violent showers, thunderstorms | `poor` |
| 2 | Feels-like < 10 °C or > 35 °C, or UV index > 8 | `poor` |
| 3 | Feels-like ≥ 18 °C and UV index < 4 | `good` |
| 4 | Feels-like or UV index missing | `Unassigned` |
| 5 | Anything else | `moderate` |

### Tests

66 data tests run with `dbt build`, in every layer:

| Layer | Tests |
|---|---|
| Bronze, API tables (`dbt/models/sources.yml`) | (`location name`, `daily_time`) unique and not null on all 5 tables; overview locations must exist in the locations seed; run log not null |
| Bronze, seeds (`dbt/seeds/schema.yml`) | Unique, not-null natural keys (`API parameter`, `location name`, `weather_code`); every Y/N flag column only holds `Y`/`N` |
| Silver (`dbt/models/silver/schema.yml`) | Unique, not-null keys on every dimension; composite key on staging; staging → `dim_location` and `dim_weather_code` relationships |
| Gold (`dbt/models/gold/schema.yml`) | Composite key; `location_id` and `weather_code` → dimension relationships; accepted values for `suitability_label` |
| Singular tests (`dbt/tests/`) | Staging keeps every bronze row; gold keeps every staging row; converted values are in valid ranges (hours 0–24, sunshine ≤ daylight, min ≤ max temperature, sunrise before sunset, no negative UV or visibility); suitability labels match the rules |

---

## Project structure

```
.
├── fetch_daily_history.py        # Ingestion (bronze): API → DuckDB, incremental
├── requirements.txt
├── README.md
├── AI Evidence.pdf               # screenshots of the AI conversations, with descriptions
└── dbt/                          # Transformation (silver, gold) - run dbt from here
    ├── dbt_project.yml           # dbt project config (layer schemas, seed aliases, materializations)
    ├── profiles.yml              # dbt → DuckDB connection (../loop_weather.duckdb, no secrets)
    ├── seeds/                    # Bronze reference data, also read by the Python script
    │   ├── parameter_sheet.csv
    │   ├── victoria_locations.csv
    │   ├── ext_weather_codes.csv
    │   └── schema.yml
    ├── models/
    │   ├── sources.yml           # Bronze API tables written by the Python script
    │   ├── silver/               # dims + stg_daily_overview, with tests
    │   └── gold/                 # fct_daily_outdoor_suitability, with tests
    ├── tests/                    # singular data tests (row-count, value-range, rule checks)
    └── analyses/  macros/  snapshots/   # standard dbt folders (empty)
```

These are generated when you run the pipeline and are not part of the repository
(see `.gitignore`): `loop_weather.duckdb` and `ext_daily_history_all_data.json` in the top-level
folder, and `dbt/target/` and `dbt/logs/`.

---

## AI usage

AI tools were used throughout the build:
- grouping the API parameters and preparing the seed files;
- writing and iterating on the ingestion script;
- designing and testing the dbt models.

`AI Evidence.pdf` has screenshots of the main conversations, in order, each
with a short description of what was asked and what came out of it.

---

## Known limitations

- **Early days are empty:** the forecast endpoint returns no values for roughly the first
  3 weeks of a 90-day look-back. Those rows load with nulls and show as `Unassigned` in gold.
- **One empty parameter:** `updraft_max` (wind) is empty for past days. The API accepts it but returns no data.
- **Only the overview group goes past bronze:** soil, heat, water and wind are ingested
  to bronze but not yet modelled in silver or gold.
- **Locations share the rate limit:** batching cuts the number of HTTP requests, but
  Open-Meteo counts each location separately. A first run therefore usually waits once for
  the per-minute limit to reset.
- **`dim_parameter` isn't joined yet:** it describes the parameters, but no fact uses it
  until the other parameter groups are modelled.
- **One writer at a time:** DuckDB allows only one writer, so close other clients before running the pipeline.

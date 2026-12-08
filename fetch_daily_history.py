"""
Bronze ingestion: fetch daily weather history from the Open-Meteo API for every
Victorian location and load it into DuckDB, one table per parameter group.

Tables (one per Y/N column in dbt/seeds/parameter_sheet.csv):
    ext_daily_history_soil_data, ext_daily_history_heat_data, ext_daily_history_water_data,
    ext_daily_history_wind_data, ext_daily_history_overview_data
    Primary key on every table: ("location name", daily_time)

API calls:
    One request per table, with all locations' coordinates comma-separated, so a full run
    is 5 HTTP requests instead of 100. Responses come back in request order and are matched
    to locations by position, with a check that each returned grid point is near the
    requested one. Open-Meteo still counts each location against its per-minute limit, so
    on HTTP 429 the script waits for the limit to reset and retries.

Incremental logic (per table):
    - Every successful load is recorded in ext_daily_history_run_log with its run date.
    - If every table was already fetched today, the script prints
      "Data for today has been fetched" and exits before calling the API.
    - Otherwise it pulls only the days since the last run: past_days = today - last run date.
      Run tomorrow -> 1 day. Run in 10 days -> 10 days.
    - First run (nothing logged yet) pulls DEFAULT_PAST_DAYS (90).
    - The API can't go back further than MAX_PAST_DAYS (90): a longer gap is capped at 90
      with a warning listing the days that can't be recovered.
    - Today's row is always dropped: the API needs forecast_days >= 1, so today is a prediction.

Reads (the same files dbt loads as seeds):
    dbt/seeds/victoria_locations.csv  -> location name, latitude, longitude
    dbt/seeds/parameter_sheet.csv     -> one Y/N column per table; 'API parameter' values
                                         flagged 'Y' are requested for that table

Writes (same folder as this script):
    loop_weather.duckdb             -> the tables above + ext_daily_history_run_log, all in
                                       schema main_bronze (created if missing; dbt puts its
                                       bronze seeds in the same schema)
    ext_daily_history_all_data.json -> this run's raw API responses, for review
"""

import json
import sys
import time
from datetime import date, datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import duckdb
import pandas as pd
import requests

# ---------------------------------------------------------------- settings

BASE_URL = "https://api.open-meteo.com/v1/forecast"
TIMEZONE = "Australia/Sydney"   # also decides what "today" is
WAIT_SECONDS = 0.5              # pause between API calls
TIMEOUT_SECONDS = 30
RATE_LIMIT_WAIT_SECONDS = 65    # Open-Meteo's per-minute limit resets after a minute
RATE_LIMIT_RETRIES = 3          # retries per request after an HTTP 429

DEFAULT_PAST_DAYS = 90  # first run, when nothing is logged yet
MAX_PAST_DAYS = 90      # furthest back the script will ask the API for
FORECAST_DAYS = 1       # the API can't do 0, so today's row is dropped before loading

# The API snaps each coordinate to its nearest grid point. A returned point further than
# this from the requested one means the responses don't line up with the locations.
MAX_GRID_DISTANCE_DEG = 0.5

# Primary key of every ext_daily_history_*_data table
PRIMARY_KEY = ["location name", "daily_time"]

# parameter_sheet columns that are not table flags
NON_TABLE_COLUMNS = {"Parameter", "API parameter", "Description"}
# Sheet column name -> short name used in the table name
NAME_OVERRIDES = {"Daily Overview": "overview"}

FOLDER = Path(__file__).resolve().parent
SEEDS_FOLDER = FOLDER / "dbt" / "seeds"
DUCKDB_FILE = FOLDER / "loop_weather.duckdb"
JSON_FILE = FOLDER / "ext_daily_history_all_data.json"

# Bronze schema. dbt names custom schemas <profile schema>_<custom schema>, and the
# profile schema is 'main', so dbt's bronze seeds land in main_bronze too.
SCHEMA = "main_bronze"
RUN_LOG_TABLE = "ext_daily_history_run_log"


def qualified(table_name: str) -> str:
    """Schema-qualified, quoted table name, e.g. "main_bronze"."ext_daily_history_soil_data"."""
    return f'"{SCHEMA}"."{table_name}"'


# ---------------------------------------------------------------- configuration

def get_sysdate() -> date:
    """Today's date in the API's timezone."""
    return datetime.now(ZoneInfo(TIMEZONE)).date()


def get_tables(df_parameters: pd.DataFrame) -> dict:
    """Map each table name (ext_daily_history_<name>_data) to its parameter_sheet column."""
    tables = {}
    for column in df_parameters.columns:
        if column in NON_TABLE_COLUMNS:
            continue
        name = NAME_OVERRIDES.get(column, column).strip().lower().replace(" ", "_")
        tables[f"ext_daily_history_{name}_data"] = column
    return tables


def build_parameter_list(df_parameters: pd.DataFrame, column: str) -> str:
    """All 'API parameter' values where `column` is 'Y', joined with commas for the API."""
    flags = df_parameters[column].astype(str).str.strip().str.upper()
    params = df_parameters.loc[flags == "Y", "API parameter"].astype(str).str.strip()
    return ",".join(params)


# ---------------------------------------------------------------- incremental logic

def ensure_run_log(con) -> None:
    """Create the bronze schema and the run log table on the first run."""
    con.execute(f'CREATE SCHEMA IF NOT EXISTS "{SCHEMA}"')
    con.execute(f"""
        CREATE TABLE IF NOT EXISTS {qualified(RUN_LOG_TABLE)} (
            table_name      VARCHAR,
            run_date        DATE,       -- data is complete up to the day before this
            run_timestamp   TIMESTAMP,
            past_days       INTEGER,
            data_from       DATE,
            data_to         DATE,
            rows_loaded     INTEGER,
            locations_ok    INTEGER
        )
    """)


def get_last_run_date(con, table_name: str):
    """Date of the last successful load for this table, or None if it has never been loaded."""
    return con.execute(
        f"SELECT MAX(run_date) FROM {qualified(RUN_LOG_TABLE)} WHERE table_name = ?", [table_name]
    ).fetchone()[0]


def get_past_days(table_name: str, last_run_date, sysdate: date) -> int:
    """
    How many past days to request for this table (0 = already fetched today).
    Prints a warning when the gap is longer than the API allows.
    """
    if last_run_date is None:
        print(f"[FIRST RUN] {table_name} | nothing loaded yet, pulling {DEFAULT_PAST_DAYS} days")
        return DEFAULT_PAST_DAYS

    gap = (sysdate - last_run_date).days
    if gap <= 0:
        print(f"[UP TO DATE] {table_name} | already fetched today ({last_run_date})")
        return 0

    if gap > MAX_PAST_DAYS:
        lost_to = sysdate - timedelta(days=MAX_PAST_DAYS + 1)
        print(
            f"[WARNING] {table_name} | {gap} days since the last pull on {last_run_date}, "
            f"which is more than {MAX_PAST_DAYS} days.\n"
            f"          Data beyond {MAX_PAST_DAYS} days cannot be extracted: "
            f"{last_run_date} to {lost_to} ({gap - MAX_PAST_DAYS} days) will be missing. "
            f"Pulling the last {MAX_PAST_DAYS} days only."
        )
        return MAX_PAST_DAYS

    print(f"[INCREMENTAL] {table_name} | last run {last_run_date}, pulling {gap} day(s)")
    return gap


# ---------------------------------------------------------------- API

def fetch(table_name: str, api_params: dict):
    """
    Call the API once for every location of a table (comma-separated latitude/longitude).
    Returns (list of per-location responses, None) on success or (None, reason) on failure.
    """
    url = requests.Request("GET", BASE_URL, params=api_params).prepare().url
    print(f"[URL] {table_name} | {url}")

    try:
        # Open-Meteo counts every location in a request against its per-minute limit,
        # so a batched run can hit HTTP 429. Wait for the limit to reset and retry.
        for attempt in range(1, RATE_LIMIT_RETRIES + 2):
            response = requests.get(url, timeout=TIMEOUT_SECONDS)
            if response.status_code != 429 or attempt > RATE_LIMIT_RETRIES:
                break
            print(f"[RATE LIMIT] {table_name} | waiting {RATE_LIMIT_WAIT_SECONDS}s "
                  f"before retry {attempt} of {RATE_LIMIT_RETRIES}")
            time.sleep(RATE_LIMIT_WAIT_SECONDS)

        response.raise_for_status()
        json_output = response.json()
    except requests.exceptions.HTTPError as err:
        # Open-Meteo returns {"error": true, "reason": "..."} on bad requests
        try:
            reason = response.json().get("reason", str(err))
        except ValueError:
            reason = str(err)
        print(f"[FAILED] {table_name} | {reason}")
        return None, reason
    except (requests.exceptions.RequestException, ValueError) as err:
        print(f"[FAILED] {table_name} | {err}")
        return None, str(err)

    # One location returns a single object, several return a list in request order
    responses = json_output if isinstance(json_output, list) else [json_output]
    print(f"[OK] {table_name} | {len(responses)} location(s) returned")
    return responses, None


def match_responses_to_locations(responses: list, df_location: pd.DataFrame):
    """
    Pair each API response with its location (responses come back in request order).
    Checks the count matches and that each response's grid point is within
    MAX_GRID_DISTANCE_DEG of the requested coordinates, so a mix-up can't go unnoticed.
    Returns (list of entries, None) or (None, reason).
    """
    if len(responses) != len(df_location):
        return None, f"expected {len(df_location)} locations, API returned {len(responses)}"

    entries = []
    for (_, location), response in zip(df_location.iterrows(), responses):
        if (abs(response["latitude"] - location["latitude"]) > MAX_GRID_DISTANCE_DEG
                or abs(response["longitude"] - location["longitude"]) > MAX_GRID_DISTANCE_DEG):
            return None, (f"response for {location['location name']} is at "
                          f"({response['latitude']}, {response['longitude']}), too far from "
                          f"({location['latitude']}, {location['longitude']})")
        entries.append({"location name": location["location name"], **response})
    return entries, None


# ---------------------------------------------------------------- transform + checks

def build_history_dataframe(entries: list, sysdate: date) -> pd.DataFrame:
    """
    Flatten one table's API responses into one row per location per day.
    Keeps the location name as the identifier and drops today's (predicted) row.
    """
    frames = []
    for entry in entries:
        df = pd.DataFrame(entry["daily"]).rename(columns={"time": "daily_time"})
        df.insert(0, "location name", entry["location name"])
        frames.append(df)

    if not frames:
        return pd.DataFrame()

    df_all = pd.concat(frames, ignore_index=True)
    df_all["daily_time"] = pd.to_datetime(df_all["daily_time"]).dt.date  # store as DATE
    return df_all[df_all["daily_time"] < sysdate].reset_index(drop=True)


def check_primary_key(df: pd.DataFrame, table_name: str) -> bool:
    """
    Check the API records against the table's primary key before loading:
    no empty key values and no duplicate (location name, daily_time) pairs.
    Prints the offending rows and returns False if the check fails.
    """
    null_keys = df[df[PRIMARY_KEY].isna().any(axis=1)]
    duplicate_keys = df[df.duplicated(subset=PRIMARY_KEY, keep=False)]

    if null_keys.empty and duplicate_keys.empty:
        print(f"[PK CHECK OK] {table_name} | {len(df)} rows, keys unique and not null")
        return True

    if not null_keys.empty:
        print(f"[PK CHECK FAILED] {table_name} | {len(null_keys)} row(s) with an empty key:")
        print(null_keys[PRIMARY_KEY].head(10).to_string(index=False))
    if not duplicate_keys.empty:
        print(f"[PK CHECK FAILED] {table_name} | {len(duplicate_keys)} row(s) with a duplicate key:")
        print(duplicate_keys[PRIMARY_KEY].head(10).to_string(index=False))
    return False


# ---------------------------------------------------------------- DuckDB load

def table_exists(con, table_name: str) -> bool:
    """True if the table exists in the bronze schema."""
    return con.execute(
        "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = ? AND table_name = ?",
        [SCHEMA, table_name],
    ).fetchone()[0] > 0


def has_primary_key(con, table_name: str) -> bool:
    """True if the bronze table's primary key is exactly PRIMARY_KEY."""
    rows = con.execute(
        "SELECT constraint_column_names FROM duckdb_constraints() "
        "WHERE schema_name = ? AND table_name = ? AND constraint_type = 'PRIMARY KEY'",
        [SCHEMA, table_name],
    ).fetchall()
    return any(list(cols) == PRIMARY_KEY for (cols,) in rows)


def create_history_table(con, table_name: str) -> None:
    """
    Create the table from the columns of df_view (registered by the caller),
    with PRIMARY KEY ("location name", daily_time).
    """
    columns = con.execute("DESCRIBE SELECT * FROM df_view").fetchall()
    column_ddl = ",\n    ".join(f'"{name}" {col_type}' for name, col_type, *_ in columns)
    key_ddl = ", ".join(f'"{c}"' for c in PRIMARY_KEY)
    con.execute(f"CREATE TABLE {qualified(table_name)} (\n    {column_ddl},\n    PRIMARY KEY ({key_ddl})\n)")
    print(f"[CREATED] {SCHEMA}.{table_name} | primary key ({key_ddl})")


def upsert_to_duckdb(con, df: pd.DataFrame, table_name: str) -> None:
    """
    Load the rows into the table. New (location, day) rows are added and rows that
    already exist are replaced, using the primary key (INSERT OR REPLACE).
    """
    con.register("df_view", df)
    try:
        con.execute("BEGIN TRANSACTION")
        if not table_exists(con, table_name):
            create_history_table(con, table_name)
        con.execute(f"INSERT OR REPLACE INTO {qualified(table_name)} BY NAME SELECT * FROM df_view")
        con.execute("COMMIT")
    except Exception:
        con.execute("ROLLBACK")
        raise
    finally:
        con.unregister("df_view")

    total = con.execute(f"SELECT COUNT(*) FROM {qualified(table_name)}").fetchone()[0]
    print(f"[LOADED] {SCHEMA}.{table_name} | {len(df)} rows loaded, {total} rows in table")


def log_run(con, table_name: str, sysdate: date, past_days: int, df: pd.DataFrame,
            locations_ok: int) -> None:
    """Record a successful load, so the next run knows where to start."""
    con.execute(
        f"INSERT INTO {qualified(RUN_LOG_TABLE)} VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
        [
            table_name,
            sysdate,
            datetime.now(ZoneInfo(TIMEZONE)).replace(tzinfo=None),
            past_days,
            df["daily_time"].min(),
            df["daily_time"].max(),
            len(df),
            locations_ok,
        ],
    )


# ---------------------------------------------------------------- main

def main() -> None:
    df_location = pd.read_csv(SEEDS_FOLDER / "victoria_locations.csv")
    df_parameters = pd.read_csv(SEEDS_FOLDER / "parameter_sheet.csv")
    sysdate = get_sysdate()

    tables = get_tables(df_parameters)
    parameter_lists = {t: build_parameter_list(df_parameters, col) for t, col in tables.items()}

    # Open DuckDB first, so a locked file stops the run before any API calls
    try:
        con = duckdb.connect(str(DUCKDB_FILE))
    except duckdb.IOException as err:
        print(f"[ERROR] Cannot open {DUCKDB_FILE.name}. Is it open in DBeaver or another program?\n{err}")
        sys.exit(1)

    with con:
        ensure_run_log(con)
        print(f"=== Run date: {sysdate} ===")

        # Existing tables must already have the expected primary key, otherwise
        # INSERT OR REPLACE can't de-duplicate. Stop before calling the API.
        for table_name in tables:
            if table_exists(con, table_name) and not has_primary_key(con, table_name):
                print(f"[ERROR] {table_name} exists without PRIMARY KEY "
                      f"({', '.join(PRIMARY_KEY)}). Drop the table and re-run to rebuild it.")
                sys.exit(1)

        # Compare today with the last fetched date of each table, before any API calls
        past_days = {t: get_past_days(t, get_last_run_date(con, t), sysdate) for t in tables}
        tables_to_pull = [t for t in tables if past_days[t] > 0]
        if not tables_to_pull:
            print("\nData for today has been fetched")
            sys.exit(0)

        # Call the API: ONE request per table, with every location's coordinates
        # comma-separated (5 calls in total instead of 5 x 20)
        latitudes = ",".join(str(v) for v in df_location["latitude"])
        longitudes = ",".join(str(v) for v in df_location["longitude"])

        combined = {}  # table -> list of per-location responses (with location name)
        issues = {}    # table -> reason it was not loaded

        for table_name in tables_to_pull:
            api_params = {
                "latitude": latitudes,
                "longitude": longitudes,
                "daily": parameter_lists[table_name],
                "timezone": TIMEZONE,
                "past_days": past_days[table_name],
                "forecast_days": FORECAST_DAYS,
            }

            responses, reason = fetch(table_name, api_params)
            if responses is not None:
                entries, reason = match_responses_to_locations(responses, df_location)
                if entries is not None:
                    combined[table_name] = entries
            if reason:
                issues[table_name] = reason

            time.sleep(WAIT_SECONDS)

        # This run's raw responses in a single file, for review
        with open(JSON_FILE, "w", encoding="utf-8") as f:
            json.dump(combined, f, indent=2)
        print(f"\nRaw API responses saved -> {JSON_FILE.name}")

        # Per table: flatten -> check primary key -> load -> log.
        # A table is all-or-nothing: it is only logged when every location loaded,
        # so a failed table is pulled again on the next run.
        for table_name, entries in combined.items():
            print(f"\n=== {table_name}: {len(entries)} locations ===")
            df_table = build_history_dataframe(entries, sysdate)

            if df_table.empty:
                issues[table_name] = "no data returned, table not written"
                continue

            if not check_primary_key(df_table, table_name):
                issues[table_name] = "primary key check failed, table not loaded"
                continue

            upsert_to_duckdb(con, df_table, table_name)
            log_run(con, table_name, sysdate, past_days[table_name], df_table, len(entries))

        # Summary of tables with issues
        print("\n=== Tables with issues ===")
        if not issues:
            print("None - every table loaded.")
        for table_name, reason in issues.items():
            print(f"{table_name}: {reason} (not logged, will be pulled again next run)")


if __name__ == "__main__":
    main()

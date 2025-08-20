import os
import pandas as pd
import psycopg2
from io import StringIO
from typing import List

# =========================
# Database connection
# =========================
DB_PARAMS = {
    "host": "db.dznwitnvhigmzjagvavn.supabase.co",
    "database": "postgres",
    "user": "postgres",
    "password": "Football1!",
    "port": 5432
}

# =========================
# Utilities
# =========================
def get_sql_type(dtype):
    if pd.api.types.is_integer_dtype(dtype):
        return 'INTEGER'
    elif pd.api.types.is_float_dtype(dtype):
        return 'DOUBLE PRECISION'
    elif pd.api.types.is_datetime64_any_dtype(dtype):
        return 'TIMESTAMP'
    elif pd.api.types.is_bool_dtype(dtype):
        return 'BOOLEAN'
    else:
        return 'TEXT'

# =========================
# Load Excel files
# =========================
def load_excel_files(base_path, year, week):
    target_directory = os.path.join(base_path, year, week)
    dataframes = {}

    print(f"\nDebug info:")
    print(f"Target directory: {target_directory}")
    print(f"Directory exists: {os.path.exists(target_directory)}")

    if not os.path.exists(target_directory):
        print(f"Directory not found: {target_directory}")
        return dataframes

    files_in_dir = os.listdir(target_directory)
    print(f"Files found in directory:")
    for file in files_in_dir:
        print(f"- {file}")

    for file_name in files_in_dir:
        if file_name.startswith('~$'):
            print(f"Skipping temporary file: {file_name}")
            continue

        if file_name.endswith((".xlsx", ".xls")):
            file_path = os.path.join(target_directory, file_name)
            try:
                print(f"\nAttempting to load: {file_name}")
                print(f"Full path: {file_path}")
                df = pd.read_excel(file_path, engine='openpyxl')
                df.columns = df.columns.str.lower().str.replace(' ', '', regex=False).str.rstrip('.')

                if 'playerid' in df.columns:
                    df['playerid'] = df['playerid'].astype(str)

                key_name = os.path.splitext(file_name)[0]
                dataframes[key_name] = df
                print(f"Successfully loaded: {file_name} into DataFrame '{key_name}'")
            except Exception as e:
                print(f"Error loading {file_name}: {e}")
                print(f"Error type: {type(e).__name__}")
                raise

    return dataframes

# =========================
# Populate Team IDs
# =========================
def populate_team_ids(dataframes):
    team_mapping = {
        "Arizona Cardinals": "ARI", "Phoenix Cardinals": "ARI",
        "Atlanta Falcons": "ATL", "Baltimore Ravens": "BAL",
        "Buffalo Bills": "BUF", "Carolina Panthers": "CAR",
        "Chicago Bears": "CHI", "Cincinnati Bengals": "CIN",
        "Cleveland Browns": "CLE", "Dallas Cowboys": "DAL",
        "Denver Broncos": "DEN", "Detroit Lions": "DET",
        "Houston Texans": "HOU", "Houston Oilers": "HOU",
        "Jacksonville Jaguars": "JAX", "Kansas City Chiefs": "KAN",
        "Los Angeles Chargers": "LAC", "San Diego Chargers": "SDG",
        "Los Angeles Rams": "LAR", "St. Louis Rams": "STL",
        "Miami Dolphins": "MIA", "Minnesota Vikings": "MIN",
        "New Orleans Saints": "NOR", "New York Giants": "NYG",
        "New York Jets": "NYJ", "Philadelphia Eagles": "PHI",
        "Pittsburgh Steelers": "PIT", "San Francisco 49ers": "SFO",
        "Seattle Seahawks": "SEA", "St. Louis Cardinals": "ARI",
        "Tennessee Titans": "TEN", "Washington Commanders": "WAS",
        "Washington Football Team": "WAS", "Washington Redskins": "WAS",
        "Baltimore Colts": "IND", "Indianapolis Colts": "IND",
        "Las Vegas Raiders": "LVR", "Oakland Raiders": "OAK",
        "Green Bay Packers": "GNB", "Tampa Bay Buccaneers": "TAM",
        "New England Patriots": "NWE"
    }

    player_table_keys = [
        'Player_Offense_Stats', 'Player_Defense_Stats',
        'Rushing_Stats', 'Passing_Stats', 'Receiving_Stats',
        'Returns_Stats', 'Kicking_Stats', 'Defense_Stats'
    ]

    for file_name, df in dataframes.items():
        if not any(k in file_name for k in player_table_keys):
            continue

        if 'team' in df.columns and 'teamid' not in df.columns:
            df.rename(columns={'team': 'teamid'}, inplace=True)

        if 'awayteam' in df.columns and 'awayteamid' not in df.columns:
            df['awayteamid'] = df['awayteam'].map(team_mapping).fillna(df['awayteam'])
        if 'hometeam' in df.columns and 'hometeamid' not in df.columns:
            df['hometeamid'] = df['hometeam'].map(team_mapping).fillna(df['hometeam'])

        print(f"Populated/normalized team IDs for: {file_name}")

    return dataframes

# =========================
# Assign Game Summary IDs
# =========================
def assign_gamesummary_ids(dataframes):
    for file_name, df in dataframes.items():
        required = ['season', 'week', 'awayteamid', 'hometeamid']
        if not all(col in df.columns for col in required):
            print(f"Skipping gamesummaryid build for {file_name}: missing {', '.join([c for c in required if c not in df.columns])}")
            continue

        df['gamesummaryid'] = (
            "gs-" +
            df['season'].astype(str) +
            df['week'].astype(str).str.zfill(2) +
            df['awayteamid'].astype(str) +
            df['hometeamid'].astype(str)
        )
        print(f"Assigned 'gamesummaryid' for: {file_name}")

    return dataframes

# =========================
# Dynamic type conversion
# =========================
def dynamic_type_conversion(df, target_table, db_params):
    try:
        with psycopg2.connect(**db_params) as conn:
            with conn.cursor() as cursor:
                cursor.execute("""
                    SELECT column_name, data_type
                    FROM information_schema.columns
                    WHERE table_schema = 'stats' AND table_name = %s
                """, (target_table,))
                schema = cursor.fetchall()

        type_map = {
            'integer': 'int', 'bigint': 'int', 'smallint': 'int',
            'double precision': 'float', 'real': 'float', 'numeric': 'float',
            'text': 'str', 'character varying': 'str',
            'boolean': 'bool',
            'timestamp without time zone': 'datetime64[ns]'
        }

        out = df.copy()
        for col, pg_type in schema:
            if col in out.columns:
                as_type = type_map.get(pg_type, 'str')
                try:
                    if as_type == 'int':
                        out[col] = pd.to_numeric(out[col], errors='coerce').fillna(0).astype(int)
                    elif as_type == 'float':
                        out[col] = pd.to_numeric(out[col], errors='coerce')
                    elif as_type == 'bool':
                        out[col] = out[col].astype(bool)
                    elif as_type == 'datetime64[ns]':
                        out[col] = pd.to_datetime(out[col], errors='coerce')
                    else:
                        out[col] = out[col].astype(str)
                except Exception as e:
                    print(f"[dynamic_type_conversion] {target_table}.{col} -> {pg_type} failed: {e}")
        return out
    except Exception as e:
        print(f"[dynamic_type_conversion] warning: {e}")
        return df

# =========================
# Load to Postgres
# =========================
def load_to_postgres(dataframes, year, week):
    table_mapping = {
        'Player_Offense_Stats': 'offense',
        'Player_Defense_Stats': 'defense',
        'Rushing_Stats':        'rushing',
        'Passing_Stats':        'passing',
        'Receiving_Stats':      'receiving',
        'Returns_Stats':        'returns',
        'Kicking_Stats':        'kicking',
        'Defense_Stats':        'defense_advanced',
    }

    try:
        with psycopg2.connect(**DB_PARAMS) as conn:
            conn.autocommit = False
            with conn.cursor() as cursor:
                cursor.execute("SET search_path TO stats;")
                print("\nStarting player-tables load (INSERT only) ...")
                print("Available dataframes:", list(dataframes.keys()))

                # Loop through all DataFrames and map them exactly
                for df_name, df in dataframes.items():
                    matched_key = None
                    for key, target_table in table_mapping.items():
                        if df_name.endswith(key):  # 🛠 safer matching (file name ends with key)
                            matched_key = key
                            break

                    if not matched_key:
                        print(f"Skipping {df_name} - no matching table mapping")
                        continue

                    target_table = table_mapping[matched_key]
                    print(f"\nProcessing {df_name} -> {target_table}  (rows={len(df)})")

                    # Validate required columns
                    for col in ['season', 'week', 'awayteamid', 'hometeamid']:
                        if col not in df.columns:
                            raise ValueError(f"{df_name}: missing required column '{col}'")

                    if 'playerid' in df.columns:
                        df['playerid'] = df['playerid'].astype(str)

                    if 'gamesummaryid' not in df.columns:
                        df['gamesummaryid'] = (
                            "gs-" +
                            df['season'].astype(str) +
                            df['week'].astype(str).str.zfill(2) +
                            df['awayteamid'].astype(str) +
                            df['hometeamid'].astype(str)
                        )

                    df = dynamic_type_conversion(df, target_table, DB_PARAMS)

                    # Add missing columns dynamically
                    cursor.execute(f"""
                        SELECT column_name FROM information_schema.columns
                        WHERE table_schema = 'stats' AND table_name = %s
                    """, (target_table,))
                    existing_columns = {r[0] for r in cursor.fetchall()}
                    missing_columns = set(df.columns) - existing_columns

                    if missing_columns:
                        print(f"Adding missing columns to {target_table}: {sorted(missing_columns)}")
                        for col in missing_columns:
                            sql_type = get_sql_type(df[col].dtype)
                            cursor.execute(f'ALTER TABLE stats."{target_table}" ADD COLUMN "{col}" {sql_type}')

                    # Temporary table for COPY
                    temp_table = f'temp_{target_table}'
                    cursor.execute(f'DROP TABLE IF EXISTS "{temp_table}"')
                    cursor.execute(f'CREATE TABLE "{temp_table}" (LIKE stats."{target_table}" INCLUDING ALL)')

                    output = StringIO()
                    df.to_csv(output, sep='\t', header=False, index=False, na_rep='\\N')
                    output.seek(0)
                    cursor.copy_from(output, temp_table, null='\\N', columns=list(df.columns))

                    columns_str = ', '.join([f'"{c}"' for c in df.columns])
                    cursor.execute(f'''
                        INSERT INTO stats."{target_table}" ({columns_str})
                        SELECT {columns_str}
                        FROM "{temp_table}"
                    ''')

                    cursor.execute(f'DROP TABLE IF EXISTS "{temp_table}"')
                    conn.commit()
                    print(f"✅ Successfully loaded {target_table}")

                print(f"\n✅ All player tables loaded for Year {year}, Week {week}")

    except Exception as e:
        print(f"\n❌ Error loading player tables to PostgreSQL: {str(e)}")
        if 'conn' in locals():
            conn.rollback()
        raise

# =========================
# High-level ETL
# =========================
def load_stats_to_postgres(dataframes, year, week):
    load_to_postgres(dataframes, year, week)

def transform_stats(base_path: str, year: str, week: str):
    dfs = load_excel_files(base_path, year, week)
    dfs = populate_team_ids(dfs)
    dfs = assign_gamesummary_ids(dfs)

    for key, df in dfs.items():
        if any(k in key for k in ['Player_Offense_Stats','Player_Defense_Stats',
                                  'Rushing_Stats','Passing_Stats','Receiving_Stats',
                                  'Returns_Stats','Kicking_Stats','Defense_Stats']):
            print(f"\nPreview '{key}':")
            print(df.head())

    return dfs

def process_multiple_periods(base_directory: str, years: List[str], weeks: List[int]) -> None:
    for year in years:
        for week in weeks:
            week_str = f"Week_{week}"
            print(f"\n{'='*50}")
            print(f"Starting process for Year: {year}, Week: {week_str}")
            print(f"{'='*50}")

            transformed_data = transform_stats(base_path=base_directory, year=year, week=week_str)
            if transformed_data:
                load_stats_to_postgres(dataframes=transformed_data, year=year, week=week)
                print(f"\nCompleted process for Year {year} Week {week_str}")
            else:
                raise RuntimeError(f"Transformation failed for Year {year}, Week {week_str}")

# =========================
# Entrypoint
# =========================
if __name__ == "__main__":
    base_directory = r"C:\NFLStats\data"
    years_to_process = ["2011"]
    weeks_to_process = list(range(1, 23))  # Only Week_22

    process_multiple_periods(
        base_directory=base_directory,
        years=years_to_process,
        weeks=weeks_to_process
    )

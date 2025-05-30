from prefect import flow, task
import os
import pandas as pd
import psycopg2
from sqlalchemy import create_engine
from io import StringIO
import time

# Base URL and save path
save_path = r"C:\NFLStats\data"

# Team mapping dictionary
TEAM_MAPPING = {
    "Arizona Cardinals": "ARI",
        "Phoenix Cardinals": "ARI",
        "Atlanta Falcons": "ATL",
        "Baltimore Ravens": "BAL",
        "Buffalo Bills": "BUF",
        "Carolina Panthers": "CAR",
        "Chicago Bears": "CHI",
        "Cincinnati Bengals": "CIN",
        "Cleveland Browns": "CLE",
        "Dallas Cowboys": "DAL",
        "Denver Broncos": "DEN",
        "Detroit Lions": "DET",
        "Houston Texans": "HOU",
        "Houston Oilers": "HOU",
        "Jacksonville Jaguars": "JAX",
        "Kansas City Chiefs": "KAN",
        "Los Angeles Chargers": "LAC",
        "San Diego Chargers": "SDG",
        "Los Angeles Rams": "LAR",
        "St. Louis Rams": "STL",
        "Miami Dolphins": "MIA",
        "Minnesota Vikings": "MIN",
        "New Orleans Saints": "NOR",
        "New York Giants": "NYG",
        "New York Jets": "NYJ",
        "Philadelphia Eagles": "PHI",
        "Pittsburgh Steelers": "PIT",
        "San Francisco 49ers": "SFO",
        "Seattle Seahawks": "SEA",
        "St. Louis Cardinals": "ARI",
        "Tennessee Titans": "TEN",
        "Washington Commanders": "WAS",
        "Washington Football Team": "WAS",
        "Washington Redskins": "WAS",
        "Baltimore Colts": "IND",
        "Indianapolis Colts": "IND",
        "Las Vegas Raiders": "LVR",
        "Oakland Raiders": "OAK",
        "Green Bay Packers": "GNB",
        "Tampa Bay Buccaneers": "TAM",
        "New England Patriots": "NWE"
}

# Database connection parameters
DB_PARAMS = {
    "host": "db.dznwitnvhigmzjagvavn.supabase.co",
    "database": "postgres",
    "user": "postgres",
    "password": "Football1!",
    "port": 5432
}

@task
def load_expected_points_files(base_path, season, week):
    """Load Expected Points Excel files from the specified directory."""
    target_directory = os.path.join(base_path, str(season), f"Week_{week}")
    dataframes = {}

    if not os.path.exists(target_directory):
        print(f"Directory not found: {target_directory}")
        return dataframes

    for file_name in os.listdir(target_directory):
        # Skip temporary or system files
        if "$" in file_name or not file_name.endswith(".xlsx"):
            print(f"Skipping file: {file_name}")
            continue

        if "ExpectedPoints" in file_name:
            file_path = os.path.join(target_directory, file_name)
            try:
                df = pd.read_excel(file_path, engine='openpyxl')
                df.columns = df.columns.str.strip().str.lower().str.replace(' ', '_')
                dataframes[file_name] = df
            except Exception as e:
                print(f"Error loading {file_name}: {e}")

    return dataframes

@task
def transform_expected_points(dataframes):
    """Transform Expected Points DataFrames: map team IDs and create game summary IDs."""
    transformed_dataframes = {}

    for file_name, df in dataframes.items():
        # Map team IDs using the correct column names from Excel
        if 'away_team' in df.columns:
            df['awayteamid'] = df['away_team'].map(TEAM_MAPPING)
            print(f"Mapped Away Teams for {file_name}:\n", df[['away_team', 'awayteamid']].head())
        if 'home_team' in df.columns:
            df['hometeamid'] = df['home_team'].map(TEAM_MAPPING)
            print(f"Mapped Home Teams for {file_name}:\n", df[['home_team', 'hometeamid']].head())

        # Log and drop rows with unmapped teams
        if df['awayteamid'].isna().any():
            print(f"Unmapped Away Teams in {file_name}:\n", df[df['awayteamid'].isna()][['away_team']])
        if df['hometeamid'].isna().any():
            print(f"Unmapped Home Teams in {file_name}:\n", df[df['hometeamid'].isna()][['home_team']])
        df = df.dropna(subset=['awayteamid', 'hometeamid'])

        # Create game summary ID
        if {'season', 'week', 'awayteamid', 'hometeamid'}.issubset(df.columns):
            df['gamesummaryid'] = (
                "gs-" +
                df['season'].astype(str) +
                df['week'].astype(str).str.zfill(2) +
                df['awayteamid'] +
                df['hometeamid']
            )
            print(f"Created Game Summary IDs for {file_name}:\n", df[['gamesummaryid']].head())

        transformed_dataframes[file_name] = df

    return transformed_dataframes

@task
def get_sql_type(dtype):
    """Map pandas dtypes to PostgreSQL data types."""
    if pd.api.types.is_integer_dtype(dtype):
        return 'INTEGER'
    elif pd.api.types.is_float_dtype(dtype):
        return 'DOUBLE PRECISION'
    elif pd.api.types.is_bool_dtype(dtype):
        return 'BOOLEAN'
    elif pd.api.types.is_datetime64_any_dtype(dtype):
        return 'TIMESTAMP'
    else:
        return 'TEXT'

@task
def check_existing_records(df, target_table, conn):
    """Check for existing records in the database based on gamesummaryid."""
    existing_records = set()
    
    with conn.cursor() as cursor:
        # Get all existing gamesummaryids for the dataframe's season and week
        game_ids = tuple(df['gamesummaryid'].unique())
        if game_ids:
            cursor.execute(f"""
                SELECT gamesummaryid 
                FROM stats.{target_table} 
                WHERE gamesummaryid IN %s
            """, (game_ids,))
            existing_records = {row[0] for row in cursor.fetchall()}
    
    if existing_records:
        duplicate_games = df[df['gamesummaryid'].isin(existing_records)]
        error_message = (
            f"Found {len(existing_records)} existing records:\n"
            f"Game IDs: {sorted(existing_records)}\n"
            f"Details:\n{duplicate_games[['gamesummaryid', 'season', 'week', 'awayteamid', 'hometeamid']].to_string()}"
        )
        raise ValueError(error_message)
    
    return len(existing_records) == 0

@task
def load_to_postgres(dataframes, target_table):
    """Load transformed data into PostgreSQL, checking for duplicates first."""
    try:
        with psycopg2.connect(**DB_PARAMS) as conn:
            conn.autocommit = False
            
            for file_name, df in dataframes.items():
                print(f"Processing file: {file_name}")
                
                # Check for existing records before proceeding
                if 'gamesummaryid' in df.columns:
                    check_existing_records(df, target_table, conn)
                
                with conn.cursor() as cursor:
                    # Check for existing columns
                    cursor.execute(f"""
                        SELECT column_name
                        FROM information_schema.columns
                        WHERE table_schema = 'stats' AND table_name = %s
                    """, (target_table,))
                    existing_columns = {row[0] for row in cursor.fetchall()}
                    missing_columns = set(df.columns) - existing_columns

                    # Add missing columns
                    for column in missing_columns:
                        sql_type = get_sql_type(df[column].dtype)
                        cursor.execute(f"""
                            ALTER TABLE stats.{target_table}
                            ADD COLUMN "{column}" {sql_type}
                        """)

                    # Create temp table
                    temp_table = f"temp_{target_table}"
                    cursor.execute(f'DROP TABLE IF EXISTS "{temp_table}"')
                    cursor.execute(f"""
                        CREATE TABLE "{temp_table}" (LIKE stats.{target_table} INCLUDING ALL)
                    """)

                    # Copy data to temp table
                    output = StringIO()
                    df.to_csv(output, sep='\t', header=False, index=False, na_rep='\\N')
                    output.seek(0)
                    cursor.copy_from(
                        file=output,
                        table=temp_table,
                        null='\\N',
                        columns=df.columns
                    )

                    # Insert data into target table
                    cursor.execute(f"""
                        INSERT INTO stats.{target_table}
                        SELECT * FROM "{temp_table}"
                        ON CONFLICT DO NOTHING
                    """)

                    # Drop temp table
                    cursor.execute(f'DROP TABLE IF EXISTS "{temp_table}"')

                # Commit after each file is processed
                conn.commit()
                print(f"Successfully loaded {len(df)} records from {file_name}")
                
    except ValueError as e:
        print(f"Duplicate records found: {e}")
        if 'conn' in locals():
            conn.rollback()
        raise
    except Exception as e:
        print(f"Error loading data to PostgreSQL: {e}")
        if 'conn' in locals():
            conn.rollback()
        raise

@flow(name="Load Expected Points to PostgreSQL")
def expected_points_etl(base_path, season, week):
    """ETL flow for loading Expected Points data to PostgreSQL."""
    dataframes = load_expected_points_files(base_path, season, week)
    if not dataframes:
        raise RuntimeError(f"No Expected Points files found for Season {season}, Week {week}")

    transformed_dataframes = transform_expected_points(dataframes)
    if not transformed_dataframes:
        raise RuntimeError(f"Transformation failed for Season {season}, Week {week}")

    load_to_postgres(transformed_dataframes, "expectedpoints")

if __name__ == "__main__":
    base_directory = r"C:\\NFLStats\\data"
    years_to_process = [2024]
    weeks_to_process = list(range(14, 15))

    for year in years_to_process:
        for week in weeks_to_process:
            expected_points_etl(base_directory, year, week)
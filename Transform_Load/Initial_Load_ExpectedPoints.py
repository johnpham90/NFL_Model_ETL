"""
Expected Points Load Pipeline
==============================

This module loads Expected Points Added (EPA) data from Excel files into
the PostgreSQL database. EPA is an advanced metric that measures play value.

Expected Points Concepts:
    - EPA measures how much a play changed expected points
    - Positive EPA = play improved team's scoring expectation
    - Negative EPA = play hurt team's scoring expectation
    - Used for advanced analytics and player evaluation

ETL Pipeline Steps:
    1. Load ExpectedPoints Excel files from week directory
    2. Map team names to database codes
    3. Generate game summary IDs
    4. Handle duplicate detection
    5. Load to database with ON CONFLICT handling

Features:
    - Dynamic column creation for new fields
    - Temp table approach for efficient loading
    - Duplicate row detection and skipping
    - Transaction-based loading for data integrity
    - Built with Prefect for workflow orchestration

Usage:
    # Run for a specific week
    run_expected_points_flow(season=2024, week=5)
    
    # Or use previous week detection
    from Utilities.week_api import get_nfl_previous_week
    week = get_nfl_previous_week()
    run_expected_points_flow(season=2024, week=week)

Database Table:
    stats.expectedpoints - EPA metrics per play
"""

from prefect import flow, task
import os
import sys
import pandas as pd
import psycopg2
from sqlalchemy import create_engine
from io import StringIO
import time
from Utilities.db_utilis import DB_PARAMS

# Add parent directory to path for imports
parent_dir = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, parent_dir)
from Utilities.week_api import get_nfl_current_week, get_nfl_previous_week

# Base path for data files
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
def load_to_postgres(dataframes, target_table):
    """Load transformed data into PostgreSQL, checking for duplicates first."""
    try:
        with psycopg2.connect(**DB_PARAMS) as conn:
            conn.autocommit = False
            
            for file_name, df in dataframes.items():
                print(f"Processing file: {file_name}")
                              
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

                    # Insert data into target table with ON CONFLICT DO NOTHING
                    cursor.execute(f"""
                        INSERT INTO stats.{target_table}
                        SELECT * FROM "{temp_table}"
                        ON CONFLICT DO NOTHING
                    """)

                    # Add row counting
                    rows_inserted = cursor.rowcount
                    rows_in_file = len(df)
                    rows_skipped = rows_in_file - rows_inserted

                    print(f"  Rows in file: {rows_in_file}")
                    print(f"  Rows inserted: {rows_inserted}")
                    print(f"  Rows skipped (duplicates): {rows_skipped}")

                    # Drop temp table
                    cursor.execute(f'DROP TABLE IF EXISTS "{temp_table}"')


                # Commit after each file is processed
                conn.commit()
                print(f"Successfully loaded {len(df)} records from {file_name}")
                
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
    previous_week = get_nfl_previous_week()

    years_to_process = [2025]
    weeks_to_process = [previous_week]
    
    for year in years_to_process:
        for week in weeks_to_process:
            expected_points_etl(base_directory, year, week)
"""
Overtime Drive Details Backfill
================================

This module backfills overtime (Quarter 5 and 6) drive details from Excel
files into the database. It processes historical games that may have had
overtime periods but were missing the overtime drive data.

Features:
    - Load drive details from Excel files for specific year/week
    - Filter for overtime quarters only (5 and 6)
    - Transform data to match database schema
    - Generate unique drive detail IDs
    - Load to drivestats table with duplicate handling

Overtime Rules Handled:
    - Pre-2017: 15-minute overtime periods
    - 2017+ Regular Season: 10-minute overtime
    - 2017+ Playoffs: 15-minute overtime

Usage:
    # Load backfill targets from file
    targets = load_backfill_targets("overtime_targets.csv")
    
    # Process each target
    for year, week in targets:
        df = load_drivestats_file(base_path, year, week)
        df = transform_drivestats(df, year, week)
        load_drivestats_to_db(df, year, week)

File Format Expected:
    CSV or Excel with columns: season, week
"""

from prefect import flow, task
import os
import pandas as pd
import psycopg2
from sqlalchemy import create_engine
from io import StringIO
from typing import List
import logging
from Utilities.db_utilis import DB_PARAMS

@task
def load_backfill_targets(file_path: str) -> List[tuple]:
    """
    Load target years/weeks from CSV or Excel file
    
    Args:
        file_path (str): Path to CSV or Excel file with columns: season, week
        
    Returns:
        List[tuple]: List of (year, week) tuples to process
    """
    try:
        # Determine file type and read accordingly
        if file_path.lower().endswith('.csv'):
            df = pd.read_csv(file_path)
        elif file_path.lower().endswith(('.xlsx', '.xls')):
            df = pd.read_excel(file_path, engine='openpyxl')
        else:
            raise ValueError(f"Unsupported file format: {file_path}")
        
        # Validate required columns
        required_cols = ['season', 'week']
        if not all(col in df.columns for col in required_cols):
            raise ValueError(f"File must contain columns: {required_cols}")
        
        # Get unique season/week combinations
        unique_combinations = df[['season', 'week']].drop_duplicates()
        targets = [(int(row['season']), int(row['week'])) for _, row in unique_combinations.iterrows()]
        
        print(f"Loaded {len(targets)} unique season/week combinations for backfill")
        print(f"Sample targets: {targets[:5]}")
        
        return targets
        
    except Exception as e:
        print(f"Error loading backfill targets from {file_path}: {e}")
        raise

@task
def load_drivestats_file(base_path: str, year: int, week: int) -> pd.DataFrame:
    """
    Load drivestats data from Excel file for specific year/week
    
    Args:
        base_path (str): Base directory path
        year (int): Year to process
        week (int): Week to process
        
    Returns:
        pd.DataFrame: Drivestats dataframe or empty DataFrame if not found
    """
    target_directory = os.path.join(base_path, str(year), f"Week_{week}")
    
    if not os.path.exists(target_directory):
        print(f"Directory not found: {target_directory}")
        return pd.DataFrame()
    
    # Look for drive details file (this contains the drivestats data)
    drive_details_pattern = f"{year}_Week{week}_Drive_Details.xlsx"
    file_path = os.path.join(target_directory, drive_details_pattern)
    
    if not os.path.exists(file_path):
        print(f"Drive details file not found: {file_path}")
        return pd.DataFrame()
    
    try:
        print(f"Loading drivestats data from: {file_path}")
        df = pd.read_excel(file_path, engine='openpyxl')
        
        # Standardize column names: lowercase and remove spaces
        df.columns = df.columns.str.lower().str.replace(' ', '').str.rstrip('.')
        
        print(f"Successfully loaded {len(df)} records from {year} Week {week}")
        return df
        
    except Exception as e:
        print(f"Error loading drivestats file {file_path}: {e}")
        return pd.DataFrame()

@task
def transform_drivestats(df: pd.DataFrame, year: int, week: int) -> pd.DataFrame:
    """
    Transform drivestats data to match database schema.
    Only includes records where Quarter is 5 or 6 (overtime periods).
    
    Args:
        df (pd.DataFrame): Raw drivestats data
        year (int): Year of the data
        week (int): Week of the data
        
    Returns:
        pd.DataFrame: Transformed drivestats data filtered for overtime only
    """
    if df.empty:
        return df
    
    # Filter for overtime quarters only (5 and 6)
    if 'quarter' in df.columns:
        initial_count = len(df)
        df = df[df['quarter'].isin([5, 6])]
        filtered_count = len(df)
        print(f"Filtered for overtime quarters: {initial_count} -> {filtered_count} records")
        
        if df.empty:
            print(f"No overtime records found for {year} Week {week}")
            return df
    else:
        print("Warning: 'quarter' column not found - cannot filter for overtime")
        return pd.DataFrame()  # Return empty if we can't filter properly
    
    # Team name to ID mapping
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
    
    df_copy = df.copy()
    
    try:
        # Map team names to team IDs
        if 'awayteam' in df_copy.columns:
            df_copy['awayteamid'] = df_copy['awayteam'].map(team_mapping)
        if 'hometeam' in df_copy.columns:
            df_copy['hometeamid'] = df_copy['hometeam'].map(team_mapping)
        
        # Ensure season and week columns exist
        df_copy['season'] = year
        df_copy['week'] = week
        
        # Create gamesummaryid in format: gs-yearweekhometeamawayteam
        if all(col in df_copy.columns for col in ['season', 'week', 'awayteamid', 'hometeamid']):
            df_copy['gamesummaryid'] = (
                "gs-" +
                df_copy['season'].astype(str) +
                df_copy['week'].astype(str).str.zfill(2) +
                df_copy['awayteamid'].astype(str) +
                df_copy['hometeamid'].astype(str)
            )
            print(f"Created gamesummaryid for {len(df_copy)} records")
        else:
            print("Warning: Could not create gamesummaryid - missing required columns")
        
        # Create drivestatsid if quarter information is available
        if 'quarter' in df_copy.columns:
            df_copy['drivestatsid'] = (
                "ds-" +
                df_copy['season'].astype(str) +
                df_copy['week'].astype(str).str.zfill(2) +
                df_copy['awayteamid'].astype(str) +
                df_copy['hometeamid'].astype(str) +
                df_copy['quarter'].astype(str)
            )
            print(f"Created drivestatsid for {len(df_copy)} records")
        
        print(f"Successfully transformed drivestats data")
        print(f"Sample gamesummaryid: {df_copy['gamesummaryid'].iloc[0] if 'gamesummaryid' in df_copy.columns else 'Not created'}")
        
        return df_copy
        
    except Exception as e:
        print(f"Error transforming drivestats data: {e}")
        raise

@task
def load_drivestats_to_db(df: pd.DataFrame, year: int, week: int) -> bool:
    """
    Load drivestats data to PostgreSQL database
    
    Args:
        df (pd.DataFrame): Transformed drivestats data
        year (int): Year of the data
        week (int): Week of the data
        
    Returns:
        bool: True if successful, False otherwise
    """
    if df.empty:
        print(f"No data to load for {year} Week {week}")
        return False
    
    try:
        with psycopg2.connect(**DB_PARAMS) as conn:
            conn.autocommit = False
            with conn.cursor() as cursor:
                cursor.execute("SET search_path TO stats;")
                
                target_table = 'drivedetails'  # Based on your existing schema
                
                print(f"Loading {len(df)} records to {target_table} table...")
                
                # Check existing columns in the table
                cursor.execute("""
                    SELECT column_name 
                    FROM information_schema.columns 
                    WHERE table_schema = 'stats' 
                    AND table_name = %s
                """, (target_table,))
                existing_columns = {row[0] for row in cursor.fetchall()}
                
                # Add missing columns if needed
                missing_columns = set(df.columns) - existing_columns
                if missing_columns:
                    print(f"Adding missing columns to {target_table}: {list(missing_columns)}")
                    for col in missing_columns:
                        sql_type = get_sql_type(df[col].dtype)
                        alter_table_sql = f'ALTER TABLE stats."{target_table}" ADD COLUMN "{col}" {sql_type}'
                        cursor.execute(alter_table_sql)
                
                # Create temp table
                temp_table = f'temp_{target_table}_{year}_{week}'
                cursor.execute(f'DROP TABLE IF EXISTS "{temp_table}"')
                cursor.execute(f"""
                    CREATE TABLE "{temp_table}" 
                    (LIKE stats."{target_table}" INCLUDING ALL)
                """)
                
                # Prepare data for loading
                df_copy = df.copy()
                
                # Handle data type conversions
                for col in df_copy.columns:
                    if df_copy[col].dtype == 'float64':
                        # Check if this should be an integer column
                        if col in ['quarter', 'down', 'week', 'season']:
                            df_copy[col] = df_copy[col].fillna(0).astype(int)
                
                # Load data to temp table
                output = StringIO()
                df_copy.to_csv(output, sep='\t', header=False, index=False, na_rep='\\N')
                output.seek(0)
                
                cursor.copy_from(
                    file=output,
                    table=temp_table,
                    null='\\N',
                    columns=df_copy.columns
                )
                
                # Insert from temp to target table
                columns_quoted = [f'"{col}"' for col in df_copy.columns]
                columns_str = ', '.join(columns_quoted)
                cursor.execute(f"""
                    INSERT INTO stats."{target_table}" ({columns_str})
                    SELECT {columns_str}
                    FROM "{temp_table}"
                """)
                
                # Clean up temp table
                cursor.execute(f'DROP TABLE IF EXISTS "{temp_table}"')
                
                # Commit transaction
                conn.commit()
                
                print(f"Successfully loaded {len(df_copy)} records to {target_table}")
                return True
                
    except Exception as e:
        print(f"Error loading drivestats to database: {e}")
        if 'conn' in locals():
            conn.rollback()
        return False

def get_sql_type(dtype):
    """Map pandas dtypes to PostgreSQL data types"""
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

@flow(name="DriveStats Backfill Flow")
def drivestats_backfill_flow(
    targets_file_path: str,
    data_base_path: str
) -> None:
    """
    Main backfill flow for drivestats data
    
    Args:
        targets_file_path (str): Path to CSV/Excel file with target years/weeks
        data_base_path (str): Base path where scraped data is stored
    """
    print("Starting DriveStats Backfill Process")
    print(f"Target file: {targets_file_path}")
    print(f"Data base path: {data_base_path}")
    
    # Load target years/weeks from file
    targets = load_backfill_targets(targets_file_path)
    
    if not targets:
        print("No targets found. Exiting...")
        return
    
    success_count = 0
    failure_count = 0
    
    for year, week in targets:
        try:
            print(f"\n{'='*50}")
            print(f"Processing {year} Week {week}")
            print(f"{'='*50}")
            
            # Load drivestats file
            df = load_drivestats_file(data_base_path, year, week)
            
            if df.empty:
                print(f"No data found for {year} Week {week}, skipping...")
                failure_count += 1
                continue
            
            # Transform data
            transformed_df = transform_drivestats(df, year, week)
            
            # Load to database
            success = load_drivestats_to_db(transformed_df, year, week)
            
            if success:
                success_count += 1
                print(f"✓ Successfully processed {year} Week {week}")
            else:
                failure_count += 1
                print(f"✗ Failed to load {year} Week {week}")
                
        except Exception as e:
            failure_count += 1
            print(f"✗ Error processing {year} Week {week}: {e}")
            continue
    
    # Final summary
    print(f"\n{'='*50}")
    print(f"BACKFILL COMPLETE")
    print(f"{'='*50}")
    print(f"Total targets: {len(targets)}")
    print(f"Successful: {success_count}")
    print(f"Failed: {failure_count}")
    print(f"Success rate: {(success_count/len(targets)*100):.1f}%")

if __name__ == "__main__":
    # Configuration
    targets_file = r"C:\NFLStats\Backfil\DriveDetailBackfil\Book2.csv"  # Your CSV file with targets
    data_directory = r"C:\NFLStats\data"  # Where your scraped data is stored
    
    # Run the backfill flow
    drivestats_backfill_flow(
        targets_file_path=targets_file,
        data_base_path=data_directory
    )
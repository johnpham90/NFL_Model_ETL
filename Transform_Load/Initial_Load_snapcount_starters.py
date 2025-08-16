import os
import pandas as pd
import psycopg2
from io import StringIO
from typing import List

# Database connection parameters
DB_PARAMS = {
    "host": "db.dznwitnvhigmzjagvavn.supabase.co",
    "database": "postgres",
    "user": "postgres",
    "password": "Football1!",
    "port": 5432 
}

def load_snap_starters_files(base_path, year, week):
    """
    Load Snap Counts and Starters Excel files from the specified directory.
    """
    target_directory = os.path.join(base_path, year, week)
    dataframes = {}

    print(f"\nLoading files from directory:")
    print(f"Target directory: {target_directory}")
    print(f"Directory exists: {os.path.exists(target_directory)}")

    if not os.path.exists(target_directory):
        print(f"Directory not found: {target_directory}")
        return dataframes

    files_in_dir = os.listdir(target_directory)
    print(f"Files found in directory:")
    for file in files_in_dir:
        print(f"- {file}")

    # Look specifically for Snap Counts and Starters files
    target_files = ['Snap_Counts', 'Starters']
    
    for file_name in files_in_dir:
        # Skip temporary Excel files
        if file_name.startswith('~$'):
            print(f"Skipping temporary file: {file_name}")
            continue
            
        # Only process Snap Counts and Starters files
        if any(target in file_name for target in target_files) and (file_name.endswith(".xlsx") or file_name.endswith(".xls")):
            file_path = os.path.join(target_directory, file_name)
            try:
                print(f"\nAttempting to load: {file_name}")
                df = pd.read_excel(file_path, engine='openpyxl')

                # Standardize column names: lowercase and remove spaces
                df.columns = df.columns.str.lower().str.replace(' ', '').str.rstrip('.')

                key_name = os.path.splitext(file_name)[0]
                dataframes[key_name] = df
                print(f"✓ Successfully loaded: {file_name}")
                print(f"  Shape: {df.shape}")
                print(f"  Columns: {list(df.columns)}")
            except Exception as e:
                print(f"✗ Error loading {file_name}: {e}")
                raise

    return dataframes

def assign_gamesummary_ids(dataframes):
    """
    Assign 'gamesummaryid' based on concatenation of season, week, awayteamid, and hometeamid.
    """
    for file_name, df in dataframes.items():
        try:
            # Ensure the required columns exist
            required_columns = ['season', 'week', 'awayteamid', 'hometeamid']
            missing_columns = [col for col in required_columns if col not in df.columns]
            if missing_columns:
                print(f"Missing required columns in {file_name}: {missing_columns}")
                continue

            # Create the gamesummaryid
            df['gamesummaryid'] = (
                "gs-" +
                df['season'].astype(str) +
                df['week'].astype(str).str.zfill(2) +  # Ensure Week is zero-padded
                df['awayteamid'].astype(str) +
                df['hometeamid'].astype(str)
            )

            print(f"✓ Assigned 'gamesummaryid' for: {file_name}")
            print(f"  Sample gamesummaryid: {df['gamesummaryid'].iloc[0] if len(df) > 0 else 'No data'}")
        except Exception as e:
            print(f"✗ Error assigning 'gamesummaryid' in {file_name}: {e}")
            raise

    return dataframes

def get_sql_type(dtype):
    """
    Map pandas dtypes to PostgreSQL data types
    """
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

def add_missing_columns(cursor, table_name, df):
    """
    Add any missing columns to the specified table.
    """
    cursor.execute(f"""
        SELECT column_name 
        FROM information_schema.columns 
        WHERE table_schema = 'stats' 
        AND table_name = %s
    """, (table_name,))
    existing_columns = {row[0] for row in cursor.fetchall()}

    missing_columns = set(df.columns) - existing_columns
    if missing_columns:
        print(f"Adding missing columns to {table_name}: {list(missing_columns)}")
        for col in missing_columns:
            sql_type = get_sql_type(df[col].dtype)
            alter_table_sql = f'ALTER TABLE stats."{table_name}" ADD COLUMN "{col}" {sql_type}'
            cursor.execute(alter_table_sql)

def load_table_data(cursor, table_name, df):
    """
    Load data into a table using a temporary table for efficiency.
    """
    # Create temp table without schema qualification in the name
    temp_table = f'temp_{table_name}'
    
    # Drop temp table if it exists
    cursor.execute(f'DROP TABLE IF EXISTS "{temp_table}"')
    
    # Create temp table copying structure from the target table
    cursor.execute(f"""
        CREATE TABLE "{temp_table}" 
        (LIKE stats."{table_name}" INCLUDING ALL)
    """)

    # Convert numeric columns appropriately
    df_copy = df.copy()
    for col in df_copy.columns:
        if df_copy[col].dtype == 'float64':
            # Check if this should be an integer column
            if col in ['off_num', 'def_num', 'st_num', 'season', 'week']:
                df_copy[col] = df_copy[col].fillna(0).astype(int)

    # Copy data to temp table
    output = StringIO()
    df_copy.to_csv(output, sep='\t', header=False, index=False, na_rep='\\N')
    output.seek(0)
    
    # For copy_from, use the table name without schema
    cursor.copy_from(
        file=output,
        table=temp_table,
        null='\\N',
        columns=df_copy.columns
    )

    # Insert data from temp to target table
    columns_quoted = [f'"{col}"' for col in df_copy.columns]
    columns_str = ', '.join(columns_quoted)
    
    cursor.execute(f"""
        INSERT INTO stats."{table_name}" ({columns_str})
        SELECT {columns_str}
        FROM "{temp_table}"
    """)

    # Clean up temp table
    cursor.execute(f'DROP TABLE IF EXISTS "{temp_table}"')

def load_to_postgres(dataframes, year, week):
    """
    Load snap counts and starters dataframes into PostgreSQL.
    """
    
    # Define table mapping for snap counts and starters
    table_mapping = {
        'Snap_Counts': 'snapcounts',
        'Starters': 'starters'
    }
    
    # Define loading order (starters first, then snap counts)
    loading_order = ['Starters', 'Snap_Counts']
    
    try:
        with psycopg2.connect(**DB_PARAMS) as conn:
            conn.autocommit = False
            with conn.cursor() as cursor:
                cursor.execute("SET search_path TO stats;")
                
                print(f"\n{'='*60}")
                print(f"LOADING TO DATABASE - Year: {year}, Week: {week}")
                print(f"{'='*60}")
                print("Available dataframes:", list(dataframes.keys()))
                
                # Process dataframes in order
                for table_type in loading_order:
                    # Find the matching dataframe (look for table_type in the key name)
                    df_name = next((name for name in dataframes.keys() if table_type in name), None)
                    
                    if not df_name:
                        print(f"⚠️  Skipping {table_type} - no matching dataframe found")
                        continue
                        
                    df = dataframes[df_name]
                    target_table = table_mapping[table_type]
                    print(f"\n📊 Processing {df_name} -> stats.{target_table}")
                    print(f"   DataFrame shape: {df.shape}")
                    print(f"   DataFrame columns: {list(df.columns)}")
                    
                    # Check and add missing columns first
                    add_missing_columns(cursor, target_table, df)
                    
                    # Load the data
                    load_table_data(cursor, target_table, df)
                    
                    # Commit after each successful table load
                    conn.commit()
                    print(f"✅ Successfully loaded {len(df)} records to stats.{target_table}")
                
                print(f"\n🎉 Successfully loaded all snap counts and starters data for {year} week {week}")
                
    except Exception as e:
        print(f"\n❌ Error loading data to PostgreSQL: {str(e)}")
        if 'conn' in locals():
            conn.rollback()
        raise

def process_snap_starters_data(base_directory: str, years: List[str], weeks: List[int]):
    """
    Main function to process snap counts and starters for multiple periods.
    """
    for year in years:
        for week in weeks:
            # Format week string
            week_str = f"Week_{week}"
            print(f"\n{'='*80}")
            print(f"PROCESSING SNAP COUNTS AND STARTERS")
            print(f"Year: {year}, Week: {week_str}")
            print(f"{'='*80}")

            try:
                # Step 1: Load files
                dataframes = load_snap_starters_files(base_directory, year, week_str)
                
                if not dataframes:
                    print(f"⚠️  No snap counts or starters files found for {year} {week_str}")
                    continue

                # Step 2: Assign game summary IDs
                dataframes = assign_gamesummary_ids(dataframes)

                # Step 3: Load to database
                load_to_postgres(dataframes, year, week)
                
                print(f"\n🎉 Successfully completed all processing for Year {year} Week {week_str}")
                    
            except Exception as e:
                print(f"\n❌ Error processing Year {year}, Week {week_str}: {str(e)}")
                raise

if __name__ == "__main__":
    # Configuration
    base_directory = r"C:\NFLStats\data"
    years_to_process = ["2007", "2006", "2005", "2004"]  # Add more years as needed
    weeks_to_process = list(range(1, 22))  # Adjust as needed

    print("🏈 Starting Snap Counts and Starters Database Loading...")
    print(f"📁 Base Directory: {base_directory}")
    print(f"📅 Years: {years_to_process}")
    print(f"📊 Weeks: {weeks_to_process}")

    # Run the processing
    process_snap_starters_data(
        base_directory=base_directory,
        years=years_to_process,
        weeks=weeks_to_process
    )
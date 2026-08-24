"""
Drive Details - Run Play Parser
=================================

This module parses run play descriptions from the drivedetails table and
extracts structured information about each rushing play.

Fields Extracted:
    - play_type: "Run" for all processed plays
    - primary_player: Ball carrier name
    - yards: Net yards gained/lost
    - result: "Gain", "No Gain", or preserved "Fumble"

Query Filters:
    - play_type IS NULL (not yet parsed)
    - time IS NOT NULL (valid play)
    - Excludes: Timeouts, spikes, onside kicks, interceptions, challenges

Result Logic:
    - Preserves existing "Fumble" results
    - Sets "No Gain" for 0 or negative yards
    - Sets "Gain" for positive yards

Usage:
    # Run as script to parse and update all unprocessed run plays
    python post_create_drivedetails_run.py

Note:
    Processes in batches of 3000 rows for efficiency.
    Run multiple times to process all records.
"""

import psycopg2
from sqlalchemy import create_engine
import pandas as pd
import sys
import re
import logging

# Add parent directory to path for imports
sys.path.append("c:/NFL Predictive Model/ETL/NFL_Model_ETL/")
from Utilities.db_utilis import get_connection, execute_query
from Utilities.db_utilis import DATABASE_URL

 
# Step 1: Execute the SQL query to fetch data
query = """ 
SELECT drivedetailid, gamesummaryid, detail, play_type, primary_player, yards, result
FROM stats.drivedetails 
WHERE play_type IS NULL 
  AND time IS NOT NULL 
  AND detail NOT LIKE '%%Timeout%%'
  AND detail NOT LIKE '%%spike%%'
  AND detail NOT LIKE '%%onside%%'
  AND detail NOT LIKE '%%--%%'
  AND detail NOT Like '%%intercepted%%'
  AND detail NOT Like '%%challenged%%'
  Limit 3000;



"""
tables_df = execute_query(query)

# Step 2: Define the parsing function
def parse_play_details(detail, yards, current_result=None):
    """
    Parse run play details to extract play type, primary player, and result.

    Parameters:
    - detail (str): The detail text to parse.
    - yards (int or None): The yardage value from the database.
    - current_result (str or None): The current result from the database.

    Returns:
    - dict: Parsed play information with primary_player, play_type, yards, and result.
    """
    play_info = {
        'Play_Type': 'Run',  # Default to Run play
        'Primary_Player': None,
        'Yards': yards,
        'Result': current_result,  # Preserve the current result if it contains "Fumble"
        'Detail': detail  # Keep original text for reference
    }

    # If the current result contains "Fumble", skip updating the result
    if current_result and "Fumble" in current_result:
        skip_result_update = True
    else:
        skip_result_update = False

    # Clean and normalize the text
    detail = ' '.join(detail.lower().split())

    # Handle "no gain" in detail
    if "no gain" in detail:
        play_info['Yards'] = 0  # Explicitly set Yards to 0
        if not skip_result_update and current_result is None:
            play_info['Result'] = "No Gain"  # Update Result only if it's NULL

    # Player name pattern
    player_pattern = r'(?:[A-Z][a-z\'\.-]+(?:\s+[A-Z][a-z\'\.-]+)?)'

    # Extract primary player's name
    runner_match = re.search(fr'^({player_pattern})\s+(?:runs|rushed|scrambles|for|fumbles)', detail, re.IGNORECASE)
    if runner_match:
        play_info['Primary_Player'] = runner_match.group(1).strip().title()

    # Determine the result based on yards (only if Fumble is not in the current result)
    if not skip_result_update and play_info['Result'] is None:
        if play_info['Yards'] is not None:
            if play_info['Yards'] > 0:
                play_info['Result'] = 'Gain'
            else:  # yards <= 0
                play_info['Result'] = 'No Gain'
        else:  # yards is None
            play_info['Result'] = 'No Gain'

    return play_info

# Step 3: Parse each row from the query results
parsed_results = []

for _, row in tables_df.iterrows():
    # Call the parsing function for each row
    parsed_data = parse_play_details(
        detail=row['detail'],
        yards=row['yards'],
        current_result=row['result']
    )
    # Include the primary key for database updates
    parsed_data['drivedetailid'] = row['drivedetailid']
    parsed_results.append(parsed_data)

# Convert parsed results into a Pandas DataFrame
parsed_df = pd.DataFrame(parsed_results)

# Normalize column names to lowercase to match database schema
parsed_df.columns = parsed_df.columns.str.lower()

# Step 4: Update the database
def normalize_string(value):
    """
    Normalize string values by stripping whitespace.
    """
    if value and isinstance(value, str):
        return value.strip()
    return value

logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s: %(message)s', datefmt='%Y-%m-%d %H:%M:%S')

def update_database(parsed_df):
    """
    Update the database with parsed data.
    """
    update_query = """
    UPDATE stats.drivedetails 
    SET play_type = %s,
        primary_player = %s,
        yards = %s,
        result = %s
    WHERE drivedetailid = %s;
    """

    try:
        # Connect to the database
        conn = psycopg2.connect(DATABASE_URL)
        cursor = conn.cursor()

        # Iterate through the parsed DataFrame and execute updates
        for _, row in parsed_df.iterrows():
            play_type = normalize_string(row['play_type'])
            primary_player = normalize_string(row['primary_player'])
            result = normalize_string(row['result'])
            yards = row['yards'] if pd.notnull(row['yards']) else None

            # Prepare data for the update query
            data = (play_type, primary_player, yards, result, row['drivedetailid'])

            try:
                logging.info(f"Updating record: {data}")
                cursor.execute(update_query, data)
                logging.info(f"Successfully updated drivedetailid: {row['drivedetailid']}")
            except Exception as row_error:
                logging.error(f"Failed to update drivedetailid {row['drivedetailid']}: {row_error}")

        # Commit the transaction
        conn.commit()
        logging.info("Database commit executed.")

    except Exception as main_error:
        # Rollback transaction in case of error
        conn.rollback()
        logging.error(f"An error occurred during the update process: {main_error}")

    finally:
        # Ensure resources are closed
        if cursor:
            cursor.close()
        if conn:
            conn.close()
        logging.info("Database connection closed.")

# Directly update the database with the limited query results
update_database(parsed_df)
"""
Drive Details - Pass Play Parser
==================================

This module parses pass play descriptions from the drivedetails table and
extracts structured information about each passing play.

Fields Extracted:
    - play_type: "Pass" for all processed plays
    - primary_player: Quarterback name
    - receiver: Target receiver name
    - sack_by: Defender who recorded sack (if applicable)
    - pass_type: "Short" or "Deep"
    - pass_location: "Left", "Right", or "Middle"
    - pass_yards: Yards gained on the play
    - result: "Complete", "Incomplete", "Sack", "Interception"

Query Filters:
    - play_type IS NULL (not yet parsed)
    - detail LIKE '%pass%' (contains pass keyword)
    - detail NOT LIKE '%challenge%' (exclude challenge plays)

Usage:
    # Run as script to parse and update all unprocessed pass plays
    python post_create_drivedetails_pass.py

Note:
    Excludes Two Point Attempts (handled separately)
    Preserves existing result values when appropriate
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
AND detail LIKE '%%pass%%'
AND detail NOT Like '%%challenge%%';
"""
tables_df = execute_query(query)

# Log the fetched rows
logging.info(f"Number of rows fetched: {len(tables_df)}")
logging.info("First few rows of data:")
for _, row in tables_df.head().iterrows():
    logging.info(f"DriveDetailID: {row['drivedetailid']}")
    logging.info(f"Detail: {row['detail']}")
    logging.info("---")

# Step 2: Define the parsing function
def parse_play_details(detail, yards, current_result=None):
    """
    Parse pass play details to extract play type, players, and results.

    Parameters:
    - detail (str): The detail text to parse
    - yards (int or None): The yardage value from the database
    - current_result (str or None): The current result from the database

    Returns:
    - dict: Parsed play information
    """
    play_info = {
        'Play_Type': None,
        'Primary_Player': None,  # Quarterback
        'Receiver': None,
        'Sack_By': None,
        'Pass_Type': None,  # Short/Deep
        'Pass_Location': None,  # Left/Right/Middle
        'Pass_Yards': None,
        'Yards': yards,
        'Result': current_result,
        'Detail': detail
    }

    # Clean and normalize the text
    detail_text = ' '.join(detail.lower().split())

    # Player name pattern
    player_pattern = r'(?:[A-Z][a-z\'\.-]+(?:\s+[A-Z][a-z\'\.-]+)?)'

    # Handle passes
    if ('Two Point Attempt:' not in detail_text and
        ('pass complete' in detail_text or 
         'pass incomplete' in detail_text or 
         'sacked' in detail_text or 
         'intercepted' in detail_text or
         ('pass' in detail_text and any(x in detail_text for x in ['to', 'intended for', 'intercepted']))
        )
    ):
        play_info['Play_Type'] = 'Pass'
        
        # Extract quarterback
        qb_patterns = [
            fr'^({player_pattern})\s+pass',
            fr'^Two Point Attempt:\s+({player_pattern})\s+pass',
            fr'^({player_pattern})\s+sacked',
            fr'^({player_pattern})\s+pass\s+incomplete',
            fr'^({player_pattern})\s+pass\s+complete'
        ]
        for pattern in qb_patterns:
            qb_match = re.search(pattern, detail_text, re.IGNORECASE)
            if qb_match:
                play_info['Primary_Player'] = qb_match.group(1).strip().title()
                break

        # Handle sacks
        if 'sacked' in detail_text:
            sacker_match = re.search(fr'sacked by\s+({player_pattern}?)\s*(?=(?:\s+for|\s+is|\s+\(|$|\.))', detail_text, re.IGNORECASE)
            if sacker_match:
                play_info['Sack_By'] = sacker_match.group(1).strip().title()
            play_info['Result'] = 'Sack'
        else:
            # Extract receiver if not a sack
            receiver_patterns = [
                fr'(?:intended for|complete to|incomplete to|to)\s+({player_pattern}?)\s*(?=(?:\s+for|\s+is|\s+\(|$|\.))',
            ]
            for pattern in receiver_patterns:
                receiver_match = re.search(pattern, detail_text, re.IGNORECASE)
                if receiver_match:
                    play_info['Receiver'] = receiver_match.group(1).strip().title()
                    break

            # Pass type and location - check for these regardless of completion
            if 'short' in detail_text:
                play_info['Pass_Type'] = 'Short'
            elif 'deep' in detail_text:
                play_info['Pass_Type'] = 'Deep'

            # Look for direction in the full text
            if any(x in detail_text for x in [' left', 'to left']):
                play_info['Pass_Location'] = 'Left'
            elif any(x in detail_text for x in [' right', 'to right']):
                play_info['Pass_Location'] = 'Right'
            elif any(x in detail_text for x in [' middle', 'to middle']):
                play_info['Pass_Location'] = 'Middle'

            # Pass result and yards
            if 'incomplete' in detail_text:
                play_info['Result'] = 'Incomplete'
                play_info['Pass_Yards'] = 0  # Incomplete passes result in 0 yards
            elif 'intercepted' in detail_text:
                play_info['Result'] = 'Interception'
                play_info['Pass_Yards'] = 0  # Interceptions result in 0 passing yards
            elif 'complete' in detail_text:
                play_info['Result'] = 'Complete'
                # For complete passes, use the yards from the play
                if play_info['Yards'] is not None:
                    play_info['Pass_Yards'] = play_info['Yards']
                else:
                    # Try to extract yards from detail text if not provided
                    yards_match = re.search(r'for\s+(\d+)\s+yards?', detail_text)
                    if yards_match:
                        play_info['Pass_Yards'] = int(yards_match.group(1))
            
            # Special case for no gain on complete passes
            if 'no gain' in detail_text and play_info['Result'] == 'Complete':
                play_info['Pass_Yards'] = 0

    # Debug logging
    logging.info(f"Original detail: {detail}")
    logging.info(f"Parsed play info: {play_info}")
    
    return play_info

# Step 3: Parse each row from the query results
parsed_results = []

for _, row in tables_df.iterrows():
    parsed_data = parse_play_details(
        detail=row['detail'],
        yards=row['yards'],
        current_result=row['result']
    )
    parsed_data['drivedetailid'] = row['drivedetailid']
    parsed_results.append(parsed_data)

# Convert parsed results into a Pandas DataFrame
parsed_df = pd.DataFrame(parsed_results)

# Normalize column names to lowercase
parsed_df.columns = parsed_df.columns.str.lower()

# Step 4: Update the database
def normalize_string(value):
    """Normalize string values by stripping whitespace."""
    if value and isinstance(value, str):
        return value.strip()
    return value

logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s: %(message)s', datefmt='%Y-%m-%d %H:%M:%S')

def update_database(parsed_df):
    """Update the database with parsed data."""
    update_query = """
    UPDATE stats.drivedetails 
    SET play_type = %s,
        primary_player = %s,
        receiver = %s,
        sack_by = %s,
        pass_type = %s,
        pass_location = %s,
        pass_yards = %s,
        yards = %s,
        result = %s,
        modified_on = CURRENT_TIMESTAMP
    WHERE drivedetailid = %s;
    """

    try:
        conn = psycopg2.connect(DATABASE_URL)
        cursor = conn.cursor()

        for _, row in parsed_df.iterrows():
            # Get drivedetailid first - ensure it's a scalar value
            drivedetailid = row['drivedetailid']
            if isinstance(drivedetailid, pd.Series):
                drivedetailid = drivedetailid.iloc[0]
            
            # Prepare data for update, handling potential Series objects
            data = (
                normalize_string(row['play_type'] if isinstance(row['play_type'], str) else None),
                normalize_string(row['primary_player'] if isinstance(row['primary_player'], str) else None),
                normalize_string(row.get('receiver') if isinstance(row.get('receiver'), str) else None),
                normalize_string(row.get('sack_by') if isinstance(row.get('sack_by'), str) else None),
                normalize_string(row.get('pass_type') if isinstance(row.get('pass_type'), str) else None),
                normalize_string(row.get('pass_location') if isinstance(row.get('pass_location'), str) else None),
                float(row.get('pass_yards')) if pd.notnull(row.get('pass_yards')) else None,
                float(row['yards']) if pd.notnull(row['yards']) else None,
                normalize_string(row['result'] if isinstance(row['result'], str) else None),
                drivedetailid
            )

            try:
                logging.info(f"Updating record: {data}")
                cursor.execute(update_query, data)
                logging.info(f"Successfully updated drivedetailid: {row['drivedetailid']}")
            except Exception as row_error:
                logging.error(f"Failed to update drivedetailid {row['drivedetailid']}: {row_error}")

        conn.commit()
        logging.info("Database commit executed.")

    except Exception as main_error:
        conn.rollback()
        logging.error(f"An error occurred during the update process: {main_error}")

    finally:
        if cursor:
            cursor.close()
        if conn:
            conn.close()
        logging.info("Database connection closed.")

# Execute the database update
update_database(parsed_df)


"""
Drive Details - Penalty Parser (Single Week)
==============================================

This module parses play-by-play detail text to extract penalty information
and updates the drivedetails table with structured penalty data.

Penalty Fields Extracted:
    - penalty: "Penalty" if a penalty occurred, NULL otherwise
    - penalty_accepted: "Accepted" or "Declined"
    - penalized_player: Name of the player penalized
    - penalty_yards: Number of yards for the penalty

Parsing Patterns:
    - "Penalty on [Player], [X] yards" -> Accepted
    - "Penalty declined" -> Declined
    - Multiple regex patterns for different play description formats

Scope:
    This version processes a SINGLE season/week for testing.
    Use backfil_update_drivedetails_penaltyaccepted_batch.py for full backfill.

Usage:
    # Process 2024 Week 1 penalties
    python backfil_update_drivedetails_penaltyaccepted.py

Note:
    Will automatically add penalty columns to table if they don't exist.
"""

import sys
import re
import traceback
from sqlalchemy import text

# Add parent directory to path for imports
sys.path.append("c:/NFL Predictive Model/ETL/NFL_Model_ETL/")
from Utilities.db_utilis import get_connection

def parse_play_details_penalty_only(detail_text):
    """
    Simplified version that only extracts penalty information
    """
    penalty_info = {
        'penalty': None,
        'penalty_accepted': None,
        'penalized_player': None,
        'penalty_yards': None
    }
    
    if not detail_text:
        return penalty_info
    
    detail_text = ' '.join(detail_text.lower().split())
    player_pattern = r'(?:[a-z][a-za-z\'\.-]*\s*){1,4}'
    
    # Check for penalty
    if 'penalty' in detail_text:
        # Set penalty field
        penalty_info['penalty'] = 'Penalty'
        
        # Determine if penalty was accepted or declined
        if 'decline' in detail_text:
            penalty_info['penalty_accepted'] = 'Declined'
        else:
            penalty_info['penalty_accepted'] = 'Accepted'
        
        # Extract penalized player - try multiple patterns
        penalty_player_patterns = [
            fr'penalty on\s+({player_pattern})',
            fr'penalty,?\s+({player_pattern})',
            fr'penalty:\s+({player_pattern})',
            fr'({player_pattern}),?\s+penalty'
        ]
        
        for pattern in penalty_player_patterns:
            penalty_match = re.search(pattern, detail_text, re.IGNORECASE)
            if penalty_match:
                penalty_info['penalized_player'] = penalty_match.group(1).strip().title()
                break
        
        # Extract penalty yards - try multiple patterns
        penalty_yard_patterns = [
            r'penalty[^,]*,\s*(\d+)\s*yards?',
            r'(\d+)\s*yard\s*penalty',
            r'penalty[^,]*(\d+)\s*yards?',
            r',\s*(\d+)\s*yards?,\s*(?:accepted|declined)'
        ]
        
        for pattern in penalty_yard_patterns:
            penalty_yards = re.search(pattern, detail_text, re.IGNORECASE)
            if penalty_yards:
                penalty_info['penalty_yards'] = int(penalty_yards.group(1))
                break
    
    return penalty_info

def check_and_add_penalty_columns(engine, table_name="drivedetails", schema="stats"):
    """
    Check if penalty columns exist and add them if they don't
    """
    # Check existing columns
    check_columns_sql = text("""
        SELECT column_name 
        FROM information_schema.columns 
        WHERE table_schema = :schema AND table_name = :table_name
    """)
    
    with engine.begin() as conn:
        result = conn.execute(check_columns_sql, {'schema': schema, 'table_name': table_name})
        existing_columns = [row[0] for row in result.fetchall()]
    
    # Define penalty columns and their types
    penalty_columns = {
        'penalty': 'TEXT',
        'penalty_accepted': 'TEXT',
        'penalized_player': 'TEXT',
        'penalty_yards': 'INTEGER'
    }
    
    # Add missing columns
    columns_added = []
    for col_name, col_type in penalty_columns.items():
        if col_name not in existing_columns:
            try:
                add_column_sql = text(f"ALTER TABLE {schema}.{table_name} ADD COLUMN {col_name} {col_type}")
                with engine.begin() as conn:
                    conn.execute(add_column_sql)
                columns_added.append(col_name)
                print(f"Added column: {col_name} ({col_type})")
            except Exception as e:
                print(f"Error adding column {col_name}: {e}")
                return False
    
    if columns_added:
        print(f"Successfully added {len(columns_added)} penalty columns")
    else:
        print("All penalty columns already exist")
    
    return True

def backfill_penalties(engine, table_name="drivedetails", schema="stats"):
    """
    Backfill penalties using a simple query approach
    """
    try:
        # The main query - easily editable for testing
        penalty_query = text(f"""
            SELECT drivedetailid, detail, season, week 
            FROM {schema}.{table_name} 
            WHERE detail ILIKE '%penalty%'
            and season = '2024'
            and week = 1
        """)
        
        updated_count = 0
        
        with engine.begin() as conn:
            # Get all penalty rows
            penalty_rows = conn.execute(penalty_query).fetchall()
            
            print(f"Processing {len(penalty_rows)} rows with penalties...")
            
            if len(penalty_rows) == 0:
                print("No penalty rows found for the specified criteria (season='2024', week=1)")
                return True
            
            # Process each row
            for row in penalty_rows:
                row_id, detail_text, season, week = row
                penalty_info = parse_play_details_penalty_only(detail_text)
                
                if penalty_info['penalty'] is not None:  # Found a penalty
                    # Build update query for this row
                    update_parts = []
                    update_params = {'row_id': row_id}
                    
                    for field, value in penalty_info.items():
                        if value is not None:
                            update_parts.append(f"{field} = :{field}")
                            update_params[field] = value
                    
                    if update_parts:
                        update_sql = text(f"""
                            UPDATE {schema}.{table_name} 
                            SET {', '.join(update_parts)} 
                            WHERE drivedetailid = :row_id
                        """)
                        conn.execute(update_sql, update_params)
                        updated_count += 1
        
        print(f"Updated {updated_count} rows with penalty information")
        return True
        
    except Exception as e:
        print(f"Error processing database: {e}")
        traceback.print_exc()
        return False

def main():
    """
    Main function to run the penalty backfill
    """
    # Configuration
    SCHEMA_NAME = "stats"
    TABLE_NAME = "drivedetails"
    
    print("Starting PostgreSQL penalty backfill process...")
    print(f"Table: {SCHEMA_NAME}.{TABLE_NAME}")
    
    # Connect to the DB
    engine = get_connection()
    if engine is None:
        raise Exception("Failed to connect to the database.")
    
    print("✓ Database connection successful")
    
    # Check and add penalty columns if needed
    print("\n=== CHECKING PENALTY COLUMNS ===")
    if not check_and_add_penalty_columns(engine, TABLE_NAME, SCHEMA_NAME):
        return
    
    # Run the backfill
    print("\n=== STARTING PENALTY BACKFILL ===")
    success = backfill_penalties(engine, TABLE_NAME, SCHEMA_NAME)
    
    if success:
        print("\n✓ Penalty backfill completed successfully!")
    else:
        print("\n✗ Penalty backfill failed!")
    
    print("\nTo process different data:")
    print("1. Edit the query in backfill_penalties() to change season/week filters")
    print("2. Remove the 'and season = 2024 and week = 1' to process all data")
    print("3. Add LIMIT clause for smaller test samples")

if __name__ == "__main__":
    main()
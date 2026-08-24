"""
Drive Details - Penalty Parser (Full Backfill)
===============================================

This module parses play-by-play detail text to extract penalty information
for ALL historical games using batch processing for efficiency.

Batch Processing Features:
    - Processes 10,000 rows per batch for memory efficiency
    - Commits after each batch for safety
    - Progress tracking with percentage complete
    - Handles large datasets (millions of rows)

Penalty Fields Extracted:
    - penalty: "Penalty" if a penalty occurred, NULL otherwise
    - penalty_accepted: "Accepted" or "Declined"
    - penalized_player: Name of the player penalized
    - penalty_yards: Number of yards for the penalty

Usage:
    # Run full backfill
    python backfil_update_drivedetails_penaltyaccepted_batch.py

Performance:
    - ~10,000 rows processed per batch
    - Progress updates after each batch
    - Automatic column creation if needed

Note:
    This processes ALL penalty rows in the database.
    For testing, use backfil_update_drivedetails_penaltyaccepted.py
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
    Backfill penalties using batch processing for large datasets
    """
    try:
        updated_count = 0
        batch_size = 10000  # 10K records per batch - good balance of speed and safety
        
        # Get total count first for progress tracking
        count_query = text(f"""
            SELECT COUNT(*) 
            FROM {schema}.{table_name} 
            WHERE detail ILIKE '%penalty%'
        """)
        
        with engine.begin() as conn:
            total_penalty_rows = conn.execute(count_query).fetchone()[0]
        
        print(f"Found {total_penalty_rows:,} total penalty rows to process")
        
        if total_penalty_rows == 0:
            print("No penalty rows found in the entire table")
            return True
        
        # Process in batches
        processed_count = 0
        offset = 0
        
        while offset < total_penalty_rows:
            # Use separate transaction for each batch
            with engine.begin() as conn:
                # Get batch of penalty rows
                batch_query = text(f"""
                    SELECT drivedetailid, detail, season, week 
                    FROM {schema}.{table_name} 
                    WHERE detail ILIKE '%penalty%'
                    ORDER BY drivedetailid
                    LIMIT :batch_size OFFSET :offset
                """)
                
                penalty_rows = conn.execute(batch_query, {
                    'batch_size': batch_size, 
                    'offset': offset
                }).fetchall()
                
                if not penalty_rows:
                    break
                
                # Process each row in the batch
                batch_updates = 0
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
                            batch_updates += 1
                
                # Transaction commits automatically when exiting the 'with' block
            
            processed_count += len(penalty_rows)
            updated_count += batch_updates
            offset += batch_size
            
            # Progress update
            progress_pct = (processed_count / total_penalty_rows) * 100
            print(f"Progress: {processed_count:,}/{total_penalty_rows:,} ({progress_pct:.1f}%) - Updated {updated_count:,} rows")
        
        print(f"\n=== FINAL RESULTS ===")
        print(f"Total penalty rows processed: {processed_count:,}")
        print(f"Total rows updated: {updated_count:,}")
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
    print("1. Script processes entire table in 10K record batches")
    print("2. With 80K penalty records, expect ~8 batches total")
    print("3. Progress updates every 12.5% completion")

if __name__ == "__main__":
    main()
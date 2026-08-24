"""
Drive Details - Play-by-Play Parser
=====================================

This module is the MAIN comprehensive play-by-play parser that extracts
structured data from play detail text strings. It handles all play types
including runs, passes, penalties, turnovers, and special teams.

Play Types Handled:
    - Run plays: Location, gap, yards, tacklers
    - Pass plays: QB, receiver, type (short/deep), location, result
    - Sacks: Sacker name, yards lost
    - Penalties: Player, yards, accepted/declined
    - Two-point conversions: Both run and pass attempts
    - Aborted snaps: Fumble recovery
    - Interceptions: Defender name

Field Extraction:
    - play_type: Run, Pass, Two Point, Aborted, etc.
    - primary_player: QB for passes, RB for runs
    - receiver: Target on pass plays
    - sack_by: Defender who recorded sack
    - run_location: Left, Right, Middle
    - run_gap: End, Tackle, Guard
    - pass_type: Short, Deep
    - pass_location: Left, Right, Middle
    - yards: Net yards gained/lost
    - result: Complete, Incomplete, Sack, Fumble, etc.
    - penalty: Penalty flag
    - penalty_accepted: Accepted/Declined
    - penalized_player: Player who committed penalty
    - penalty_yards: Yards assessed

Usage:
    play_info = parse_play_details(detail_text)

Note:
    Uses extensive regex patterns to handle various play description formats
    from different eras of Pro Football Reference data.
"""

import sys
import re
import traceback
import pandas as pd
import logging
import psycopg2

# Add parent directory to path for imports
sys.path.append("c:/NFL Predictive Model/ETL/NFL_Model_ETL/")
from Utilities.db_utilis import get_connection, execute_query

# Configure logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s: %(message)s', datefmt='%Y-%m-%d %H:%M:%S')
def normalize_string(value):
    """
    Normalize string values by stripping whitespace.
    """
    if value and isinstance(value, str):
        return value.strip()
    return value

def parse_play_details(detail_text):
    """Parse play details into structured categories with improved pattern matching."""
    print(f"Parsing detail: {detail_text}")
    
    play_info = {
        'play_type': None,
        'primary_player': None,
        'receiver': None,
        'sack_by': None,
        'run_location': None,
        'run_gap': None,
        'pass_type': None,
        'pass_location': None,
        'pass_yards': None,
        'yards': None,
        'tackler': None,
        'tackler2': None,
        'defender': None,
        'result': None,
        'penalized_player': None,
        'penalty_yards': None,
        'penalty': None,  # New field - will be "Penalty" if there's a penalty, None if not
        'penalty_accepted': None,  # New field - "Accepted" or "Declined"
        'detail': detail_text
    }

    if not detail_text:
        return play_info

    # Clean and normalize the text
    detail_text = ' '.join(detail_text.lower().split())

    # Player name pattern
    player_pattern = r'(?:[A-Z][A-Za-z\'\.-]*\s*){1,4}'

    # Extract yards first
    yards_patterns = [
        r'for (\-?\d+) yards?',
        r'(\-?\d+) yard (gain|loss)',
        r'loses (\-?\d+) yards?',
        r'gains (\d+) yards?',
        r'punts (\d+) yards',
        r'\s+(\d+)\s+yard\s+field\s+goal'
    ]
    for pattern in yards_patterns:
        yards_match = re.search(pattern, detail_text)
        if yards_match:
            yards = int(yards_match.group(1))
            play_info['yards'] = yards
            break

    # Check for penalty FIRST - this will apply to any play type
    if 'penalty' in detail_text:
        # Set penalty field
        play_info['penalty'] = 'Penalty'
        
        # Determine if penalty was accepted or declined
        if 'decline' in detail_text:
            play_info['penalty_accepted'] = 'Declined'
        else:
            play_info['penalty_accepted'] = 'Accepted'
        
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
                play_info['penalized_player'] = penalty_match.group(1).strip().title()
                break
        
        # Extract penalty yards - try multiple patterns for different penalty descriptions
        penalty_yard_patterns = [
            r'penalty[^,]*,\s*(\d+)\s*yards?',  # "penalty on Smith, 10 yards"
            r'(\d+)\s*yard\s*penalty',          # "10 yard penalty"
            r'penalty[^,]*(\d+)\s*yards?',      # "penalty 10 yards"
            r',\s*(\d+)\s*yards?,\s*(?:accepted|declined)'  # ", 10 yards, accepted"
        ]
        
        for pattern in penalty_yard_patterns:
            penalty_yards = re.search(pattern, detail_text, re.IGNORECASE)
            if penalty_yards:
                play_info['penalty_yards'] = int(penalty_yards.group(1))
                break

    # Continue with normal play type classification regardless of penalty
    # The penalty fields are already set above, now we need to determine the actual play type

    # Handles Two Points
    if 'two point attempt:' in detail_text:
        play_info['play_type'] = 'Two Point'

        # Extract primary player
        qb_match = re.search(r'two point attempt:\s+([A-Z][a-zA-Z\'\.-]+(?:\s+[A-Z][a-zA-Z\'\.-]+)*?)(?=\s+(?:pass|left|right|runs|rushed|up|rushes))', detail_text, re.IGNORECASE)
        if qb_match:
            play_info['primary_player'] = qb_match.group(1).strip().title()

        # Handle pass attempts
        if 'pass' in detail_text:
            receiver_match = re.search(fr'(?:complete to|incomplete intended for)\s+({player_pattern})', detail_text, re.IGNORECASE)
            if receiver_match:
                play_info['receiver'] = receiver_match.group(1).strip().title()

            # Set pass location
            if ' left' in detail_text:
                play_info['pass_location'] = 'Left'
            elif ' right' in detail_text:
                play_info['pass_location'] = 'Right'
            elif ' middle' in detail_text:
                play_info['pass_location'] = 'Middle'

            # Set result
            if 'complete' in detail_text and 'conversion succeeds' in detail_text:
                play_info['result'] = 'Two Point Converted'
            elif 'incomplete' in detail_text or 'conversion fails' in detail_text:
                play_info['result'] = 'Two Point Failed'

        # Handle run attempts
        else:
            location_patterns = [
                (r'left end', ('Left', 'End')),
                (r'right end', ('Right', 'End')),
                (r'left tackle', ('Left', 'Tackle')),
                (r'right tackle', ('Right', 'Tackle')),
                (r'left guard', ('Left', 'Guard')),
                (r'right guard', ('Right', 'Guard')),
                (r'up the middle', ('Middle', 'Middle')),
                (r' middle', ('Middle', 'Middle')),
                (r' left(?!\w)', ('Left', None)),
                (r' right(?!\w)', ('Right', None))
            ]

            for pattern, (location, gap) in location_patterns:
                if re.search(pattern, detail_text):
                    play_info['run_location'] = location
                    if gap:
                        play_info['run_gap'] = gap
                    break

            # Set result
            if 'conversion succeeds' in detail_text:
                play_info['result'] = 'Two Point Converted'
            elif 'conversion fails' in detail_text:
                play_info['result'] = 'Two Point Failed'

    #Handles Aborted snaps
    elif 'aborted' in detail_text:
        play_info['play_type'] = 'Aborted'

        # Handles Primary Player
        name_text = detail_text.split('aborted snap')[0].strip()
        if name_text:
            play_info['primary_player'] = name_text.title()

        # Handle yards
        if 'no gain' in detail_text:
            play_info['yards'] = 0
        else:
            yards_match = re.search(r'for\s+(-?\d+)\s+yards?', detail_text)
            if yards_match:
                play_info['yards'] = int(yards_match.group(1))

        # Handles Results
        if 'recovered' in detail_text:
            play_info['result'] = 'Recovered'
        else:
            play_info['result'] = 'Aborted'

    # Handles Run Plays
    elif any(x in detail_text for x in [
        'left tackle for', 'right tackle for', 'left guard for', 'right guard for', 
        'left end for', 'right end for', 'up the middle for', 'runs for', 'rushed for',
        ' middle run', ' left run', ' right run', 'middle for', 'scrambles'
    ]):
        play_info['play_type'] = 'Run'
        
        # Check for scrambles first
        if 'scrambles' in detail_text:
            # Get everything before 'scrambles' and clean it
            name_text = detail_text.split('scrambles')[0].strip()
            if name_text:  # Make sure we have text
                play_info['primary_player'] = name_text.title()
        else:
            # Handle other run plays with existing patterns
            runner_patterns = [
                fr'^({player_pattern})\s+(?:left|right|up the middle|runs|rushed)',
                fr'^({player_pattern})\s+(?:tackle|guard|end)',
                fr'^({player_pattern})\s+middle',
                fr'^({player_pattern})\s+middle for'
            ]
            for pattern in runner_patterns:
                runner_match = re.search(pattern, detail_text, re.IGNORECASE)
                if runner_match:
                    play_info['primary_player'] = runner_match.group(1).strip().title()
                    break

        # Run location and gap
        location_patterns = [
            (r'left end', ('Left', 'End')),
            (r'right end', ('Right', 'End')),
            (r'left tackle', ('Left', 'Tackle')),
            (r'right tackle', ('Right', 'Tackle')),
            (r'left guard', ('Left', 'Guard')),
            (r'right guard', ('Right', 'Guard')),
            (r'up the middle', ('Middle', 'Middle')),
            (r' middle', ('Middle', 'Middle')),
            (r' left(?!\w)', ('Left', None)),
            (r' right(?!\w)', ('Right', None)),
            (r'middle for', ('Middle', 'Middle')),
        ]
        for pattern, (location, gap) in location_patterns:
            if re.search(pattern, detail_text):
                play_info['run_location'] = location
                play_info['run_gap'] = gap
                break

        # Set run result based on yards
        if 'no gain' in detail_text:
            play_info['yards'] = 0
            play_info['result'] = 'No Gain'
        # Then check yards for other cases
        elif play_info['yards'] is not None:
            if play_info['yards'] > 0:
                play_info['result'] = 'Gain'
            elif play_info['yards'] < 0:
                play_info['result'] = 'Loss'
    
    # Handles Field Goals
    elif 'field goal' in detail_text:   
        play_info['play_type'] = 'Field Goal'  
        kicker_match = re.search(fr'^({player_pattern})\s+', detail_text, re.IGNORECASE)
        if kicker_match:
            play_info['primary_player'] = kicker_match.group(1).strip().title()
        if 'no' in detail_text or 'block' in detail_text:
            play_info['result'] = 'Missed Kicked'
        elif 'field goal good' in detail_text or 'good' in detail_text:
            play_info['result'] = 'Kick Good'

    # Handle punts
    elif 'punts' in detail_text:
        play_info['play_type'] = 'Punt'
        punter_match = re.search(fr'^({player_pattern})\s+punts', detail_text, re.IGNORECASE)
        if punter_match:
            play_info['primary_player'] = punter_match.group(1).strip().title()
            play_info['result'] = 'Punt'
        
        returner_match = re.search(fr'returned by\s+({player_pattern}?)\s*(?=(?:\s+for|\s+is|\s+\(|$|\.))', detail_text, re.IGNORECASE)
        if returner_match:
            play_info['receiver'] = returner_match.group(1).strip().title()
    
    # Handle kickoffs
    elif 'kicks off' in detail_text:
        play_info['play_type'] = 'Kickoff'
        kicker_match = re.search(fr'^({player_pattern})\s+kicks', detail_text, re.IGNORECASE)
        if kicker_match:
            play_info['primary_player'] = kicker_match.group(1).strip().title()
            play_info['result'] = 'Kick Off'

    # Handle passes
    elif ('Two Point Attempt:' not in detail_text and 
      ('pass complete' in detail_text or 
       'pass incomplete' in detail_text or 
       'sacked' in detail_text or 
       ('pass' in detail_text and any(x in detail_text for x in ['to', 'intended for']))
      )
    ):
        play_info['play_type'] = 'Pass'
        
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
                play_info['primary_player'] = qb_match.group(1).strip().title()
                break

        # Handle sacks
        if 'sacked' in detail_text:
            sacker_match = re.search(fr'sacked by\s+({player_pattern}?)\s*(?=(?:\s+for|\s+is|\s+\(|$|\.))', detail_text, re.IGNORECASE)
            if sacker_match:
                play_info['sack_by'] = sacker_match.group(1).strip().title()
            play_info['result'] = 'Sack'
        else:
            # Extract receiver if not a sack
            receiver_patterns = [
                fr'(?:intended for|complete to|incomplete to|to)\s+({player_pattern}?)\s*(?=(?:\s+for|\s+is|\s+\(|$|\.))',
            ]
            for pattern in receiver_patterns:
                receiver_match = re.search(pattern, detail_text, re.IGNORECASE)
                if receiver_match:
                    play_info['receiver'] = receiver_match.group(1).strip().title()
                    break

            # Pass type and location
            if 'short' in detail_text:
                play_info['pass_type'] = 'Short'
            elif 'deep' in detail_text:
                play_info['pass_type'] = 'Deep'

            if ' left' in detail_text:
                play_info['pass_location'] = 'Left'
            elif ' right' in detail_text:
                play_info['pass_location'] = 'Right'
            elif ' middle' in detail_text:
                play_info['pass_location'] = 'Middle'

            # Pass result
            if 'incomplete' in detail_text:
                play_info['result'] = 'Incomplete'
            elif 'intercepted' in detail_text:
                play_info['result'] = 'Interception'
            elif 'complete' in detail_text:
                play_info['result'] = 'Complete'
                if play_info['yards'] is not None:
                    play_info['pass_yards'] = play_info['yards']

    
    # Handles Extra Points
    elif 'kicks extra point' in detail_text:
        play_info['play_type'] = 'Extra Point'  
        kicker_match = re.search(fr'^({player_pattern})\s+kicks', detail_text, re.IGNORECASE)
        if kicker_match:
            play_info['primary_player'] = kicker_match.group(1).strip().title() 
        if 'no' in detail_text or 'block' in detail_text:
            play_info['result'] = 'Missed Kicked'
        elif 'extra point good' in detail_text or 'good' in detail_text:
            play_info['result'] = 'Kick Good'

    

    # Handles Kneels and other Play Types
    elif 'kneels' in detail_text or 'kneel' in detail_text:
        play_info['play_type'] = 'Other'
        
        # Extract primary player for kneel plays
        kneel_match = re.search(r'^([A-Z][a-zA-Z\'\.-]+(?:\s+[A-Z][a-zA-Z\'\.-]+)*?)(?=\s+(?:kneels|kneel))', detail_text, re.IGNORECASE)
        if kneel_match:
            play_info['primary_player'] = kneel_match.group(1).strip().title()
            
        # Set result as Kneel
        play_info['result'] = 'Kneel'

    # Extract tacklers (applies to any play type)
    tackle_match = re.search(r'tackle by\s+([^)]+)', detail_text)
    if tackle_match:
        tacklers = tackle_match.group(1).strip().split(' and ')
        play_info['tackler'] = tacklers[0].strip().title()
        if len(tacklers) > 1:
            play_info['tackler2'] = tacklers[1].strip().title()

    # Handles Defenders (applies to any play type)
    defender_match = re.search(r'defended by\s+([A-Z][a-zA-Z\'\.-]*(?:\s+[A-Z][a-zA-Z\'\.-]+)*)', detail_text, re.IGNORECASE)
    if defender_match:
        play_info['defender'] = defender_match.group(1).strip().title()

    # Override result for touchdowns and fumbles (applies to any play type)
    if 'touchdown' in detail_text:
        play_info['result'] = 'Touchdown'
    elif 'fumble' in detail_text and not play_info['result']:
        play_info['result'] = 'Fumble'

    # Handle standalone penalties (only if no other play type was determined)
    if play_info['play_type'] is None and play_info['penalty'] == 'Penalty':
        play_info['play_type'] = 'Other'
        if play_info['penalty_accepted'] == 'Accepted':
            play_info['result'] = 'Penalty Accepted'
        elif play_info['penalty_accepted'] == 'Declined':
            play_info['result'] = 'Penalty Declined'

    return play_info

def update_database_batch(parsed_df):
    """
    Update the database with parsed data using your database utilities
    """
    update_query = """
    UPDATE stats.drivedetails 
    SET play_type = %s,
        primary_player = %s,
        receiver = %s,
        sack_by = %s,
        run_location = %s,
        run_gap = %s,
        pass_type = %s,
        pass_location = %s,
        pass_yards = %s,
        yards = %s,
        tackler = %s,
        tackler2 = %s,
        defender = %s,
        result = %s,
        penalized_player = %s,
        penalty_yards = %s,
        penalty = %s,          -- ADD THIS
        penalty_accepted = %s  -- ADD THIS
    WHERE drivedetailid = %s;
    """

    try:
        # Get connection using your utility
        engine = get_connection()
        if engine is None:
            raise Exception("Failed to connect to the database.")
        
        # Use raw connection for batch updates
        raw_conn = engine.raw_connection()
        cursor = raw_conn.cursor()

        updated_count = 0
        
        # Iterate through the parsed DataFrame and execute updates
        for _, row in parsed_df.iterrows():
            # Normalize all string fields (ADD THE NEW FIELDS)
            play_type = normalize_string(row.get('play_type'))
            primary_player = normalize_string(row.get('primary_player'))
            receiver = normalize_string(row.get('receiver'))
            sack_by = normalize_string(row.get('sack_by'))
            run_location = normalize_string(row.get('run_location'))
            run_gap = normalize_string(row.get('run_gap'))
            pass_type = normalize_string(row.get('pass_type'))
            pass_location = normalize_string(row.get('pass_location'))
            pass_yards = row.get('pass_yards') if pd.notnull(row.get('pass_yards')) else None
            yards = row.get('yards') if pd.notnull(row.get('yards')) else None
            tackler = normalize_string(row.get('tackler'))
            tackler2 = normalize_string(row.get('tackler2'))
            defender = normalize_string(row.get('defender'))
            result = normalize_string(row.get('result'))
            penalized_player = normalize_string(row.get('penalized_player'))
            penalty_yards = row.get('penalty_yards') if pd.notnull(row.get('penalty_yards')) else None
            penalty = normalize_string(row.get('penalty'))              # ADD THIS
            penalty_accepted = normalize_string(row.get('penalty_accepted'))  # ADD THIS

            # Prepare data for the update query (ADD THE NEW FIELDS)
            data = (
                play_type, primary_player, receiver, sack_by, run_location, run_gap,
                pass_type, pass_location, pass_yards, yards, tackler, tackler2,
                defender, result, penalized_player, penalty_yards, 
                penalty, penalty_accepted,  # ADD THESE
                row['drivedetailid']
            )

            try:
                cursor.execute(update_query, data)
                updated_count += 1
            except Exception as row_error:
                logging.error(f"Failed to update drivedetailid {row['drivedetailid']}: {row_error}")

        # Commit the transaction
        raw_conn.commit()
        logging.info(f"Batch commit executed. Updated {updated_count} records.")
        return updated_count

    except Exception as main_error:
        # Rollback transaction in case of error
        if 'raw_conn' in locals():
            raw_conn.rollback()
        logging.error(f"An error occurred during the update process: {main_error}")
        return 0

    finally:
        # Ensure resources are closed
        if 'cursor' in locals() and cursor:
            cursor.close()
        if 'raw_conn' in locals() and raw_conn:
            raw_conn.close()

def reparse_database_plays_batch(custom_sql=None, batch_size=1000):
    """
    Reparse plays directly from database using your database utilities with batch processing
    
    Args:
        custom_sql: Custom SQL query to select plays to reparse
        batch_size: Number of records to process per batch
    """
    
    # Default SQL if none provided
    if custom_sql is None:
        custom_sql = """
        SELECT drivedetailid, detail 
        FROM stats.drivedetails 
        WHERE detail ILIKE '%penalty%'
        ORDER BY drivedetailid
        """
    
    print(f"Using SQL query:")
    print(custom_sql)
    print(f"Batch size: {batch_size}")
    print("\n" + "="*50)
    
    try:
        # Get total count first using your utility
        where_clause = custom_sql.split("FROM stats.drivedetails")[1]
        count_sql = f"SELECT COUNT(*) FROM stats.drivedetails{where_clause}"
        if "ORDER BY" in count_sql:
            count_sql = count_sql.split("ORDER BY")[0]
            
        count_df = execute_query(count_sql)
        total_records = count_df.iloc[0, 0]
        
        print(f"Total records to process: {total_records:,}")
        
        if total_records == 0:
            print("No records found to reparse!")
            return
        
        # Process in batches
        total_updated = 0
        offset = 0
        batch_num = 1
        
        while offset < total_records:
            print(f"\n--- Processing Batch {batch_num} (Records {offset + 1} - {min(offset + batch_size, total_records)}) ---")
            
            # Add LIMIT and OFFSET to the query
            batch_sql = f"{custom_sql} LIMIT {batch_size} OFFSET {offset}"
            
            # Get batch data using your utility
            batch_df = execute_query(batch_sql)
            
            if batch_df.empty:
                break
            
            print(f"  Processing {len(batch_df)} records in batch...")
            
            # Process each row in the batch
            parsed_rows = []
            
            for _, row in batch_df.iterrows():  
                row_id = row['drivedetailid']    
                detail_text = row['detail'] 

                
                # Parse the play details
                parsed_info = parse_play_details(detail_text)
                
                            
                # Convert parsed fields to database fields (FIXED)
                db_fields = {'drivedetailid': row_id} 
                for field_name, value in parsed_info.items():
                    if field_name != 'detail':  # Skip the detail field (lowercase)
                        db_fields[field_name] = normalize_string(value) if isinstance(value, str) else value
                
                
                parsed_rows.append(db_fields)
            
            # Convert to DataFrame and update database  
            parsed_df = pd.DataFrame(parsed_rows)
            batch_updated = update_database_batch(parsed_df)
            total_updated += batch_updated
            
            # Progress update
            progress_pct = ((offset + len(batch_df)) / total_records) * 100
            print(f"  Batch {batch_num} complete: Updated {batch_updated}/{len(batch_df)} records")
            print(f"  Overall progress: {total_updated:,}/{total_records:,} ({progress_pct:.1f}%)")
            
            # Move to next batch
            offset += batch_size
            batch_num += 1
        
        print(f"\n=== FINAL SUMMARY ===")
        print(f"Total records processed: {total_records:,}")
        print(f"Total records updated: {total_updated:,}")
        print(f"Success rate: {(total_updated/total_records)*100:.1f}%")
        
    except Exception as main_error:
        logging.error(f"An error occurred during the batch process: {main_error}")
        traceback.print_exc()
   
def main():
    """
    Main function - edit the SQL query here to select what you want to reparse
    """
    
    # FOR 79K RECORDS - Use this query to process all penalty records
    custom_query = """
    SELECT drivedetailid, detail
    FROM stats.drivedetails
    WHERE drivedetailid = '1d75edaf-e36f-430c-b1dd-5fb98ebb568a'
    

    """
    
    # BATCH SIZE OPTIONS:
    # - 1000 (default): Good balance of speed and safety
    # - 5000: Faster processing, higher memory usage
    # - 500: More conservative, slower but very safe
    
    batch_size = 5000  # Adjust this based on your preference
    
    print("Database Batch Reparse Script")
    print("="*50)
    print(f"Processing ~79K penalty records in batches of {batch_size}")
    
    reparse_database_plays_batch(custom_query, batch_size)

if __name__ == "__main__":
    main()
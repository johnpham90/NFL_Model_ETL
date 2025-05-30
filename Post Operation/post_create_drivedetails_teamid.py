import pandas as pd
from sqlalchemy import create_engine, text
import sys
import logging
sys.path.append("c:/NFL Predictive Model/ETL/NFL_Model_ETL/")
from Utilities.db_utilis import get_connection

# Converts quarter + MM:SS time into total game seconds elapsed
def get_game_seconds_remaining(quarter: int, time_str: str, season: int, week: int) -> int:
    minutes, seconds = map(int, time_str.split(':'))
    time_in_q = minutes * 60 + seconds
    
    if quarter <= 4:
        # Regular quarters are always 900 seconds (15 minutes)
        return ((quarter - 1) * 900) + (900 - time_in_q)
    elif quarter == 5:
        # Overtime rules based on season and week
        if season >= 2017 and week > 18:
            overtime_length = 900  # Playoffs
        elif season >= 2017:
            overtime_length = 600  # Regular season 2017+
        elif season <= 2016:
            overtime_length = 900  # Old rules
        else:
            overtime_length = 900  # Default
            
        return 3600 + (overtime_length - time_in_q)  # 4 quarters + overtime
    else:
        # Multiple overtime periods (rare, but possible)
        # Use the same overtime length as quarter 5
        if season >= 2017 and week > 18:
            overtime_length = 900
        elif season >= 2017:
            overtime_length = 600
        else:
            overtime_length = 900
            
        return 3600 + ((quarter - 5) * overtime_length) + (overtime_length - time_in_q)
    
# Connect to DB
engine = get_connection()
if engine is None:
    raise Exception("Unable to connect to the database.")

# Load drivedetails for one game
drivedetails_query = """
SELECT drivedetailid, gamesummaryid, quarter, time, play_type, season, week
FROM stats.drivedetails
WHERE gamesummaryid = 'gs-202302CLEPIT'
  AND play_type IS NOT NULL
  AND play_type != 'Penalty'
"""
drivedetails_df = pd.read_sql_query(drivedetails_query, engine)

print(f"Processing {len(drivedetails_df)} plays...")

# Begin DB transaction
with engine.begin() as connection:
    updated_count = 0
    no_match_count = 0
    
    for _, row in drivedetails_df.iterrows():
        try:
            drivedetailid = row['drivedetailid']
            gamesummaryid = row['gamesummaryid']
            play_quarter = row['quarter']
            time_str = row['time']
            play_type = row['play_type']
            # Calculate once with season and week
            detail_game_seconds = get_game_seconds_remaining(play_quarter, time_str, row['season'], row['week'])
        except Exception as e:
            print(f"[SKIP] ID {row['drivedetailid']} - Invalid time format: {e}")
            continue

        # Load all drives for this game
        drivestats_query = text("""
            SELECT drivestatsid, quarter, end_quarter, time_start, time_end, teamid, season, week
            FROM stats.drivestats
            WHERE gamesummaryid = :gsid
        """)
        drivestats_df = pd.read_sql_query(drivestats_query, connection, params={"gsid": gamesummaryid})

        # Pre-compute start and end time in seconds for drives
        drivestats_df['start_sec'] = drivestats_df.apply(
            lambda row: get_game_seconds_remaining(row['quarter'], row['time_start'], row['season'], row['week']), axis=1)
        drivestats_df['end_sec'] = drivestats_df.apply(
            lambda row: get_game_seconds_remaining(row['end_quarter'], row['time_end'], row['season'], row['week']), axis=1)

        # Sort drives in game order
        drivestats_df.sort_values(by='start_sec', inplace=True)

        # Match play to correct drive - prioritize later drives for boundary cases
        matched_teamid = None
        for _, stat in drivestats_df.iterrows():
            try:
                if stat['start_sec'] <= detail_game_seconds <= stat['end_sec']:
                    # Special case: if this is a kickoff or two point at the exact start time of a drive,
                    # assign it to the OTHER team (the team doing the kicking/scoring)
                    if ((play_type == "Kickoff" or play_type == "Two Point") and 
                        detail_game_seconds == stat['start_sec']):
                        # Find the previous drive (the team that just scored/kicked)
                        prev_drives = drivestats_df[drivestats_df['end_sec'] <= detail_game_seconds]
                        if not prev_drives.empty:
                            last_drive = prev_drives.iloc[-1]
                            matched_teamid = last_drive['teamid']  # Team that just had possession kicks off
                        else:
                            # If no previous drive, use the opposite team
                            matched_teamid = 'PIT' if stat['teamid'] == 'CLE' else 'CLE'
                    else:
                        # Normal case: assign to the team with possession
                        matched_teamid = stat['teamid']
            except Exception as e:
                print(f"[SKIP DRIVE] Error parsing drive time: {e}")
                continue

        # Update teamid if matched
        if matched_teamid:
            update_query = text("""
                UPDATE stats.drivedetails
                SET teamid = :tid
                WHERE drivedetailid = :did
            """)
            connection.execute(update_query, {"tid": matched_teamid, "did": drivedetailid})
            updated_count += 1
        else:
            print(f"[NO MATCH] Play at {time_str} Q{play_quarter} found no matching drive")
            no_match_count += 1

    print(f"\nCompleted: {updated_count} plays updated, {no_match_count} plays with no match")
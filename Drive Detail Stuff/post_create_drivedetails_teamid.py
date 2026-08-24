"""
Drive Details - Team ID Assignment
====================================

This module assigns team IDs to individual plays in the drivedetails table
by correlating play times with drive information from the drivestats table.

Process:
    1. Load all drives for a game with valid start/end times
    2. Convert times to total game seconds for comparison
    3. For each play, find which drive it belongs to based on time
    4. Assign the drive's teamid to the play

Time Calculation:
    - Regular quarters: 15 minutes each (900 seconds)
    - Overtime (2017+ regular season): 10 minutes
    - Overtime (2017+ playoffs / pre-2017): 15 minutes
    - Game seconds = (quarter-1)*900 + (900 - time_remaining)

Batch Processing:
    - Processes by season/week combinations
    - Updates all plays for a game in a single transaction
    - Progress tracking by game

Usage:
    # Process all games missing team IDs
    process_season_week(season=2024, week=1, engine=engine)

Note:
    Requires drivestats table to have valid time_start and time_end values.
    Some plays may not match if times are invalid or missing.
"""

import pandas as pd
from sqlalchemy import create_engine, text
import sys
import logging
import time
from datetime import datetime

# Add parent directory to path for imports
sys.path.append("c:/NFL Predictive Model/ETL/NFL_Model_ETL/")
from Utilities.db_utilis import get_connection

# Configure logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s: %(message)s', datefmt='%Y-%m-%d %H:%M:%S')

def get_game_seconds_remaining(quarter: int, time_str: str, season: int, week: int) -> int:
    """Converts quarter + MM:SS time into total game seconds elapsed"""
    
    # DEFENSIVE: Handle all possible None/invalid cases
    if time_str is None:
        print(f"Warning: time_str is None for quarter {quarter}")
        return -1  # Return invalid time marker
    
    if not isinstance(time_str, str):
        time_str = str(time_str)
    
    time_str = time_str.strip()
    
    if time_str == '' or time_str == 'None':
        print(f"Warning: time_str is empty/None string for quarter {quarter}")
        return -1
    
    if ':' not in time_str:
        print(f"Warning: Invalid time format '{time_str}' for quarter {quarter}")
        return -1
    
    try:
        parts = time_str.split(':')
        if len(parts) != 2:
            print(f"Warning: Time '{time_str}' doesn't split into 2 parts")
            return -1
            
        minutes, seconds = map(int, parts)
    except (ValueError, TypeError) as e:
        print(f"Warning: Could not parse time '{time_str}' for quarter {quarter}: {e}")
        return -1
    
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
        if season >= 2017 and week > 18:
            overtime_length = 900
        elif season >= 2017:
            overtime_length = 600
        else:
            overtime_length = 900
            
        return 3600 + ((quarter - 5) * overtime_length) + (overtime_length - time_in_q)
            

def process_season_week(season: int, week: int, engine):
    """Process all games for a specific season and week"""
    print(f"\n🏈 Processing Season {season}, Week {week}")
    print("="*60)
    
    start_time = time.time()
    
    try:
        with engine.begin() as connection:
            # Get all games for this season/week
            games_query = text("""
                SELECT DISTINCT gamesummaryid, hometeamid, awayteamid
                FROM stats.drivedetails
                WHERE season = :season AND week = :week
                  AND teamid IS NULL
                ORDER BY gamesummaryid
            """)
            
            games_df = pd.read_sql_query(games_query, connection, params={"season": season, "week": week})
            
            if games_df.empty:
                print(f"  No games found for Season {season}, Week {week}")
                return {"games": 0, "plays": 0, "updated": 0}
            
            print(f"  Found {len(games_df)} games to process")
            
            total_plays = 0
            total_updated = 0
            
            # Process each game
            for game_idx, game_row in games_df.iterrows():
                gamesummaryid = game_row['gamesummaryid']
                print(f"    Processing game {game_idx + 1}/{len(games_df)}: {gamesummaryid}")
                
                # Process single game
                game_stats = process_single_game(gamesummaryid, season, week, connection)
                total_plays += game_stats['plays']
                total_updated += game_stats['updated']
                
            elapsed_time = time.time() - start_time
            print(f"  ✅ Season {season}, Week {week} complete!")
            print(f"     Games: {len(games_df)}, Plays: {total_plays}, Updated: {total_updated}")
            print(f"     Time: {elapsed_time:.1f} seconds")
            
            return {
                "games": len(games_df),
                "plays": total_plays,
                "updated": total_updated,
                "time": elapsed_time
            }
            
    except Exception as e:
        print(f"FULL ERROR DETAILS:")
        import traceback
        traceback.print_exc()
        logging.error(f"Error processing Season {season}, Week {week}: {e}")
        return {"games": 0, "plays": 0, "updated": 0, "error": str(e)}

def process_single_game(gamesummaryid: str, season: int, week: int, connection):
    """Process all plays for a single game"""
    
    print(f"      Starting process_single_game for {gamesummaryid}")
    
    # Load all DRIVES for this game first
    drivestats_query = text("""
        SELECT drivestatsid, quarter, end_quarter, time_start, time_end, teamid
        FROM stats.drivestats
        WHERE gamesummaryid = :gsid
        AND time_start IS NOT NULL
        AND time_end IS NOT NULL
        AND time_start != ''
        AND time_end != ''
        AND time_start LIKE '%%:%%'
        AND time_end LIKE '%%:%%'
    """)
    
    try:
        print(f"      Loading drives for {gamesummaryid}...")
        drivestats_df = pd.read_sql_query(drivestats_query, connection, params={"gsid": gamesummaryid})
        print(f"      Loaded {len(drivestats_df)} raw drive records")
        
        if drivestats_df.empty:
            print(f"      Warning: No drive stats found for {gamesummaryid}")
            return {"plays": 0, "updated": 0}
        
        # DEBUG: Check what we actually got
        print(f"      Checking drive data...")
        for idx, row in drivestats_df.head(3).iterrows():  # Just check first 3
            print(f"        Drive {idx}:")
            print(f"          quarter: {row['quarter']}")
            print(f"          time_start: '{row['time_start']}' (type: {type(row['time_start'])})")
            print(f"          end_quarter: {row['end_quarter']}")
            print(f"          time_end: '{row['time_end']}' (type: {type(row['time_end'])})")
        
        # Filter out NULL times (extra safety)
        print(f"      Filtering out NULL/invalid times...")
        initial_count = len(drivestats_df)
        
        drivestats_df = drivestats_df.dropna(subset=['time_start', 'time_end'])
        after_null_filter = len(drivestats_df)
        
        print(f"      After NULL filter: {after_null_filter}/{initial_count} drives remain")
        
        if drivestats_df.empty:
            print(f"      No drives with valid times found for {gamesummaryid}")
            return {"plays": 0, "updated": 0}
        
        # Test just the first drive before processing all
        first_drive = drivestats_df.iloc[0]
        print(f"      Testing first drive time calculation...")
        print(f"        quarter: {first_drive['quarter']}, time_start: '{first_drive['time_start']}'")
        
        test_start = get_game_seconds_remaining(first_drive['quarter'], first_drive['time_start'], season, week)
        print(f"        -> start_sec: {test_start}")
        
        test_end = get_game_seconds_remaining(first_drive['end_quarter'], first_drive['time_end'], season, week)
        print(f"        -> end_sec: {test_end}")
        
        print(f"      First drive test successful, continuing with all drives...")

    except Exception as e:
        print(f"      ERROR in drivestats processing: {e}")
        import traceback
        traceback.print_exc()
        raise
    
    # Now load all PLAYS for this game
    try:
        print(f"      Now loading PLAYS for {gamesummaryid}...")
        
        drivedetails_query = text("""
            SELECT drivedetailid, quarter, time, play_type, hometeamid, awayteamid
            FROM stats.drivedetails
            WHERE gamesummaryid = :gsid
            AND play_type IS NOT NULL
            AND play_type != 'Kickoff'
            AND play_type != 'Extra Point'
            AND play_type != 'Two Point'
            AND play_type != 'Other'
            AND teamid IS NULL
            AND time IS NOT NULL
            AND detail NOT LIKE '%%coin toss%%'
            AND detail NOT LIKE '%%won the%%toss%%'
            AND detail NOT LIKE '%%deferred%%'
        """)
        
        print(f"      Executing drivedetails query...")
        drivedetails_df = pd.read_sql_query(drivedetails_query, connection, params={"gsid": gamesummaryid})
        
        print(f"      Loaded {len(drivedetails_df)} plays")
        
        if drivedetails_df.empty:
            print(f"      No plays found for {gamesummaryid}")
            return {"plays": 0, "updated": 0}
        
        # Check for any remaining NULL times in plays
        null_times = drivedetails_df[drivedetails_df['time'].isnull()]
        if not null_times.empty:
            print(f"      WARNING: Still found {len(null_times)} NULL times in plays!")
        else:
            print(f"      SUCCESS: No NULL times found in plays")
        
        print(f"      Sample play data:")
        print(drivedetails_df.head(2)[['drivedetailid', 'quarter', 'time', 'play_type']].to_string())
        
    except Exception as e:
        print(f"      ERROR loading plays: {e}")
        import traceback
        traceback.print_exc()
        raise
    
    # Pre-compute start and end times for all drives
    try:
        print(f"      Computing times for all {len(drivestats_df)} drives...")
        
        drivestats_df['start_sec'] = drivestats_df.apply(
            lambda row: get_game_seconds_remaining(row['quarter'], row['time_start'], season, week), axis=1
        )
        drivestats_df['end_sec'] = drivestats_df.apply(
            lambda row: get_game_seconds_remaining(row['end_quarter'], row['time_end'], season, week), axis=1
        )
        
        print(f"      Drive time calculations completed")
        
        # Sort drives in game order
        drivestats_df.sort_values(by='start_sec', inplace=True)
        print(f"      Drives sorted by start time")
        
    except Exception as e:
        print(f"      ERROR in drive time calculations: {e}")
        import traceback
        traceback.print_exc()
        raise
    
    # Process all plays for this game
    try:
        print(f"      Matching {len(drivedetails_df)} plays to drives...")
        updates = []
        no_match_count = 0
        
        for row_idx, play_row in drivedetails_df.iterrows():
            drivedetailid = None
            try:
                drivedetailid = play_row['drivedetailid']
                play_quarter = play_row['quarter']
                time_str = play_row['time']
                play_type = play_row['play_type']
                
                # Calculate play time in seconds
                detail_game_seconds = get_game_seconds_remaining(play_quarter, time_str, season, week)
                
                # Find matching drive
                matched_teamid = None
                matched_drivestatsid = None
                
                for _, stat in drivestats_df.iterrows():
                    if stat['start_sec'] <= detail_game_seconds <= stat['end_sec']:
                        # Special case: kickoffs and two-point conversions
                        if ((play_type == "Kickoff" or play_type == "Two Point") and 
                            detail_game_seconds == stat['start_sec']):
                            # Assign to previous drive's team (the team that just scored)
                            prev_drives = drivestats_df[drivestats_df['end_sec'] <= detail_game_seconds]
                            if not prev_drives.empty:
                                last_drive = prev_drives.iloc[-1]
                                matched_teamid = last_drive['teamid']
                                matched_drivestatsid = last_drive['drivestatsid']
                            else:
                                # Use opposite team if no previous drive
                                home_team = play_row['hometeamid']
                                away_team = play_row['awayteamid']
                                matched_teamid = away_team if stat['teamid'] == home_team else home_team
                                
                                # Find current drive for opposite team
                                opposite_drives = drivestats_df[
                                    (drivestats_df['teamid'] == matched_teamid) & 
                                    (drivestats_df['start_sec'] <= detail_game_seconds) & 
                                    (drivestats_df['end_sec'] >= detail_game_seconds)
                                ]
                                if not opposite_drives.empty:
                                    matched_drivestatsid = opposite_drives.iloc[-1]['drivestatsid']
                        else:
                            # Normal case: assign to team with possession
                            matched_teamid = stat['teamid']
                            matched_drivestatsid = stat['drivestatsid']
                        break
                
                # Add to updates list if matched
                if matched_teamid and matched_drivestatsid:
                    updates.append((matched_teamid, matched_drivestatsid, drivedetailid))
                else:
                    no_match_count += 1
                    
            except Exception as e:
                play_id = drivedetailid if drivedetailid else f"row_{row_idx}"
                print(f"      Error processing play {play_id}: {e}")
                import traceback
                traceback.print_exc()
                continue
        
        print(f"      Play matching completed: {len(updates)} matches, {no_match_count} no match")
        
    except Exception as e:
        print(f"      ERROR in play processing: {e}")
        import traceback
        traceback.print_exc()
        raise
    
    # Bulk update all plays for this game
    try:
        if updates:
            print(f"      Updating {len(updates)} plays in database...")
            
            update_query = text("""
                UPDATE stats.drivedetails
                SET teamid = :tid, drivestatsid = :dsid
                WHERE drivedetailid = :did
            """)
            
            # Convert to list of dicts for executemany
            update_params = [
                {"tid": tid, "dsid": dsid, "did": did} 
                for tid, dsid, did in updates
            ]
            
            connection.execute(update_query, update_params)
            print(f"      Database update completed")
        else:
            print(f"      No updates to perform")
        
    except Exception as e:
        print(f"      ERROR in database update: {e}")
        import traceback
        traceback.print_exc()
        raise
    
    updated_count = len(updates)
    total_plays = len(drivedetails_df)
    
    if no_match_count > 0:
        print(f"      {updated_count}/{total_plays} plays updated, {no_match_count} no match")
    else:
        print(f"      {updated_count}/{total_plays} plays updated successfully")
    
    return {"plays": total_plays, "updated": updated_count}

def process_all_seasons():
    """Process all seasons and weeks"""
    
    # Connect to database
    engine = get_connection()
    if engine is None:
        raise Exception("Unable to connect to the database.")
    
    print("🏈 NFL Drive-Play Matching Backfill Process")
    print("="*60)
    print(f"Started at: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    
    overall_start = time.time()
    total_stats = {"games": 0, "plays": 0, "updated": 0, "errors": 0}
    
    # Define season and week ranges
    seasons = range(2004, 2025)  # Adjust range as needed
    weeks = range(1, 23)         # Weeks 1-22 (includes playoffs)
    
    error_log = []
    
    for season in seasons:
        season_start = time.time()
        season_stats = {"games": 0, "plays": 0, "updated": 0}
        
        print(f"\n🏆 SEASON {season}")
        print("="*50)
        
        for week in weeks:
            try:
                week_stats = process_season_week(season, week, engine)
                
                # Accumulate stats
                season_stats["games"] += week_stats.get("games", 0)
                season_stats["plays"] += week_stats.get("plays", 0)
                season_stats["updated"] += week_stats.get("updated", 0)
                
                if "error" in week_stats:
                    error_log.append(f"Season {season}, Week {week}: {week_stats['error']}")
                    total_stats["errors"] += 1
                
            except Exception as e:
                error_msg = f"Season {season}, Week {week}: {str(e)}"
                error_log.append(error_msg)
                logging.error(f"Failed to process {error_msg}")
                total_stats["errors"] += 1
        
        # Season summary
        season_time = time.time() - season_start
        print(f"\n✅ SEASON {season} COMPLETE!")
        print(f"   Games: {season_stats['games']:,}")
        print(f"   Plays: {season_stats['plays']:,}")
        print(f"   Updated: {season_stats['updated']:,}")
        print(f"   Time: {season_time/60:.1f} minutes")
        
        # Update totals
        total_stats["games"] += season_stats["games"]
        total_stats["plays"] += season_stats["plays"]
        total_stats["updated"] += season_stats["updated"]
    
    # Final summary
    overall_time = time.time() - overall_start
    print(f"\n🎉 BACKFILL COMPLETE!")
    print("="*60)
    print(f"Total Games: {total_stats['games']:,}")
    print(f"Total Plays: {total_stats['plays']:,}")
    print(f"Total Updated: {total_stats['updated']:,}")
    print(f"Errors: {total_stats['errors']}")
    print(f"Total Time: {overall_time/3600:.1f} hours")
    print(f"Success Rate: {(total_stats['updated']/total_stats['plays']*100):.1f}%")
    
    if error_log:
        print(f"\nERRORS ENCOUNTERED:")
        for error in error_log[:10]:  # Show first 10 errors
            print(f"  - {error}")
        if len(error_log) > 10:
            print(f"  ... and {len(error_log) - 10} more errors")

def main():
    """Main function - customize season range here"""
    
    # Option 1: Process all seasons
    #process_all_seasons()
    
    # Option 2: Process specific seasons (uncomment to use)
    # engine = get_connection()
    # for season in [2023, 2024]:  # Just recent seasons
    #     for week in range(1, 19):  # Regular season only
    #         process_season_week(season, week, engine)
    
    # Option 3: Process single season/week for testing
    engine = get_connection()
    process_season_week(2023, 1, engine)

if __name__ == "__main__":
    main()